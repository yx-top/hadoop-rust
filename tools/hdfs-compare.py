#!/usr/bin/env python3
"""Observe native HDFS CLI behavior; optionally compare a reference HDFS endpoint.

Only the random directory created by this invocation is eligible for recursive
cleanup. Timings measure subprocess wall time, including process/JVM startup.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import math
import os
from pathlib import Path
import re
import secrets
import statistics
import subprocess
import tempfile
import time
from urllib.parse import urlsplit

SAMPLES = 5


def execute(binary, uri, user, arguments, timeout=30):
    argv = [binary, "dfs", "-fs", uri, *arguments]
    environment = os.environ.copy()
    environment["HADOOP_USER_NAME"] = user
    start = time.perf_counter()
    try:
        process = subprocess.run(argv, env=environment, capture_output=True,
                                 timeout=timeout, check=False)
        output, stderr, code = process.stdout, process.stderr, process.returncode
        error = None
    except (OSError, subprocess.TimeoutExpired) as exc:
        output = exc.stdout or b"" if isinstance(exc, subprocess.TimeoutExpired) else b""
        stderr, code, error = b"", None, str(exc)
    return {"argv": argv, "exit": code, "stdout_base64": base64.b64encode(output).decode(),
            "stdout": output.decode("utf-8", "replace"), "stdout_bytes": len(output),
            "stdout_sha256": hashlib.sha256(output).hexdigest(),
            "stderr": stderr.decode("utf-8", "replace"), "error": error,
            "seconds": time.perf_counter() - start}


def stdout_bytes(result):
    return base64.b64decode(result["stdout_base64"])


def success(result):
    return result["exit"] == 0 and result["error"] is None


def run_sample(binary, uri, user, root, number, payload, timeout):
    directory = root + "/sample-" + str(number)
    actions = {}
    with tempfile.TemporaryDirectory(prefix="hdfs-compare-") as local:
        source, download = Path(local) / "payload.bin", Path(local) / "download.bin"
        source.write_bytes(payload)
        def run(name, arguments, expect_failure=False, missing_path=False):
            result = execute(binary, uri, user, arguments, timeout)
            result["expected"] = "nonzero exit" if expect_failure else "zero exit"
            result["passed"] = (result["exit"] is not None and result["exit"] > 0
                                and result["error"] is None) if expect_failure else success(result)
            actions[name] = result
            if missing_path:
                result["passed"] = result["exit"] == 1 and result["error"] is None and not result["stderr"]
            return result
        run("mkdir", ["-mkdir", directory])
        run("put", ["-put", str(source), directory + "/source.bin"])
        run("duplicate_put", ["-put", str(source), directory + "/source.bin"], True)
        run("get", ["-get", directory + "/source.bin", str(download)])
        actual = download.read_bytes() if download.is_file() else None
        downloaded = {"sha256": hashlib.sha256(actual).hexdigest() if actual is not None else None,
                      "bytes": len(actual) if actual is not None else None, "passed": actual == payload}
        cat = run("cat", ["-cat", directory + "/source.bin"])
        cat["passed"] = cat["passed"] and stdout_bytes(cat) == payload
        run("mv", ["-mv", directory + "/source.bin", directory + "/renamed.bin"])
        stat = run("stat", ["-stat", "%n:%b", directory + "/renamed.bin"])
        stat["passed"] = stat["passed"] and stdout_bytes(stat) == f"renamed.bin:{len(payload)}\n".encode()
        run("old_path_absent", ["-test", "-e", directory + "/source.bin"], True, True)
        run("rm", ["-rm", "-f", directory + "/renamed.bin"])
        run("removed_path_absent", ["-test", "-e", directory + "/renamed.bin"], True, True)
        # Normalize only known generated names; preserve all other output differences.
        for result in actions.values():
            result["stdout_normalized"] = result["stdout"].replace(root, "<RUN_ROOT>").replace(local, "<LOCAL_DIR>")
            result["stderr_normalized"] = result["stderr"].replace(root, "<RUN_ROOT>").replace(local, "<LOCAL_DIR>")
    return {"sample": number, "actions": actions, "download": downloaded,
            "passed": downloaded["passed"] and all(a["passed"] for a in actions.values())}


def safe_owned_root(root, expected):
    return root == expected and re.fullmatch(r"/tmp/hdfs-compare-[0-9a-f]{32}", root) is not None


def cleanup(binary, uri, user, root, expected, owner_token, owned, timeout):
    result = {"attempted": False, "confirmed_absent": False, "owned": owned}
    if not owned:
        result["reason"] = "exclusive mkdir did not succeed; cleanup refused"
        return result
    if not safe_owned_root(root, expected):
        result["reason"] = "owned directory identity failed; cleanup refused"
        return result
    marker = execute(binary, uri, user, ["-cat", root + "/.owner"], timeout)
    result["owner_check"] = marker
    if not success(marker) or stdout_bytes(marker) != owner_token:
        result["reason"] = "owner marker cannot be verified; recursive cleanup refused"
        return result
    result["attempted"] = True
    result["remove"] = execute(binary, uri, user, ["-rm", "-r", "-f", root], timeout)
    result["absence_check"] = execute(binary, uri, user, ["-test", "-e", root], timeout)
    # FsShell test uses exactly 1 for a missing path. Transport/tool failures do not pass.
    result["confirmed_absent"] = (success(result["remove"]) and
                                    result["absence_check"]["exit"] == 1 and
                                    result["absence_check"]["error"] is None and
                                    not result["absence_check"]["stderr"])
    return result


def observe(binary, uri, user, payload, timeout):
    root = "/tmp/hdfs-compare-" + secrets.token_hex(16)
    token = secrets.token_bytes(32)
    report = {"binary": binary, "uri": uri, "user": user, "root": root, "samples": []}
    owned = False
    try:
        report["create_root"] = execute(binary, uri, user, ["-mkdir", root], timeout)
        owned = success(report["create_root"])
        if owned:
            with tempfile.TemporaryDirectory(prefix="hdfs-owner-") as local:
                marker = Path(local) / "owner"
                marker.write_bytes(token)
                report["create_owner"] = execute(binary, uri, user, ["-put", str(marker), root + "/.owner"], timeout)
            if success(report["create_owner"]):
                for number in range(1, SAMPLES + 1):
                    report["samples"].append(run_sample(binary, uri, user, root, number, payload, timeout))
    except (OSError, ValueError) as exc:
        report["error"] = str(exc)
    finally:
        report["cleanup"] = cleanup(binary, uri, user, root, root, token, owned, timeout)
    report["passed"] = (len(report["samples"]) == SAMPLES and
                        all(r["passed"] for r in report["samples"]) and
                        report["cleanup"]["confirmed_absent"])
    timings = {}
    if report["samples"]:
        for name in report["samples"][0]["actions"]:
            values = [sample["actions"][name]["seconds"] for sample in report["samples"]]
            timings[name] = {"samples": len(values), "median_seconds": statistics.median(values),
                             "observed_seconds": values,
                             "all_expected_results": all(s["actions"][name]["passed"] for s in report["samples"])}
    report["process_wall_time"] = timings
    return report


def compare(native, reference):
    rows = []
    for n, r in zip(native["samples"], reference["samples"]):
        for name, action in n["actions"].items():
            other = r["actions"][name]
            rows.append({"sample": n["sample"], "action": name,
                         "exit_equal": action["exit"] == other["exit"],
                         "stdout_equal": stdout_bytes(action) == stdout_bytes(other),
                         "stdout_normalized_equal": action["stdout_normalized"] == other["stdout_normalized"],
                         "stderr_normalized_equal": action["stderr_normalized"] == other["stderr_normalized"]})
    complete = len(native["samples"]) == len(reference["samples"]) == SAMPLES
    timing = {}
    for name, observed in native["process_wall_time"].items():
        other = reference["process_wall_time"].get(name)
        if other:
            comparable = observed["all_expected_results"] and other["all_expected_results"]
            timing[name] = {"native_median_seconds": observed["median_seconds"],
                            "reference_median_seconds": other["median_seconds"],
                            "all_expected_results": comparable,
                            "native_over_reference_latency_ratio": observed["median_seconds"] / other["median_seconds"] if comparable and other["median_seconds"] > 0 else None}
    return {"mode": "reference_comparison", "scope": "only this workload and configuration; not general Hadoop compatibility",
            "process_wall_time_comparison": timing,
            "complete": complete, "both_workloads_passed": native["passed"] and reference["passed"],
            "all_exit_and_normalized_stdout_equal": bool(rows) and complete and all(r["exit_equal"] and r["stdout_normalized_equal"] for r in rows),
            "payload_hashes_match_expected": complete and all(s["download"]["passed"] and s["actions"]["cat"]["passed"] for o in [native, reference] for s in o["samples"]),
            "operations": rows}


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--native-bin", required=True)
    parser.add_argument("--native-uri", required=True)
    parser.add_argument("--native-user", default=os.environ.get("HADOOP_USER_NAME"))
    parser.add_argument("--reference-bin")
    parser.add_argument("--reference-uri")
    parser.add_argument("--reference-user")
    parser.add_argument("--bytes", type=int, default=1024)
    parser.add_argument("--timeout", type=float, default=30)
    args = parser.parse_args(argv)
    if not args.native_user or any(c in args.native_user for c in "/\\\0\n\r"):
        parser.error("set HADOOP_USER_NAME or --native-user to a valid user")
    if bool(args.reference_bin) != bool(args.reference_uri):
        parser.error("--reference-bin and --reference-uri must be supplied together")
    if not 1 <= args.bytes <= 16 * 1024 * 1024 or not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error("--bytes must be 1..16777216 and --timeout must be positive")
    for uri in [args.native_uri, args.reference_uri]:
        if uri:
            try:
                parsed = urlsplit(uri)
                port = parsed.port
            except ValueError:
                parser.error("invalid endpoint URI or port")
            if parsed.scheme != "hdfs" or not parsed.hostname or port is None or not 1 <= port <= 65535 or parsed.path not in ("", "/") or parsed.username or parsed.query or parsed.fragment:
                parser.error("endpoint must be hdfs://HOST:PORT with no path, credentials or query")
    if args.reference_user and any(c in args.reference_user for c in "/\\\0\n\r"):
        parser.error("invalid --reference-user")
    return args


def main(argv=None):
    args = parse_args(argv)
    payload = secrets.token_bytes(args.bytes)
    report = {"format_version": 1, "repetitions": SAMPLES, "payload_bytes": len(payload),
              "expected_sha256": hashlib.sha256(payload).hexdigest(),
              "timing_scope": "local subprocess elapsed time, including CLI/JVM startup, client and network; five sequential samples, no warmup; not server throughput or an isolated filesystem benchmark"}
    report["native"] = observe(args.native_bin, args.native_uri, args.native_user, payload, args.timeout)
    if args.reference_bin:
        report["reference"] = observe(args.reference_bin, args.reference_uri,
                                      args.reference_user or args.native_user, payload, args.timeout)
        report["comparison"] = compare(report["native"], report["reference"])
    else:
        report["comparison"] = {"mode": "native_observation", "reason": "reference not configured; no compatibility conclusion"}
    print(json.dumps(report, indent=2, sort_keys=True))
    passed = report["native"]["passed"]
    if "reference" in report:
        passed = passed and report["reference"]["passed"] and report["comparison"]["all_exit_and_normalized_stdout_equal"]
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
