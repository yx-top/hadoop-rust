#!/usr/bin/env python3
"""Fetch reference-only Maven artifacts over verified HTTPS and verify checksums."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess

ARTIFACTS = (
    ("org.apache.hadoop", "hadoop-client-api", "3.5.0"),
    ("org.apache.hadoop", "hadoop-client-runtime", "3.5.0"),
    ("org.xerial.snappy", "snappy-java", "1.1.10.4"),
    ("org.slf4j", "slf4j-api", "1.7.36"),
    ("org.slf4j", "slf4j-simple", "1.7.36"),
    ("commons-logging", "commons-logging", "1.3.0"),
    ("com.google.code.findbugs", "jsr305", "3.0.2"),
)
ROOT = Path(__file__).resolve().parents[2]
LOCK = Path(__file__).with_name("artifacts.lock.json")
BASE = "https://repo.maven.apache.org/maven2"


def fetch(coordinate, directory):
    group, artifact, version = coordinate
    name = f"{artifact}-{version}.jar"
    url = f"{BASE}/{group.replace('.', '/')}/{artifact}/{version}/{name}"
    destination = directory / name
    checksum = directory / (name + ".sha1")
    curl = shutil.which("curl.exe") or shutil.which("curl")
    if not curl:
        raise RuntimeError("curl with trusted TLS certificates is required")
    for remote, local in ((url, destination), (url+".sha1", checksum)):
        subprocess.run([curl, "--fail", "--silent", "--show-error", "--location", "--retry", "2",
                        "--max-time", "180", remote, "--output", str(local)], check=True)
    expected = checksum.read_text(encoding="ascii").strip().split()[0].lower()
    if not re.fullmatch("[a-f0-9]{40}", expected):
        raise RuntimeError(f"invalid Maven SHA-1 sidecar: {name}")
    data = destination.read_bytes()
    if hashlib.sha1(data).hexdigest() != expected:
        destination.unlink()
        raise RuntimeError(f"Maven SHA-1 verification failed: {name}")
    return dict(coordinate=":".join(coordinate), file=name, url=url, sha1=expected,
                sha256=hashlib.sha256(data).hexdigest(), bytes=len(data))


def verify(directory):
    lock = json.loads(LOCK.read_text(encoding="utf-8"))
    paths = []
    for artifact in lock["artifacts"]:
        path = directory / artifact["file"]
        data = path.read_bytes()
        if hashlib.sha256(data).hexdigest() != artifact["sha256"] or len(data) != artifact["bytes"]:
            raise RuntimeError(f"locked SHA-256 verification failed: {path}")
        paths.append(path)
    return paths


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--record-lock", action="store_true", help="record first acquisition after official SHA-1 verification")
    args = parser.parse_args()
    directory = ROOT / "target/reference/jars"
    directory.mkdir(parents=True, exist_ok=True)
    with ThreadPoolExecutor(max_workers=3) as pool:
        artifacts = list(pool.map(lambda item: fetch(item, directory), ARTIFACTS))
    if args.record_lock:
        LOCK.write_text(json.dumps(dict(repository=BASE, verification="verified HTTPS + official SHA-1; execution pinned by SHA-256", artifacts=artifacts), indent=2)+"\n", encoding="utf-8", newline="\n")
    verify(directory)
    print(f"Verified {len(artifacts)} reference artifacts against official SHA-1 and locked SHA-256")


if __name__ == "__main__":
    main()
