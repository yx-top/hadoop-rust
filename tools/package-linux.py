#!/usr/bin/env python3
"""Package native x86_64 Linux executables, verifying ELF and upstream schemas."""
import argparse
import gzip
import hashlib
import io
import json
from pathlib import Path
import struct
import tarfile

ROOT = Path(__file__).resolve().parents[1]
BINS = "hadoop-config hdfs namenode datanode journalnode webhdfs yarn mapred fsimage-view hdfs-migrate hdfs-s3 compat-check distcp".split()
PREFIX = "hadoop-rust-0.1.0-dev-linux-x86_64"


def validate_schema():
    catalog = json.loads((ROOT / "compat/3.5.0/imports.json").read_text(encoding="utf-8"))
    actual = {p.relative_to(ROOT).as_posix() for p in ROOT.glob("crates/*/proto/*.proto")}
    if set(catalog["schemas"]) != actual:
        raise ValueError("schema inventory mismatch")
    for name, pinned in catalog["schemas"].items():
        data = (ROOT / name).read_bytes()
        if hashlib.sha1(b"blob %d\0" % len(data) + data).hexdigest() != pinned["blob"]:
            raise ValueError(f"input schema does not match upstream: {name}")


def check_elf(data, name):
    if (data[:6] != b"\x7fELF\x02\x01" or len(data) < 64 or
            struct.unpack_from("<H", data, 18)[0] != 62 or
            struct.unpack_from("<H", data, 16)[0] not in (2, 3)):
        raise ValueError(f"not an x86_64 Linux ELF executable: {name}")
    start = struct.unpack_from("<Q", data, 32)[0]
    size, count = struct.unpack_from("<HH", data, 54)
    if size < 56 or not count or start + count * size > len(data):
        raise ValueError(f"invalid ELF program headers: {name}")
    for i in range(count):
        kind, _, offset, _, _, length = struct.unpack_from("<IIQQQQ", data, start + i * size)
        if kind == 3:
            raise ValueError(f"external ELF interpreter: {name}")
        if kind == 2:
            if offset + length > len(data) or length % 16:
                raise ValueError(f"invalid dynamic segment: {name}")
            for j in range(offset, offset + length, 16):
                tag = struct.unpack_from("<q", data, j)[0]
                if tag == 1:
                    raise ValueError(f"external ELF library dependency: {name}")


def package(bindir):
    validate_schema()
    output = ROOT / "target" / (PREFIX + ".tar.gz")
    output.parent.mkdir(parents=True, exist_ok=True)
    hashes = []
    tmp = output.with_suffix(".partial")
    try:
        with tmp.open("wb") as raw, gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as gz, \
                tarfile.open(mode="w", fileobj=gz) as tar:
            def add(name, body, mode=0o644):
                info = tarfile.TarInfo(PREFIX + "/" + name)
                info.mode = mode
                info.size = len(body)
                tar.addfile(info, io.BytesIO(body))
                hashes.append(hashlib.sha256(body).hexdigest() + "  " + name + "\n")

            for name in BINS:
                data = (bindir / name).read_bytes()
                check_elf(data, name)
                add("bin/" + name, data, 0o755)
            for name in ["README.md", "LICENSE.txt", "NOTICE.txt", "crates/jobs/THIRD_PARTY.md",
                         "tools/docker-e2e.sh", "tools/hdfs-compare.py", "tools/tls-e2e.sh",
                         "tools/dn-crash-e2e.sh", "tools/quorum-e2e.sh", "tools/auto-ha-e2e.sh",
                         "tools/pipeline-e2e.sh", "crates/jobs/tests/remote-regression.sh",
                         "tools/ec-e2e.sh", "tools/yarn-shuffle-e2e.sh", "tools/native-load.py",
                         "tools/encryption-e2e.sh", "tools/yarn-shuffle.py", "tools/cli-e2e.sh", "tools/block-rotation-e2e.sh", "tools/s3-minio-e2e.sh",
                         "crates/jobs/tests/hdfs-regression.sh"]:
                add(name, (ROOT / name).read_bytes())
            for directory in ["docs", "compat"]:
                for path in sorted((ROOT / directory).rglob("*")):
                    if path.is_file() and path.suffix in (".md", ".json", ".jsonl"):
                        add(path.relative_to(ROOT).as_posix(), path.read_bytes())
            # Keep ad hoc reports containing private commands or endpoints out
            # of the distribution. Only reviewed reference reports belong here.
            for report in ("latest-java-client-result", "yarn-protocol-result",
                           "verified-acl-linux", "verified-migration-result",
                           "server-compare-linux-100", "server-compare-result",
                           "server-placement-failure", "server-retry-result", "server-post-repair",
                           "server-acl-fixture", "docker-128-result",
                           "native-load-linux-100", "server-fixture-result"):
                name = f"tools/reference-client/results/{report}.json"
                path = ROOT / name
                if path.is_file():
                    add(name, path.read_bytes())
            add("tools/reference-client/verify_import.py",
                (ROOT / "tools/reference-client/verify_import.py").read_bytes())
            add("tools/reference-client/artifacts.lock.json",
                (ROOT / "tools/reference-client/artifacts.lock.json").read_bytes())
            add("tools/reference-client/server-artifacts.lock.json",
                (ROOT / "tools/reference-client/server-artifacts.lock.json").read_bytes())
            for path in sorted(ROOT.glob("crates/*/README.md")):
                add(path.relative_to(ROOT).as_posix(), path.read_bytes())
            add("SHA256SUMS", "".join(hashes).encode())
        tmp.replace(output)
    finally:
        tmp.unlink(missing_ok=True)
    digest = hashlib.sha256(output.read_bytes()).hexdigest()
    output.with_suffix(".gz.sha256").write_text(f"{digest}  {output.name}\n", encoding="ascii", newline="\n")
    print(f"{len(BINS)} static executables, {output.name} SHA256 {digest}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bindir", type=Path)
    package(parser.parse_args().bindir)
