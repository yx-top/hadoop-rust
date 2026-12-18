"""Import a captured official-server checkpoint and compare all three replicas."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time

def reserve():
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    return sock

def run(archive, bins, security_metadata=False):
    bins = bins.resolve()
    suffix = ".exe" if os.name == "nt" else ""
    nn, dn, hdfs = [bins / (s + suffix) for s in ("namenode","datanode","hdfs")]
    current = archive / "name/current"
    image = max(p for p in current.glob("fsimage_*") if p.name[8:].isdigit())
    expected = (archive / "known-12037.bin").read_bytes()
    if expected != bytes((i*31+7)%251 for i in range(12037)):
        raise ValueError("source fixture mismatch")
    sources = sorted((archive / "dn-0").rglob("finalized"))
    if len(sources) != 1:
        raise ValueError("expected one finalized source")
    sockets = [reserve() for _ in range(4)]
    address, *datanodes = ["127.0.0.1:"+str(s.getsockname()[1]) for s in sockets]
    targets = [item for addr in datanodes for item in ("--datanode",addr)]
    def invoke(argv):
        return subprocess.run(argv,check=True,stdout=subprocess.PIPE,timeout=60).stdout
    with tempfile.TemporaryDirectory(prefix="verify-hdfs-import-") as tmp:
        root = Path(tmp)/"verified"
        invoke([nn,"--import-fsimage",image,"--version-file",current/"VERSION","--finalized",sources[0],"--data-dir",root,*targets])
        root = root/"current"
        for s in sockets:
            s.close()
        def start(argv,addr):
            process = subprocess.Popen(argv,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
            processes.append(process)
            for _ in range(200):
                if process.poll() is not None:
                    raise RuntimeError(f"{argv[0]} terminated with {process.returncode}")
                try:
                    with socket.create_connection(("127.0.0.1",int(addr.split(":")[1])),.2):
                        return
                except OSError:
                    time.sleep(.05)
            raise TimeoutError(addr)
        for index,addr in enumerate(datanodes):
            processes = []
            try:
                # Force fallback to the sole live replica. Reopen the NN store each time.
                start([dn,"--bind",addr,"--data-dir",root/f"dn-{index}"],addr)
                start([nn,"--bind",address,"--data-dir",root/"nn",*targets],address)
                data = invoke([hdfs,"-fs","hdfs://"+address,"-user","hdfs","fs","-cat","/migration-fixture/known-12037.bin"])
                if data != expected:
                    raise ValueError(f"replica {index} differs from the original")
                if security_metadata:
                    path = "/migration-fixture/known-12037.bin"
                    cli = [hdfs, "-fs", "hdfs://"+address, "-user"]
                    admin = [*cli, "hdfs", "fs"]
                    acl = invoke([*admin, "-getfacl", path]).decode().splitlines()
                    defaults = invoke([*admin, "-getfacl", "/migration-fixture"]).decode().splitlines()
                    attr = invoke([*admin, "-getfattr", "-n", "user.check", "-e", "hex", path]).decode()
                    if not {"user:reader:rw-", "group::---", "mask::r--", "other::---"}.issubset(acl):
                        raise ValueError(f"wrong access ACL: {acl}")
                    if "default:user:reader:r-x" not in defaults or "user.check=0x0007ff20" not in attr.lower():
                        raise ValueError(f"lost metadata: {defaults}, {attr}")
                    if invoke([*cli, "reader", "fs", "-cat", path]) != expected:
                        raise ValueError("named reader could not read")
                    for user, flag in [("reader", "-w"), ("unlisted", "-r")]:
                        denied = subprocess.run([*cli, user, "fs", "-test", flag, path],
                                                capture_output=True, timeout=30)
                        if denied.returncode != 1:
                            raise ValueError(f"expected access denial for {user} {flag}, got {denied}")
            finally:
                for proc in reversed(processes):
                    if proc.poll() is None:
                        proc.terminate()
                    try:
                        proc.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait()
    return dict(hadoop="3.5.0",image=image.name,source_image_sha256=hashlib.sha256(image.read_bytes()).hexdigest(),
                bytes=len(expected),sha256=hashlib.sha256(expected).hexdigest(),replicas_read_independently=3,
                acl_mask_default_acl_and_binary_xattr_verified=security_metadata,
                binaries={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in (nn,dn,hdfs)},status="passed")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive",type=Path)
    parser.add_argument("--bins",type=Path,default=Path("target/debug"))
    parser.add_argument("--output",type=Path)
    parser.add_argument("--security-metadata",action="store_true",help="require ACL, effective permission and binary xattr fixture")
    args = parser.parse_args()
    report = json.dumps(run(args.archive,args.bins,args.security_metadata),indent=2)+"\n"
    if args.output:
        args.output.write_text(report,encoding="utf8")
    print(report)
