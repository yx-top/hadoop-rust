#!/usr/bin/env python3
"""Run verified official Hadoop Java client against disposable localhost Rust nodes."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import tempfile
import time
import fetch

ROOT=Path(__file__).resolve().parents[2]


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1",0))
        return sock.getsockname()[1]


def wait_port(number, process):
    for _ in range(100):
        if process.poll() is not None:
            raise RuntimeError(f"node exited early: {process.returncode}")
        try:
            with socket.create_connection(("127.0.0.1",number),timeout=.2): return
        except OSError:
            time.sleep(.1)
    raise TimeoutError("localhost node did not become ready")


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java-home",type=Path,default=os.environ.get("JAVA_HOME"))
    parser.add_argument("--build",action="store_true")
    parser.add_argument("--replication",type=int,default=1)
    parser.add_argument("--datanodes",type=int,choices=(1,3),default=1)
    args=parser.parse_args()
    if not 1<=args.replication<=32767: parser.error("replication must be 1..32767")
    if not args.java_home: parser.error("--java-home must point to a JDK 17 or 21")
    suffix=".exe" if os.name=="nt" else ""
    java=args.java_home/"bin"/("java"+suffix)
    javac=args.java_home/"bin"/("javac"+suffix)
    version=subprocess.run([str(java),"-version"],capture_output=True,text=True,check=True)
    version_text=version.stdout+version.stderr
    if not re.search(r'version "(?:17|21)[.\"]',version_text):
        raise RuntimeError("reference harness requires JDK 17 or 21")
    # Never compile/load a Hadoop class before its locked SHA-256 is verified.
    jars=fetch.verify(ROOT/"target/reference/jars")
    if args.build:
        subprocess.run(["cargo","build","--locked","-p","hadoop-namenode","-p","hadoop-datanode"],cwd=ROOT,check=True)
    binaries={name:ROOT/"target/debug"/(name+suffix) for name in ("namenode","datanode")}
    hashes={name:hashlib.sha256(path.read_bytes()).hexdigest() for name,path in binaries.items()}
    work=Path(tempfile.mkdtemp(prefix="run-",dir=ROOT/"target/reference"))
    classes=work/"classes";classes.mkdir()
    classpath=os.pathsep.join(str(jar) for jar in jars)
    compile_result=subprocess.run([str(javac),"-encoding","UTF-8","-cp",classpath,"-d",str(classes),str(Path(__file__).with_name("ReferenceClient.java"))],capture_output=True,text=True)
    (work/"javac.log").write_text(compile_result.stdout+compile_result.stderr,encoding="utf-8")
    compile_result.check_returncode()
    ports=set()
    while len(ports)<args.datanodes+1: ports.add(port())
    nn_port,*dn_ports=sorted(ports)
    processes=[];handles=[]
    env=os.environ.copy()
    # Do not accidentally load a user's existing Hadoop installation/config.
    for key in ("HADOOP_CONF_DIR","HADOOP_HOME","HADOOP_CLASSPATH","CLASSPATH"):
        env.pop(key,None)
    nn_command=[str(binaries["namenode"]),"--bind",f"127.0.0.1:{nn_port}","--data-dir",str(work/"nn"),"--allow-insecure-simple"]
    for number in dn_ports: nn_command.extend(["--datanode",f"127.0.0.1:{number}"])
    commands=[nn_command]
    for number in dn_ports:
        command=[str(binaries["datanode"]),"--bind",f"127.0.0.1:{number}","--data-dir",str(work/f"dn-{number}"),"--namenode",f"127.0.0.1:{nn_port}","--heartbeat-seconds","1","--allow-insecure-simple"]
        for peer in dn_ports:
            if peer!=number: command.extend(["--peer",f"127.0.0.1:{peer}"])
        commands.append(command)
    report=None
    try:
        for index,command in enumerate(commands):
            handle=(work/("nn.log" if index==0 else f"dn-{index}.log")).open("w",encoding="utf-8")
            handles.append(handle)
            processes.append(subprocess.Popen(command,cwd=work,env=env,stdout=handle,stderr=subprocess.STDOUT,creationflags=getattr(subprocess,"CREATE_NO_WINDOW",0)))
            wait_port(nn_port if index==0 else dn_ports[index-1],processes[-1])
        result=subprocess.run([str(java),"-cp",str(classes)+os.pathsep+classpath,"ReferenceClient",f"hdfs://127.0.0.1:{nn_port}",str(args.replication)],cwd=work,env=env,capture_output=True,text=True,timeout=120)
        (work/"client.stdout.jsonl").write_text(result.stdout,encoding="utf-8")
        (work/"client.stderr.log").write_text(result.stderr,encoding="utf-8")
        cases=[json.loads(line) for line in result.stdout.splitlines() if line.startswith('{"case":')]
        report=dict(timestamp_utc=datetime.now(timezone.utc).isoformat(),java=version_text.strip(),binary_sha256=hashes,owned_pids=[p.pid for p in processes],replication=args.replication,datanodes=args.datanodes,
                    harness_source_sha256={path.name:hashlib.sha256(path.read_bytes()).hexdigest() for path in (Path(__file__),Path(__file__).with_name("ReferenceClient.java"),Path(__file__).with_name("fetch.py"))},
                    artifact_lock_sha256=hashlib.sha256(fetch.LOCK.read_bytes()).hexdigest(),commands=commands,
                    java_exit_code=result.returncode,cases=cases,work=str(work),scope="isolated loopback SIMPLE IPC metadata and multiblock DataTransfer; no TLS/Kerberos compatibility claim")
        (work/"result.json").write_text(json.dumps(report,indent=2)+"\n",encoding="utf-8")
        print(json.dumps(report,indent=2))
        return result.returncode
    finally:
        for process in reversed(processes):
            if process.poll() is None:
                process.terminate()
                try: process.wait(timeout=10)
                except subprocess.TimeoutExpired: process.kill();process.wait()
        for handle in handles: handle.close()
        if report is not None:
            report["owned_processes_stopped"]=all(p.poll() is not None for p in processes)
            (work/"result.json").write_text(json.dumps(report,indent=2)+"\n",encoding="utf-8")


if __name__=="__main__":
    raise SystemExit(main())
