#!/usr/bin/env python3
"""Verified CLI end-to-end latency/throughput samples; Python standard library only."""
import argparse
import concurrent.futures
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import uuid


def percentile(values, q):
    return sorted(values)[max(0, math.ceil(len(values)*q)-1)] if values else None


def summary(samples, elapsed, size):
    ok=[s for s in samples if s['ok']]
    values=[s['latency_ms'] for s in ok]
    return dict(samples=len(samples),successful=len(ok),failed=len(samples)-len(ok),wall_seconds=elapsed,
                logical_bytes=len(ok)*size,logical_mib_per_second=(len(ok)*size/(1024*1024)/elapsed if elapsed else 0),
                latency_ms=dict(p50=percentile(values,.5),p95=percentile(values,.95),p99=percentile(values,.99)),
                percentile_method='nearest rank; successful samples only',raw_samples=samples)


def free_ports(count):
    sockets=[]
    try:
        for _ in range(count):
            s=socket.socket();s.bind(('127.0.0.1',0));sockets.append(s)
        return [s.getsockname()[1] for s in sockets]
    finally:
        for s in sockets:s.close()


def wait_port(port, process):
    deadline=time.monotonic()+30
    while time.monotonic()<deadline:
        if process.poll() is not None:raise RuntimeError('owned service exited during startup')
        try:
            with socket.create_connection(('127.0.0.1',port),.2):return
        except OSError:time.sleep(.1)
    raise TimeoutError('owned service startup timed out')


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--bin-dir',type=Path,default=Path(os.environ.get('DIR','target/debug')))
    p.add_argument('--namenode',help='Existing service HOST:PORT; otherwise launch isolated loopback NN+3DN')
    p.add_argument('--client-command',help='JSON argv prefix replacing native hdfs; placeholders {namenode}, {replication}, {block_size}, {user}. Script appends -mkdir/-put/-cat/-rm. Example ["hdfs","dfs","-fs","hdfs://{namenode}"]')
    p.add_argument('--samples',type=int,default=24)
    p.add_argument('--concurrency',type=int,default=4)
    p.add_argument('--bytes',type=int,default=1048576)
    p.add_argument('--payload-seed',help='Reproduce a deterministic SHAKE-256 payload for paired comparisons')
    p.add_argument('--block-size',type=int,default=262144)
    p.add_argument('--replication',type=int,default=3)
    p.add_argument('--user',default='hdfs')
    p.add_argument('--timeout',type=float,default=120)
    p.add_argument('--output',type=Path,default=Path('native-load-result.json'))
    p.add_argument('--work-dir',type=Path)
    p.add_argument('--keep-remote',action='store_true',help='Retain only this run unique remote directory for reference checkpoint inspection')
    args=p.parse_args()
    if not(1<=args.samples<=100000 and 1<=args.concurrency<=256 and 1<=args.bytes<=128*1024*1024 and args.block_size>0 and 1<=args.replication<=3 and args.timeout>0):p.error('samples1..100000/concurrency1..256/bytes1..128MiB/replication1..3/positive block-size,timeout required')
    bins=args.bin_dir.resolve();suffix='.exe' if os.name=='nt' else ''
    work=Path(tempfile.mkdtemp(prefix='native-load-',dir=args.work_dir)).resolve()
    remote='/native-load-'+uuid.uuid4().hex
    payload=(os.urandom(args.bytes) if args.payload_seed is None else
             hashlib.shake_256(args.payload_seed.encode()).digest(args.bytes))
    source=work/'payload.bin';source.write_bytes(payload)
    owned=[];handles=[];commands=[];prefix=[];result={};exit_code=1;created=False
    report=dict(timestamp_utc=datetime.now(timezone.utc).isoformat(),mode='existing' if args.namenode else 'owned-loopback',
                samples_per_phase=args.samples,concurrency=args.concurrency,bytes_per_file=args.bytes,block_size=args.block_size,replication=args.replication,
                payload_sha256=hashlib.sha256(payload).hexdigest(),remote_prefix=remote,work_dir=str(work),
                scope='CLI process startup + connection + native HDFS operation; logical bytes; page cache not controlled; no production capacity claim',
                script_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
    def run(tail):
        return subprocess.run(prefix+tail,capture_output=True,timeout=args.timeout,creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0))
    try:
        if not args.namenode:
            nn,*dns=free_ports(4);args.namenode=f'127.0.0.1:{nn}'
            command=[str(bins/('namenode'+suffix)),'--bind',args.namenode,'--data-dir',str(work/'nn'),'--allow-insecure-simple']
            for port in dns:command+=['--datanode',f'127.0.0.1:{port}']
            commands.append(command)
            for port in dns:
                command=[str(bins/('datanode'+suffix)),'--bind',f'127.0.0.1:{port}','--data-dir',str(work/f'dn-{port}'),'--namenode',args.namenode,'--heartbeat-seconds','1','--allow-insecure-simple']
                for peer in dns:
                    if peer!=port:command+=['--peer',f'127.0.0.1:{peer}']
                commands.append(command)
            for index,command in enumerate(commands):
                log=(work/f'service-{index}.log').open('wb');handles.append(log)
                proc=subprocess.Popen(command,stdout=log,stderr=subprocess.STDOUT,creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0));owned.append(proc)
                wait_port(nn if index==0 else dns[index-1],proc)
            report['binary_sha256']={name:hashlib.sha256((bins/(name+suffix)).read_bytes()).hexdigest() for name in ('namenode','datanode','hdfs')}
        variables=dict(namenode=args.namenode,replication=args.replication,block_size=args.block_size,user=args.user)
        if args.client_command:
            raw=json.loads(args.client_command)
            if not isinstance(raw,list) or not raw or any(not isinstance(v,str) for v in raw):raise ValueError('client-command must be nonempty JSON string argv array')
            prefix=[v.format_map(variables) for v in raw]
        else:
            prefix=[str(bins/('hdfs'+suffix)),'-fs','hdfs://'+args.namenode,'-user',args.user,'-replication',str(args.replication),'-block-size',str(args.block_size),'dfs']
        report.update(namenode=args.namenode,client_prefix=prefix,commands=commands,owned_pids=[proc.pid for proc in owned])
        mkdir=run(['-mkdir','-p',remote])
        if mkdir.returncode:raise RuntimeError('mkdir failed: '+mkdir.stderr.decode(errors='replace')[-2048:])
        created=True
        # Registration may trail socket availability. Every warmup uses a unique
        # path so an ambiguous failed put is never replayed over an existing file.
        warm=False
        report['warmup_attempts']=[]
        for attempt in range(30 if owned else 1):
            dest=f'{remote}/warmup-{attempt}';put=run(['-put',str(source),dest])
            entry=dict(index=attempt,path=dest,write_exit_code=put.returncode,write_stderr=put.stderr.decode(errors='replace')[-2048:]);report['warmup_attempts'].append(entry)
            if put.returncode==0:
                get=run(['-cat',dest])
                entry.update(read_exit_code=get.returncode,read_stderr=get.stderr.decode(errors='replace')[-2048:],read_bytes=len(get.stdout),read_sha256=hashlib.sha256(get.stdout).hexdigest(),content_match=get.stdout==payload)
                if get.returncode==0 and get.stdout==payload:warm=True;break
            if owned:time.sleep(.2)
        if not warm:raise RuntimeError('warmup write/read failed or content mismatch; see warmup_attempts for first protocol failure')
        def sample(index, phase):
            start=time.perf_counter();dest=f'{remote}/sample-{index}';error=None
            try:
                proc=run(['-put',str(source),dest] if phase=='write' else ['-cat',dest])
                valid=proc.returncode==0 and (phase=='write' or proc.stdout==payload)
                if not valid:error=f'exit={proc.returncode}; phase={phase}; '+proc.stderr.decode(errors='replace')[:2048]
            except Exception as exc:valid=False;error=str(exc)
            return dict(index=index,latency_ms=(time.perf_counter()-start)*1000,ok=valid,error=error)
        all_start=time.perf_counter()
        for phase in ('write','read'):
            start=time.perf_counter()
            with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrency) as pool:
                samples=list(pool.map(lambda i:sample(i,phase),range(args.samples)))
            result[phase]=summary(samples,time.perf_counter()-start,args.bytes)
        report.update(phases=result,measured_wall_seconds=time.perf_counter()-all_start,full_content_verified=result['read']['successful']==args.samples)
        exit_code=0 if all(v['failed']==0 for v in result.values()) else 1
    except Exception as exc:report['error']=str(exc)
    finally:
        if created and args.keep_remote:report['remote_retained']=True
        if created and not args.keep_remote:
            try:
                cleanup=run(['-rm','-r','-f',remote]);report['remote_cleanup_ok']=cleanup.returncode==0
            except Exception as exc:report['remote_cleanup_error']=str(exc)
        for proc in reversed(owned):
            if proc.poll() is None:
                proc.terminate()
                try:proc.wait(timeout=10)
                except subprocess.TimeoutExpired:proc.kill();proc.wait()
        for handle in handles:handle.close()
        report.update(exit_code=exit_code,owned_processes_stopped=all(proc.poll() is not None for proc in owned))
        encoded=json.dumps(report,indent=2)+'\n';args.output.parent.mkdir(parents=True,exist_ok=True);args.output.write_text(encoded,encoding='utf-8');print(encoded,end='')
    return exit_code

if __name__=='__main__':raise SystemExit(main())
