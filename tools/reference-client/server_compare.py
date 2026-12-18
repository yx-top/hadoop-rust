"""Verify official server dependencies, launch loopback services, run Rust CLI comparison."""
import argparse
from datetime import datetime,timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import shutil
import tempfile
import time

ROOT=Path(__file__).resolve().parents[2]
LOCK=Path(__file__).with_name('server-artifacts.lock.json')

def verified_jars(record=False):
    directory=ROOT/'target/reference/server-jars';repo=ROOT/'target/reference/server-m2'
    if record:
        artifacts=[]
        sources={}
        for source in repo.rglob('*.jar'):sources.setdefault(source.name,[]).append(source)
        for path in sorted(directory.glob('*.jar')):
            candidates=sources.get(path.name,[])
            matching=[p for p in candidates if p.read_bytes()==path.read_bytes()]
            if len(matching)!=1:raise RuntimeError('ambiguous source artifact '+path.name)
            source=matching[0];sidecar=Path(str(source)+'.sha1');expected=sidecar.read_text().strip().split()[0]
            data=path.read_bytes()
            if hashlib.sha1(data).hexdigest()!=expected:raise RuntimeError('official SHA1 mismatch '+path.name)
            artifacts.append(dict(file=path.name,bytes=len(data),sha1=expected,sha256=hashlib.sha256(data).hexdigest(),url='https://repo.maven.apache.org/maven2/'+source.relative_to(repo).as_posix()))
        if not artifacts:raise RuntimeError('no server jars acquired')
        LOCK.write_text(json.dumps(dict(verification='official Maven HTTPS + strict checksums + independently verified SHA1; execution pinned SHA256',artifacts=artifacts),indent=2)+'\n',encoding='utf-8')
    lock=json.loads(LOCK.read_text());paths=[]
    for a in lock['artifacts']:
        path=directory/a['file'];data=path.read_bytes()
        if len(data)!=a['bytes'] or hashlib.sha256(data).hexdigest()!=a['sha256']:raise RuntimeError('locked hash mismatch '+a['file'])
        paths.append(path)
    return paths

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--java-home',type=Path,required=True)
    p.add_argument('--record-lock',action='store_true')
    p.add_argument('--bin-dir',type=Path,default=ROOT/'target/debug')
    p.add_argument('--samples',type=int,default=100)
    p.add_argument('--bytes',type=int,default=1048576)
    p.add_argument('--block-size',type=int,default=262144)
    p.add_argument('--concurrency',type=int,default=4)
    p.add_argument('--work-dir',type=Path,default=ROOT/'target/reference')
    p.add_argument('--precompiled-classes',type=Path,help='Previously compiled ReferenceServer.class with recorded source hash')
    args=p.parse_args();jars=verified_jars(args.record_lock)
    work=Path(tempfile.mkdtemp(prefix='server-compare-',dir=args.work_dir))
    classes=work/'classes';classes.mkdir();suffix='.exe' if os.name=='nt' else ''
    java=args.java_home/'bin'/('java'+suffix);javac=args.java_home/'bin'/('javac'+suffix);cp=os.pathsep.join(str(jar) for jar in jars if not jar.name.startswith('slf4j-reload4j-'))
    if args.precompiled_classes:
        shutil.copy2(args.precompiled_classes/'ReferenceServer.class',classes/'ReferenceServer.class')
        compile_result=subprocess.CompletedProcess([],0,'precompiled ReferenceServer.class','')
    else:
        compile_result=subprocess.run([str(javac),'-cp',cp,'-d',str(classes),str(Path(__file__).with_name('ReferenceServer.java'))],capture_output=True,text=True)
    (work/'javac.txt').write_text(compile_result.stdout+compile_result.stderr,encoding='utf-8')
    report=dict(timestamp_utc=datetime.now(timezone.utc).isoformat(),work=str(work),java_home=str(args.java_home),artifact_lock_sha256=hashlib.sha256(LOCK.read_bytes()).hexdigest(),server_source_sha256=hashlib.sha256(Path(__file__).with_name('ReferenceServer.java').read_bytes()).hexdigest(),compiler_exit_code=compile_result.returncode,scope='official Hadoop3.5.0 server loopback-only; same Rust CLI both endpoints; SIMPLE isolated test only')
    if (classes/'ReferenceServer.class').exists():report['server_class_sha256']=hashlib.sha256((classes/'ReferenceServer.class').read_bytes()).hexdigest()
    processes=[];code=1
    output=Path(__file__).parent/'results/server-compare-result.json'
    load=[sys.executable,str(ROOT/'tools/native-load.py'),'--bin-dir',str(args.bin_dir.resolve()),'--samples',str(args.samples),'--bytes',str(args.bytes),'--block-size',str(args.block_size),'--concurrency',str(args.concurrency),'--replication','3']
    load.extend(['--payload-seed','hadoop-3.5.0-server-comparison-v1'])
    log=None
    try:
        if compile_result.returncode:raise RuntimeError('reference server harness compile failed: '+compile_result.stderr[-2048:])
        log=(work/'java-server.txt').open('wb')
        env=os.environ.copy()
        for key in ('HADOOP_HOME','HADOOP_CONF_DIR','HADOOP_CLASSPATH','CLASSPATH','HADOOP_USER_NAME'):env.pop(key,None)
        command=[str(java),'-Xms128m','-Xmx1g','-Djava.net.preferIPv4Stack=true','-cp',str(classes)+os.pathsep+cp,'ReferenceServer',str(work/'server')]
        report['server_command']=command
        proc=subprocess.Popen(command,env=env,stdout=log,stderr=subprocess.STDOUT,creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0));processes.append(proc)
        ready=work/'server/ready.json';deadline=time.monotonic()+90
        while not ready.exists():
            if proc.poll() is not None:raise RuntimeError('official server exited before ready')
            if time.monotonic()>deadline:raise TimeoutError('official server readiness exceeded90sec')
            time.sleep(.2)
        report['server']=json.loads(ready.read_text())
        for name,extra in [('native',[]),('official',['--namenode',report['server']['namenode'],'--keep-remote'])]:
            destination=work/(name+'-load.json')
            cmd=load+extra+['--output',str(destination)];report[name+'_load_command']=cmd
            with (work/(name+'-load-stdout.txt')).open('wb') as out:
                result=subprocess.run(cmd,stdout=out,stderr=subprocess.STDOUT,timeout=300)
            report[name+'_load_exit_code']=result.returncode
            if destination.exists():report[name+'_load']=json.loads(destination.read_text())
            if result.returncode:raise RuntimeError(name+' same Rust CLI workload failed; inspect raw sample errors')
        if report['native_load']['payload_sha256'] != report['official_load']['payload_sha256']:
            raise RuntimeError('comparison payload mismatch')
        code=0
    except Exception as exc:report['first_failure']=str(exc)
    finally:
        stop=work/'server/stop'
        if stop.parent.exists():stop.touch()
        for proc in processes:
            try:proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                proc.terminate()
                try:proc.wait(timeout=5)
                except subprocess.TimeoutExpired:proc.kill();proc.wait()
        if log:log.close()
        archive=ROOT/'target/reference/official-server-artifacts'/work.name;archive.mkdir(parents=True,exist_ok=True)
        selected=[];total=0
        for base in [work/'server/name/current']+[work/f'server/dn-{i}' for i in range(3)]:
            if not base.exists():continue
            files=sorted(base.rglob('*'))
            for path in files:
                if not path.is_file():continue
                relative=path.relative_to(work/'server')
                # Retain whole pairs from DN0 for a small three-replica fixture.
                # A fixed count of files can separate blk_* from its CRC sidecar.
                keep=(relative.as_posix().startswith('name/current/') and path.name.startswith('fsimage_')) or path.name=='VERSION' or (
                    relative.parts[0]=='dn-0' and 'finalized' in relative.parts and path.name.startswith('blk_'))
                if keep and total+path.stat().st_size<=24*1024*1024:
                    destination=archive/relative;destination.parent.mkdir(parents=True,exist_ok=True);shutil.copy2(path,destination);data=path.read_bytes();total+=len(data);selected.append(dict(path=relative.as_posix(),bytes=len(data),sha256=hashlib.sha256(data).hexdigest()))
        report['reference_artifacts']=dict(directory=str(archive),bytes=total,files=selected)
        fixture=work/'server/known-12037.bin'
        if fixture.exists():
            shutil.copy2(fixture,archive/fixture.name)
            report['migration_fixture']=dict(hdfs_path='/migration-fixture/known-12037.bin',local_path=str(archive/fixture.name),bytes=fixture.stat().st_size,sha256=hashlib.sha256(fixture.read_bytes()).hexdigest())
            report['reference_artifacts']['migration_fixture']=report['migration_fixture']
        (archive/'manifest.json').write_text(json.dumps(report['reference_artifacts'],indent=2)+'\n',encoding='utf-8')
        logpath=work/'java-server.txt'
        if logpath.exists() and code:report['server_log_tail']=logpath.read_text(errors='replace')[-16000:]
        report.update(exit_code=code,owned_processes_stopped=all(proc.poll() is not None for proc in processes))
        encoded=json.dumps(report,indent=2)+'\n';output.write_text(encoded,encoding='utf-8');(work/'result.json').write_text(encoded,encoding='utf-8');print(encoded)
    return code

if __name__=='__main__':raise SystemExit(main())
