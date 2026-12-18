#!/usr/bin/env python3
"""Offline reference acceptance: unchanged Hadoop 3.5.0 Java PB client, native RM/NM2."""
import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[2]

def port():
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bins', type=Path, default=ROOT / 'target/debug')
    parser.add_argument('--jars', type=Path, default=ROOT / 'target/reference/jars')
    parser.add_argument('--java-home', type=Path, default=os.environ.get('JAVA_HOME'))
    parser.add_argument('--keep', action='store_true')
    parser.add_argument('--restart-rm', action='store_true')
    args = parser.parse_args()
    if not args.java_home:
        parser.error('--java-home must select JDK 17 or 21')
    suffix = '.exe' if os.name == 'nt' else ''
    java, javac = [args.java_home / 'bin' / (name + suffix) for name in ('java', 'javac')]
    # Verify all jars against the already pinned reference lock before loading a class.
    spec = importlib.util.spec_from_file_location('reference_fetch', ROOT / 'tools/reference-client/fetch.py')
    verifier = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(verifier)
    jars = verifier.verify(args.jars)
    work = Path(tempfile.mkdtemp(prefix='yarn-reference-'))
    processes, logs = [], []
    try:
        classes = work / 'classes'
        classes.mkdir()
        classpath = os.pathsep.join(str(p.resolve()) for p in jars)
        subprocess.run([str(javac), '-encoding', 'UTF-8', '-cp', classpath, '-d', str(classes),
                        str(Path(__file__).with_name('YarnProtocolReference.java'))], check=True)
        http, rpc = port(), port()
        admin = 'admin-' + '0' * 40
        keys = {'a': 'node-a-' + '1' * 40, 'b': 'node-b-' + '2' * 40}
        (work / 'remote.json').write_text(json.dumps({'api_token': admin, 'nodes': keys, 'lease_secs': 2}))
        jobs = [{'kind': 'wordcount', 'input': source, 'output': output, 'queue': 'default',
                 'memory_mb': 128, 'max_attempts': 2} for source, output in [('input', 'success'), ('invalid', 'failed')]]
        (work / 'am.json').write_text(json.dumps({'lease_secs': 10, 'applications': {'alice': {'queue': 'default', 'jobs': jobs}}}))
        (work / 'input').write_text('one two one\n')
        (work / 'invalid').write_bytes(b'\xff')
        binary = args.bins.resolve() / ('yarn' + suffix)
        def launch(name, command):
            log = open(work / (name + '.log'), 'wb')
            logs.append(log)
            process = subprocess.Popen([str(binary)] + command, stdin=subprocess.DEVNULL, stdout=log, stderr=log)
            processes.append(process)
            return process
        rm_args = ['serve', '--root', str(work), '--listen', '127.0.0.1:%d' % http,
                          '--remote-config', str(work / 'remote.json'), '--am-listen', '127.0.0.1:%d' % rpc,
                          '--am-config', str(work / 'am.json'), '--am-allow-simple-loopback']
        rm = launch('rm', rm_args)
        for _ in range(200):
            if rm.poll() is not None:
                raise RuntimeError('RM exited: ' + (work / 'rm.log').read_text(errors='replace'))
            try:
                with socket.create_connection(('127.0.0.1', rpc), .2):
                    break
            except OSError:
                time.sleep(.05)
        else:
            raise TimeoutError('RM startup deadline')
        for identity, key in keys.items():
            (work / (identity + '.token')).write_text(key)
            launch('nm-' + identity, ['node', '--server', 'http://127.0.0.1:%d' % http, '--id', identity,
                   '--token-file', str(work / (identity + '.token')), '--root', str(work), '--memory-mb', '128'])
        command = [str(java), '-cp', str(classes) + os.pathsep + classpath,
                   'YarnProtocolReference', '127.0.0.1', str(rpc), 'alice']
        if args.restart_rm:
            coordination = work / 'restart'
            command.append(str(coordination))
            reference = subprocess.Popen(command)
            processes.append(reference)
            deadline = time.monotonic() + 40
            while not coordination.with_suffix('.ready').exists():
                if reference.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError('Java client failed before RM restart window')
                time.sleep(.02)
            rm.kill()
            rm.wait(timeout=5)
            rm = launch('rm-restart', rm_args)
            deadline = time.monotonic() + 20
            while True:
                try:
                    with socket.create_connection(('127.0.0.1', rpc), .2): break
                except OSError:
                    if time.monotonic() > deadline: raise TimeoutError('RM restart deadline')
                    time.sleep(.02)
            coordination.with_suffix('.resume').write_text('resume')
            assert reference.wait(timeout=60) == 0
        else:
            subprocess.run(command, check=True, timeout=90)
        assert (work / 'success/part-r-00000').read_text() == 'one\t2\ntwo\t1\n'
        assert not (work / 'failed').exists()
        report = {'status': 'PASS', 'protocol': 'original Hadoop 3.5.0 PB RPC over explicit loopback SIMPLE',
                  'native_nodes': 2, 'rm_restart_replay': args.restart_rm, 'binary_sha256': hashlib.sha256(binary.read_bytes()).hexdigest(),
                  'reference_jars': {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in jars}}
        print(json.dumps(report, sort_keys=True))
    except BaseException:
        for log in sorted(work.glob('*.log')):
            print('\n--- %s ---\n%s' % (log.name, log.read_text(errors='replace')[-12000:]))
        raise
    finally:
        for process in reversed(processes):
            if process.poll() is None:
                process.kill()
            process.wait(timeout=5)
        for log in logs:
            log.close()
        if args.keep:
            print('Artifacts: ' + str(work))
        else:
            import shutil
            shutil.rmtree(work, ignore_errors=True)

if __name__ == '__main__':
    main()
