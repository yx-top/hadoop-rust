#!/usr/bin/env python3
"""Offline native shuffle acceptance across isolated producer roots and real TCP processes."""
import argparse
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

def port():
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bins', required=True, type=Path)
    args = parser.parse_args()
    suffix = '.exe' if os.name == 'nt' else ''
    bins = args.bins.resolve()
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    scratch = tempfile.TemporaryDirectory(prefix='native-tcp-shuffle-')
    root = Path(scratch.name)
    processes, logs = [], []
    def run(binary, args):
        subprocess.run([str(bins / (binary + suffix))] + args, check=True)
    def launch(name, args):
        log = open(root / (name + '.log'), 'wb')
        logs.append(log)
        p = subprocess.Popen([str(bins / ('yarn' + suffix))] + args, stdin=subprocess.DEVNULL,
                             stdout=log, stderr=log, start_new_session=os.name != 'nt')
        processes.append(p)
        return p
    def http(url, key=None, body=None):
        headers = {'Authorization': 'Bearer ' + key} if key else {}
        if body is not None:
            headers['Content-Type'] = 'application/json'
        request = urllib.request.Request(url, headers=headers, data=None if body is None else json.dumps(body).encode())
        try:
            with opener.open(request, timeout=2) as response:
                data = response.read()
                return response.status, json.loads(data) if data else None
        except urllib.error.HTTPError as error:
            return error.code, None
    def eventually(fn, timeout=40):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                result = fn()
                if result:
                    return result
            except (OSError, urllib.error.URLError, TimeoutError):
                pass
            time.sleep(.02)
        raise AssertionError('shuffle deadline expired')
    try:
        producers = []
        for identity, text in [('a', 'one two one shared\n'), ('b', 'two three shared shared\n')]:
            local = root / ('producer-' + identity)
            local.mkdir()
            (local / 'input').write_text(text)
            run('mapred', ['wordcount', '--input', str(local / 'input'), '--output', str(local / 'map'), '--reducers', '2'])
            job_id = (local / 'map/_SUCCESS').read_text().strip()
            key = 'shuffle-' + identity + '-' + identity * 40
            config = {'jobs': {job_id: {'output': 'map', 'token': key, 'partitions': 2}}}
            (local / 'grants.json').write_text(json.dumps(config))
            address = '127.0.0.1:%d' % port()
            endpoint = 'http://' + address
            launch('shuffle-' + identity, ['shuffle-serve', '--root', str(local), '--listen', address, '--config', str(local / 'grants.json')])
            eventually(lambda: http(endpoint + '/v1/shuffle/' + job_id + '/manifest', key)[0] == 200)
            metadata = http(endpoint + '/v1/shuffle/' + job_id + '/manifest', key)[1]
            assert http(endpoint + '/v1/shuffle/' + job_id + '/manifest')[0] == 401
            assert http(endpoint + '/v1/shuffle/not-authorized/0', key)[0] == 403
            assert http(endpoint + '/v1/shuffle/' + job_id + '/2', key)[0] == 409
            producers.append((endpoint, job_id, key, metadata))
        reducer = root / 'reducer-host'
        reducer.mkdir()
        for partition in range(2):
            manifest = {'partition': partition, 'partitions': 2, 'sources': [dict(endpoint=url, job_id=job,
                token=key, bytes=meta['partitions'][partition]['bytes'], sha256=meta['partitions'][partition]['sha256'])
                for url, job, key, meta in producers]}
            (reducer / ('partition-%d.json' % partition)).write_text(json.dumps(manifest))
        # Reducers run on real native NM workers; only coordinator/manifests use a shared
        # root. All map bytes reside in the two isolated producer directories and cross TCP.
        admin = 'admin-' + '0' * 40
        keys = {'a': 'node-a-' + '1' * 40, 'b': 'node-b-' + '2' * 40}
        (reducer / 'remote.json').write_text(json.dumps({'api_token': admin, 'nodes': keys, 'lease_secs': 2}))
        address = '127.0.0.1:%d' % port()
        base = 'http://' + address
        launch('rm', ['serve', '--root', str(reducer), '--listen', address, '--remote-config', str(reducer / 'remote.json')])
        eventually(lambda: http(base + '/v1/jobs', admin)[0] == 200)
        for identity, key in keys.items():
            (reducer / (identity + '.token')).write_text(key)
            launch('nm-' + identity, ['node', '--root', str(reducer), '--id', identity, '--server', base,
                   '--token-file', str(reducer / (identity + '.token')), '--memory-mb', '128'])
        jobs = []
        for partition in range(2):
            status, job = http(base + '/v1/jobs', admin, {'kind': 'shuffle-reduce', 'input': 'partition-%d.json' % partition,
                               'output': 'reduce-%d' % partition, 'memory_mb': 128, 'reducers': 1})
            assert status == 200, status
            jobs.append(job['id'])
        for identity in jobs:
            job = eventually(lambda: (lambda j: j if j['state'] in ('succeeded', 'failed') else None)(http(base + '/v1/jobs/' + identity, admin)[1]))
            assert job['state'] == 'succeeded', job
        counts = {}
        for partition in range(2):
            for row in (reducer / ('reduce-%d/part-r-00000' % partition)).read_text().splitlines():
                word, count = row.rsplit('\t', 1)
                assert word not in counts
                counts[word] = int(count)
        assert counts == {'one': 2, 'two': 2, 'three': 1, 'shared': 3}, counts
        corrupt = json.loads((reducer / 'partition-0.json').read_text())
        corrupt['sources'][0]['sha256'] = '0' * 64
        (reducer / 'corrupt.json').write_text(json.dumps(corrupt))
        bad = subprocess.run([str(bins / ('mapred' + suffix)), 'shuffle-reduce', '--input', str(reducer / 'corrupt.json'),
                              '--output', str(reducer / 'corrupt-output')], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        assert bad.returncode != 0 and not (reducer / 'corrupt-output').exists()
        print(json.dumps({'status': 'PASS', 'producer_processes': 2, 'native_reducer_nodes': 2, 'partitions': 2,
              'cases': ['partition-sort-merge', 'TCP-only-map-data', 'job-capability-auth', 'unknown-job-rejection',
                        'partition-boundary-rejection', 'pinned-SHA256-rejection', 'real-NM-workers'], 'counts': counts}))
    except BaseException:
        for path in sorted(root.glob('*.log')):
            print('\n--- %s ---\n%s' % (path.name, path.read_text(errors='replace')[-12000:]))
        raise
    finally:
        for p in reversed(processes):
            if os.name != 'nt':
                try: os.killpg(p.pid, signal.SIGKILL)
                except ProcessLookupError: pass
            elif p.poll() is None: p.kill()
            p.wait(timeout=5)
        for log in logs: log.close()
        scratch.cleanup()

if __name__ == '__main__':
    main()
