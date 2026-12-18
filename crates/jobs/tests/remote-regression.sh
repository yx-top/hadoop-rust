#!/usr/bin/env bash
# Offline, non-root Linux acceptance. Requires only bash, python3, and native binaries.
# DIR=/bins bash crates/jobs/tests/remote-regression.sh
set -euo pipefail
export DIR="${DIR:-/bins}"
exec python3 - <<'PY'
import hashlib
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

bins = Path(os.environ['DIR']).resolve()
assert all((bins / name).is_file() for name in ('yarn', 'mapred')), bins
admin, akey, bkey = ('admin-' + '0' * 40, 'node-a-' + '1' * 40, 'node-b-' + '2' * 40)
processes = []
logs = []
scratch = tempfile.TemporaryDirectory(prefix='native-remote-')
root = Path(scratch.name)
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
with socket.socket() as sock:
    sock.bind(('127.0.0.1', 0))
    port = sock.getsockname()[1]
base = 'http://127.0.0.1:%d' % port

def http(path, data=None, token=admin, node=None, method=None):
    headers = {'Authorization': 'Bearer ' + token} if token else {}
    if node:
        headers['x-native-node'] = node
    body = None
    if data is not None:
        body = json.dumps(data).encode()
        headers['Content-Type'] = 'application/json'
    req = urllib.request.Request(base + path, data=body, headers=headers, method=method)
    try:
        with opener.open(req, timeout=2) as response:
            text = response.read()
            return response.status, json.loads(text) if text else None
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()

def eventually(fn, timeout=60):
    end = time.monotonic() + timeout
    last = None
    while time.monotonic() < end:
        try:
            value = fn()
            if value:
                return value
        except (OSError, urllib.error.URLError, TimeoutError) as error:
            last = error
        time.sleep(.01)
    raise AssertionError('deadline expired: %r' % (last,))

def launch(name, args):
    log = open(root / (name + '.log'), 'ab', buffering=0)
    logs.append(log)
    process = subprocess.Popen([str(bins / 'yarn')] + args, stdin=subprocess.DEVNULL,
                               stdout=log, stderr=log, start_new_session=True)
    processes.append(process)
    return process

def stop(process):
    if process.poll() is None:
        process.kill()
    process.wait(timeout=5)

def manager():
    process = launch('rm', ['serve', '--root', str(root), '--listen', '127.0.0.1:%d' % port,
                           '--remote-config', str(root / 'remote.json')])
    eventually(lambda: http('/v1/jobs')[0] == 200, 15)
    return process

def node(identity):
    return launch('nm-' + identity, ['node', '--server', base, '--id', identity,
                  '--token-file', str(root / (identity + '.token')), '--root', str(root),
                  '--slots', '1', '--memory-mb', '128'])

def nodes_running(count):
    return sum(n['state'] == 'RUNNING' for n in http('/ws/v1/cluster/nodes')[1]['nodes']['node']) == count

def submit(source, output, kind='wordcount'):
    status, job = http('/v1/jobs', {'kind': kind, 'input': source, 'output': output,
        'reducers': 1, 'memory_mb': 128, 'queue': 'default', 'max_attempts': 2, 'timeout_secs': 60})
    assert status == 200, (status, job)
    return job['id']

def job(identity):
    status, result = http('/v1/jobs/' + identity)
    assert status == 200, (status, result)
    return result

def finished(identity):
    return eventually(lambda: (lambda j: j if j['state'] in ('succeeded', 'failed', 'cancelled') else None)(job(identity)))

def running(identity):
    return eventually(lambda: (lambda j: j if j['state'] == 'running' else None)(job(identity)))

def digest(output):
    return hashlib.sha256(b''.join(p.name.encode() + p.read_bytes() for p in sorted((root / output).iterdir()))).hexdigest()

def receipt_for(identity):
    return eventually(lambda: next((json.loads(p.read_text()) for p in (root / '.yarn/attempts').glob('*/commit.json')
                                   if json.loads(p.read_text())['job_id'] == identity), None))

try:
    (root / 'remote.json').write_text(json.dumps({'api_token': admin, 'nodes': {'a': akey, 'b': bkey}, 'lease_secs': 1}))
    (root / 'a.token').write_text(akey)
    (root / 'b.token').write_text(bkey)
    (root / 'input').write_text('one two one\n')
    (root / 'invalid').write_bytes(b'\xff')
    rm = manager()
    assert http('/v1/jobs', token=None)[0] == 401
    assert http('/v1/jobs', token=akey)[0] == 401
    assert http('/v1/nodes/register', {}, token=akey, node='b')[0] == 401
    na, nb = node('a'), node('b')
    eventually(lambda: nodes_running(2), 15)
    success = submit('input', 'success')
    assert finished(success)['state'] == 'succeeded'
    assert (root / 'success/part-r-00000').read_text() == 'one\t2\ntwo\t1\n'
    first_receipt = receipt_for(success)
    first_hash = digest('success')
    failure = finished(submit('invalid', 'failure'))
    assert failure['state'] == 'failed' and failure['attempts'] == 2, failure
    assert not (root / 'failure').exists()

    # Exercise the second built-in format through the native mapred binary.
    subprocess.run([str(bins / 'mapred'), 'teragen', '--rows', '1000', '--output', str(root / 'binary')], check=True)
    binary = finished(submit('binary', 'sorted-binary', 'terasort-binary'))
    assert binary['state'] == 'succeeded', binary
    subprocess.run([str(bins / 'mapred'), 'teravalidate', '--input', str(root / 'sorted-binary')], check=True)

    # Real node loss: one real NM owns the durable assignment when SIGKILL arrives.
    stop(nb)
    eventually(lambda: nodes_running(1), 10)
    (root / 'large').write_bytes(b'alpha beta gamma\n' * 4_000_000)
    lost_id = submit('large', 'after-node-loss')
    active = running(lost_id)
    assert 'worker a' in active['message'], active
    stop(na)
    nb = node('b')
    recovered = finished(lost_id)
    assert recovered['state'] == 'succeeded' and recovered['attempts'] == 2, recovered

    # Real RM crash with an admitted job. Existing NM sessions must reconnect, old
    # attempt directories stay isolated, and restarting RM must not spend a retry.
    crash_id = submit('large', 'after-rm-crash')
    running(crash_id)
    stop(rm)
    rm = manager()
    recovered = finished(crash_id)
    assert recovered['state'] == 'succeeded' and recovered['attempts'] <= 2, recovered
    assert job(success)['state'] == 'succeeded'
    assert digest('success') == first_hash

    # The exact committed receipt is an idempotent acknowledgement even though its
    # NM session predates the manager restart. Altered tokens remain fenced.
    complete = {key: first_receipt[key] for key in ('node_id', 'session', 'job_id', 'token')}
    complete.update(success=True, message='duplicate after RM restart')
    key = akey if complete['node_id'] == 'a' else bkey
    assert http('/v1/nodes/complete', complete, token=key, node=complete['node_id'])[0] == 204
    complete['token'] = 'stale-attempt-token'
    assert http('/v1/nodes/complete', complete, token=key, node=complete['node_id'])[0] == 409
    assert digest('success') == first_hash
    # A second restart must preserve all terminal outcomes without creating attempts.
    attempts = len(list((root / '.yarn/attempts').iterdir()))
    stop(rm)
    rm = manager()
    assert job(success)['state'] == 'succeeded' and job(failure['id'])['state'] == 'failed'
    assert len(list((root / '.yarn/attempts').iterdir())) == attempts
    print(json.dumps({'status': 'PASS', 'real_nodes': 2, 'cases': ['authentication', 'wordcount', 'binary-sort',
          'failure-retries', 'node-SIGKILL', 'RM-SIGKILL-restart', 'idempotent-completion', 'stale-token-fencing',
          'terminal-restart-without-reexecution']}))
except BaseException:
    for path in sorted(root.glob('*.log')):
        print('\n--- ' + path.name + ' ---\n' + path.read_text(errors='replace')[-12000:], flush=True)
    raise
finally:
    # Each process has its own process group; reap orphan native workers as well.
    for process in reversed(processes):
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.wait(timeout=5)
    for log in logs:
        log.close()
    scratch.cleanup()
PY
