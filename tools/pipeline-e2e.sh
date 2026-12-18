#!/usr/bin/env bash
# Real NN + 3 healthy DN + one deterministic mid-stream failing DN endpoint.
# Requires only native binaries, bash and Python 3; all sockets are loopback.
set -euo pipefail
DIR="${DIR:-/bins}"
work="$(mktemp -d /tmp/pipeline-e2e.XXXXXXXX)"
pids=()
cleanup() {
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
  if [[ "${KEEP_PIPELINE_E2E:-0}" == 1 ]]; then echo "Artifacts: $work"; else rm -rf -- "$work"; fi
}
trap cleanup EXIT
for program in namenode datanode hdfs; do test -x "$DIR/$program"; done
# Reserve a contiguous local range briefly to reduce accidental port collisions.
base="$(python3 - <<'PY'
import random,socket
for _ in range(100):
    base=random.randrange(20000,50000); sockets=[]
    try:
        for port in range(base,base+5):
            s=socket.socket();s.bind(('127.0.0.1',port));sockets.append(s)
        print(base);break
    except OSError: pass
    finally:
        for s in sockets:s.close()
else:raise RuntimeError('no free local range')
PY
)"
nn="127.0.0.1:$base"
nodes=()
for i in 1 2 3 4; do nodes+=("127.0.0.1:$((base+i))"); done
python3 - "$((base+4))" "$work/fault-count" <<'PY' >"$work/fault.log" 2>&1 &
import pathlib,socket,sys
port=int(sys.argv[1]);counter=pathlib.Path(sys.argv[2]);attempt=0
def exact(s,n):
    out=b''
    while len(out)<n:
        b=s.recv(n-len(out))
        if not b:raise EOFError()
        out+=b
    return out
def varint(s):
    result=0
    for shift in range(0,35,7):
        b=exact(s,1)[0];result|=(b&127)<<shift
        if b<128:return result
    raise ValueError()
with socket.socket() as listener:
    listener.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1);listener.bind(('127.0.0.1',port));listener.listen()
    while True:
        s,_=listener.accept()
        with s:
            s.settimeout(5)
            try:
                exact(s,3);exact(s,varint(s));attempt+=1;counter.write_text(str(attempt))
                # Required Response.status=0 first time, ERROR on later recovery.
                s.sendall(b'\x02\x08'+bytes([0 if attempt==1 else 1]))
                if attempt==1:exact(s,1)  # crash after receiving actual packet bytes
            except (EOFError,OSError,ValueError):pass
PY
pids+=("$!")
for i in 0 1 2; do
  "$DIR/datanode" --bind "${nodes[$i]}" --data-dir "$work/dn-$i" \
    --peer "${nodes[0]}" --peer "${nodes[1]}" --peer "${nodes[2]}" --peer "${nodes[3]}" >"$work/dn-$i.log" 2>&1 &
  pids+=("$!")
done
"$DIR/namenode" --bind "$nn" --data-dir "$work/nn" \
  --datanode "${nodes[0]}" --datanode "${nodes[1]}" --datanode "${nodes[2]}" --datanode "${nodes[3]}" >"$work/nn.log" 2>&1 &
pids+=("$!")
hdfs() { "$DIR/hdfs" -fs "hdfs://$nn" -user root -block-size 65536 -replication 3 fs "$@"; }
ready=0
for _ in $(seq 1 100); do if hdfs -ls / >/dev/null 2>&1; then ready=1;break;fi;sleep .1;done
test "$ready" = 1 || { cat "$work/nn.log" >&2;exit 1; }
python3 - "$work/input" <<'PY'
import pathlib,sys
pathlib.Path(sys.argv[1]).write_bytes(bytes(i%251 for i in range(12037)))
PY
# The first /file allocation on a fresh NN rotates the four configured nodes by
# two: healthy[2], failing, healthy[0]. healthy[1] is the replacement candidate.
hdfs -put "$work/input" /file
hdfs -get /file "$work/output"
cmp "$work/input" "$work/output"
python3 - "$work" <<'PY'
import pathlib,sys
root=pathlib.Path(sys.argv[1]);expected=(root/'input').read_bytes()
assert int((root/'fault-count').read_text())>=2,'failing endpoint was not exercised by pipeline and recovery'
for i in range(3):
    blocks=[p for p in (root/('dn-%d'%i)).glob('*/blk_*') if not p.name.endswith('.meta')]
    assert len(blocks)==1,(i,blocks)
    assert blocks[0].read_bytes()==expected,'replica mismatch'
print('PASS: real mid-packet DN failure, immutable survivor replay, replacement allocation, three verified copies and exact download')
PY
