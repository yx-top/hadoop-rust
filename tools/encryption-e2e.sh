#!/usr/bin/env bash
# Native EC container, real CLI/NN/3DN. No root or remote network required.
set -euo pipefail
DIR="${DIR:-/bins}"
work="$(mktemp -d /tmp/encryption-e2e.XXXXXXXX)"; pids=()
cleanup() {
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
  if [[ "${KEEP_ENCRYPTION_E2E:-0}" == 1 ]]; then echo "Artifacts: $work"; else rm -rf -- "$work"; fi
}
trap cleanup EXIT
base="${ENCRYPTION_E2E_PORT_BASE:-$((25000+$$%20000))}"
nn="127.0.0.1:$base"; nodes=()
for i in 1 2 3; do nodes+=("127.0.0.1:$((base+i))"); done
for i in 0 1 2; do
  "$DIR/datanode" --bind "${nodes[$i]}" --data-dir "$work/dn-$i" \
    --peer "${nodes[0]}" --peer "${nodes[1]}" --peer "${nodes[2]}" >"$work/dn-$i.log" 2>&1 &
  pids+=("$!")
done
"$DIR/namenode" --bind "$nn" --data-dir "$work/nn" --datanode "${nodes[0]}" \
  --datanode "${nodes[1]}" --datanode "${nodes[2]}" >"$work/nn.log" 2>&1 &
pids+=("$!")
hdfs() { "$DIR/hdfs" -fs "hdfs://$nn" -user root fs "$@"; }
ready=0
for _ in $(seq 1 100); do if hdfs -ls / >/dev/null 2>&1; then ready=1;break;fi;sleep .1;done
test "$ready" = 1 || { cat "$work/nn.log" >&2;exit 1; }
umask 077
python3 - "$work" <<'PY'
import pathlib,sys
p=pathlib.Path(sys.argv[1])
p.joinpath('input').write_bytes(bytes(i%251 for i in range(150003)))
p.joinpath('keys').write_text('v1 '+('01'*32)+'\nv2 '+('02'*32)+'\n')
p.joinpath('new-only').write_text('v2 '+('02'*32)+'\n')
PY
enc() { "$DIR/hdfs" -fs "hdfs://$nn" -user root --encryption-keyring "$work/keys" --encryption-key-id "$1" fs "${@:2}"; }
enc v1 -put "$work/input" /encrypted-v1
enc v2 -get /encrypted-v1 "$work/old-out"
cmp "$work/input" "$work/old-out"
enc v2 -put "$work/input" /encrypted-v2
enc v2 -get /encrypted-v2 "$work/new-out"
cmp "$work/input" "$work/new-out"
hdfs -cat /encrypted-v1 >"$work/cipher"
! cmp -s "$work/input" "$work/cipher"
if "$DIR/hdfs" -fs "hdfs://$nn" -user root --encryption-keyring "$work/new-only" --encryption-key-id v2 fs -cat /encrypted-v1 >"$work/rejected" 2>"$work/rejected.log"; then exit 1; fi
test ! -s "$work/rejected"
if enc v2 -mv /encrypted-v1 /moved >"$work/rename.log" 2>&1; then exit 1; fi
hdfs -put "$work/cipher" /copied
if enc v2 -cat /copied >"$work/wrong-path" 2>"$work/path.log"; then exit 1; fi
test ! -s "$work/wrong-path"
python3 - "$work/cipher" <<'PY'
import pathlib,sys
p=pathlib.Path(sys.argv[1]);b=bytearray(p.read_bytes());b[-1]^=1;p.write_bytes(b)
PY
hdfs -put -f "$work/cipher" /encrypted-v1
if enc v2 -cat /encrypted-v1 >"$work/tampered" 2>"$work/tamper.log"; then exit 1; fi
test ! -s "$work/tampered"
: >"$work/empty"
enc v2 -put "$work/empty" /encrypted-empty
enc v2 -get /encrypted-empty "$work/empty-out"
test ! -s "$work/empty-out"
echo 'PASS: native encryption CLI roundtrip, key rotation, missing key, path binding, tamper refusal, no plaintext on failure and empty file'
