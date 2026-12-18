#!/usr/bin/env bash
# Native EC container, real CLI/NN/3DN. No root or remote network required.
set -euo pipefail
DIR="${DIR:-/bins}"
work="$(mktemp -d /tmp/ec-e2e.XXXXXXXX)"; pids=()
cleanup() {
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
  if [[ "${KEEP_EC_E2E:-0}" == 1 ]]; then echo "Artifacts: $work"; else rm -rf -- "$work"; fi
}
trap cleanup EXIT
base="${EC_E2E_PORT_BASE:-$((25000+$$%20000))}"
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
python3 - "$work/input" <<'PY'
import pathlib,sys
pathlib.Path(sys.argv[1]).write_bytes(bytes(i%251 for i in range(3*6*1024+137)))
PY
hdfs -putEC "$work/input" /ec-object 1024
hdfs -getEC /ec-object "$work/output"
cmp "$work/input" "$work/output"
# Three erased units in every stripe, including the 137-byte tail stripe.
for stripe in 00000000 00000001 00000002 00000003; do
  for unit in 0 4 8; do hdfs -rm "/ec-object/stripe-$stripe-unit-$unit"; done
done
hdfs -getEC /ec-object "$work/recovered"
cmp "$work/input" "$work/recovered"
if hdfs -putEC "$work/input" /ec-object 1024 >"$work/overwrite.log" 2>&1; then
  echo 'ERROR: EC overwrite unexpectedly succeeded' >&2;exit 1
fi
hdfs -catEC /ec-object >"$work/after-rejected-overwrite"
cmp "$work/input" "$work/after-rejected-overwrite"
hdfs -rm /ec-object/stripe-00000000-unit-2
if hdfs -getEC /ec-object "$work/unsafe" >"$work/four-erasures.log" 2>&1; then
  echo 'ERROR: four erasures unexpectedly decoded' >&2;exit 1
fi
test ! -e "$work/unsafe"
: >"$work/empty"
hdfs -putEC "$work/empty" /ec-empty 1024
hdfs -getEC /ec-empty "$work/empty-out"
test ! -s "$work/empty-out"
echo 'PASS: native RS-6-3 CLI roundtrip, full/tail stripes, three erasures, four-erasure failure, no overwrite and empty object'
