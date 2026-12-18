#!/usr/bin/env bash
# File operations on a real CLI/NN/3DN. No root or remote network required.
set -euo pipefail
DIR="${DIR:-/bins}"
work="$(mktemp -d /tmp/cli-e2e.XXXXXXXX)"; pids=()
cleanup() {
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
  if [[ "${KEEP_CLI_E2E:-0}" == 1 ]]; then echo "Artifacts: $work"; else rm -rf -- "$work"; fi
}
trap cleanup EXIT
base="${CLI_E2E_PORT_BASE:-$((25000+$$%20000))}"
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
pathlib.Path(sys.argv[1]).write_bytes(bytes(i%251 for i in range(3007)))
PY
hdfs -put "$work/input" /source
hdfs -cp /source /copied
hdfs -get /copied "$work/copied"
cmp "$work/input" "$work/copied"
if hdfs -cp -f /source /copied >"$work/overwrite.log" 2>&1; then exit 1; fi
hdfs -cat /copied >"$work/after-rejected-overwrite"
cmp "$work/input" "$work/after-rejected-overwrite"
hdfs -head /source >"$work/head"
hdfs -tail /source >"$work/tail"
head -c 1024 "$work/input" >"$work/expected-head"
tail -c 1024 "$work/input" >"$work/expected-tail"
cmp "$work/head" "$work/expected-head"
cmp "$work/tail" "$work/expected-tail"
hdfs -touch -a /source
hdfs -touch /empty
hdfs -test -z /empty
hdfs -touch -c /not-created
if hdfs -test -e /not-created; then exit 1; fi
hdfs -cat /source >"$work/untouched"
cmp "$work/input" "$work/untouched"
hdfs -mkdir /merge
printf A >"$work/a"; printf B >"$work/b"
hdfs -put "$work/b" /merge/b.txt
hdfs -put "$work/a" /merge/a.txt
hdfs -getmerge -nl /merge "$work/merged"
printf 'A\nB\n' >"$work/expected-merge"
cmp "$work/merged" "$work/expected-merge"
if hdfs -getmerge /merge "$work/merged" >"$work/merge-overwrite.log" 2>&1; then exit 1; fi
cmp "$work/merged" "$work/expected-merge"
hdfs -find /merge -name '*.txt' -print >"$work/found"
printf '/merge/a.txt\n/merge/b.txt\n' >"$work/expected-find"
cmp "$work/found" "$work/expected-find"
cp "$work/input" "$work/move-source"
hdfs -moveFromLocal "$work/move-source" /moved
test ! -e "$work/move-source"
hdfs -get /moved "$work/moved"
cmp "$work/input" "$work/moved"
cp "$work/input" "$work/move-source"
if hdfs -moveFromLocal "$work/move-source" /moved >"$work/move-overwrite.log" 2>&1; then exit 1; fi
cmp "$work/input" "$work/move-source"
# Failed uploads restore the captured source without deleting a replacement.
if hdfs -moveFromLocal "$work/move-source" /missing-parent/file >"$work/move-failure.log" 2>&1; then exit 1; fi
cmp "$work/input" "$work/move-source"
printf keep >"$work/existing"
if hdfs -get -f /missing "$work/existing" >"$work/get-failure.log" 2>&1; then exit 1; fi
test "$(cat "$work/existing")" = keep
# Copy requires source read permission; failure must not create the destination.
hdfs -chmod 600 /source
if "$DIR/hdfs" -fs "hdfs://$nn" -user unprivileged fs -cp /source /denied >"$work/denied.log" 2>&1; then exit 1; fi
if hdfs -test -e /denied; then exit 1; fi
echo 'PASS: CLI file copy/move, no overwrite, head/tail, touch, sorted merge/find, failed-download preservation, permission denial and failed-move restoration'
