#!/usr/bin/env bash
# Disposable single-host crash drill. TCP stays on loopback. Use on an isolated runner.
set -euo pipefail
umask 077
DIR=$(cd "${DIR:-target/release}" && pwd)
work=$(mktemp -d)
declare -A pid
cleanup() {
    local code=$?
    trap - EXIT
    for p in "${pid[@]}"; do kill "$p" 2>/dev/null || true; done
    wait || true
    if ((code!=0)); then tail -n 15 "$work"/*.log >&2 || true; fi
    rm -rf -- "$work"
    exit "$code"
}
trap cleanup EXIT
crash() {
    kill -KILL "${pid[$1]}"
    wait "${pid[$1]}" 2>/dev/null || true
    unset 'pid[$1]'
}
openssl rand -hex 32 > "$work/journal.key"
base=$((20000 + $$ % 20000))
nn="127.0.0.1:$base"
dn="127.0.0.1:$((base+1))"
journals=()
for i in 1 2 3; do
    addr="127.0.0.1:$((base+i+1))"
    journals+=(--journal "$addr")
    "$DIR/journalnode" --dir "$work/jn$i" --bind "$addr" --native-key-file "$work/journal.key" > "$work/jn$i.log" 2>&1 &
    pid[jn$i]=$!
done
"$DIR/datanode" --bind "$dn" --data-dir "$work/dn" > "$work/dn.log" 2>&1 &
pid[dn]=$!
hdfs() { timeout 20 "$DIR/hdfs" -fs "hdfs://$nn" -user hdfs -replication 1 -block-size 8192 fs "$@"; }
promote() {
    "$DIR/namenode" --bind "$nn" --data-dir "$work/$1" --datanode "$dn" --promote "${@:2}" \
        --cluster-id tests --journal-id hdfs --journal-key-file "$work/journal.key" "${journals[@]}" >> "$work/nn.log" 2>&1 &
    pid[nn]=$!
    for _ in {1..120}; do
        kill -0 "${pid[nn]}" 2>/dev/null || return 1
        if hdfs -ls / > /dev/null 2>&1; then return 0; fi
        sleep .2
    done
    return 1
}
for _ in {1..100}; do
    ready=0
    for i in 1 2 3; do if grep -q 'listening' "$work/jn$i.log"; then ((++ready)); fi; done
    if ((ready==3)); then break; fi
    sleep .1
done
((ready==3))
promote a --initialize-journal
dd if=/dev/urandom of="$work/input" bs=1024 count=25 status=none
hdfs -mkdir /original
hdfs -put "$work/input" /original/data
crash nn
promote b
hdfs -cat /original/data > "$work/replayed"
cmp "$work/input" "$work/replayed"
crash jn1
hdfs -mv /original /renamed
crash nn
promote a
hdfs -cat /renamed/data > "$work/replayed"
cmp "$work/input" "$work/replayed"
crash jn2
if hdfs -mkdir /uncommitted > "$work/refused" 2>&1; then echo "quorum violation" >&2; exit 1; fi
if hdfs -ls / >/dev/null 2>&1; then echo "fenced process served stale read" >&2; exit 1; fi
kill -0 "${pid[nn]}"
crash nn
if timeout 5 "$DIR/namenode" --bind "$nn" --data-dir "$work/a" --datanode "$dn" > "$work/downgrade" 2>&1; then exit 1; fi
grep -q 'journal mode or membership' "$work/downgrade"
echo 'PASS: abrupt active loss, empty-cache replay, degraded majority rename, incremental failback, loss of quorum and downgrade rejection'
