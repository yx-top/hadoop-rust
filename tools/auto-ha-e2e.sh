#!/usr/bin/env bash
# A failed majority must not leave a live reader. Run only in an isolated runner.
set -euo pipefail
umask 077
DIR=$(cd "${DIR:-target/release}" && pwd)
work=$(mktemp -d)
declare -A pid
cleanup() {
    local code=$?
    trap - EXIT
    for p in "${pid[@]}"; do kill -KILL "$p" 2>/dev/null || true; done
    wait 2>/dev/null || true
    if ((code!=0)); then tail -n 20 "$work"/*.log >&2 || true; fi
    rm -rf -- "$work"
    exit "$code"
}
trap cleanup EXIT
crash() {
    kill -KILL "${pid[$1]}"
    wait "${pid[$1]}" 2>/dev/null || true
    unset 'pid[$1]'
}
openssl rand -hex 32 > "$work/key"
base=$((23000 + $$ % 20000))
a="127.0.0.1:$base"
b="127.0.0.1:$((base+1))"
dn="127.0.0.1:$((base+2))"
journals=()
for i in 1 2 3; do
    j="127.0.0.1:$((base+i+2))"
    journals+=(--journal "$j")
    "$DIR/journalnode" --dir "$work/jn$i" --bind "$j" --native-key-file "$work/key" > "$work/jn$i.log" 2>&1 &
    pid[jn$i]=$!
done
"$DIR/datanode" --bind "$dn" --data-dir "$work/dn" > "$work/dn.log" 2>&1 &
pid[dn]=$!
start() {
    local role=$1
    shift
    "$DIR/namenode" --bind "${!role}" --data-dir "$work/$role" --datanode "$dn" \
        --promote --auto-ha --lease-ms 4000 --checkpoint-every 2 "$@" \
        --cluster-id native --journal-id namespace --journal-key-file "$work/key" \
        "${journals[@]}" >> "$work/$role.log" 2>&1 &
    pid[$role]=$!
}
access() { timeout 5 "$DIR/hdfs" -fs "hdfs://$1" -user hdfs -replication 1 -block-size 8192 fs "${@:2}"; }
ha() { timeout 10 "$DIR/hdfs" --namenode-peer "$b" -fs "hdfs://$a" -user hdfs -replication 1 -block-size 8192 fs "$@"; }
ready() {
    for _ in {1..150}; do
        kill -0 "${pid[$1]}" || return 1
        if access "${!1}" -ls / >/dev/null 2>&1; then return 0; fi
        sleep .1
    done
    return 1
}
epoch() { sed -n 's/.*epoch=\([0-9]*\)$/\1/p' "$work/$1.log" | tail -1; }
for i in 1 2 3; do
    for _ in {1..100}; do grep -q 'listening' "$work/jn$i.log" && break; sleep .1; done
    grep -q 'listening' "$work/jn$i.log"
done
start a --initialize-journal
ready a
first=$(epoch a)
start b
dd if=/dev/urandom of="$work/input" bs=1024 count=25 status=none
ha -put "$work/input" /data
for _ in {1..100}; do grep -q 'checkpoint committed' "$work/a.log" && break; sleep .1; done
grep -q 'checkpoint committed' "$work/a.log"
sleep 5
kill -0 "${pid[b]}"
if access "$b" -ls / >/dev/null 2>&1; then exit 1; fi
access "$a" -mv /data /before
# Simulate a frozen process that comes back after a different active is serving.
kill -STOP "${pid[a]}"
begin=$(date +%s%3N)
ready b
elapsed=$(( $(date +%s%3N) - begin ))
second=$(epoch b)
((second > first))
kill -CONT "${pid[a]}"
if access "$a" -mkdir /stale >/dev/null 2>&1; then exit 1; fi
if access "$a" -ls / >/dev/null 2>&1; then exit 1; fi
for _ in {1..100}; do kill -0 "${pid[a]}" 2>/dev/null || break; sleep .1; done
if kill -0 "${pid[a]}" 2>/dev/null; then exit 1; fi
wait "${pid[a]}" || test $? = 75
unset 'pid[a]'
ha -cat /before > "$work/out"
cmp "$work/input" "$work/out"
ha -mv /before /after
start a
crash jn1
ha -mkdir /majority
crash b
ready a
third=$(epoch a)
((third > second))
ha -cat /after > "$work/out"
cmp "$work/input" "$work/out"
ha -ls /majority >/dev/null
if ha -ls /stale >/dev/null 2>&1; then exit 1; fi
crash jn2
if ha -mkdir /no-quorum >/dev/null 2>&1; then exit 1; fi
if ha -ls / >/dev/null 2>&1; then exit 1; fi
printf 'PASS auto HA epochs %s/%s/%s, stopped active takeover %s ms, stale writer fenced, checkpoint and suffix replay, degraded failback and quorum loss\n' "$first" "$second" "$third" "$elapsed"
