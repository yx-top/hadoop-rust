#!/bin/sh
# Self-contained regression against native NameNode + 3 real native DataNodes.
# Usage: sh hdfs-regression.sh /directory/containing/native/binaries
set -eu
BIN=${1:-/usr/local/bin}
for program in namenode datanode hdfs mapred; do
    test -x "$BIN/$program" || { echo "missing executable $BIN/$program" >&2; exit 1; }
done
WORK=$(mktemp -d /tmp/jobs-hdfs.XXXXXXXX)
PIDS=''
cleanup() {
    for pid in $PIDS; do kill "$pid" 2>/dev/null || true; done
    for pid in $PIDS; do wait "$pid" 2>/dev/null || true; done
    # mktemp gave this script exclusive ownership of this exact directory.
    rm -rf -- "$WORK"
}
trap cleanup EXIT HUP INT TERM
export HADOOP_NAMENODE_ADDR=127.0.0.1:19000
export HADOOP_USER_NAME=root
for port in 19866 19867 19868; do
    peers=''
    for peer in 19866 19867 19868; do
        [ "$peer" = "$port" ] || peers="$peers --peer 127.0.0.1:$peer"
    done
    # Explicit exact peers enable the three-replica downstream pipeline.
    "$BIN/datanode" --bind "127.0.0.1:$port" --data-dir "$WORK/dn-$port" $peers >"$WORK/dn-$port.log" 2>&1 &
    PIDS="$PIDS $!"
done
"$BIN/namenode" --bind 127.0.0.1:19000 --data-dir "$WORK/nn" \
    --datanode 127.0.0.1:19866 --datanode 127.0.0.1:19867 --datanode 127.0.0.1:19868 >"$WORK/nn.log" 2>&1 &
PIDS="$PIDS $!"
hdfs() { "$BIN/hdfs" -fs hdfs://127.0.0.1:19000 -user root -replication 3 fs "$@"; }
ready=0
for attempt in $(seq 1 100); do
    if hdfs -ls / > /dev/null 2>&1; then ready=1; break; fi
    sleep 0.1
done
test "$ready" = 1 || { cat "$WORK/nn.log" >&2; exit 1; }
hdfs -mkdir -p /regression/input/nested /regression/input/.hidden-directory /regression/.hadoop-job-foreign.staging
printf 'alpha beta alpha\n' > "$WORK/part-0"
printf 'beta gamma\n' > "$WORK/part-1"
printf 'metadata_should_not_count\n' > "$WORK/metadata"
printf 'keep-other-user-data\n' > "$WORK/foreign"
hdfs -put "$WORK/part-0" /regression/input/part-0
hdfs -put "$WORK/part-1" /regression/input/nested/part-1
for path in _SUCCESS _COUNTERS.json _JOB_OWNER .hidden; do
    hdfs -put "$WORK/metadata" "/regression/input/$path"
done
hdfs -put "$WORK/metadata" /regression/input/.hidden-directory/part-poison
hdfs -put "$WORK/foreign" /regression/.hadoop-job-foreign.staging/valuable
URI=hdfs://127.0.0.1:19000/regression
"$BIN/mapred" wordcount --input "$URI/input" --output "$URI/output" --reducers 3
for part in 00000 00001 00002; do
    hdfs -get "/regression/output/part-r-$part" "$WORK/out-$part"
done
cat "$WORK"/out-* | LC_ALL=C sort > "$WORK/actual"
printf 'alpha\t2\nbeta\t2\ngamma\t1\n' > "$WORK/expected"
cmp "$WORK/actual" "$WORK/expected"
hdfs -cat /regression/output/_SUCCESS > /dev/null
# Existing destinations fail and retain exactly the prior data.
if "$BIN/mapred" wordcount --input "$URI/input" --output "$URI/output" --reducers 3 >"$WORK/repeat.log" 2>&1; then
    echo 'ERROR: existing HDFS output was accepted' >&2; exit 1
fi
hdfs -cat /regression/output/part-r-00000 > "$WORK/after"
cmp "$WORK/after" "$WORK/out-00000"
hdfs -cat /regression/.hadoop-job-foreign.staging/valuable > "$WORK/foreign-after"
cmp "$WORK/foreign-after" "$WORK/foreign"
# Binary files cross native client IPC/DataTransfer boundaries both ways.
"$BIN/mapred" teragen --rows 5000 --seed 9 --output "$URI/tera-input"
"$BIN/mapred" terasort-binary --input "$URI/tera-input" --output "$URI/tera-output" --reducers 3 --memory-mb 32
"$BIN/mapred" teravalidate --input "$URI/tera-output" > "$WORK/validation.json"
grep -q '"records":5000' "$WORK/validation.json"
# Invalid binary input must not publish any destination.
printf x > "$WORK/truncated"
hdfs -put "$WORK/truncated" /regression/truncated
if "$BIN/mapred" terasort-binary --input "$URI/truncated" --output "$URI/invalid-output" >"$WORK/invalid.log" 2>&1; then
    echo 'ERROR: truncated binary input was accepted' >&2; exit 1
fi
if hdfs -stat /regression/invalid-output > /dev/null 2>&1; then
    echo 'ERROR: failed job published a destination' >&2; exit 1
fi
hdfs -ls /regression > "$WORK/listing"
# Only the deliberately foreign staging directory may remain.
if grep '\.hadoop-job-.*\.staging' "$WORK/listing" | grep -v '\.hadoop-job-foreign\.staging' > /dev/null; then
    echo 'ERROR: leaked job staging directory' >&2; cat "$WORK/listing" >&2; exit 1
fi
printf 'PASS: recursive input filtering, atomic HDFS commit, no replacement, foreign-directory preservation, binary roundtrip, and failure cleanup\n'
