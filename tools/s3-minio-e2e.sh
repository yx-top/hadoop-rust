#!/usr/bin/env bash
# Run on Linux Docker host. Reuses local images, no published ports or network.
set -euo pipefail
DIR=$(cd "${DIR:-target/release}" && pwd)
for bin in namenode datanode hdfs hdfs-s3; do test -x "$DIR/$bin"; done
nonce=$(od -An -N10 -tx1 /dev/urandom | tr -d ' \n')
label="org.hadoop.rust.minio=$nonce"
cleanup() {
    local status=$?
    trap - EXIT
    for id in $(docker ps -aq --filter "label=$label"); do docker rm -fv "$id" >/dev/null || status=1; done
    if [[ -n "$(docker ps -aq --filter "label=$label")" ]]; then status=1; fi
    exit "$status"
}
trap cleanup EXIT
export MINIO_ROOT_USER="hdfs$nonce"
export MINIO_ROOT_PASSWORD=$(openssl rand -hex 32)
id=$(docker run --rm --pull=never -d --network none --label "$label" --cap-drop ALL \
    --security-opt no-new-privileges --tmpfs /data:rw,noexec,nosuid,size=128m \
    -e MINIO_ROOT_USER -e MINIO_ROOT_PASSWORD "${MINIO_IMAGE:-minio/minio:latest}" \
    server /data --address 127.0.0.1:9000 --console-address 127.0.0.1:9001)
export AWS_ACCESS_KEY_ID=$MINIO_ROOT_USER AWS_SECRET_ACCESS_KEY=$MINIO_ROOT_PASSWORD
docker run --rm --pull=never -i --label "$label" --network "container:$id" --user 65534:65534 --cap-drop ALL \
    --security-opt no-new-privileges --mount "type=bind,source=$DIR,target=/bins,readonly" \
    -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e HOME=/tmp rust:1.99-bookworm timeout 100 bash -seu <<'RUN'
export PATH=/bins:$PATH
cd /tmp
url=http://127.0.0.1:9000
for i in {1..100}; do curl -fs "$url/minio/health/ready" && break; sleep .1; done
curl -fsS --aws-sigv4 "aws:amz:us-east-1:s3" --user "$AWS_ACCESS_KEY_ID:$AWS_SECRET_ACCESS_KEY" \
    -H "x-amz-content-sha256: $(printf '' | sha256sum | cut -d' ' -f1)" -X PUT "$url/roundtrip"
s3() { hdfs-s3 --endpoint "$url" --allow-http-loopback --replication 1 "$@"; }
dd if=/dev/urandom of=input bs=65536 count=19 status=none
s3 put input 's3://roundtrip/a/file + data'
s3 head 's3://roundtrip/a/file + data'
s3 list s3://roundtrip/a/ | grep -F 'file + data'
if s3 put /dev/null 's3://roundtrip/a/file + data' >/dev/null 2>&1; then exit 1; fi
datanode --bind 127.0.0.1:19866 --data-dir /tmp/dn >dn.log 2>&1 &
dn=$!
namenode --bind 127.0.0.1:19000 --data-dir /tmp/nn --datanode 127.0.0.1:19866 >nn.log 2>&1 &
nn=$!
trap 'kill "$nn" "$dn" 2>/dev/null || true; wait || true' EXIT
for i in {1..100}; do hdfs -fs hdfs://127.0.0.1:19000 -user hdfs dfs -ls / >/dev/null 2>&1 && break; sleep .1; done
s3 cp 's3://roundtrip/a/file + data' hdfs://127.0.0.1:19000/b
s3 cp hdfs://127.0.0.1:19000/b s3://roundtrip/done
s3 get s3://roundtrip/done output
cmp input output
echo "PASS: MinIO SigV4 PUT HEAD LIST conditional overwrite refusal S3 to HDFS to S3 exact readback"
RUN
