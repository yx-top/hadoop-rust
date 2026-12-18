#!/bin/bash
# Real native NN + three DN + CLI mutual TLS exercise. Requires bash, openssl,
# cmp, dd, curl, timeout, and prebuilt binaries in DIR (default target/release).
set -euo pipefail
DIR="${DIR:-target/release}"
DIR="$(cd "$DIR" && pwd)"
work="$(mktemp -d)"
pids=()
cleanup() {
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
  if [[ "${KEEP_TLS_E2E:-0}" == 1 ]]; then echo "Artifacts: $work"; else rm -rf "$work"; fi
}
trap cleanup EXIT
umask 077
openssl req -x509 -newkey rsa:2048 -nodes -keyout "$work/ca.key" \
  -out "$work/ca.pem" -days 2 -subj /CN=Native-TLS-E2E-CA \
  -addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign,cRLSign >/dev/null 2>&1
cat >"$work/ext" <<'EOF'
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth,clientAuth
subjectAltName=DNS:localhost,IP:127.0.0.1
EOF
for identity in namenode datanode hdfs alice; do
  mkdir "$work/$identity"
  cp "$work/ca.pem" "$work/$identity/ca.pem"
  openssl req -new -newkey rsa:2048 -nodes -keyout "$work/$identity/key.pem" \
    -out "$work/$identity/request.pem" -subj "/CN=$identity" >/dev/null 2>&1
  openssl x509 -req -in "$work/$identity/request.pem" -CA "$work/ca.pem" \
    -CAkey "$work/ca.key" -CAcreateserial -out "$work/$identity/cert.pem" \
    -days 2 -extfile "$work/ext" >/dev/null 2>&1
  fingerprint="$(openssl x509 -in "$work/$identity/cert.pem" -outform DER | openssl dgst -sha256 | awk '{print $NF}')"
  echo "$fingerprint $identity" >>"$work/principals"
done
for identity in namenode datanode hdfs alice; do cp "$work/principals" "$work/$identity/principals"; done
openssl rand -out "$work/block-token.key" 32
base="${TLS_E2E_PORT_BASE:-$((20000 + $$ % 20000))}"
nn="127.0.0.1:$base"
dn1="127.0.0.1:$((base+1))"; dn2="127.0.0.1:$((base+2))"; dn3="127.0.0.1:$((base+3))"
"$DIR/namenode" --bind "$nn" --data-dir "$work/nn" --datanode "$dn1" --datanode "$dn2" --datanode "$dn3" \
  --block-token-key-file "$work/block-token.key" --tls-dir "$work/namenode" --transfer-tls-dir "$work/namenode" --transfer-tls-name localhost >"$work/nn.log" 2>&1 &
pids+=("$!")
for address in "$dn1" "$dn2" "$dn3"; do
  "$DIR/datanode" --bind "$address" --data-dir "$work/dn-${address##*:}" --namenode "$nn" \
    --peer "$dn1" --peer "$dn2" --peer "$dn3" --heartbeat-seconds 1 \
    --block-token-key-file "$work/block-token.key" --namenode-tls-dir "$work/datanode" --namenode-tls-name localhost \
    --transfer-tls-dir "$work/datanode" --transfer-tls-name localhost >"$work/dn-${address##*:}.log" 2>&1 &
  pids+=("$!")
done
hdfs() { timeout 20 "$DIR/hdfs" -fs "hdfs://$nn" -user hdfs --tls-dir "$work/hdfs" --tls-name localhost "$@"; }
ready=0
for attempt in {1..40}; do
  if hdfs fs -ls / >"$work/ready.out" 2>"$work/ready.err"; then ready=1; break; fi
  sleep .25
done
if [[ $ready != 1 ]]; then cat "$work/nn.log" "$work/ready.err"; exit 1; fi
sleep 2
hdfs dfsadmin -safemode leave
hdfs fs -mkdir -p /tls-e2e
dd if=/dev/urandom of="$work/input" bs=1024 count=25 status=none
hdfs -block-size 4096 -replication 3 fs -put "$work/input" /tls-e2e/data
hdfs fs -cat /tls-e2e/data >"$work/output"
cmp "$work/input" "$work/output"
hdfs fs -get /tls-e2e/data "$work/download"
cmp "$work/input" "$work/download"
# Native HTTPS gateway authenticates its frontend and uses the hdfs client
# certificate for backend RPC, signed block capabilities, and DataTransfer TLS.
web="127.0.0.1:$((base+4))"
"$DIR/webhdfs" --listen "$web" --namenode "$nn" --default-user hdfs \
  --tls-dir "$work/namenode" --backend-tls-dir "$work/hdfs" --backend-tls-name localhost \
  --public-url "https://$web" >"$work/web.log" 2>&1 &
pids+=("$!")
curl_hdfs() { curl --silent --show-error --fail --max-time 20 --cacert "$work/ca.pem" --cert "$work/hdfs/cert.pem" --key "$work/hdfs/key.pem" "$@"; }
web_ready=0
for attempt in {1..40}; do
  if curl_hdfs "https://$web/webhdfs/v1/tls-e2e/data?op=GETFILESTATUS" >"$work/web-status.json" 2>"$work/web-ready.err"; then web_ready=1; break; fi
  sleep .25
done
if [[ $web_ready != 1 ]]; then cat "$work/web.log" "$work/web-ready.err"; exit 1; fi
curl_hdfs --location "https://$web/webhdfs/v1/tls-e2e/data?op=OPEN" >"$work/web-output"
cmp "$work/input" "$work/web-output"
# APPEND|NEW_BLOCK preserves the original short block, streams multiple local inputs
# through the existing mutual-TLS/signed-token pipeline, and keeps WebHDFS reads valid.
dd if=/dev/urandom of="$work/append-a" bs=1024 count=5 status=none
printf 'native-tls-append-tail\n' >"$work/append-b"
: >"$work/append-empty"
hdfs dfs -appendToFile "$work/append-a" "$work/append-b" /tls-e2e/data
hdfs dfs -appendToFile "$work/append-empty" /tls-e2e/data
printf 'stdin-append\n' | hdfs dfs -appendToFile - /tls-e2e/data
cat "$work/input" "$work/append-a" "$work/append-b" >"$work/appended-expected"
printf 'stdin-append\n' >>"$work/appended-expected"
hdfs dfs -cat /tls-e2e/data >"$work/appended-output"
cmp "$work/appended-expected" "$work/appended-output"
curl_hdfs --location "https://$web/webhdfs/v1/tls-e2e/data?op=OPEN" >"$work/appended-web-output"
cmp "$work/appended-expected" "$work/appended-web-output"
code="$(curl --silent --show-error --max-time 20 --cacert "$work/ca.pem" --cert "$work/alice/cert.pem" --key "$work/alice/key.pem" -o "$work/web-spoof.json" -w '%{http_code}' "https://$web/webhdfs/v1/tls-e2e/data?op=GETFILESTATUS&user.name=hdfs")"
[[ "$code" == 403 ]] || { echo "Web user spoof returned $code"; exit 1; }
expect_failure() { if timeout 20 "$@" >"$work/negative.out" 2>&1; then echo "Unexpected success: $*" >&2; exit 1; fi; }
# No plaintext downgrade, certificate principal substitution, or server name bypass.
expect_failure "$DIR/hdfs" -fs "hdfs://$nn" -user hdfs fs -ls /
expect_failure "$DIR/hdfs" -fs "hdfs://$nn" -user hdfs --tls-dir "$work/alice" --tls-name localhost fs -ls /
expect_failure "$DIR/hdfs" -fs "hdfs://$nn" -user root --tls-dir "$work/alice" --tls-name localhost fs -ls /
expect_failure "$DIR/hdfs" -fs "hdfs://$nn" -user hdfs --tls-dir "$work/hdfs" --tls-name wrong.invalid fs -ls /
hdfs fs -rm -r /tls-e2e
echo 'PASS: native NN + three DN + WebHDFS TLS upload/download, certificate binding and downgrade rejection'
