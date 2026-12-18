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
  if [[ "${KEEP_BLOCK_ROTATION_E2E:-0}" == 1 ]]; then echo "Artifacts: $work"; else rm -rf "$work"; fi
}
trap cleanup EXIT
umask 077
openssl req -x509 -newkey rsa:2048 -nodes -keyout "$work/ca.key" \
  -out "$work/ca.pem" -days 2 -subj /CN=Native-Block-Rotation-CA \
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
# Independent NN/DN files model distribution skew; never print the key material.
key1="$(openssl rand -hex 32)"
key2="$(openssl rand -hex 32)"
accept_until="$(( $(date +%s) + 3600 ))"
ring() {
  local file="$1" revision="$2" current="$3" include_new="$4" include_old="$5"
  {
    echo native-block-keyring-v1
    echo "revision $revision"
    echo "current $current"
    if [[ "$include_old" == 1 ]]; then echo "key 1 $key1 $accept_until"; fi
    if [[ "$include_new" == 1 ]]; then echo "key 2 $key2 $accept_until"; fi
  } >"$file.next"
  mv -f "$file.next" "$file"
}
ring "$work/nn.keys" 1 1 0 1
for i in 1 2 3; do ring "$work/dn$i.keys" 1 1 0 1; done
base="${BLOCK_ROTATION_PORT_BASE:-$((20000 + $$ % 20000))}"
nn="127.0.0.1:$base"
dn1="127.0.0.1:$((base+1))"; dn2="127.0.0.1:$((base+2))"; dn3="127.0.0.1:$((base+3))"
"$DIR/namenode" --bind "$nn" --data-dir "$work/nn" --datanode "$dn1" --datanode "$dn2" --datanode "$dn3" \
  --block-token-keyring "$work/nn.keys" --tls-dir "$work/namenode" --transfer-tls-dir "$work/namenode" --transfer-tls-name localhost >"$work/nn.log" 2>&1 &
pids+=("$!")
i=0
for address in "$dn1" "$dn2" "$dn3"; do
  i=$((i+1))
  "$DIR/datanode" --bind "$address" --data-dir "$work/dn$i" --namenode "$nn" \
    --peer "$dn1" --peer "$dn2" --peer "$dn3" --heartbeat-seconds 1 \
    --block-token-keyring "$work/dn$i.keys" --namenode-tls-dir "$work/datanode" --namenode-tls-name localhost \
    --transfer-tls-dir "$work/datanode" --transfer-tls-name localhost >"$work/dn$i.log" 2>&1 &
  pids+=("$!")
done
hdfs() { timeout 30 "$DIR/hdfs" -fs "hdfs://$nn" -user hdfs --tls-dir "$work/hdfs" --tls-name localhost "$@"; }
ready=0
for attempt in {1..60}; do
  if hdfs fs -ls / >"$work/ready.out" 2>"$work/ready.err"; then ready=1; break; fi
  sleep .25
done
if [[ "$ready" != 1 ]]; then cat "$work/nn.log" "$work/ready.err"; exit 1; fi
sleep 2
hdfs dfsadmin -safemode leave
hdfs fs -mkdir -p /rotation
dd if=/dev/urandom of="$work/input" bs=1024 count=17 status=none
roundtrip() {
  local phase="$1"
  hdfs -block-size 4096 -replication 3 fs -put "$work/input" "/rotation/$phase"
  hdfs fs -cat "/rotation/$phase" >"$work/output"
  cmp "$work/input" "$work/output"
  hdfs fs -cat /rotation/baseline >"$work/old-output"
  cmp "$work/input" "$work/old-output"
}
# Establish key-1 traffic before any process knows key 2.
hdfs -block-size 4096 -replication 3 fs -put "$work/input" /rotation/baseline
# Preload all verifiers one at a time: key 1 remains the issuer during distribution.
for i in 1 2 3; do
  ring "$work/dn$i.keys" 2 1 1 1
  hdfs fs -cat /rotation/baseline >"$work/old-output"
  cmp "$work/input" "$work/old-output"
done
ring "$work/nn.keys" 2 1 1 1
roundtrip preloaded
# Switch the NN only. DN current IDs remain 1 but must verify preloaded key 2.
ring "$work/nn.keys" 3 2 1 1
roundtrip switched
# Once all old issued tokens have expired in production, remove old verification
# material. This test has no outstanding transfer, and exercises immediate removal;
# the Rust live-mTLS test separately verifies an old token is now rejected.
for i in 1 2 3; do
  ring "$work/dn$i.keys" 3 2 1 0
  hdfs fs -cat /rotation/baseline >"$work/old-output"
  cmp "$work/input" "$work/old-output"
done
ring "$work/nn.keys" 4 2 1 0
roundtrip retired
# A malformed replacement must fail closed, without logging file contents.
printf 'DO_NOT_LOG_THIS_KEYRING_CONTENT\n' >"$work/nn.keys.next"
mv -f "$work/nn.keys.next" "$work/nn.keys"
if hdfs fs -cat /rotation/baseline >"$work/negative.out" 2>"$work/negative.err"; then
  echo 'Malformed keyring unexpectedly allowed issuing a capability' >&2; exit 1
fi
ring "$work/nn.keys" 5 2 1 0
hdfs fs -cat /rotation/baseline >"$work/restored-output"
cmp "$work/input" "$work/restored-output"
if grep -q 'DO_NOT_LOG_THIS_KEYRING_CONTENT' "$work"/*.log; then echo 'Keyring content leaked to logs' >&2; exit 1; fi
hdfs fs -rm -r /rotation
echo 'PASS: running NN + three DN key preload, issuer switch, verifier retirement, malformed-reload rejection and recovery'
