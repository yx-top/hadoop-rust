#!/usr/bin/env bash
# Run only on the Linux Docker host. The sole input is a directory containing
# executable static Linux-musl namenode, datanode and hdfs binaries.
set -Eeuo pipefail

if [[ $# != 1 || $1 != /* ]]; then
  printf 'Usage: %s /absolute/directory/with/static-binaries\n' "$0" >&2
  exit 2
fi
for tool in docker timeout realpath od tr; do
  command -v "$tool" >/dev/null || { printf 'Missing command: %s\n' "$tool" >&2; exit 2; }
done
bin_dir=$(realpath -e -- "$1")
[[ -d $bin_dir && $bin_dir != *','* && $bin_dir != *$'\n'* ]] || { printf 'Invalid bind-mount directory\n' >&2; exit 2; }
for bin in namenode datanode hdfs; do
  [[ -f "$bin_dir/$bin" && -x "$bin_dir/$bin" ]] || { printf 'Missing executable: %s/%s\n' "$bin_dir" "$bin" >&2; exit 2; }
done
image=rust:1.99-bookworm
# Resolve the already-local image to its immutable ID; never pull or build.
image_id=$(docker image inspect --format '{{.Id}}' "$image")
docker info >/dev/null
nonce=$(od -An -N8 -tx1 /dev/urandom | tr -d ' \n')
run_id="native-hdfs-e2e-$(date +%s)-$nonce"
label_key=org.native-hdfs.e2e-run
network="$run_id-net"
containers=()
network_created=0

cleanup() {
  local result=$? cleanup_failed=0 name cid owner remaining
  trap - EXIT INT TERM
  set +e
  if (( result != 0 )); then
    printf '\nE2E failed; collecting only this run\047s container logs.\n' >&2
    for name in "${containers[@]}"; do
      owner=$(docker inspect --format "{{ index .Config.Labels \"$label_key\" }}" "$name" 2>/dev/null)
      if [[ $owner == "$run_id" ]]; then
        printf '\n--- %s ---\n' "$name" >&2
        docker logs --tail 80 "$name" >&2
      fi
    done
  fi
  for name in "${containers[@]}"; do
    if cid=$(docker inspect --format '{{.Id}}' "$name" 2>/dev/null); then
      owner=$(docker inspect --format "{{ index .Config.Labels \"$label_key\" }}" "$cid" 2>/dev/null)
      if [[ $owner == "$run_id" ]]; then
        docker rm --force "$cid" >/dev/null || cleanup_failed=1
      else
        printf 'Refusing to remove container with a different run label: %s\n' "$name" >&2
        cleanup_failed=1
      fi
    fi
  done
  if (( network_created )); then
    owner=$(docker network inspect --format "{{ index .Labels \"$label_key\" }}" "$network" 2>/dev/null)
    if [[ $owner == "$run_id" ]]; then
      docker network rm "$network" >/dev/null || cleanup_failed=1
    else
      printf 'Could not verify this run\047s network label; refusing deletion: %s\n' "$network" >&2
      cleanup_failed=1
    fi
  fi
  # A working daemon plus successful empty inventories proves cleanup, rather
  # than treating an inspect failure from an unavailable daemon as success.
  if ! docker info >/dev/null 2>&1; then
    printf 'Cannot verify cleanup: Docker daemon unavailable. Run label: %s=%s\n' "$label_key" "$run_id" >&2
    cleanup_failed=1
  else
    remaining=$(docker container ls -aq --filter "label=$label_key=$run_id") || cleanup_failed=1
    [[ -z $remaining ]] || { printf 'Run containers remain: %s\n' "$remaining" >&2; cleanup_failed=1; }
    remaining=$(docker network ls -q --filter "label=$label_key=$run_id") || cleanup_failed=1
    [[ -z $remaining ]] || { printf 'Run networks remain: %s\n' "$remaining" >&2; cleanup_failed=1; }
  fi
  if (( cleanup_failed )); then result=1; else printf 'Verified cleanup of this run\047s containers and network.\n'; fi
  exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

printf 'Run: %s\nUsing local image: %s\nRead-only binaries: %s\n' "$run_id" "$image_id" "$bin_dir"
# Docker allocates a conflict-free subnet from its own address pools.
docker network create --driver bridge --internal --label "$label_key=$run_id" "$network" >/dev/null
network_created=1
gateway=$(docker network inspect --format '{{(index .IPAM.Config 0).Gateway}}' "$network")
subnet=$(docker network inspect --format '{{(index .IPAM.Config 0).Subnet}}' "$network")
# A static endpoint is accepted only on an explicitly configured subnet.
# Reuse the subnet Docker selected, without touching any other network.
[[ $(docker network inspect --format "{{ index .Labels \"$label_key\" }}" "$network") == "$run_id" ]]
docker network rm "$network" >/dev/null
network_created=0
docker network create --driver bridge --internal --label "$label_key=$run_id" \
  --subnet "$subnet" --gateway "$gateway" "$network" >/dev/null
network_created=1
ip_int() {
  local a b c d
  IFS=. read -r a b c d <<< "$1"
  [[ $a =~ ^[0-9]+$ && $b =~ ^[0-9]+$ && $c =~ ^[0-9]+$ && $d =~ ^[0-9]+$ ]] || return 1
  (( a <= 255 && b <= 255 && c <= 255 && d <= 255 )) || return 1
  printf '%u' "$(( (10#$a << 24) | (10#$b << 16) | (10#$c << 8) | 10#$d ))"
}
int_ip() { printf '%d.%d.%d.%d' "$((($1 >> 24) & 255))" "$((($1 >> 16) & 255))" "$((($1 >> 8) & 255))" "$(($1 & 255))"; }
prefix=${subnet#*/}
[[ $subnet == */* && $prefix =~ ^[0-9]+$ ]] && (( prefix >= 8 && prefix <= 29 )) || { printf 'Unsupported Docker IPv4 subnet: %s\n' "$subnet" >&2; exit 1; }
gw=$(ip_int "$gateway")
network_number=$(ip_int "${subnet%/*}")
mask=$(( (0xffffffff << (32-prefix)) & 0xffffffff ))
base=$(( gw & 0xffffff00 ))
broadcast=$(( network_number | (0xffffffff ^ mask) ))
ips=()
# Derive low host addresses from the actual gateway, validating each against
# the inspected subnet instead of assuming Docker uses a particular CIDR.
for offset in {2..254}; do
  candidate=$((base+offset))
  if (( (candidate & mask) == network_number && candidate != gw && candidate != network_number && candidate != broadcast )); then
    ips+=("$(int_ip "$candidate")")
    ((${#ips[@]} == 5)) && break
  fi
done
((${#ips[@]} == 5)) || { printf 'Could not allocate five addresses in %s\n' "$subnet" >&2; exit 1; }
nn_ip=${ips[0]}; dn1_ip=${ips[1]}; dn2_ip=${ips[2]}; dn3_ip=${ips[3]}; client_ip=${ips[4]}
printf 'Internal network %s: NN=%s DN=%s,%s,%s client=%s\n' "$subnet" "$nn_ip" "$dn1_ip" "$dn2_ip" "$dn3_ip" "$client_ip"

start_container() {
  local output_var=$1 name=$2 ip=$3 entrypoint=$4 cid
  shift 4
  containers+=("$name")
  # Data is in each container's writable private /tmp, which survives restart.
  # No host directories other than the read-only binaries are mounted.
  cid=$(docker run --detach --pull=never --name "$name" --label "$label_key=$run_id" \
    --network "$network" --ip "$ip" --user 65534:65534 \
    --cap-drop ALL --security-opt no-new-privileges=true \
    --memory 256m --memory-swap 256m --cpus 1 --pids-limit 128 \
    --mount "type=bind,src=$bin_dir,dst=/bins,readonly" \
    --entrypoint "$entrypoint" "$image_id" "$@")
  printf -v "$output_var" '%s' "$cid"
}
start_container nn "$run_id-nn" "$nn_ip" /bins/namenode \
  --allow-insecure-simple --bind 0.0.0.0:9000 --data-dir /tmp/ns \
  --datanode "$dn1_ip:9866" --datanode "$dn2_ip:9866" --datanode "$dn3_ip:9866"
start_container dn1 "$run_id-dn1" "$dn1_ip" /bins/datanode \
  --allow-insecure-simple --bind 0.0.0.0:9866 --advertise "$dn1_ip:9866" --data-dir /tmp/data --namenode "$nn_ip:9000" \
  --heartbeat-seconds 1 --peer "$dn2_ip:9866" --peer "$dn3_ip:9866"
start_container dn2 "$run_id-dn2" "$dn2_ip" /bins/datanode \
  --allow-insecure-simple --bind 0.0.0.0:9866 --advertise "$dn2_ip:9866" --data-dir /tmp/data --namenode "$nn_ip:9000" \
  --heartbeat-seconds 1 --peer "$dn1_ip:9866" --peer "$dn3_ip:9866"
start_container dn3 "$run_id-dn3" "$dn3_ip" /bins/datanode \
  --allow-insecure-simple --bind 0.0.0.0:9866 --advertise "$dn3_ip:9866" --data-dir /tmp/data --namenode "$nn_ip:9000" \
  --heartbeat-seconds 1 --peer "$dn1_ip:9866" --peer "$dn2_ip:9866"
start_container client "$run_id-client" "$client_ip" /bin/sh -c 'while :; do sleep 3600; done'
hdfs() { timeout 60s docker exec "$client" /bins/hdfs -fs "hdfs://$nn_ip:9000" -user hdfs -block-size 1048576 -replication 3 fs "$@"; }
retry() {
  local description=$1 attempts=$2
  shift 2
  for ((attempt=1; attempt<=attempts; attempt++)); do
    if "$@" >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  printf 'Timed out: %s\n' "$description" >&2
  "$@"
  return 1
}
retry 'NameNode readiness' 30 hdfs -ls /
admin() { timeout 30s docker exec "$client" /bins/hdfs -fs "hdfs://$nn_ip:9000" -user hdfs dfsadmin "$@"; }
admin -safemode enter
if hdfs -mkdir /blocked >/dev/null 2>&1; then printf 'Safe mode allowed a write\n' >&2; exit 1; fi
admin -safemode leave
hdfs -mkdir -p /home
admin -setQuota 2 /home
hdfs -mkdir /home/only
if hdfs -mkdir /home/second >/dev/null 2>&1; then printf 'Namespace quota was ignored\n' >&2; exit 1; fi
admin -clrQuota /home
hdfs -rm -r /home/only
admin -report -live
# 3 MiB + 123 bytes is four blocks at the explicit 1 MiB block size.
timeout 20s docker exec "$client" /bin/sh -c 'head -c 3145851 /dev/urandom > /tmp/input.bin'
expected_hash=$(docker exec "$client" sha256sum /tmp/input.bin)
expected_hash=${expected_hash%% *}
printf 'Uploading four random blocks, SHA256=%s\n' "$expected_hash"
retry 'three DataNodes registered and upload complete' 30 hdfs -put -f /tmp/input.bin /home/payload.bin
verify_read() {
  local remote=$1 local_file=$2 actual
  hdfs -get -f "$remote" "$local_file" || return 1
  actual=$(docker exec "$client" sha256sum "$local_file") || return 1
  actual=${actual%% *}
  [[ $actual == "$expected_hash" ]] || { printf 'Hash mismatch: %s\n' "$local_file" >&2; return 1; }
}
verify_read /home/payload.bin /tmp/download.bin
[[ $(hdfs -stat '%b' /home/payload.bin) == 3145851 ]]
manifest() {
  docker exec "$1" /bin/sh -c 'cd /tmp/data && find . -type f -name "blk_*" ! -path "./.rbw/*" -print | LC_ALL=C sort | xargs -r sha256sum'
}
block_count() {
  docker exec "$1" /bin/sh -c 'find /tmp/data -type f -name "blk_*" ! -name "*.meta" ! -path "/tmp/data/.rbw/*" | wc -l'
}
meta_count() {
  docker exec "$1" /bin/sh -c 'find /tmp/data -type f -name "blk_*.meta" ! -path "/tmp/data/.rbw/*" | wc -l'
}
for dn in "$dn1" "$dn2" "$dn3"; do
  [[ $(block_count "$dn") == 4 && $(meta_count "$dn") == 4 ]] || { printf 'Expected four data + four metadata files on %s\n' "$dn" >&2; exit 1; }
done
m1=$(manifest "$dn1"); m2=$(manifest "$dn2"); m3=$(manifest "$dn3")
[[ -n $m1 && $m1 == "$m2" && $m1 == "$m3" ]] || { printf 'Physical replicas or metadata differ\n' >&2; exit 1; }
printf 'Verified four physical blocks and checksums on all three DataNodes.\n'
# Mutate one byte in a finalized replica in this run's isolated, disposable DN.
# The network read must fall back, and a subsequent report must drive repair.
docker exec "$dn1" python3 -c '
from pathlib import Path
p=next(p for p in Path("/tmp/data").glob("BP-*/blk_*") if not p.name.endswith(".meta"))
with p.open("r+b") as f:
    b=f.read(1)
    f.seek(0)
    f.write(bytes([b[0]^255]))
'
[[ $(manifest "$dn1") != "$m2" ]]
verify_read /home/payload.bin /tmp/after-corruption.bin
repaired() { [[ $(manifest "$dn1") == "$m2" ]]; }
retry 'repair corrupted replica' 40 repaired
printf 'PASS: corruption fallback and physical repair verified by SHA256.\n'
admin -allowSnapshot /home
hdfs -setfattr -n user.tag -v original /home/payload.bin
hdfs -createSnapshot /home pinned
hdfs -setfattr -n user.tag -v current /home/payload.bin
hdfs -getfattr -n user.tag /home/.snapshot/pinned/payload.bin | grep -q original
hdfs -getfattr -n user.tag /home/payload.bin | grep -q current

docker restart --time 10 "$nn" >/dev/null
retry 'read after NameNode restart' 30 verify_read /home/payload.bin /tmp/after-nn-restart.bin
# Stop one full replica holder; the client must fail over to a surviving replica.
docker stop --time 10 "$dn1" >/dev/null
retry 'read with one DataNode stopped' 20 verify_read /home/payload.bin /tmp/after-dn-stop.bin
hdfs -mv /home/payload.bin /home/renamed.bin
verify_read /home/renamed.bin /tmp/after-mv.bin
if hdfs -stat /home/payload.bin >/dev/null 2>&1; then printf 'Old path still exists after mv\n' >&2; exit 1; fi
# Bring the node back before deleting, so all three physical copies can receive
# invalidation commands and the cleanup check includes the previously stopped DN.
docker start "$dn1" >/dev/null
retry 'restarted DataNode responds' 20 docker exec "$dn1" /bin/sh -c 'test -r /tmp/data/datanode.uuid'
verify_read /home/renamed.bin /tmp/after-dn-restart.bin
hdfs -rm /home/renamed.bin
if hdfs -stat /home/renamed.bin >/dev/null 2>&1; then printf 'Path still exists after rm\n' >&2; exit 1; fi
verify_read /home/.snapshot/pinned/payload.bin /tmp/pinned.bin
hdfs -deleteSnapshot /home pinned
admin -disallowSnapshot /home
all_replicas_removed() {
  local dn
  for dn in "$dn1" "$dn2" "$dn3"; do
    [[ $(block_count "$dn") == 0 && $(meta_count "$dn") == 0 ]] || return 1
  done
}
retry 'physical block invalidation on all three nodes' 90 all_replicas_removed
hdfs -rm -r /home
if [[ -x "$bin_dir/distcp" ]]; then
  hdfs -mkdir -p /original/nested
  hdfs -put /tmp/input.bin /original/nested/fixture.bin
  timeout 90s docker exec "$client" /bins/distcp --user hdfs "hdfs://$nn_ip:9000/original" "hdfs://$nn_ip:9000/copy"
  verify_read /copy/nested/fixture.bin /tmp/copy.bin
  hdfs -rm -r /original /copy
  printf 'PASS: recursive native DistCp and verified output.\n'
fi
printf 'PASS: snapshot retention, versioned XAttrs, safe mode, namespace quotas.\n'
# Multiple clients overlap background repairs and rotate pipeline entry points.
# No retry wrapper here: a busy, unrelated replica must not reject another write.
hdfs -mkdir /concurrent
timeout 100s docker exec -i "$client" python3 - "hdfs://$nn_ip:9000" <<'PY'
import concurrent.futures, os, subprocess, sys
from pathlib import Path
def check(n):
    cmd = ["/bins/hdfs","-fs",sys.argv[1],"-user","hdfs","-block-size","65536","-replication","3","fs"]
    path = f"/concurrent/f{n}"
    data = os.urandom(65536 * 3 + n + 1)
    local = Path(f"/tmp/client{n}")
    local.write_bytes(data)
    subprocess.run(cmd + ["-put",str(local),path],check=True,timeout=35)
    assert subprocess.check_output(cmd + ["-cat",path],timeout=35) == data
with concurrent.futures.ThreadPoolExecutor(max_workers=6) as workers:
    list(workers.map(check,range(12)))
PY
hdfs -rm -r /concurrent
retry 'physical concurrent block invalidation' 90 all_replicas_removed
printf 'PASS: six simultaneous clients, twelve four-block three-replica files.\n'
if [[ -f "$bin_dir/hdfs-compare.py" ]]; then
  hdfs -mkdir -p /tmp
  timeout 100s docker exec "$client" /bin/sh -ec '
    python3 /bins/hdfs-compare.py --native-bin /bins/hdfs --native-user hdfs --native-uri "$1" --bytes 1024 > /tmp/observe.json
  ' sh "hdfs://$nn_ip:9000" || {
    docker exec "$client" /bin/sh -c 'head -c 1400 /tmp/observe.json' >&2
    exit 1
  }
  docker exec "$client" python3 -c '
import json
r=json.load(open("/tmp/observe.json"))
assert r["native"]["passed"] and r["native"]["cleanup"]["confirmed_absent"]
print("Native CLI observations (5 runs, median ms):", {k:round(v["median_seconds"]*1000,3) for k,v in r["native"]["process_wall_time"].items()})
'
fi
printf 'PASS: random four-block upload/download, three physical replicas, NN restart, DN failure/read, mv, rm and physical invalidation.\n'
