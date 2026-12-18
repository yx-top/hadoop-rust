#!/bin/sh
# Only use a local image. No build, pull, host mount or published port.
set -eu
image=${RUST_IMAGE:-rust:1.99-bookworm}
id=$(docker image inspect --format '{{.Id}}' "$image")
run="hadoop-rust-preflight-$(cat /proc/sys/kernel/random/uuid)"
tag="org.hadoop-rust.preflight=$run"
cleanup() {
    cid=$(docker ps -aq --filter "label=$tag") || return 1
    if [ -n "$cid" ]; then
        docker rm -fv "$cid" >/dev/null || return 1
    fi
    remaining=$(docker ps -aq --filter "label=$tag") || return 1
    test -z "$remaining" || return 1
    echo "Removed probe resources for $run"
}
trap 'cleanup || exit 1' EXIT
trap 'exit 1' INT TERM HUP
echo "$run $id"
docker run --rm -i --name "$run" --label "$tag" --pull=never \
    --network none --read-only --user 65534:65534 \
    --tmpfs /tmp:rw,exec,nosuid,nodev,size=128m,mode=1777 \
    --cpus 1 --memory 512m --pids-limit 96 \
    --security-opt no-new-privileges=true --cap-drop ALL \
    -w /tmp -e HOME=/tmp "$id" sh -eu <<'CONTAINER'
rustc -V
cargo -V
if command -v java || command -v javac; then
    echo "Java tools found on PATH" >&2
    exit 1
fi
rustc --edition=2024 --test -o /tmp/probe - <<'RUST'
#[test]
fn local_files_and_loopback() -> std::io::Result<()> {
    use std::io::Write;
    let mut f = std::fs::File::create("staging")?;
    f.write_all(b"probe")?;
    f.sync_all()?;
    std::fs::rename("staging", "ready")?;
    assert_eq!(std::fs::read("ready")?, b"probe");
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let _client = std::net::TcpStream::connect(listener.local_addr()?)?;
    let _peer = listener.accept()?;
    Ok(())
}
RUST
/tmp/probe
CONTAINER
