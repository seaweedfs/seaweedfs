#!/usr/bin/env bash
# Two sw-fuse mounts of one filer: the POSIX smoke test, large directories,
# random reads, attribute changes against writes, and the inode numbers and hard
# links that both show.
# With "secure", the same of a cluster with mutual TLS for gRPC, HTTPS, and signed
# reads and writes. With "signed", the same without TLS for gRPC, where the filer
# wants signed metadata subscriptions.
#
# Needs weed in $PATH (or WEED_BIN), a built sw-fuse and fusermount3.
set -uo pipefail

TESTS="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WEED_BIN="${WEED_BIN:-weed}"
SW_FUSE_BIN="${SW_FUSE_BIN:-$TESTS/../target/release/sw-fuse}"
FILER_PORT="${FILER_PORT:-18886}" # gRPC is +10000, below the ports of outgoing connections
WORK="$(mktemp -d)"
pids=()

cleanup() {
    for mnt in "$WORK/a" "$WORK/b"; do
        mountpoint -q "$mnt" && { fusermount3 -u "$mnt" || fusermount3 -uz "$mnt"; }
    done
    kill "${pids[@]}" 2>/dev/null
    wait
    [ "$rc" -eq 0 ] || tail -n 60 "$WORK"/*.log
    rm -rf "$WORK"
}
rc=1
trap cleanup EXIT

wait_for() { # what command...
    local what="$1"
    shift
    for _ in $(seq 120); do
        "$@" 2>/dev/null && return
        sleep 0.5
    done
    echo "no $what" >&2
    exit 1
}
listens() { ss -tln | grep -q ":$1 "; }

# Writes security.toml to the working directory, the first place it is looked for.
secure() {
    local component key=("-newkey" "ec" "-pkeyopt" "ec_paramgen_curve:P-256" "-nodes")
    openssl req -x509 "${key[@]}" -days 2 -subj /CN=ca -keyout ca.key -out ca.pem
    openssl req -x509 "${key[@]}" -days 2 -subj /CN=cluster -keyout cluster.key -out cluster.pem \
        -CA ca.pem -CAkey ca.key -addext basicConstraints=critical,CA:FALSE \
        -addext subjectAltName=DNS:cluster.test,IP:127.0.0.1
    {
        printf '[grpc]\nca = "%s"\nallowed_server_commonNames = "cluster"\n' "$PWD/ca.pem"
        # shellcheck disable=SC2086
        for component in $1 https.master https.volume https.filer https.client; do
            printf '[%s]\ncert = "%s"\nkey = "%s"\n' "$component" "$PWD/cluster.pem" "$PWD/cluster.key"
            [ "$component" != https.client ] || printf 'enabled = true\nca = "%s"\n' "$PWD/ca.pem"
        done
        for component in signing signing.read filer_signing filer_signing.read filer_signing.subscribe; do
            printf '[jwt.%s]\nkey = "a key for %s"\nexpires_after_seconds = 10\n' "$component" "$component"
        done
    } >security.toml
} 2>openssl.log

TESTS_TO_RUN=("posix_itest.sh $WORK/a" "shared_inodes.sh $WORK/a $WORK/b"
    "concurrent_attrs.sh $WORK/a $WORK/b" "large_dir.sh $WORK/a" "random_read.sh $WORK/b 16 100")
MOUNT_ARGS=()
MODE="${1:-}"
[[ "$WEED_BIN" != */* ]] || WEED_BIN="$(realpath "$WEED_BIN")"
SW_FUSE_BIN="$(realpath "$SW_FUSE_BIN")"
cd "$WORK" || exit 1
if [ -n "$MODE" ]; then
    grpc="grpc.master grpc.volume grpc.filer grpc.client grpc.admin grpc.worker"
    [ "$MODE" = secure ] || grpc=""
    secure "$grpc"
    TESTS_TO_RUN=("shared_inodes.sh $WORK/a $WORK/b" "random_read.sh $WORK/b 16 20")
    MOUNT_ARGS=(--dlm-writes)
fi
mkdir "$WORK/data" "$WORK/a" "$WORK/b"
"$WEED_BIN" mini -dir="$WORK/data" -ip=127.0.0.1 -filer.port="$FILER_PORT" \
    -s3=false -webdav=false -admin.ui=false >"$WORK/weed.log" 2>&1 &
pids+=($!)
wait_for filer listens "$((FILER_PORT + 10000))"
if [ "$MODE" = secure ]; then
    (cd / && HOME=/nonexistent exec "$SW_FUSE_BIN" "$WORK/a" --filer "127.0.0.1:$((FILER_PORT + 10000))") \
        >"$WORK/refused.log" 2>&1 &
    pids+=($!)
    ended() { ! kill -0 "${pids[-1]}" || mountpoint -q "$WORK/a"; }
    wait_for "refusal of a mount without security.toml" ended
    mountpoint -q "$WORK/a" && { echo "a mount without security.toml was let in" >&2; exit 1; }
    wait "${pids[-1]}" && { echo "a mount without security.toml ended without an error" >&2; exit 1; }
    grep -qE '^Error: (GetFilerConfiguration|connecting to filer)' "$WORK/refused.log" ||
        { echo "a mount without security.toml failed before it asked the filer" >&2; exit 1; }
    unset 'pids[-1]'
fi
for mnt in a b; do
    "$SW_FUSE_BIN" "$WORK/$mnt" --filer "127.0.0.1:$((FILER_PORT + 10000))" \
        "${MOUNT_ARGS[@]}" >"$WORK/$mnt.log" 2>&1 &
    pids+=($!)
    wait_for "mount $mnt" mountpoint -q "$WORK/$mnt"
done

rc=0
for test in "${TESTS_TO_RUN[@]}"; do
    echo "==> $test"
    # shellcheck disable=SC2086
    bash "$TESTS"/$test || rc=1
done
exit "$rc"
