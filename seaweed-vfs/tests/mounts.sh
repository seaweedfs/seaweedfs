#!/usr/bin/env bash
# Two sw-fuse mounts of one filer: the POSIX smoke test, large directories,
# random reads, attribute changes against writes, and the inode numbers and hard
# links that both show.
#
# Needs weed in $PATH (or WEED_BIN), a built sw-fuse and fusermount3.
set -uo pipefail

TESTS="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WEED_BIN="${WEED_BIN:-weed}"
SW_FUSE_BIN="${SW_FUSE_BIN:-$TESTS/../target/release/sw-fuse}"
FILER_PORT="${FILER_PORT:-28886}" # gRPC is +10000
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

mkdir "$WORK/data" "$WORK/a" "$WORK/b"
"$WEED_BIN" mini -dir="$WORK/data" -ip=127.0.0.1 -filer.port="$FILER_PORT" \
    -s3=false -webdav=false -admin.ui=false >"$WORK/weed.log" 2>&1 &
pids+=($!)
wait_for filer listens "$((FILER_PORT + 10000))"
for mnt in a b; do
    "$SW_FUSE_BIN" "$WORK/$mnt" --filer "127.0.0.1:$((FILER_PORT + 10000))" >"$WORK/$mnt.log" 2>&1 &
    pids+=($!)
    wait_for "mount $mnt" mountpoint -q "$WORK/$mnt"
done

rc=0
for test in "posix_itest.sh $WORK/a" "shared_inodes.sh $WORK/a $WORK/b" \
    "concurrent_attrs.sh $WORK/a $WORK/b" "large_dir.sh $WORK/a" "random_read.sh $WORK/b 16 100"; do
    echo "==> $test"
    # shellcheck disable=SC2086
    bash "$TESTS"/$test || rc=1
done
exit "$rc"
