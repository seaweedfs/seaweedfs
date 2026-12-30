#!/usr/bin/env bash
# Compare the three SeaweedFS front-ends against the SAME filer backend, so only
# the kernel<->userspace / client layer differs:
#
#   weed mount   (Go FUSE, the upstream client)
#   sw-fuse      (Rust FUSE daemon)
#   kernel mode  (Rust sw-kd daemon + the seaweedvfs.ko kernel module)
#
# For each it mounts fresh, runs tests/bench.sh (data + metadata suite), and adds
# a 32-way parallel create/delete that exercises concurrent metadata mutations
# (the sw-kd mutation scheduler). Run as root on a throwaway box (needs
# /proc/sys/vm/drop_caches, insmod, mount).
#
#   sudo tests/bench_all.sh [FILER_GRPC] [FILER_HTTP]
#   sudo BENCH_NFILES=2000 BENCH_BIGMB=512 tests/bench_all.sh
#
# Defaults: FILER_GRPC=10.0.0.1:18888 (rust clients), FILER_HTTP=10.0.0.1:8888
# (weed mount). Requires release builds: cargo build --release -p sw-kd -p sw-fuse,
# and the kernel module built (kernel/seaweedvfs.ko).
#
# CAVEAT (live-cluster artifact, not a client bug): a global drop_caches followed
# by a lookup can transiently return ENOENT for a just-written file while the
# filer's gRPC metadata read-after-write lag settles. The stateless sw-kd has no
# client metaCache to mask it (weed mount does), so the kernel mount's cold
# dd-read in bench.sh may report a bogus rate from a vanished file. To measure the
# kernel data path cleanly, evict per-file with fadvise instead of global
# drop_caches (e.g. fio --invalidate=1), which keeps the dentry and avoids the
# re-lookup. The metadata and parallel-mutation numbers are unaffected.
set -u

FG="${1:-${FILER_GRPC:-10.0.0.1:18888}}"   # filer gRPC (rust clients)
FH="${2:-${FILER_HTTP:-10.0.0.1:8888}}"    # filer HTTP (weed mount)

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"   # absolute: survives sudo (~ would be /root)
ROOT="$(cd "$HERE/.." && pwd)"
BENCH="$HERE/bench.sh"
KO="$ROOT/kernel/seaweedvfs.ko"
SWKD="$ROOT/target/release/sw-kd"
SWFUSE="$ROOT/target/release/sw-fuse"

NF="${BENCH_NFILES:-2000}"; export BENCH_NFILES="$NF"
export BENCH_BIGMB="${BENCH_BIGMB:-512}"

WM=/tmp/b_wm; SWF=/tmp/b_swf; SWK=/tmp/b_swk
now(){ date +%s.%N; }
drop(){ sync; echo 3 >/proc/sys/vm/drop_caches; }
# Float math via awk (POSIX, always present) rather than bc (often absent in
# minimal images). el = seconds since $1; rate = $1 / $2.
el(){ awk -v s="$1" -v n="$(now)" 'BEGIN { printf "%.3f", n - s }'; }
rate(){ awk -v a="$1" -v b="$2" 'BEGIN { printf "%.1f", (b > 0) ? a / b : 0 }'; }

cleanup(){
  for m in "$WM" "$SWF" "$SWK"; do umount "$m" 2>/dev/null; fusermount3 -u "$m" 2>/dev/null; done
  pkill -x sw-kd 2>/dev/null; pkill -x sw-fuse 2>/dev/null; pkill -x weed 2>/dev/null
  sleep 1; rmmod seaweedvfs 2>/dev/null
}
trap cleanup EXIT
cleanup   # clear any stale state from a previous run
mkdir -p "$WM" "$SWF" "$SWK"

# 32-way parallel create/delete: independent files, so the sw-kd scheduler can run
# them concurrently (a serial daemon cannot). The single-process create in
# bench.sh is the serial baseline to compare against.
par_test(){
  local mnt="$1" D="$1/par_$$"
  mkdir -p "$D" || return
  drop; local s t
  s=$(now); seq 1 "$NF" | xargs -P 32 -I{} sh -c "echo x > $D/f{}"; t=$(el "$s")
  printf 'create_parallel32 %6s ops/s  (%ss)  [made %d/%d]\n' \
    "$(rate "$NF" "$t")" "$t" "$(ls "$D"|wc -l)" "$NF"
  s=$(now); seq 1 "$NF" | xargs -P 32 -I{} rm -f "$D/f{}"; t=$(el "$s")
  printf 'delete_parallel32 %6s ops/s  (%ss)\n' "$(rate "$NF" "$t")" "$t"
  rm -rf "$D"
}

run(){ # $1=mountpoint $2=label
  echo; echo "################ $2 ################"
  bash "$BENCH" "$1" "$2"
  par_test "$1"
}

wait_mount(){ for _ in $(seq 1 30); do mountpoint -q "$1" && return 0; sleep 1; done; return 1; }

# 1) weed mount (Go FUSE) — disable its on-disk chunk cache so it doesn't survive drop_caches
weed mount -filer="$FH" -dir="$WM" -cacheCapacityMB=0 >/tmp/wm.log 2>&1 &
if wait_mount "$WM"; then run "$WM" "weed-mount-GO-FUSE"; else echo "!! weed mount failed"; tail /tmp/wm.log; fi
umount "$WM" 2>/dev/null || fusermount3 -u "$WM" 2>/dev/null; sleep 1

# 2) sw-fuse (Rust FUSE)
"$SWFUSE" "$SWF" --filer "$FG" >/tmp/swf.log 2>&1 &
if wait_mount "$SWF"; then run "$SWF" "sw-fuse-RUST-FUSE"; else echo "!! sw-fuse failed"; tail /tmp/swf.log; fi
fusermount3 -u "$SWF" 2>/dev/null || umount "$SWF" 2>/dev/null; sleep 1

# 3) kernel mode (sw-kd daemon + seaweedvfs.ko) — daemon must be up before mount
insmod "$KO" 2>/dev/null
"$SWKD" --filer "$FG" >/tmp/swk.log 2>&1 & sleep 1
mount -t seaweedvfs none "$SWK" 2>/tmp/swk_mnt.log
if wait_mount "$SWK"; then run "$SWK" "kernel-SW-KD"; else echo "!! kernel mount failed"; cat /tmp/swk_mnt.log /tmp/swk.log; fi
umount "$SWK" 2>/dev/null; sleep 1

echo; echo "===== dmesg tail ====="; dmesg | tail -12
