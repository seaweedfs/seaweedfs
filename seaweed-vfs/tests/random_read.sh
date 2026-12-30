#!/usr/bin/env bash
# Random-read correctness for a mounted filesystem: read many random
# (offset, length) ranges from a file and verify they byte-match a local
# reference copy. Exercises the read path at arbitrary offsets — chunk-boundary
# crossings, sub-chunk slices, and the sequential/random prefetch gate — which a
# pure sequential test (dd/md5 of the whole file) never hits.
#
# Front-end agnostic: works on any mount (sw-fuse, the kernel module, weed mount).
# Usage: random_read.sh <mountpoint> [size_mb] [iterations]
set -u
MNT="${1:?usage: random_read.sh <mountpoint> [size_mb] [iterations]}"
SZ_MB="${2:-64}"
ITERS="${3:-300}"
SZ=$((SZ_MB * 1024 * 1024))
CHUNK=$((4 * 1024 * 1024)) # SeaweedFS max_mb=4 by default

D="$MNT/rndread_$$"
REF="/tmp/rndread_ref_$$"
mkdir -p "$D" || { echo "cannot mkdir $D" >&2; exit 1; }
cleanup() { rm -rf "$D" "$REF" 2>/dev/null; }
trap cleanup EXIT

dd if=/dev/urandom of="$REF" bs=1M count="$SZ_MB" status=none
cp "$REF" "$D/f"
sync

# Byte-precise ranged read using a fast block size (skip_bytes/count_bytes), so a
# 256 KiB range isn't read one byte at a time.
rd() { dd if="$1" bs=1M iflag=skip_bytes,count_bytes skip="$2" count="$3" status=none 2>/dev/null | md5sum; }

# Evict just this file's pages so reads exercise the daemon/network + prefetch
# path. Per-file fadvise(DONTNEED) — NOT global drop_caches — keeps the dentry
# cached, avoiding a filer re-lookup that transiently flakes on a busy cluster
# (which would make the file briefly unreadable and fail every range). Falls back
# to a warm test if python3 is unavailable.
evict() {
  python3 - "$1" <<'PY' 2>/dev/null || true
import os, sys
fd = os.open(sys.argv[1], os.O_RDONLY)
try:
    os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
finally:
    os.close(fd)
PY
}
sync
evict "$D/f"

fail=0
checked=0
check() { # offset length label
  local off="$1" len="$2" label="$3"
  [ "$len" -le 0 ] && return
  checked=$((checked + 1))
  if [ "$(rd "$D/f" "$off" "$len")" != "$(rd "$REF" "$off" "$len")" ]; then
    echo "  MISMATCH ($label): offset=$off length=$len"
    fail=$((fail + 1))
  fi
}

# 1) uniformly random ranges (1 B .. 1 MiB), most landing mid-chunk
for _ in $(seq 1 "$ITERS"); do
  off=$(((RANDOM * 32768 + RANDOM) % SZ))
  len=$(((RANDOM % (1024 * 1024)) + 1))
  ((off + len > SZ)) && len=$((SZ - off))
  check "$off" "$len" "random"
done

# 2) reads that straddle every chunk boundary (the most bug-prone offsets)
off=$CHUNK
while [ "$off" -lt "$SZ" ]; do
  check $((off - 1000)) 2000 "chunk-boundary"
  off=$((off + CHUNK))
done

# 3) backward/seeky pattern (forces the gate out of sequential mode)
for off in $((SZ - 4096)) $((SZ / 2)) 0 $((SZ - 1)) $((CHUNK + 7)) 1; do
  check "$off" $((RANDOM % 65536 + 1)) "seeky"
done

echo "random_read @ $MNT (${SZ_MB} MiB file): $checked ranges checked, $fail mismatches -> $([ "$fail" = 0 ] && echo PASS || echo FAIL)"
[ "$fail" = 0 ]
