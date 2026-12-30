#!/usr/bin/env bash
# Large-file regression test for a mounted seaweedvfs (kernel module OR the FUSE
# daemon). Pass the mountpoint as $1.
#
# It proves there is **no file-size cap**: the former 1 GiB limit was lifted when
# writes became streaming (`StreamingWriteBuffer`) and the constant was renamed
# `MAX_FILE_BYTES` -> `MAX_READ_BYTES`. `MAX_READ_BYTES` (1 GiB) now caps a
# *single read span* as a DoS guard against a malformed request, not the file.
# Two cases exercise exactly that boundary:
#
#   1. A real file well over 1 GiB: written, then read back and md5-compared, and
#      a chunk is read at an offset past 1 GiB (streaming write + bounded reads).
#   2. A multi-GiB SPARSE file (truncate + read near the end): the "malicious
#      offset" case — a bounded per-read allocation must serve it, not `EFBIG`.
#
# Front-end-agnostic, like posix_itest.sh: a genuine wrong result is a FAILURE; a
# missing capability (e.g. truncate on a front-end that lacks it) is a SKIP.
#
# Exit status: 0 if no FAILUREs (skips are fine), 1 otherwise.
#
# Usage:
#   large_file.sh <mountpoint>
#   SIZE_MB=2048 large_file.sh <mountpoint>   # override the real-file size
set -uo pipefail

MNT="${1:?usage: large_file.sh <mountpoint>}"
SIZE_MB="${SIZE_MB:-1088}"       # > 1024 MiB, so it crosses the former 1 GiB cap
SPARSE_GB="${SPARSE_GB:-4}"      # sparse file size (no storage cost)
if ! mountpoint -q "$MNT" 2>/dev/null && [ ! -d "$MNT" ]; then
    echo "error: $MNT is not a directory" >&2
    exit 2
fi

TD="$MNT/large_file.$$"
mkdir -p "$TD" || { echo "error: cannot create $TD" >&2; exit 2; }
cleanup() { rm -rf "$TD" 2>/dev/null || true; }
trap cleanup EXIT

PASS=0 FAILN=0 SKIPN=0
pass() { PASS=$((PASS + 1)); echo "PASS: $1"; }
fail() { FAILN=$((FAILN + 1)); echo "FAIL: $1"; }
skip() { SKIPN=$((SKIPN + 1)); echo "SKIP: $1 ($2)"; }

# Drop the page cache so a read-back actually traverses the datapath, not RAM.
# Best-effort and root-only; the md5 round-trip is still meaningful without it.
drop_caches() { sync 2>/dev/null; [ -w /proc/sys/vm/drop_caches ] && echo 3 > /proc/sys/vm/drop_caches 2>/dev/null || true; }

# ---- 1. a real file larger than 1 GiB -------------------------------------
big="$TD/big.bin"
bytes=$((SIZE_MB * 1024 * 1024))
if dd if=/dev/urandom of="$big" bs=1M count="$SIZE_MB" conv=fsync status=none 2>/dev/null; then
    sz=$(stat -c %s "$big" 2>/dev/null)
    if [ "$sz" = "$bytes" ]; then
        pass "write ${SIZE_MB} MiB file (> 1 GiB), size correct"
    else
        fail "large-file size ($sz, expected $bytes)"
    fi
    wmd5=$(md5sum "$big" | cut -d' ' -f1)
    drop_caches
    rmd5=$(md5sum "$big" | cut -d' ' -f1)
    [ "$wmd5" = "$rmd5" ] && pass "read-back integrity (md5 ${wmd5:0:12}…)" \
        || fail "read-back md5 mismatch (wrote $wmd5, read $rmd5)"
    # A read whose OFFSET is past 1 GiB must succeed (bounded per-read alloc).
    drop_caches
    got=$(dd if="$big" bs=1M skip=$((SIZE_MB - 1)) count=1 2>/dev/null | wc -c)
    [ "$got" -eq 1048576 ] && pass "read 1 MiB at offset $((SIZE_MB - 1)) MiB (past 1 GiB)" \
        || fail "read past 1 GiB returned $got bytes (expected 1048576)"
else
    fail "could not write a ${SIZE_MB} MiB file"
fi

# ---- 2. a huge SPARSE file (malicious-offset guard) ------------------------
sp="$TD/sparse.bin"
spbytes=$((SPARSE_GB * 1024 * 1024 * 1024))
err=$(truncate -s "${SPARSE_GB}G" "$sp" 2>&1)
if [ $? -eq 0 ]; then
    sz=$(stat -c %s "$sp" 2>/dev/null)
    [ "$sz" = "$spbytes" ] && pass "truncate sparse file to ${SPARSE_GB} GiB, size correct" \
        || fail "sparse size ($sz, expected $spbytes)"
    # Read 4 KiB just before the end: must return zeros, not EFBIG / OOM.
    drop_caches
    nz=$(dd if="$sp" bs=4096 skip=$(((spbytes - 4096) / 4096)) count=1 2>/dev/null | tr -d '\0' | wc -c)
    [ "$nz" -eq 0 ] && pass "read 4 KiB near ${SPARSE_GB} GiB (zeros, no EFBIG)" \
        || fail "sparse read near end returned $nz non-zero bytes"
else
    case "$err" in
        *"not supported"*|*"not implemented"*|*"Not supported"*|*"Function not implemented"*)
            skip "sparse large truncate" "$err" ;;
        *) fail "truncate to ${SPARSE_GB}G: $err" ;;
    esac
fi

# ---------------------------------------------------------------------------
echo "----------------------------------------"
echo "large_file: $PASS passed, $FAILN failed, $SKIPN skipped"
[ "$FAILN" -eq 0 ]
