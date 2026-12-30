#!/usr/bin/env bash
# Concurrent mkdir/rmdir churn for a mounted seaweedvfs (kernel module OR the
# FUSE daemon). Pass the mountpoint as $1.
#
# Regression test for the ino=hash(path) nlink hazard: many directories are
# created in parallel under one parent and then removed, with the SAME names
# reused across iterations so deleted inodes are recreated (forcing the kernel
# module's iget to hand back cached, nlink-0 inodes). The kernel module used to
# keep a parallel 2+subdirs link count on the parent via inc_nlink/drop_nlink;
# a concurrent attr refresh resets that to the daemon's constant 2, after which
# the manual drop/inc underflows through 0 and trips WARN_ON in inc_nlink/
# drop_nlink. Directories were still created/removed (recoverable WARN), so the
# detector is threefold:
#   1. functional   -- every dir is created, then every dir is gone;
#   2. nlink sanity  -- the parent's link count stays small/stable (the
#                       underflow showed up as a huge st_nlink before a refresh);
#   3. dmesg scan    -- on the kernel mount (readable dmesg), no new WARNING
#                       from inc_nlink/drop_nlink/swvfs_make/swvfs_remove.
#
# Front-end-agnostic: both front-ends implement mkdir/rmdir, so this always
# runs. Exit status: 0 if no FAILUREs (skips are fine), 1 otherwise.
set -uo pipefail

MNT="${1:?usage: mkdir_churn.sh <mountpoint> [iterations] [count] [parallelism]}"
ITERS="${2:-8}"
COUNT="${3:-800}"
PAR="${4:-32}"

if ! mountpoint -q "$MNT" 2>/dev/null && [ ! -d "$MNT" ]; then
    echo "error: $MNT is not a directory" >&2
    exit 2
fi

D="$MNT/mkdir_churn.$$"
mkdir -p "$D" || { echo "error: cannot create $D" >&2; exit 2; }
cleanup() { rm -rf "$D" 2>/dev/null || true; }
trap cleanup EXIT

PASS=0 FAILN=0 SKIPN=0
pass() { PASS=$((PASS + 1)); echo "PASS: $1"; }
fail() { FAILN=$((FAILN + 1)); echo "FAIL: $1"; }
skip() { SKIPN=$((SKIPN + 1)); echo "SKIP: $1 ($2)"; }

# dmesg is the deterministic detector, but it needs CAP_SYSLOG (root) and a
# kernel that lets us read it. Probe once; SKIP that check if unavailable.
DMESG_OK=0
if dmesg >/dev/null 2>&1; then
    DMESG_OK=1
    DMESG_MARK="mkdir_churn-$$-$RANDOM"
    # Stamp the ring buffer so we only inspect lines emitted during this run.
    echo "$DMESG_MARK" >/dev/kmsg 2>/dev/null || DMESG_MARK=""
fi

# One churn round: parallel-create COUNT dirs (recurring names), verify they all
# exist, remove them all, verify none remain. Returns non-zero on any mismatch.
churn_round() {
    local iter="$1" got

    seq 1 "$COUNT" | xargs -P "$PAR" -I{} mkdir "$D/p{}" 2>/dev/null
    got=$(find "$D" -mindepth 1 -maxdepth 1 -type d 2>/dev/null | wc -l)
    if [ "$got" -ne "$COUNT" ]; then
        fail "iter $iter: created $got/$COUNT dirs"
        rm -rf "$D"/p* 2>/dev/null
        return 1
    fi

    # Parallel rmdir so removes race creates of the NEXT iteration's reuse.
    seq 1 "$COUNT" | xargs -P "$PAR" -I{} rmdir "$D/p{}" 2>/dev/null
    got=$(find "$D" -mindepth 1 -maxdepth 1 -type d 2>/dev/null | wc -l)
    if [ "$got" -ne 0 ]; then
        fail "iter $iter: $got dirs left after rmdir"
        rm -rf "$D"/p* 2>/dev/null
        return 1
    fi
    return 0
}

ok=1
for i in $(seq 1 "$ITERS"); do
    churn_round "$i" || { ok=0; break; }
done
[ "$ok" -eq 1 ] && pass "mkdir/rmdir churn ($ITERS x $COUNT, -P $PAR)"

# nlink sanity: the parent should report a small, stable link count (the daemon
# reports a constant 2 for directories). The old underflow surfaced as a huge
# st_nlink; anything well above a couple is wrong regardless of front-end.
nl=$(stat -c %h "$D" 2>/dev/null)
if [ -n "$nl" ] && [ "$nl" -ge 1 ] && [ "$nl" -le 4 ]; then
    pass "parent nlink sane after churn ($nl)"
else
    fail "parent nlink after churn ($nl)"
fi

# dmesg scan: the recoverable WARN leaves a backtrace through the module's
# create/remove paths even though userspace saw success.
if [ "$DMESG_OK" -eq 1 ]; then
    log=$(dmesg 2>/dev/null)
    [ -n "$DMESG_MARK" ] && log=$(printf '%s\n' "$log" | sed -n "/$DMESG_MARK/,\$p")
    if printf '%s\n' "$log" | grep -Eq \
        'inc_nlink|drop_nlink|swvfs_make|swvfs_remove'; then
        fail "kernel WARNING during churn:"
        printf '%s\n' "$log" | grep -E \
            'WARNING|inc_nlink|drop_nlink|swvfs_make|swvfs_remove' | tail -20
    else
        pass "no nlink WARNING in dmesg"
    fi
else
    skip "dmesg WARNING scan" "dmesg not readable (need root / kernel mount)"
fi

# ---------------------------------------------------------------------------
echo "----------------------------------------"
echo "mkdir_churn: $PASS passed, $FAILN failed, $SKIPN skipped"
[ "$FAILN" -eq 0 ]
