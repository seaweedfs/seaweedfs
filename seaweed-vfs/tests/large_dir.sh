#!/usr/bin/env bash
# Multi-page directory listing for a mounted seaweedvfs (kernel module OR the
# FUSE daemon). Pass the mountpoint as $1 and optionally an entry count as $2.
#
# Both front-ends page the filer's ListEntries a page at a time and keep only
# the page in hand, so a directory of any size lists in bounded memory. That
# makes the page boundary the interesting seam, and the failure modes there are
# silent ones: a cursor that rewinds duplicates entries, one that overshoots
# drops them, and a mis-set EOF truncates the listing. All three still "work" —
# `ls` returns, just with the wrong names — so the detector compares the listing
# against the exact set of names created, rather than trusting a count alone:
#   1. count      -- as many entries as were created;
#   2. no dupes   -- no name served twice across a page boundary;
#   3. exact set  -- no name missing or invented (catches a skipped page);
#   4. readdirplus-- `ls -l` (the attr-carrying path) agrees with plain readdir;
#   5. memory     -- the daemon's RSS growth is a page's worth, not the dir's.
#
# The default count spans three pages (page size 1000) with a partial last one.
# Pass a much larger count to make check 5 meaningful: it is the whole point of
# paging, but the difference only shows at scale (100k entries is ~80 MB held
# whole vs ~1 MB paged), and creating that many files over a mount is slow.
#
# Front-end-agnostic: both front-ends implement readdir, so this always runs.
# Exit status: 0 if no FAILUREs (skips are fine), 1 otherwise.
set -uo pipefail

MNT="${1:?usage: large_dir.sh <mountpoint> [count]}"
COUNT="${2:-2500}"

if ! mountpoint -q "$MNT" 2>/dev/null && [ ! -d "$MNT" ]; then
    echo "error: $MNT is not a directory" >&2
    exit 2
fi

D="$MNT/large_dir.$$"
mkdir -p "$D" || { echo "error: cannot create $D" >&2; exit 2; }
WORK="$(mktemp -d)"
cleanup() { rm -rf "$D" "$WORK" 2>/dev/null || true; }
trap cleanup EXIT

PASS=0 FAILN=0 SKIPN=0
pass() { PASS=$((PASS + 1)); echo "PASS: $1"; }
fail() { FAILN=$((FAILN + 1)); echo "FAIL: $1"; }
skip() { SKIPN=$((SKIPN + 1)); echo "SKIP: $1 ($2)"; }

# The daemon serving this mount, for the memory check. Either front-end will do;
# if neither is ours to find (a kernel mount whose daemon runs elsewhere, or no
# permission), the check skips rather than guessing.
DAEMON_PID="$(pgrep -x sw-kd 2>/dev/null | head -1)"
[ -n "$DAEMON_PID" ] || DAEMON_PID="$(pgrep -x sw-fuse 2>/dev/null | head -1)"
rss_kb() { awk '/^VmRSS:/ {print $2}' "/proc/$1/status" 2>/dev/null; }

echo "== creating $COUNT entries in $D"
seq -f "f%08g" 1 "$COUNT" | sort > "$WORK/expected"
# Batch the creates: one exec per 500 names rather than per name, which is the
# difference between seconds and minutes over a mount.
if ! (cd "$D" && xargs -a "$WORK/expected" -n 500 touch); then
    echo "error: could not populate $D" >&2
    exit 2
fi

BASE_RSS="$(rss_kb "$DAEMON_PID")"

# --- 1-3: plain readdir (find does not stat, so it takes the readdir path) ---
find "$D" -mindepth 1 -maxdepth 1 -printf '%f\n' 2>/dev/null | sort > "$WORK/got"
GOT_N="$(wc -l < "$WORK/got")"
if [ "$GOT_N" -eq "$COUNT" ]; then
    pass "readdir returned $GOT_N entries"
else
    fail "readdir returned $GOT_N entries, expected $COUNT"
fi

UNIQ_N="$(sort -u < "$WORK/got" | wc -l)"
if [ "$UNIQ_N" -eq "$GOT_N" ]; then
    pass "readdir served no entry twice"
else
    fail "readdir served $((GOT_N - UNIQ_N)) duplicate entries (page boundary rewound)"
    comm -23 <(sort "$WORK/got" | uniq -d) /dev/null | head -5 | sed 's/^/      dup: /'
fi

if diff -q "$WORK/expected" <(sort -u < "$WORK/got") >/dev/null; then
    pass "readdir listed exactly the entries created"
else
    fail "readdir listing differs from the entries created"
    diff "$WORK/expected" <(sort -u < "$WORK/got") | head -10 | sed 's/^/      /'
fi

# --- 4: readdirplus (ls -l stats every entry, so the kernel asks for attrs) ---
PLUS_N="$(ls -l "$D" 2>/dev/null | grep -c '^-')"
if [ "$PLUS_N" -eq "$COUNT" ]; then
    pass "readdirplus returned $PLUS_N entries"
else
    fail "readdirplus returned $PLUS_N entries, expected $COUNT"
fi

# A second listing re-opens the directory and pages from the top again: the
# restart path, which a stale cursor or a sticky EOF would break.
RE_N="$(find "$D" -mindepth 1 -maxdepth 1 -printf '.' 2>/dev/null | wc -c)"
if [ "$RE_N" -eq "$COUNT" ]; then
    pass "re-listing returned $RE_N entries"
else
    fail "re-listing returned $RE_N entries, expected $COUNT"
fi

# --- 5: bounded memory ---
# The bound has to be per-entry, not a flat allowance. Listing costs are linear
# either way — what changes is the slope. Holding the whole listing retains a
# decoded entry plus a converted dirent for every child, several hundred bytes
# each; paging retains one page of those regardless of COUNT, leaving only the
# inode map readdirplus populates, which is far leaner per entry. A flat
# allowance can't tell those apart: at 10k entries even the eager version fits
# inside 64 MB, so such a check passes the very implementation it exists to
# catch, at any size anyone would actually run.
#
# Measured at ~150 B/entry when paging. The limit is set well above that but
# well below the ~700 B/entry a retained listing costs, so it separates the two
# without being an allocator benchmark. The small fixed term absorbs baseline
# noise without swamping the signal.
BYTES_PER_ENTRY_LIMIT=400
END_RSS="$(rss_kb "$DAEMON_PID")"
if [ -z "$BASE_RSS" ] || [ -z "$END_RSS" ]; then
    skip "daemon memory bounded" "no readable daemon process"
else
    GROWTH=$((END_RSS - BASE_RSS))
    LIMIT=$((1024 + COUNT * BYTES_PER_ENTRY_LIMIT / 1024))
    PER_ENTRY=$((GROWTH * 1024 / COUNT))
    if [ "$GROWTH" -le "$LIMIT" ]; then
        pass "daemon RSS grew ${GROWTH}KB listing $COUNT entries — ${PER_ENTRY}B/entry (limit ${BYTES_PER_ENTRY_LIMIT}B/entry, ${LIMIT}KB)"
    else
        fail "daemon RSS grew ${GROWTH}KB listing $COUNT entries — ${PER_ENTRY}B/entry exceeds ${BYTES_PER_ENTRY_LIMIT}B/entry (${LIMIT}KB); the listing is being retained, not paged"
    fi
fi

echo "== large_dir: $PASS passed, $FAILN failed, $SKIPN skipped"
[ "$FAILN" -eq 0 ]
