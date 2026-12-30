# seaweed-vfs NFS export — rename-stable handles (stale-inode design)

**Status:** proposed. Prerequisite for shipping the kernel-module NFS export
(`s_export_op`), deferred from the build-fix PR because a path-encoded handle
goes stale on rename. **Scope:** the kernel module (`seaweedvfs.ko`) + `sw-kd`;
the FUSE daemon solves the same problem differently with an in-memory,
`forget`-bounded map (`docs/rename-hardlinks.md`), which NFS handles can't use
(NFS has no `forget`).

## Handles by inode number (current design)

The filer now stores an inode number with every entry and can find an entry by
it. That replaces most of what the rest of this document describes, which stays
in place for kernel modules without `SWVFS_OP_INDEX` and for objects that are
not indexed yet:

- **Numbers.** `st_ino` is the stored number, for directories too, so a rename
  keeps it. (An NFS client takes a handle whose number changed for a stale one.)
  The module says that it takes stored directory numbers with `stored-dir-ino`
  in the `features:` line of `/proc/fs/seaweedvfs/status`; the daemon then sets
  `SWVFS_MODE_STORED_INO` in a directory's attributes. An older module gets the
  path hash, and handles with a generation, as before. Replacing an older module
  changes the numbers of directories once: an NFS client gets `ESTALE` for the
  directories it has open then, and finds them again by path.
- **Index on demand.** The first time the module encodes a handle of an inode it
  sends `SWVFS_OP_INDEX`. The daemon answers at once and has the filer index the
  objects in batches (`IndexInodes`), so nothing is indexed on a mount that is not
  exported. If the daemon dies before the batch is sent, the handle still has the
  path and the records below.
- **Resolve.** The handle's path is walked first. If another object is there, the
  daemon asks the filer (`LookupInode`) below the bucket of that path: two buckets
  can have the same number, but nothing moves between them. Then the records below
  are tried. The object found is checked against the handle as always.
- **Cache pushes.** An event names a directory by its path. The daemon looks up
  its stored number (and remembers a few thousand), and also pushes the path hash,
  for inodes the kernel has from an older daemon. An event that only indexed an
  entry pushes nothing.

## Problem

The kmod is path-addressed: the filer has no inode→path index, so an NFS file
handle can't be a bare inode number — there is nothing to resolve it back to.
Encoding the path in the handle works until a rename moves the object; then the
handle must still resolve, including after a `sw-kd` restart, without indexing
the whole tree.

**Requirements.**

1. A handle survives the rename of the **file** it names *and* the rename of any
   **ancestor directory**.
2. **Low metadata churn**: O(1) index writes per rename — independent of subtree
   size — and no pollution of the filer's metadata change log.
3. **Restart-safe**: the index and its maintenance survive `sw-kd` restarts; a
   rename that happens while the daemon is down is picked up afterwards.
4. Storage scales with rename/hardlink activity, never with the file count.
5. A handle may go stale (`ESTALE`) in edge cases, but must **never touch
   another object's data**. Enforced end to end: resolution verifies the stored
   inode (daemon and kernel); every READ, WRITE, SETATTR, and GETATTR (files)
   carries the expected inode (`swvfs_req.expected_ino`) which the daemon
   validates against the entry — including the buffered-read view and buffer
   creation — a flush whose path meanwhile names a different object drops the
   write session (`ESTALE`) instead of committing onto the replacement, and a
   size change never truncates a write buffer that belongs to a different
   object. The daemon's checks are read-then-write, so the final commit
   (setattr / flush) also passes the object's inode to `UpdateEntry` as an
   `IF_INODE` condition, which the filer enforces **atomically under its per-path
   lock** — closing the window between the daemon's lookup and its write. So a
   pre-invalidation cached dentry or a stale handle can neither read, write,
   stat, nor truncate/chmod/chown a recreated file. Directory *attributes* are
   generation-verified too (`GETATTR` carries the directory's generation), but
   other directory operations within the coherence window are not — see
   *Limitations*.

## Inode identity across rename and hard link

How the inode *value* is chosen — `ino_for_entry(path, entry)`, first match wins:

```
  directory, older kernel module .. hash(path)              path-hash; MOVES on rename
  directory, stored inode (>1) .... entry.attributes.inode
  file, stored inode (>1) ......... entry.attributes.inode  ◀── the STABLE identity
  file, only a hard_link_id ....... hash(hard_link_id)      no stored inode: collapse links
  otherwise ....................... hash(path)
```

`file_inode = hash(path + crtime)` is stamped into `attributes.inode` at create,
then **preserved** — the filer carries it through rename and hard-link, so a
file's `st_ino` is the same value `I` no matter what its path becomes. With an
older module directories lack a stable identity (their hash moves with the
path); that is why files and directories need different index records below.

## The handle

`[u64 inode][u8 kind][path]`. The inode is whatever `ino_for_entry` already
assigns (see ladder above); `kind` marks file vs directory so a file handle is
never satisfied by a directory that later squats the old path.

`fh_to_dentry` decodes a *client-controlled* handle, so it must bound `fh_len`
against the NFS handle limit (`MAX_HANDLE_SZ`, 32 words) before reading
`fid->raw` — an unchecked length is an out-of-bounds kernel read. A path longer
than the handle area is unencodable (`FILEID_INVALID`); that file is simply
unreachable by handle while the rest of the export keeps working.

## The index: two record kinds + a cursor

All state lives in the **filer's key-value store** (`KvGet`/`KvPut` RPCs in
`filer.proto`; `KvPut` with an empty value deletes). The KV is backed by the same
metadata store as the namespace, but writes go straight to the store
(`KvPut` handler → `Store.KvPut`), never through `NotifyUpdateEvent` /
`logMetaEvent` — so the index emits **no `SubscribeMetadata` events**, appears in
**no `meta.tail` / `filer.meta.backup` / log replay**, and the follower needs no
skip rule. It is also not reachable as a path from any mount, so no `READDIR`
hiding, client-op rejection, or forged-handle prefix check is needed.

This assumes a **shared** filer KV backend (an external store — SQL / Redis /
Cassandra / etcd / … — that every filer in the cluster points at). With embedded
per-filer stores (leveldb/rocksdb) the KV is not shared, so index records and the
cursor written via one filer are invisible to a daemon talking to another — the
same shared-store assumption a multi-filer SeaweedFS deployment already makes for
its namespace, restated here because the index has no cross-filer routing of its
own (unlike the distributed lock, `KvPut` is served locally by whichever filer
receives it).

```
swvfs/fwd/<ino>        ->  live link paths     one per renamed/hardlinked FILE
swvfs/redir/<dir path> ->  new dir path        one per DIRECTORY move
swvfs/cursor           ->  last processed ts   throttled checkpoint (restart replay)
```

The index is maintained **entirely by the daemon** from the metadata event
stream (the machinery below). A filer-side accelerator — the filer writing
`fwd`/`redir` synchronously inside its own rename/delete/link handlers — was
prototyped and **removed**: its only benefit was latency (a handle repairable
without waiting out the follower's sub-second event lag, which NFS's own
ESTALE-retry already absorbs), and it added a second writer whose durability
and cross-filer ordering matched neither the daemon's nor SeaweedFS's (a
best-effort post-commit KV write in the ring owner's clock domain, versus the
daemon's single-writer application of the shared metadata event stream). The
daemon already sees every
protocol's renames (a `weed mount` or HTTP rename flows through the same
metadata log), so the accelerator bought nothing for correctness. See
*Limitations* for the durability and ordering properties the daemon model
inherits from that event stream.

Two mechanisms keep the daemon-maintained index consistent despite the KV
having no compare-and-set:

- **A single elected writer.** One follower — elected via the filer's
  distributed lock service (`swvfs-index-writer`, 10s lease, renewed every few
  seconds) — applies all index writes and advances the persisted cursor; the
  other daemons push cache invalidations only. Writes are therefore serialized
  by construction, in event-stream order. A newly promoted writer re-subscribes
  from the persisted cursor and replays (idempotently) whatever the previous
  writer had not applied. The filer *forwards* lock requests to the filer that
  owns the key and returns a valid token (with `lock_host_moved_to` set purely
  as information), so a forwarded grant counts as election — rejecting it would
  strand a ghost lease and leave multi-filer deployments writer-less.
- **Lease loss never loses an event.** When the writer cannot confirm its lease
  is within the safe margin of a renew, it *stops before applying the event*:
  it relinquishes and reconnects, and the next writer (it, re-elected, or
  another daemon) replays from the persisted cursor. It never advances the
  cursor past an unapplied event, and never records a directory move in the
  suppression window without writing that move's redirect (which would wrongly
  drop the descendant burst). A KV error — including a write that overruns the
  margin — is surfaced, not swallowed, and drives the same replay.
- **Lease-bounded writes.** Each index KV write is issued under an RPC deadline
  equal to the remaining lease margin. If the put stalls past it, dropping the
  future cancels the gRPC stream, so a cancellation-respecting filer backend
  (SQL `ExecContext`, etc.) does not apply a write that would outlive the lease.
  This is not a hard fence — a backend that ignores cancellation could still
  land a late write, and the filer KV offers no compare-and-swap and no
  cross-filer coordination to enforce one (a portable server CAS would have to
  be pushed into ~19 store backends). The residual is bounded to a **liveness**
  cost, not a safety one: because `resolve` re-verifies the stored inode of
  every candidate path, a stale or regressed record can only produce a spurious
  `ESTALE` (self-healed by the next event for that inode or a handle refresh),
  never a wrong-object result. The one true fence — a server-enforced CAS keyed
  on the DLM lock `generation` — is not there yet.
- **Timestamped records** — `"<event ts_ns> <path>"`, applied only if newer than
  the stored record, with unlinks writing a timestamped **tombstone** (empty
  path) rather than removing the key (a raw removal would lose the version and
  let a lagging pre-unlink rename resurrect the path).

Write cost per operation — the low-churn budget (writer only):

```
  file rename ................. 1 KvGet + 1 KvPut   fwd[I] = (ts, new path)
  directory move (any size) ... 1 KvGet + 1 KvPut   redir[old prefix] = (ts, new prefix)
  hard link ................... 1 KvGet + 1 KvPut   fwd[I] = (ts, a live link path)
  final unlink ................ 1 KvGet + 1 KvPut   (ts tombstone)
  cursor checkpoint ........... 1 KvPut             per interval, while events flow
  lease acquire/renew ......... 1 lock RPC          every few seconds
  metadata-log entries ........ 0
```

**Replication.** The two layers of the design travel differently, and that split
is what keeps replication safe:

- The **inode values live inside the entries** (`attributes.inode`), which *are*
  in the metadata log — so entry replication (`filer.sync`, `filer.meta.backup`
  restore, cross-cluster sync) carries them. A handle is therefore portable to a
  replica for any path that still walks there: step 1 (walk + stored-inode check)
  needs no index at all, and the never-wrong property holds on every cluster.
- The **repair layer** (`fwd`/`redir`/`cursor`) is KV, not logged, so it does
  **not** replicate. Filers sharing one metadata-store backend (the usual HA
  setup) share it for free; separate-store clusters must each run a follower
  against their **own** event stream to build their **own** index — replicated
  renames arrive as local events there, so the index converges independently.
- **Rename fidelity caveat:** that convergence assumes replication delivers a
  rename *as* a rename (old+new entries). A sync path that degrades a move into
  delete+create would feed the replica's follower a delete (dropping `fwd`) and a
  create (writing nothing) — handles for renamed entries would `ESTALE` on the
  replica. Hardening if needed: the follower treats a delete immediately followed
  by a create carrying the **same stored inode** as a rename. Must be verified
  against the actual sync implementation before relying on cross-cluster handles.
- After a `filer.meta.backup` **restore**, entries (and inodes) come back but the
  KV index does not, and the pre-restore event log is gone — handles staled by
  pre-restore renames stay `ESTALE`. Un-renamed handles are unaffected.

`sw-client` needs a thin `KvGet`/`KvPut` wrapper — the RPCs exist but aren't
wrapped yet. The KV has **no list/scan**, which shapes the lifecycle rules below.

## File rename — one `fwd` record

```
RENAME  /a/x ─▶ /b/y          inode value is PRESERVED; only the path moves
─────────────────────
   before                 after
   /a/x  ─ ino_for_entry ─▶ I        AtomicRenameEntry preserves attributes.inode,
   /b/y  ─ ino_for_entry ─▶ I   ◀──  so ino_for_entry still returns I
                                │
   rename event ──────────────▶ KvPut fwd[I] = "/b/y"        (1 write)

   stale handle [ I | file | "/a/x" ]:
        walk "/a/x"  ✗ gone  ──▶  fwd[I] = "/b/y"  ──▶  walk  ──▶  i_ino == I ✓
```

The inode is stable, so a later `/b/y → /c/z` overwrites the *same* key — no
chain to chase. **Overwriting rename** (`/b/y` already existed): that is an
*unlink of the name `/b/y`*, so apply the unlink rule to the overwritten inode
`Y` — delete `fwd[Y]` only if `/b/y` was Y's **last** link; if other links remain
it follows the hard-link rule below. The daemon learns `Y` and its link count
from the rename's *events*, not inline (see *Maintenance*).

## Directory rename — one `redir` record

A directory cannot be tracked like a file. A file is a leaf: its rename staled
exactly one handle, fixed by one inode-keyed record. A directory rename stales
the handles of its whole *subtree*, and a record keyed by the directory's inode
would fix only the directory's own handle — a descendant handle carries the
**descendant's** inode and path, and never consults the directory's record. The
record that covers the subtree must therefore be keyed on the **path prefix**
and consulted during resolution (it also cannot be inode-keyed, because a
directory's path-hash inode changes with the move):

```
DIRECTORY MOVE  /a ─▶ /b       one redirect record, whole subtree covered
────────────────────────
   dir rename event (old_entry.is_directory)
        ──▶  KvPut redir["/a"] = "/b"                        (1 write)
   recursive per-descendant rename events: redundant — skipped when recognized
   (see Maintenance); processing one anyway just writes a harmless fwd record

   stale handle [ I_x | file | "/a/x" ]:
        walk "/a/x"   ✗ gone (or wrong inode)
        fwd[I_x]      ∅ (never individually renamed)
        redir["/a"] = "/b"   ──▶  rewrite  ──▶  "/b/x"
        walk "/b/x"  ──▶  i_ino == I_x ✓

   chained moves  /b ─▶ /c :  redir["/b"] = "/c"
        "/a/x" ▶ "/b/x" ▶ "/c/x"      (bounded hops, cycle-safe)

   the directory's OWN handle [ hash(/a) | dir | "/a" ] takes the same
   redirect to "/b" and accepts the directory there
```

Redirect semantics:

- **Lookup** is longest-prefix-first over the ancestors of the failing path
  (`redir["/a/b"]` before `redir["/a"]`), one `KvGet` per ancestor, repeated up
  to a small hop bound. This cost is paid only on the *miss* path — an unrenamed
  handle never reads the KV.
- **Repeated moves** chain: after `/a → /b → /c → …` (k moves), a handle from
  before the first move needs k hops — each era's redirect points one move
  forward. It does **not** compress chains (resolution is strictly
  read-only, below), so the hop bound is set generously (16) and chains simply
  re-expand on each resolve — a few extra `KvGet`s on the miss path. Handles
  older than the bound `ESTALE`. A later version can add chain compression
  (`redir[p1]=p2` + `redir[p2]=p3` → `redir[p1]=p3`; only foldable when the
  second hop's key equals the *entire* first target — a longer-prefix hop
  applies to a subtree and must not be folded), but it is a concurrent write
  computed from a point-in-time read, so it needs a CAS or a single elected
  writer first.
- **Rename-back / cycles** are benign. `/a → /b → /a` leaves `redir["/a"]="/b"`
  and `redir["/b"]="/a"`, but a handle whose object is back at its encoded path
  resolves at step 1 (walk + inode match) and never consults redirects; the cycle
  is only traversed when the object is truly gone, where the hop bound terminates
  it → `ESTALE` (correct).
- **Path reuse:** if a new directory is later created at `/a` and moved to `/d`,
  the write overwrites `redir["/a"]` — handles from the *original* `/a` era then
  rewrite to the wrong tree, fail the inode re-check, and `ESTALE`. Never wrong,
  may stale; the same generation ambiguity class as directory delete+recreate.
- **No reactive deletion.** A redirect whose target no longer exists is *not*
  removable at resolve time: in a chain (`/a → /b → /c`) the intermediate `/b`
  legitimately no longer exists, so target-absence cannot distinguish a dangling
  redirect from a live chain link — deleting on it would sever the chain and
  permanently stale every older handle beneath it. Redirects are only ever
  overwritten (source-path reuse); a truly dangling one costs one wasted probe.
  Volume is one record per directory move — small.
- **Resolution never writes.** All index writes come from the follower,
  serialized by the event stream and guarded by event timestamps (see
  *Maintenance*). Resolve-time maintenance — chain compression, `fwd`
  compaction, record deletion — is computed from a point-in-time read and races
  a concurrent rename's follower write; the filer KV has no CAS, so the loser
  could overwrite or delete the fresh record and permanently strand the handle.
  It would need a CAS or an elected single writer.

## Hard links — the same `fwd` record

Linking a file keeps its stored inode (`ino_for_entry` prefers it over the
`hard_link_id` hash), so gaining a link changes neither `st_ino` nor any
already-issued handle, and hard links need no special handle and no id reversal
(`hash(hard_link_id)` is not reversible anyway):

```
HARD LINK  link(/a/x, /c/z)      one inode value, several names
──────────────────────────
   /a/x ┐
        ├── ino_for_entry ─▶ I    both names report st_ino == I
   /c/z ┘
   link events (create + update) ─▶ fwd[I] += the new live link path
```

`fwd[I]` holds the inode's known **live link paths** (NUL-separated; an older
single-path record reads as a one-element list). Each link event merges into
the list — link create and the source entry's in-place counter-bump append
their paths (the latter is how the ORIGINAL name enters the list), a rename of
one link repoints just that path, unlinking one link removes just that path —
so a handle whose own link is unlinked repoints to a surviving link instead of
going stale. Merges are idempotent and ts-guarded like every
index write; a no-op merge (path already listed) skips the KV write, so
steady-state I/O to hard-linked files costs one KV read per metadata event and
plain files none. The list is capped (16; oldest dropped — a dropped path only
loses its repoint shortcut, resolution still falls back to the handle's encoded
path). The redirect rules above apply to every listed path like any other.

## Resolution

The kernel stays thin; the daemon owns all index logic behind one upcall.

Resolution is not only `fh_to_dentry`'s: **READs repoint too**. An
open descriptor outlives its path — an NFSv4 READ goes through the open
stateid's `struct file`, whose pinned dentry still reconstructs the unlinked
name (a rename updates the pinned dentry via `d_move`, so reads follow it for
free; an unlink cannot). So when a READ's `expected_ino` identifies the object
but its path is dead or names a different identity, the daemon runs the same
`resolve` over the forwarding index and serves from the repointed path —
returning only identity-verified data, exactly like handle resolution. The
repointed entry is cached under the request path, so one redirected stream
costs one resolve, not one per READ upcall. This is what makes reading an
unlinked-but-still-linked hard link through a held-open NFS descriptor work.

**Kernel (`fh_to_dentry`):**

1. Walk the handle's encoded path. A **file** handle is accepted only if the
   resolved `i_ino` matches; a **directory** handle accepts any directory there
   (path-hash identity cannot distinguish a recreate — see *Limitations*). The
   common, un-renamed case ends here with **no index read**.
2. Else send one `SWVFS_OP_RESOLVE` upcall carrying the inode, kind, and encoded
   path. The daemon returns a **verified** current path or `ESTALE`. Walk the
   returned path through the normal per-component lookups (populating the dcache)
   and apply the same inode/kind check as step 1 — belt and braces.
3. Else `ESTALE`.

**Daemon (`OP_RESOLVE`):**

```
candidates = { encoded path }  ∪  { fwd[ino] if present }
for each candidate, up to hop bound:
    entry = lookup_entry(candidate)
    if entry matches (file: stored inode == ino; dir: is_directory) → return candidate
    p = longest ancestor prefix of candidate with redir[p] set
    if none → next candidate
    candidate = redir[p] + candidate[len(p):]        (hop taken unconditionally)
return ESTALE
```

Resolution is strictly **read-only** on the index (see *Redirect semantics*):
all writes are the follower's, so a resolve can never clobber a record a
concurrent rename just wrote.

The daemon verifies against the filer *before* answering, so the kernel never
walks an unverified guess; the kernel's re-check then guards the gap between the
daemon's answer and the walk. A reused path can never yield the wrong object —
both checks key on the stored inode.

No kernel-side `ilookup(sb, ino)` shortcut: remote invalidation leaves stale
dentries in place and relies on `d_revalidate` (the parent-generation check)
during the *next path walk*, and reads build daemon requests from
`dentry_path_raw` — so a cached alias may still name an old or reused path, and
handing a handle straight to it would issue I/O against the wrong path. Any
future alias fast-path must require a hashed/connected alias, the same
parent-generation check, and `i_nlink > 0`, else fall back to the walk.

## Maintenance — the event stream, checkpointed

`fwd`/`redir` are maintained from the filer's **metadata event stream**, not
from inline RPC returns: the kernel's rename request is path-only (no inode
field), `AtomicRenameEntry` returns nothing, and an overwrite's target — and its
link count — is authoritative only in the events (a daemon pre-read would race
other clients). The subscription follower:

- **File rename event** → `fwd[I] = (ts, new path)` (the event's entries carry
  the stored inode). **Delete event** → drop `fwd[I]` on final link (see the
  overwrite rule above). **Link events** (create+update) → `fwd[I] = link path`.
- **One writer, timestamp-fenced.** Only the elected index writer (see *The
  index*) applies these rules, so writes are serialized in stream order — the
  read-compare-write in `put_if_newer` never interleaves with another writer's
  in steady state. The event-ts guards and unlink tombstones fence the lease
  edge (a paused ex-writer's final write cannot regress a newer record, and a
  lagging pre-unlink rename cannot resurrect a tombstoned key). What remains is
  lease-service trust and the fencing granularity — only the filer writing the
  index in its own transactions (or a KV CAS) would close it.
- **Directory rename event** (`old_entry.is_directory`) → `KvPut redir[old] =
  new`. The filer then re-emits rename events for every descendant; the follower
  keeps a short in-memory window of recent directory moves and **skips** events
  that are pure prefix consequences of one. The suppression is best-effort by
  design: a descendant event processed anyway (ordering, or a follower restart
  mid-burst) just writes a redundant-but-correct `fwd` record.
- **Own events included.** The follower skips the daemon's own events for
  cache-invalidation pushes, but must **not** skip them for index maintenance —
  its own renames need recording too.
- **Other clients** (S3, HTTP, other mounts, the Go `weed mount`) flow through
  the same stream and are covered identically.
- **Cursor checkpoint (writer-only).** Every follower resumes its own
  subscription from its last processed event across *reconnects*; additionally
  the **writer** persists that cursor (throttled) as `swvfs/cursor`. The
  persisted cursor thus means exactly "the index is applied up to here": a
  restarting or newly promoted writer resumes from it (rewind-only — never
  forward past its own capture point, which would skip invalidation pushes) and
  the filer replays the gap, so renames during writer downtime are applied late
  rather than lost. Replayed index writes are idempotent; replayed invalidation
  pushes are harmless cache drops.

**Guarantee levels.** The namespace change and the index write are still two
separate writes, so the index is *eventually maintained*: a handle resolved in the
window between a rename and the follower processing it `ESTALE`s (never resolves
wrong). With the checkpoint, a daemon restart shifts that window instead of
making it permanent; the residual loss cases are a gap longer than the filer's
log retention, and log-sync multi-filer setups (per-filer index). The *hard*
guarantee — every rename, every client, atomically forwarded — arrives when the
filer owns the index write inside its rename/delete transaction.

## Protection

The KV is not per-client ACL'd, so a direct filer gRPC client could read or
clobber `swvfs/*` keys. This rests on the trust assumption that the only
index writers are `sw-kd` daemons (the same trust already extended to any
gRPC-level filer client); tightening it needs a general KV authorization
mechanism (authenticated channels). Everything else
that an in-namespace index would have required — READDIR hiding, client-op
rejection, canonicalized reserved-prefix checks on forged handles, follower
skip rules — is unnecessary: the index is not reachable by path, and a forged
handle just walks the namespace gated by the inode re-check.

## Lifecycle / GC

The lifecycle is event-driven, and resolution never writes:

- `fwd[I]`: written on rename/link (merge, apply-if-newer); the final-unlink
  event replaces it with a timestamped **tombstone** (so a lagging pre-unlink
  rename replay cannot resurrect it). Tombstones stay: the filer's KV cannot
  list its keys, so nothing reclaims them. They cost ~30 bytes for each file
  that was renamed or linked and then deleted.
- `redir[p]`: written on directory move (apply-if-newer); overwritten if the
  source path is reused for a later move; never deleted (target-absence cannot
  distinguish dangling from a live chain link — see *Redirect semantics*).
  Bounded by directory moves.
- `swvfs/cursor`: one key, overwritten in place.
- A record lost to any of these rules degrades the affected handle to `ESTALE` —
  never to a wrong object. There is no per-key ACL.

## Limitations

- **Index durability = the metadata log's durability (inherited).** The index
  is derived from the daemon's `SubscribeMetadata` stream, and SeaweedFS emits
  a metadata event **after** the entry commits, into an in-memory log buffer
  that flushes to durable segments asynchronously (≈1 min / 8 MiB). So a rename
  whose event is still buffered when the *filer* crashes is never persisted and
  never replayed — the entry change is durable, but its index record is not
  written until some later event touches that inode. This is exactly the window
  every SeaweedFS metadata subscriber has (`filer.sync`, mounts,
  `filer.meta.backup`); the index inherits it rather than adding to it. A
  connected daemon receives the event live (from the buffer) and writes the
  record before the flush, so the window only bites when the daemon is *also*
  disconnected across the crash. Closing it would require synchronous meta-log
  persistence — a SeaweedFS-wide change, out of scope. The failure mode is a
  stale handle (`ESTALE`), self-healed by the next event for that inode, never
  a wrong object.
- **Cross-filer ordering = the aggregated log's ordering (inherited).** A
  single daemon subscribes to one filer, whose aggregator funnels all peers'
  events into one buffer and *delivers* them in that buffer's append order.
  The apply-if-newer guard, though, orders records by the `ts_ns` **value**,
  which is the mutating filer's wall clock at notify time — the aggregator
  bumps its own internal buffer position monotone but forwards the original
  `ts_ns` to subscribers (`filer_grpc_server_sub_meta.go` sends
  `event.TsNs`). So under cross-filer clock skew a causally-later event on one
  inode can carry a *lower* `ts_ns` than an earlier one and be **discarded** by
  the guard (and the cursor can regress, causing idempotent re-replay). The
  effect is bounded, not a safety hole: the guard only orders records, and
  `resolve` re-verifies the stored inode of every candidate before returning
  it, so a stale/mis-ordered record yields a self-healing spurious `ESTALE`
  (corrected by the next event for that inode), never a wrong object. This is
  the same `ts_ns`-based ordering every SeaweedFS subscriber sees, bounded in
  practice by clock sync (NTP: sub-millisecond, versus seconds-apart mutations
  on one inode). A skew-immune order would need a cluster logical clock — a
  SeaweedFS-wide change.
- **Directory handles are generation-verified (32-bit); ongoing directory ops
  are not (why the export stays experimental).** Directories keep their
  path-hash `st_ino` (the invalidation machinery computes it from an event's
  path alone), but their handles carry a **generation** — a 32-bit fold of the
  filer's stored per-entry inode (create-time-salted, preserved across renames,
  fresh on recreate), delivered in `swvfs_attr.rdev` (meaningless as a device
  for dirs) into the standard `i_generation`. This is checked at **handle
  decode** (`fh_to_dentry` walk re-check + daemon resolve), at **directory
  `GETATTR`**, and at **directory `SETXATTR`** (the kernel stamps the generation
  into `expected_ino` — for setxattr flagged by the `EXPECT_DIR` valid bit,
  since `req.mode` holds the xattr flags — and the daemon verifies it by the
  entry's type), so a recreated directory can be neither statted, xattr'd, nor
  freshly looked up through an old handle, and a renamed directory's handle
  follows its redirect (same generation at the new path). **But** the remaining
  directory-targeting upcalls — `LOOKUP`/`READDIR` and the create/mkdir/unlink
  *mutations* of children — carry only the path, not the parent directory's
  generation. So within the coherence window (a remote directory
  delete+recreate before the invalidation push prunes the cached dentry) an
  operation resolved through the stale dentry can land in the replacement
  directory. Closing this needs the parent generation to accompany every
  path-based directory upcall, with atomic parent-generation validation on the
  mutating ones (as `IF_INODE` does for files) — the "first-class
  directories" work that lifts the **experimental** label. 32 bits matches
  mainstream NFS practice (ext4's `i_generation`); a 2^-32 fold collision per
  recreate, and full-width generations, ride a future protocol bump. Legacy
  handles carry no generation and keep accept-any-directory semantics until
  clients re-obtain them.
- **Redirect generation ambiguity.** Reusing a moved directory's source path for
  a later move overwrites the redirect; handles from the earlier era `ESTALE`.
- **Index is cluster-local.** Inode values replicate with entries, so un-renamed
  handles work on a replica; the `fwd`/`redir` repair layer does not travel the
  log — each separate-store cluster rebuilds it via its own follower, subject to
  the rename-fidelity caveat, and a metadata-backup restore loses it (see
  *Replication* under *The index*).
- **Log-retention bound.** Replay-after-restart covers daemon downtime only as
  far back as the filer's metadata log retention.
- **Reads repoint; writes do not (yet).** A held-open descriptor whose link was
  unlinked (others surviving) reads via the index repoint, but a WRITE to the
  dead path still fails `ENOENT`: repointing writes means re-keying the write
  buffer/flush pipeline mid-session, deferred until a use case needs it —
  NFSv4 clients revalidate and re-open on that error path.
- **Older hard-link records backfill organically, not eagerly.** A record
  written before the live-link list holds one path and cannot be backfilled
  (discovering an inode's other links needs a reverse `hard_link_id → paths`
  index, which the filer does not keep). Sibling links enter the list as their
  own events arrive (any
  metadata change, rename, or new link touching them); until then, unlinking
  the one recorded path leaves no repoint target and that handle degrades to
  `ESTALE` as before — never to a wrong object.
- **Metadata mutations are server-side (no clobber).** SETXATTR and LINK change
  one aspect of an entry the daemon read in an *earlier* RPC — a whole-entry
  write-back would clobber (and GC) anything a concurrent writer changed since:
  chunks, WORM retention, ownership, another xattr, the hard-link counter. So
  the daemon never writes the whole entry:
  - **setxattr** runs as an `ObjectTransaction` `PATCH_EXTENDED` — the filer,
    under its per-path lock, reads the CURRENT entry and merges only the one
    xattr (`set_extended`/`delete_extended`), preserving every other field. The
    transaction carries an `IF_INODE` condition (a recreate → wrong inode →
    self-healing `ESTALE`), and the mutation `IF_EXTENDED_NOT_EXISTS` for
    `XATTR_CREATE` or `IF_EXTENDED_EXISTS` for `XATTR_REPLACE`; which of the two
    failed tells the errno.
  - **hard link** is one `LinkEntry` call: the filer makes the link id, counts
    the names and writes both entries, so concurrent links and unlinks all
    count. Guarded on the source inode, and `O_EXCL`.
- **Older filers are refused.** A filer that knows the conditions says so with
  `inode-condition` in the capabilities of `GetFilerConfiguration`; the daemon
  does not start without it. An older filer that gets such a write from a newer
  one refuses it.
- **The kmod and daemon must be upgraded together.** Directory generations are a
  joint kernel+daemon feature: a new kernel stamps a directory's generation on
  getattr/setxattr/getxattr/listxattr, and the matching daemon verifies it. A
  *mismatched* pair — a new kernel driving an older daemon that predates
  directory generations — has the daemon read that generation as a path-hash
  inode and reject valid directory operations with a spurious `ESTALE`. The
  consequence is bounded to that self-healing `ESTALE` (no data loss, no
  wrong-object; NFS re-resolves), and the two ship from one seaweed-vfs release,
  so this is a transient mixed-deployment artifact, not a supported
  configuration — upgrade both, or expect directory metadata ops to `ESTALE`
  until the daemon catches up. (Files are unaffected: their inode identity is
  unchanged across versions.)
- **Trust, not enforcement**, protects the KV keys (see *Protection*).
- **Coherence window (inherited; reads, writes, and attr changes are exempt).**
  Step 1 trusts the kernel's cached dentry, and between a remote delete+recreate
  and the arrival of the invalidation push the stale cached inode can pass
  verification. For **data and mutations this is harmless**: READ, WRITE,
  SETATTR, and the file paths of SETXATTR and LINK all carry `expected_ino`,
  validated by the daemon against the entry —
  reads at the buffered-read view and the served entry, writes at write-buffer
  admission and the flush-time commit (a replaced object drops the write session
  with `ESTALE` rather than absorbing its chunks), setattr before it applies
  any mode/owner/size change (so a stale truncate cannot shrink the replacement),
  and setxattr/link before they mutate (a recreated file — or, for setxattr, a
  recreated directory by its generation — is neither xattr'd nor linked onto;
  hard-link creation is additionally `O_EXCL`, so a peer's destination is never
  silently upserted — `EEXIST`).
  Because the daemon's own checks are read-then-write, the mutating commits
  (setattr and flush) additionally pass an `IF_INODE` condition to `UpdateEntry`, which
  the filer enforces atomically under its per-path lock — so even a
  delete+recreate landing *between* the daemon's lookup and its write cannot be
  silently overwritten (it returns `FailedPrecondition` → `ESTALE`). GETATTR
  (files) now carries `expected_ino` too — a stale handle cannot *report* a
  recreated file's attributes, and a stat through a held-open descriptor whose
  link was unlinked repoints like reads do. What remains is **directory
  attributes** (path-based identity cannot distinguish a recreate), closed only
  by directory stored inodes + generations.

## Alternatives considered

- **Full inode→path index** (every file): O(files) storage and a write per
  create — rejected by requirement 4.
- **In-memory cache only**: lost on restart, per-daemon — rejected by
  requirement 3.
- **Eager per-descendant `fwd` writes on directory moves** (process every
  recursive child event): correct but O(subtree) churn per move — rejected by
  requirement 2 in favour of one redirect + best-effort suppression.
- **Parent-pointer records** (`ino → parent_ino + name`): subtree-stable only
  with stable directory inodes and a record per ancestor; neither holds today.
  Revisit once directories are found by inode.
- **Index as hidden filer entries** (`/.swvfs/...`): listable (enables sweeps)
  but pollutes the namespace, self-generates events, and needs hide/reject plus
  canonicalized reserved-prefix checks everywhere — the KV avoids all of it.

## Phasing

1. **Ship it (experimental export).** `sw-client` KV wrapper; follower writes
   `fwd`/`redir` from events (own events included, descendant-burst suppression,
   overwrite/unlink rules, timestamp-guarded apply-if-newer) and checkpoints
   `swvfs/cursor`; daemon `OP_RESOLVE` (verify-then-answer, redirect expansion,
   strictly read-only on the index); kernel handle = inode+kind+path, walk +
   re-check + one resolve upcall. Re-enable `s_export_op` as **experimental**
   (directory recreate ambiguity documented).
2. **Close the gaps (done).** Hard-link live-link list (repoint instead of
   `ESTALE`). The optional
   inline `fwd` write on rename was **dropped**, not deferred: index writes are
   serialized through the single elected writer, and an inline write from the
   renaming daemon (usually not the writer) would reintroduce exactly the
   multi-writer interleaving the election exists to prevent — for a benefit
   bounded by the follower's small event lag, which `read_fd_retry`-style
   client retry already absorbs.
3. **Per-I/O identity + directory generations (done).** Per-I/O inode
   validation covers READ, WRITE, SETATTR, and GETATTR for files (reads and
   getattr repoint through the index when a link is unlinked); directory
   handles carry a 32-bit generation (stored-inode fold via `swvfs_attr.rdev`
   → `i_generation` — no wire-format break; legacy handles keep their
   accept-any semantics), verified at handle decode and directory `GETATTR`. A filer-side write accelerator was prototyped and
   removed (see *The index*): the index stays daemon-maintained, which keeps a
   single linearized writer and avoids a second durability/ordering domain.
   Remaining: widening the directory generation to 64 bits, which grows
   `swvfs_attr` behind a protocol version gate — deferred until a wire change
   is needed anyway; and synchronous meta-log durability (a SeaweedFS-wide
   change) if the inherited event-log window (see *Limitations*) ever needs
   closing.
