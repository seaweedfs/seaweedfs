# seaweed-vfs inode map — memory design

**Status:** implemented. `InodeMap` now derives inodes from a path hash, keeps
only a reverse `inode → path` table, and releases entries on the FUSE `forget`
upcall. **Scope:** the `sw-fuse` userspace daemon's inode bookkeeping.

**Since then:** the number shown is the one stored with the entry on the filer
(see `rename-hardlinks.md`). The path hash below only stands in for a directory
the mount has no entry of; what this document says about memory still holds.

## Problem

FUSE addresses every object by a 64-bit inode (nodeid), but the SeaweedFS filer
is path-addressed, so the daemon keeps an inode↔path map. The first map was a
bidirectional, ever-growing structure with a monotonic counter:

```
fwd: HashMap<u64, String>   // inode → full path
rev: HashMap<String, u64>   // full path → inode
next: u64
```

Two costs scale with the number of files the kernel has ever touched:

1. **It never shrinks.** `forget` was unimplemented, so an entry inserted by any
   `lookup`/`getattr`/`opendir` lived until unmount. A `find` over a large tree
   leaks one entry per inode, permanently.
2. **Every path is stored twice** (as a `fwd` value and a `rev` key), plus the
   monotonic counter forces `opendir` to *insert* an entry for every directory
   child just to hand back a stable number — even children that are never
   stat'd and so never referenced by the kernel.

`weed mount` hit the same class of problem from the other side: on a 33M-file
mount the inode→path table dominated the heap. There the per-inode struct was
shrunk by moving directory-only readdir state to a side map. This note takes the
complementary, larger lever for our Rust map: stop storing the forward index at
all, and bound the reverse index to the kernel's working set.

## The asymmetry that makes this possible

The inode is a deterministic function of the path: `ino = hash(path)`. That buys
the **forward** direction (path → inode) for free — recompute it, never store
it. It does **not** buy the **reverse** direction: a hash is not invertible, and
the kernel hands us bare inodes (`getattr`, `open`, `read` on a cached nodeid)
with no path attached. So a reverse `inode → path` table is mandatory; the
forward table is not.

The reverse table is then bounded by **`forget`**: the kernel acquires one
reference per `lookup` (and per `readdirplus` entry) and releases `nlookup`
references per `forget`. Honoring `forget` lets the table track the kernel's live
working set instead of growing without bound. This is a FUSE protocol
requirement, not an optimization.

## Design

```
nodes: HashMap<u64, Node>   // only inodes the kernel currently references
struct Node { path: String, nlookup: u64 }
```

- `ino_for(path)` — pure path hash (FNV-1a, 64-bit). Root is pinned to inode 1.
  No allocation, no lock; `opendir`/`readdir`/`..` use it to compute child
  inodes without touching the map.
- `get_or_alloc(path)` — the *reference* path: compute the inode, insert the
  reverse entry if new, and increment `nlookup`. Used by the upcalls that hand
  the kernel a reference: `lookup`, `mkdir`, `create`, and each `readdirplus`
  entry.
- `path(inode)` — reverse resolution for the inode-addressed upcalls.
- `forget(inode, n)` — decrement `nlookup` (saturating); drop the entry at zero.
  Root is never dropped. The default `batch_forget` fans out to this.

`readdir` (not `readdirplus`) establishes no kernel reference, so it computes
child inodes via `ino_for` and inserts nothing. `getattr` and friends only ever
run on an inode the kernel already referenced (a `lookup` precedes the first
`getattr`), so `path()` is always populated when it is consulted.

## Cost

Per inode the kernel references: one reverse entry — `8` (key) + `24` (`String`
header) + `8` (`nlookup`) + the path bytes ≈ `40 B` + path, in one map. The old
design paid two maps, two copies of the path, and never released any of it.

| | old | new |
|---|---|---|
| maps per inode | 2 (fwd + rev) | 1 (reverse only) |
| path-string copies | 2 | 1 |
| `opendir` of N children | inserts N | inserts 0 |
| reclaimed on `forget` | nothing | the entry |
| resident set | every inode ever touched | kernel working set |

Measured with `examples/inode_bench` (1M entries, ~13-byte paths):

- **Held resident:** 156 MiB → 94 MiB (164 → 98 bytes/entry, including hash-table
  slack).
- **Churned** (touch all 1M, release each immediately): the old map retains all
  156 MiB; the new map retains ~0.

`forget` frees the entry's path and reuses its table slot, so the table plateaus
at the *peak concurrent* working set instead of growing with every inode ever
touched. Standard `HashMap` does not hand slot capacity back to the OS after a
spike; a `shrink_to_fit` on an idle path could, if that ever matters.

## Tradeoffs and known limitations

- **Inode stability across rename.** A path-derived inode changes if the file is
  renamed. The Go mount keeps the inode fixed across a rename by pinning
  path↔inode in its maps (`MovePath`); a pure hash cannot. The FUSE `rename`
  upcall is not yet implemented here, so nothing regresses today; when it lands
  it will need a small pin/override map for renamed (and collided) inodes,
  reintroducing a *bounded* forward index only for those.
- **Hash collisions.** Two distinct paths can hash to the same inode
  (~`n²/2⁶⁵`; negligible at our scale). `get_or_alloc` logs a warning when it
  sees one but does not resolve it — the second path would alias the first. A
  future probe-on-collision would live in the override map above. `ino_for` also
  nudges a hash of `0` (an invalid inode) or `1` (root) off their values.
- **Hardlinks.** A single inode mapping one path assumes no hardlinks; the
  current daemon already gives each path its own inode. True hardlink support
  (one inode, many paths) would make `Node.path` a set and is out of scope here.

## Not done (deferred)

Directory readdir-cache state does not exist in the Rust
daemon yet. When it is added it should live in a side map keyed by directory
inode — never on the per-inode `Node` that every file shares — so file inodes
stay in the small size class.
