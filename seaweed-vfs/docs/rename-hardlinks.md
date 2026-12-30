# seaweed-vfs rename + hardlinks — design

**Status:** implemented. `sw-fuse` serves the FUSE `rename` and `link`
upcalls, and shows every file under the number stored with it. Builds on the
forget-bounded map from `docs/inode-map-memory.md`.

## Why the reverse-only map is not enough

The memory work made inodes a pure function of the path
(`inode = hash(path)`) and dropped the forward `path → inode` index, because
every inode could be recomputed. Rename and hard links break that premise:

- **rename** must keep the file's inode number (POSIX: `st_ino` is stable across
  a move), but `hash(old_path) != hash(new_path)`.
- **hard links** are one inode with several names, so the links must *share* an
  inode — `hash(path_a) != hash(path_b)`.

Identity therefore can't be derived from the current path. As that design
note anticipated, this reintroduces a forward index — still bounded by `forget`,
so the memory win against *unbounded* growth is preserved.

## Identity

The inode is the number stored with the entry (`attributes.inode`): the filer
gives every file and directory one, a rename keeps it, and the names of a
hard-linked file share it. All mounts of a filer show the same number, and so
does the mount after a restart. `sw_client::shown_inode` reads it, and computes
the filer's own fallback (a hash of the path and creation time) for an entry
stored before entries had one. What this mount creates, it numbers itself.

A number tells files apart. When a name turns out to hold another file, the old
inode loses that name instead of silently becoming the new file.

Two files can carry one number, when a tree was copied into another bucket with
its attributes. A mount of both shows the second under the next free number.

## The map

```
path2inode: HashMap<String, u64>          // forward: rename-stable source of truth
inode2paths: HashMap<u64, Node>           // reverse: a referenced inode's live names
struct Node { paths: Vec<String>, nlookup: u64, file: u64 } // file: its stored number
```

- `lookup(path, file, is_link)` — the inode of the entry just looked up, taking
  the name from another file that had it, and counting one kernel lookup.
- `reference(inode, path, file)` — record both directions and count one lookup.
  A hard link adds another path to the same inode's `Node`.
- `get_inode(path)` — forward lookup (no allocation): used for `..`, rename, and
  metadata-follower invalidation.
- `path(inode)` — a current path for the inode (for the inode-addressed
  upcalls); any live name serves the content ops.
- `move_path(old, new)` — rename: re-key `old → new` under the **same** inode,
  evicting an overwritten target. The inode never changes.
- `follow_move(old, new, file)` — a rename by another client, from the metadata
  events: the inode moves along if the name still holds that file.
- `remove_path(path)` — unlink: drop just this name; the inode and its siblings
  survive until `forget`.
- `forget(inode, n)` — release at zero, clearing both directions.

The forward map makes the hard cases trivial: `..` and invalidation are forward
lookups; unlinking one link of a file removes only that name (the inode lives on
for its siblings); rename re-keys without touching the inode.

## rename

`AtomicRenameEntry` on the filer (already wired in `sw-client`), then
`move_path(old, new)` on the map. Only flag-less rename is supported;
`RENAME_EXCHANGE` / `RENAME_NOREPLACE` return `ENOSYS`. The inode is preserved,
so a process holding the file open keeps reading it after the move. A move from
one bucket to another is `EXDEV`, as the filer refuses it: `mv` then copies.

A renamed directory carries its referenced descendants: `move_path` re-keys
every `source/x` to `target/x`, keeping their inodes, so an already-open child
stays resolvable at its new path (the kernel reparents the child dentries
without re-looking them up).

## link

One call, `LinkEntry`: the filer makes the `HardLinkId`, counts the names and
writes both entries, so links and unlinks by several clients at once all count.
The new name joins the
source's inode. A link into another bucket is `EXDEV`.

`nlink` comes from `hard_link_counter` (already surfaced by `entry_to_attr`).

## Tradeoffs

- **Forward index returns.** Per resident inode the path is stored twice (a
  forward key and a reverse name), versus once before — but still bounded by the
  kernel working set via `forget`, not by every inode ever touched.
- **Rename flags** `EXCHANGE`/`NOREPLACE` and cross-name **write coherence** of
  hard links (shared content is the filer's concern) are out of scope here.
