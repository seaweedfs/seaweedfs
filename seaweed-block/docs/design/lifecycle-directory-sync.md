# Lifecycle directory recovery at a filesystem boundary

Opening a volume, node or placement store first creates missing directories.
Each newly created directory entry needs its parent directory synced. The shared
`syncStoreAncestors` helper syncs ancestors on the store's filesystem, including
its mount root, and stops before the first ancestor with another device id.
The separate records-directory recovery barrier remains mandatory before any
loaded records are published or equality shortcuts become available.

Blockmaster creates all five lifecycle store directories before syncing their
parents. Successful ancestor syncs are shared across that startup only. A
failed sync is never reused: a later attempt can retry, and workspace binding
and deletion reservation Open still require a successful parent sync.
Standalone store opens walk their ancestors independently.

The product does not mount filesystems or create their mount points. A mount
point already exists when `MkdirAll` runs, so every directory it creates is below
that point and every created entry has its parent within the synced range.
When the store directory is itself the mount root, the ancestor walk syncs no
parent on another filesystem; its own recovery barrier still syncs the store.
Same-device paths continue through the filesystem root, including bind mounts.

A device lookup failure logs the failure and disables boundary detection for
the rest of that walk. The helper then syncs through the root as before. Linux
uses `stat` device ids; other platforms retain the full walk. Ancestor sync
failures keep their existing warning contract. No record-write barrier, import
syncfs selection, authority rule or persistent format changes.

One installation risk remains: a machine crash can lose a newly created mount
point's entry on its parent filesystem if that filesystem has not committed it.
The stored data remains on the unmounted filesystem. Run `sync` after creating
and mounting the state filesystem, before starting blockmaster. A state path
that is required to be mounted must not silently fall back to an empty directory
on the parent filesystem.

The optimization avoids syncing unrelated ancestor filesystems. It does not
bound waits inside the state filesystem or its records-directory recovery
barrier. The walk adds device lookups proportional to path depth; no startup
latency improvement is claimed without measurement.

`TestLifecycleStoreParentSync` covers each constructor, the same-device walk,
mount boundary, store-as-mount-root, device lookup failures and independent
coverage of every directory entry created by Open. It also retains ancestor
sync failures, relative paths, trailing separators and reopen controls.
