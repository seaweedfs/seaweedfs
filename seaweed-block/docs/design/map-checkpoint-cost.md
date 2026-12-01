# Map checkpoint cost boundary

| Format | Checkpoint cost | Bound and lifetime |
|---|---|---|
| Format 1 | O(S): flat leaf-reference root is serialized and hashed at each publication | S <= 256 GiB; transient until first attach upgrades the store after the coverage format is declared |
| Format 2 | Target: copy/validate changed pages and rebuild their bounded-fanout ancestor paths | 1 TiB changed-page work controls and whole-store stop below 10 s; implementation and native qualification pending |

The format-1 checkpoint bound excludes the initial creation publication. Creation uses the existing format-1 map over all chunks, each Unknown: prepare generation 1 at position 0, write the descriptor, then sync. This is O(S) map work once, with a few bytes per chunk. A store created above 256 GiB starts unmarked and empty. Its first open must complete the upgrade before any serving I/O: record pages, then both synced descriptor slots carrying the attach epoch, then the record header. It must never serve or publish a format-1 map checkpoint after create. No marked epoch-zero state or separate initial-format path is introduced.

| Operation | Local I/O cost | Status |
|---|---|---|
| Create: initial all-Unknown map | O(S) once, including leaf pages and the flat reference root | Existing durable empty representation; constant-work creation is not required |

Until the coverage format is declared, release user-facing creates above 256 GiB remain refused; the lab build retains its existing size override. This is not an additional v1.1 user capacity limit. The draft-format activation gate remains independent of checkpoint optimization.

Production open continues to require the valid immutable root created above. Missing or corrupt map metadata must keep refusing; it cannot stand for a new empty store. No encoding prerequisite remains. The required creation/first-open regression is that a store above 256 GiB never publishes a format-1 map checkpoint after create; that control and its native qualification remain pending in this draft. The obsolete test requiring every direct store create above 256 GiB to refuse has been removed: it did not express this boundary.

Candidate entries now use immutable leaf pages with shared bounded-fanout paths. A one-page change in the map preparer allocates 877,480 bytes at 1 TiB in the Windows Go1.25.6 control (previously 7,164,632). This is a candidate-copy result, not end-to-end checkpoint complexity: live capture now freezes a COW entry tree in O(1), and immutable input validation skips unchanged subtrees. The 64-MiB owned-store capture control allocates 15,592 bytes instead of 413,048, with no full entry-page scan. All live writes update the flat read vector and its COW view through one private container. A candidate retains its captured version through later writes, abandonment, publication and recovery. The selected published root remains the durable baseline; preparation alone retires nothing. Full page comparison, reference-tree scans and extent live-set rebuilds remain O(S). Incremental pins, typed phases, resource-grid cells and native stop qualification are still pending. No V10 completion claim.
