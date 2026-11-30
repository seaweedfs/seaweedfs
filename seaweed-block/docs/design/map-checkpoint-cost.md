# Map checkpoint cost boundary

| Format | Checkpoint cost | Bound and lifetime |
|---|---|---|
| Format 1 | O(S): flat leaf-reference root is serialized and hashed at each publication | S <= 256 GiB; transient until first attach upgrades the store after the coverage format is declared |
| Format 2 | Target: copy/validate changed pages and rebuild their bounded-fanout ancestor paths | 1 TiB changed-page work controls and whole-store stop below 10 s; implementation and native qualification pending |

The format-1 bound applies to serving and map-checkpoint publication. A store created above 256 GiB starts unmarked and empty. Its first open must complete the upgrade before any I/O: record pages, then both synced descriptor slots carrying the attach epoch, then the record header. It must never serve or publish a format-1 map checkpoint. Creation must perform O(1) map work. No marked epoch-zero state or separate initial-format path is introduced.

Until the coverage format is declared, release user-facing creates above 256 GiB remain refused; the lab build retains its existing size override. This is not an additional v1.1 user capacity limit. The draft-format activation gate remains independent of checkpoint optimization.

The constant-work empty representation is not implemented or qualified by this draft. Current production open requires a valid immutable map root, and format 1 has no virtual-empty leaf references. Missing or corrupt map metadata must keep refusing; it cannot stand for a new empty store. Creation and first-open controls await a reviewed encoding compatible with that rule. The obsolete test requiring every direct store create above 256 GiB to refuse has been removed: it did not express this boundary.
