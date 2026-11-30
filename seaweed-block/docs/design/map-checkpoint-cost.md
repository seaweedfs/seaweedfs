# Map checkpoint cost boundary

| Format | Checkpoint cost | Bound and lifetime |
|---|---|---|
| Format 1 | O(S): flat leaf-reference root is serialized and hashed at each publication | S <= 256 GiB; transient until first attach upgrades the store after the coverage format is declared |
| Format 2 | Target: copy/validate changed pages and rebuild their bounded-fanout ancestor paths | 1 TiB changed-page work controls and whole-store stop below 10 s; implementation and native qualification pending |

The format-1 row requires admission at every creation entry point, not only at the master. `TestReleaseStoreCreatorAppliesTheGeometryCapBeforeIO` currently exposes that the direct release store API checks the format capacity instead of the release creation cap. Its ownership hook stops a broken creation before truncate/allocation. The lab size override remains a separate format-creation contract; that test does not claim to qualify it.

No additional v1.1 user capacity limit is specified here. The format-1 bound describes the old-format transition; a declared format-2 create/attach must own the large-volume path. The draft-format activation gate remains independent of checkpoint optimization.