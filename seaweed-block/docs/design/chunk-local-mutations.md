# Chunk-local mutation boundary

Signatures confirmed:

```go
func (s *WALStore) ClearChunkLocal(chunk uint64) error
func (s *WALStore) MarkChunkLocal(chunk uint64) error
```

Success is immediate durable map publication, not a promise to publish at the next checkpoint. Methods take store/lifecycle locks internally; the caller must not hold stMu. Uninitialized/unrecovered coverage returns ErrChunkCoverageUnavailable. Out-of-range returns *ChunkCoverageRangeError. A publication error is not permission to drop bytes or claim durable all-local coverage.

Clear: caller establishes that the chunk equals its current HEAD reference and excludes guest writes, fills and another eviction with the existing destructive admission barrier. Caller first writes/syncs the absent record page, calls Clear, and only on success may discard bytes. Keep that barrier across the complete sequence. An older prepared map is invalidated before the local bits are cleared.

The crash window between absent record page and durable map clear retains the old bytes. The old bitmap may still say local, but those bytes have not been discarded and still equal the admitted reference. Safety does not depend on the loader overriding bitmap authority using an absent page. After the clear is durable, leftover physical bytes are harmless; their local bits are absent. A failed clear leaves bytes in place; retry/reopen is required.

Mark: caller has resolved a current fill, installed every missing extent block with local writes winning, and excluded stale fill/eviction. The store syncs the extent before persisting the all-local bitmap and returns only after the sole descriptor publisher syncs the new map tuple. Only then may a record page durably claim whole-local. A crash before successful publication repeats a fetch conservatively; it never authorizes bitmap bits over unsynced bytes. The final short chunk uses its actual block count.

Both operations preserve the chunk's LSN, checkpoint and log tail; no acknowledged write is discarded by the store boundary itself. The caller's clean-eviction admission is mandatory. Concurrent Recover is checked with the existing generation/proof and leader rules. The new methods do not write record pages or activate the draft format.

Cost limit: the current shared map preparer still copies/validates the full map per publication. This small prerequisite exposes the correct durable boundary first; The checkpoint-by-changed-pages work owns removal of the O(S) work. No proportional-cost or stop-time claim here.

