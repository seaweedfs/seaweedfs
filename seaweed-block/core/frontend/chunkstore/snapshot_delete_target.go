package chunkstore

import (
	"context"
	"fmt"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// SnapshotDeleteByNameIsV10 is the one route predicate of a delete by name,
// shared by the CLI and the holder's control route; it follows the HEAD's
// version, at any format level: v1.0's name-only delete on a version-0 HEAD
// (a volume that has not adopted v1.1 yet, retried as in v1.0) or an absent
// one (it refuses); an operation delete on a version-1 HEAD.
func SnapshotDeleteByNameIsV10(h layout.Head, found bool) bool {
	return !found || h.Version < layout.HeadVersion1
}

// SnapshotDeleteTarget is the admission resolver of a delete by name, shared
// by the CLI and the holder's control route: the publishing generation of
// the incarnation name holds now on a version-1 HEAD, 0 when the name is
// absent (admission then retains its refusal), and, when pin is nonzero,
// only that incarnation. A version-0 HEAD, or an unstamped incarnation, has
// no generation yet: refused retryably until a v1.1 holder's first write
// stamps it.
func SnapshotDeleteTarget(st *LayoutStore, name string, pin uint64) func(context.Context) (uint64, error) {
	return func(ctx context.Context) (uint64, error) {
		h, found, err := st.ReadHead(ctx)
		if err != nil {
			return 0, err
		}
		if !found {
			return 0, layout.ErrHeadAbsent
		}
		if h.Version != layout.HeadVersion1 {
			// Only an explicit --request-id or --gen reaches here on a
			// version-0 HEAD (a default delete by name takes v1.0's route).
			return 0, &CatalogError{Code: "snapshot_generation_unavailable", Message: "exactly-once/incarnation not available until this volume adopts v1.1 (re-attach after finalize)", Retryable: true}
		}
		target, found := h.Snapshots[name]
		if !found {
			return 0, nil
		}
		if target.Gen == 0 {
			return 0, &CatalogError{Code: "snapshot_generation_unavailable", Message: "snapshot has no publishing generation; make the first v1.1 HEAD write with a v1.1 holder first", Retryable: true}
		}
		if pin != 0 && target.Gen != pin {
			return 0, &CatalogError{Code: "snapshot_generation_mismatch", Message: fmt.Sprintf("the snapshot is %s@%d, not %s@%d (--gen)", name, target.Gen, name, pin)}
		}
		return target.Gen, nil
	}
}
