package chunkstore

import (
	"context"
	"fmt"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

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
			return 0, &CatalogError{Code: "snapshot_generation_unavailable", Message: "make the first v1.1 HEAD write with a v1.1 holder to stamp snapshot generations before operation-based deletion", Retryable: true}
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
