package layout

import (
	"context"
	"errors"
	"testing"
)

// guardedMemHead is a memHead whose store carries the snapshot-operation
// receipt guard (it admits every transition): the writes that bind an
// operation reach the format guard and the store as on a real store.
type guardedMemHead struct{ *memHead }

func (guardedMemHead) GuardSnapshotOperations(context.Context, Head, Head) error { return nil }

// The snapshot-operation writer that may raise HEAD from version 0 (a
// commit binding a create operation, the op-record mutation of the HEAD)
// passes the one shared format guard: below level 1 it is refused typed and
// writes nothing; at level 1 it lands at version 1.
func TestASnapshotOperationCommitPassesTheFormatGuard(t *testing.T) {
	me := HolderID{Holder: "srv-a", Epoch: 3, ClaimID: "k-a"}
	meta := SnapshotMeta{Operation: &SnapshotOperationBinding{ID: "create", Instance: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", Owner: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", Sequence: 1, Fingerprint: "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}}
	for _, tc := range []struct {
		ctx  context.Context
		want error
	}{
		{context.Background(), ErrFormatLevelBelowHeadVersion},
		{WithFormatLevel(context.Background(), 0), ErrFormatLevelBelowHeadVersion},
		{WithFormatLevel(context.Background(), 1), nil},
	} {
		h := idleHead()
		h.State = StateLive
		h.Activity = Activity{Kind: ActSnap, Session: "s"}
		mem := &memHead{h: &h}
		next, err := runTransition(tc.ctx, guardedMemHead{mem}, CauseCommit, func(h Head) (Head, bool, error) {
			next, changed, err := h.Commit(me, "s", RootName{Hash: Sum([]byte("image"))}, h.Position+1, "daily", meta, StateLive)
			if err == nil && changed {
				next = next.withManifestBytes("", nil, true)
			}
			return next, changed, err
		})
		if !errors.Is(err, tc.want) {
			t.Fatalf("at level %d: %v, want %v", FormatLevelOf(tc.ctx), err, tc.want)
		}
		if tc.want != nil && (mem.updates != 0 || mem.h.Version != 0) {
			t.Fatalf("a refused operation commit reached the store: %d updates, HEAD version %d", mem.updates, mem.h.Version)
		}
		if tc.want == nil && (next.Version != HeadVersion1 || next.Snapshots["daily"].Meta.Operation == nil) {
			t.Fatalf("at level 1: %+v, want a version-1 HEAD binding the operation", next)
		}
	}
}
