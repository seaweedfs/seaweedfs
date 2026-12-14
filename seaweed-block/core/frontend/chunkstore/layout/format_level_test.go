package layout

import (
	"context"
	"errors"
	"testing"
)

// The one guard on the HEAD write path: below format level 1 no writer
// raises HEAD from version 0 to version 1, whichever writer tries (a v1.1
// commit, the legacy snapshot stamp); at level 1 the same writes land. A
// HEAD already at version 1 stays writable at level 0 (a version never goes
// down), and a ctx with no level runs at level 0.
func TestNoHeadWriteRaisesTheVersionBelowFormatLevelOne(t *testing.T) {
	me := HolderID{Holder: "srv-a", Epoch: 3, ClaimID: "k-a"}
	writers := map[string]func(Head) (Head, bool, error){
		"a v1.1 commit": func(h Head) (Head, bool, error) {
			next, changed, err := h.Commit(me, "s", RootName{Hash: Sum([]byte("image"))}, h.Position+1, "", SnapshotMeta{}, StateLive)
			if err == nil && changed {
				next = next.withManifestBytes("", nil, true)
			}
			return next, changed, err
		},
		"the legacy snapshot stamp": func(h Head) (Head, bool, error) { return h.StampSnapshotGenerations() },
	}
	for name, write := range writers {
		t.Run(name, func(t *testing.T) {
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
				h.Snapshots = map[string]Snapshot{"old": {Root: RootName{}}}
				st := &memHead{h: &h}
				next, err := runTransition(tc.ctx, st, CauseCommit, write)
				if !errors.Is(err, tc.want) {
					t.Fatalf("at level %d: %v, want %v", FormatLevelOf(tc.ctx), err, tc.want)
				}
				if tc.want != nil && (st.updates != 0 || st.h.Version != 0) {
					t.Fatalf("a refused write reached the store: %d updates, HEAD version %d", st.updates, st.h.Version)
				}
				if tc.want == nil && next.Version != HeadVersion1 {
					t.Fatalf("at level 1: version %d, want 1", next.Version)
				}
			}
		})
	}
	t.Run("a version-1 HEAD at level 0", func(t *testing.T) {
		h := idleHead()
		h.State = StateLive
		h.Version = HeadVersion1
		st := &memHead{h: &h}
		if _, err := runTransition(context.Background(), st, CauseSnapshotRetire, func(h Head) (Head, bool, error) {
			n := h.clone()
			n.Position++
			return n, true, nil
		}); err != nil {
			t.Fatalf("a write keeping HEAD at version 1 at level 0: %v, want it to land", err)
		}
	})
}
