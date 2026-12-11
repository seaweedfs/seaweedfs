package chunkstore

import (
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"testing"
)

func TestLostSnapshotOnlySessionPreservesOnlyAnUnchangedUnstagedView(t *testing.T) {
	for _, tc := range []struct {
		name                            string
		ordinary, payload, image, owner bool
	}{
		{name: "snapshot only"}, {name: "ordinary session", ordinary: true}, {name: "payload uploaded", payload: true}, {name: "image changed", image: true}, {name: "owner changed", owner: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := layout.Head{Gen: 4, Epoch: 1, Holder: "a", ClaimID: "claim", State: layout.StateLive, Position: 1}
			r := &LayoutRemote{session: "s", snapshotOnlySession: "s", visible: 3, ownGen: 4, seen: imageOf(base), uncommitted: tc.payload}
			if tc.ordinary {
				r.snapshotOnlySession = ""
			}
			observed := base
			observed.Gen = 5
			observed.Activity = layout.Activity{Kind: layout.ActIdle}
			if tc.image {
				observed.Position++
			}
			if tc.owner {
				observed.Holder = "b"
			}
			r.viewLocked(observed)
			want := uint64(3)
			if tc.ordinary || tc.payload || tc.image || tc.owner {
				want = 5
			}
			if r.visible != want || r.ownGen != 5 || r.session != "" || r.snapshotOnlySession != "" {
				t.Fatalf("visible=%d own=%d session=%q snapshot=%q want visible=%d", r.visible, r.ownGen, r.session, r.snapshotOnlySession, want)
			}
		})
	}
}
