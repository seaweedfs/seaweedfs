package layout

import (
	"context"
	"errors"
	"testing"
)

// All snapshot-removal transitions converge on DeleteSnapshot. Retention's
// additional pin check must never bypass the dependent check on that same HEAD.
func TestSnapshotWithDependentsSurvivesEveryRemovalTransition(t *testing.T) {
	for _, state := range []string{StateLive, StateDetached} {
		for _, call := range []string{"delete", "retire", "run-delete", "run-retire"} {
			t.Run(string(state)+"/"+call, func(t *testing.T) {
				h := idleHead()
				h.State = state
				rn := RootName{Hash: Sum([]byte("root"))}
				h.Current = &rn
				h.Snapshots = map[string]Snapshot{"dependent": {Root: rn, Dependents: deps(rn, "target")}}
				st := &memHead{h: &h}
				ctx := context.Background()
				var err error
				switch call {
				case "delete":
					_, _, err = h.DeleteSnapshot("dependent")
				case "retire":
					_, _, err = h.RetireSnapshot("dependent", 100)
				case "run-delete":
					_, err = RunDeleteSnapshot(ctx, st, "dependent")
				case "run-retire":
					_, err = RunRetireSnapshot(ctx, st, "dependent", 100)
				}
				if !errors.Is(err, ErrHasDependents) {
					t.Fatalf("dependent removal: %v", err)
				}
				if len(st.h.Snapshots["dependent"].Dependents) != 1 || st.h.Snapshots["dependent"].Root != rn {
					t.Fatal("dependent snapshot left HEAD")
				}
			})
		}
	}
}
