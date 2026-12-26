package layout

import (
	"context"
	"errors"
	"testing"
)

// A published record is refused by the
// opening as FINAL before any write, like a deleting one: neither a claim nor
// a restart is attempted on it.
func TestStartRefusesAPublishedRecord(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		name  string
		line  HolderID
		local LocalRoot
	}{
		{"claim (a fresh copy)", HolderID{Epoch: 3, Holder: "srv-x"}, LocalRoot{ClaimID: "k-x", Fresh: true, CanStartFrom: anyStart}},
		{"restart (the last holder's copy)", HolderID{Epoch: 2, Holder: "srv-w"}, LocalRoot{ClaimID: "k-w"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			st := writtenDetached(t, "img")
			before := *st.h
			if _, err := RunPublish(ctx, st, before.VolumeID, before.Gen); err != nil {
				t.Fatal(err)
			}
			v, _, err := st.ReadVolumeRecord(ctx)
			if err != nil {
				t.Fatal(err)
			}
			c.local.Geometry = v.Geometry
			writes := st.updates
			// A published record is
			// born (named), so Start refuses it by the guard at its read;
			// StartAt's own test asserts ErrPublished.
			_, err = Start(ctx, st, &fakeLease{ended: true}, c.line, c.local)
			if !errors.Is(err, ErrNamedNeedsStartAt) {
				t.Fatalf("Start on a published (born) record: %v; want ErrNamedNeedsStartAt", err)
			}
			if st.updates != writes {
				t.Fatalf("Start wrote a published record %d times", st.updates-writes)
			}
		})
	}
}
