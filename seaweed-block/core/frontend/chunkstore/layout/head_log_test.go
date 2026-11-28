package layout

import (
	"context"
	"testing"
)

func TestHeadWriteSessionDoesNotReuseAnotherGeneration(t *testing.T) {
	ctx := context.WithValue(context.Background(), headWriteObservationKey{}, headWriteObservation{gen: 7, session: "closed"})
	for _, tc := range []struct {
		gen  uint64
		next string
		want string
	}{{7, "", "closed"}, {8, "", ""}, {7, "new", "new"}} {
		h := Head{}
		h.Activity.Session = tc.next
		if got := HeadWriteSession(ctx, tc.gen, h); got != tc.want {
			t.Fatalf("generation %d next %q: got %q, want %q", tc.gen, tc.next, got, tc.want)
		}
	}
}
