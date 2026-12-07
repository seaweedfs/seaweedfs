package layout

import (
	"context"
	"errors"
	"testing"
)

// ListSlotRefusal calls an intent stuck only while HEAD, read again after
// the page's not-found answer, still names it at the same generation. An
// absent HEAD, or one that moved, is no proof: the answer is ErrBusy, and
// nothing is written.
func TestListSlotRefusalNeedsHeadToStillNameTheIntent(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name  string
		after func(s *chainStore)
		want  error
	}{
		{"HEAD unchanged", func(*chainStore) {}, ErrIntentPageGone},
		{"HEAD absent on the second read", func(s *chainStore) { s.memHead.h = nil }, ErrBusy},
		{"HEAD moved", func(s *chainStore) { s.memHead.h.Gen++ }, ErrBusy},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, c, _ := deleteIntentFixture(t) // the intent's page is never staged
			s.h.List = &c
			h, _, err := s.ReadHead(ctx)
			if err != nil {
				t.Fatal(err)
			}
			s.afterRead = nil
			tc.after(s)
			updates := s.updates
			if err := ListSlotRefusal(ctx, s, h); !errors.Is(err, tc.want) || errors.Is(err, ErrIntentPageGone) != (tc.want == ErrIntentPageGone) {
				t.Fatalf("ListSlotRefusal: %v, want %v", err, tc.want)
			}
			if s.updates != updates {
				t.Fatal("ListSlotRefusal wrote HEAD")
			}
		})
	}
}
