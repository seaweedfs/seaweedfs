package durable

import (
	"context"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
)

// THE STAMP OF THE CURRENT ROOT,
// after a REAL cut: the show returns the modification time on
// the entry of the record's current root object and says WHOSE CLOCK it is:
// the writer's (the holder stamps the entry it uploads, before its commit),
// not the store's. It is a read: no record write.
func TestBlock12TheShowReadsTheTimeTheImageLastChanged(t *testing.T) {
	ctx := context.Background()
	f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
	cat, ref, _, shown, _ := deadLive(t, f)
	before := sentCount(f)
	s, err := cat.ShowNamedRestore(ctx, "v1")
	if err != nil {
		t.Fatalf("the show: %v", err)
	}
	if sentCount(f) != before {
		t.Fatalf("the show sent %d record writes", sentCount(f)-before)
	}
	if s.Ref != ref || s.Head.Gen != shown.Gen || s.Head.Position != shown.Position || s.Head.Current == nil {
		t.Fatalf("the show returned %+v at generation %d, position %d; the record is %+v at %d, %d", s.Ref, s.Head.Gen, s.Head.Position, ref, shown.Gen, shown.Position)
	}
	if s.RootStampNS <= 0 {
		t.Fatalf("after a cut the show knows no time for the record's current root %s", s.Head.Current)
	}
	if text := s.RootStamp(); !strings.Contains(text, "by its writer's clock") || strings.Contains(text, "store's clock") && !strings.Contains(text, "not the store's clock") || strings.Contains(text, "not known") {
		t.Fatalf("the stamp's text: %q; want a time labelled as its writer's clock, not the store's", text)
	}
	if text := (chunkstore.NamedRestoreShow{}).RootStamp(); !strings.Contains(text, "not known") {
		t.Fatalf("no time known: %q; want it said", text)
	}
}
