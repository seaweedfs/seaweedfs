package layout

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

func TestDeleteIntentQueueFullKeepsBothWorkAndReferences(t *testing.T) {
	ctx := context.Background()
	s, first, p := deleteIntentFixture(t)
	// Two incarnations may share image bytes, but each unlink needs its own
	// retained target and a free durable slot.
	s.h.Snapshots["weekly"] = Snapshot{Root: s.h.Snapshots["daily"].Root, Gen: 5}
	r := deleteIntentReader(t, s)
	if _, err := StageSnapshotDeletePage(ctx, s, s.h.Gen, p); err != nil {
		t.Fatal(err)
	}
	if _, err := RunDeleteSnapshotWithIntent(ctx, s, s.h.Gen, first); err != nil {
		t.Fatal(err)
	}
	p.Producer, p.Generation, p.Target = "delete-weekly", s.h.Gen+1, &SnapshotTarget{Name: "weekly", Gen: 5}
	ref, err := StageSnapshotDeletePage(ctx, s, s.h.Gen, p)
	if err != nil {
		t.Fatal(err)
	}
	second := ListCursor{Ref: ref, Kind: p.Kind, Producer: p.Producer, Generation: p.Generation, Target: p.Target}
	before := s.h.clone()
	writes, updates := len(s.writes), s.updates
	if _, err := RunDeleteSnapshotWithIntent(ctx, s, s.h.Gen, second); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("want typed queue_full, got %v", err)
	}
	if !reflect.DeepEqual(*s.h, before) || s.updates != updates || len(s.writes) != writes {
		t.Fatal("full queue dropped references, replaced pending work or adopted pages")
	}
	// Draining the first slot must preserve weekly's live image. Retry then
	// atomically unlinks that exact incarnation and publishes its own work.
	if _, err := RunConsumeSnapshotDeleteIntent(ctx, s, r); err != nil {
		t.Fatal(err)
	}
	if _, err := RunDeleteSnapshotWithIntent(ctx, s, s.h.Gen, second); err != nil {
		t.Fatal(err)
	}
	if _, found := s.h.Snapshots["weekly"]; found || !sameList(s.h.List, &second) {
		t.Fatal("retry did not atomically unlink and publish")
	}
	if _, err := RunConsumeSnapshotDeleteIntent(ctx, s, r); err != nil {
		t.Fatal(err)
	}
	if s.h.List != nil {
		t.Fatal("queue did not drain")
	}
}

func TestGenericListQueueFullCannotOverwritePendingWork(t *testing.T) {
	ctx := context.Background()
	s, first, p := chainFixture(t)
	if _, err := StageListPage(ctx, s, me, "s1", p); err != nil {
		t.Fatal(err)
	}
	if _, err := RunPublishList(ctx, s, me, "s1", s.h.Gen, first); err != nil {
		t.Fatal(err)
	}
	p.Generation = s.h.Gen + 1
	p.Entries = []string{RootName{Hash: Sum([]byte("second candidate"))}.Path()}
	ref, err := StageListPage(ctx, s, me, "s1", p)
	if err != nil {
		t.Fatal(err)
	}
	second := ListCursor{Ref: ref, Kind: p.Kind, Producer: p.Producer, Generation: p.Generation}
	before, updates := s.h.clone(), s.updates
	if _, err := RunPublishList(ctx, s, me, "s1", s.h.Gen, second); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("want typed queue_full, got %v", err)
	}
	if !reflect.DeepEqual(*s.h, before) || s.updates != updates {
		t.Fatal("full queue was overwritten")
	}
	if _, err := RunPublishList(ctx, s, me, "s1", first.Generation-1, first); err != nil {
		t.Fatalf("same-list replay refused: %v", err)
	}
}
