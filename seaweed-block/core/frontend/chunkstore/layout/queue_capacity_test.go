package layout

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"testing"
)

// Copy bytes as well as metadata: retaining object pointers would let an
// in-place mutation change both the observed state and the expected value.
func queueObjectSnapshot(s *chainStore) map[string]memObject {
	out := make(map[string]memObject, len(s.objs))
	for name, o := range s.objs {
		out[name] = memObject{data: append([]byte(nil), o.data...), meta: o.meta}
	}
	return out
}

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
	weekly := before.Snapshots["weekly"]
	shared := queueObjectSnapshot(s)
	if _, err := RunConsumeSnapshotDeleteIntent(ctx, s, r); err != nil {
		t.Fatal(err)
	}
	if got, found := s.h.Snapshots["weekly"]; !found || !reflect.DeepEqual(got, weekly) {
		t.Fatalf("first drain changed the retained weekly incarnation: got=%+v want=%+v", got, weekly)
	}
	// The page names the shared root, its segment and payload. Check all of
	// them now, before weekly is unlinked and reclamation becomes permitted.
	for _, rel := range p.Entries {
		want, found := shared[s.full(rel)]
		got, present := s.objs[s.full(rel)]
		if !found || !present || !bytes.Equal(got.data, want.data) || got.meta != want.meta {
			t.Fatalf("first drain changed weekly's shared image object %s", rel)
		}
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
	objects, writes := queueObjectSnapshot(s), append([]string(nil), s.writes...)
	if _, err := RunPublishList(ctx, s, me, "s1", s.h.Gen, second); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("want typed queue_full, got %v", err)
	}
	if !reflect.DeepEqual(*s.h, before) || s.updates != updates {
		t.Fatal("full queue was overwritten")
	}
	if !reflect.DeepEqual(queueObjectSnapshot(s), objects) || !reflect.DeepEqual(s.writes, writes) {
		t.Fatal("generic full-slot refusal mutated objects or attempted an object write")
	}
	if _, err := RunPublishList(ctx, s, me, "s1", first.Generation-1, first); err != nil {
		t.Fatalf("same-list replay refused: %v", err)
	}
}
