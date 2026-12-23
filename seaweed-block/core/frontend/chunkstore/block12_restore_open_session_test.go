package chunkstore

import (
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// AN OPEN SESSION OF THE DEAD HOLDER. The holder has a
// committed image, opens a session, uploads an object in it, and is gone
// before its commit: the record stays Live with the session open, and the
// object is in the store, named by no image. Then the REAL restore (the
// kernel's one write) by another copy:
//
//   - THE WRITE ENDS THE SESSION: the record's activity is idle, and the
//     image (the current root, the position) is byte for byte the one shown;
//   - the dead holder's late commit of that session loses: the record is
//     unchanged by it;
//   - the session's object is GARBAGE TO THE NEXT CLEANING: while the session
//     was open cleaning spared it; after the restore cleaning deletes it and
//     keeps every object of the image;
//   - A COLD WHOLE READ of the image, by the restored holder, equals the
//     image shown before the restore: the committed chunk and nothing of the
//     open session.
func TestARestoreEndsTheDeadHoldersOpenSession(t *testing.T) {
	ctx, ff, cat, v, r := namedVolume(t)
	poolDirs(t, ff, v)
	kept := namedPut(t, ctx, r, 3, "kept")
	if err := namedCommit(ctx, r, 1, map[uint64]*storage.ChunkRef{3: &kept}); err != nil {
		t.Fatal(err)
	}
	open := namedPut(t, ctx, r, 5, "uploaded in the open session, never committed")
	s, err := cat.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	dead, _, err := s.ReadHead(ctx)
	if err != nil || dead.State != layout.StateLive || dead.Activity.Kind != layout.ActSnap || dead.Activity.Session == "" || dead.Current == nil {
		t.Fatalf("setup: the dead holder's record %+v (%v); want Live with an open session and an image", dead, err)
	}
	// Cleaning spares the open session's object while the session is open.
	if _, err := cat.CleanNamed(ctx, v); err != nil || !objectPresent(t, cat, v, objectOf(t, open)) {
		t.Fatalf("setup: cleaning during the open session: %v, the session's object present %t; want it spared", err, objectPresent(t, cat, v, objectOf(t, open)))
	}

	// The restore.
	g, _ := dead.Birth()
	restore := layout.Restore{At: layout.At{VolumeID: dead.VolumeID, Gen: dead.Gen}, History: dead.History(), OldHolder: dead.Holder, Fenced: layout.FencedOff}
	now, err := layout.RecoverAt(ctx, s, "srv-t", layout.Endpoint{}, layout.LocalRoot{Geometry: g, ClaimID: "k-t", Fresh: true, Position: dead.Position}, restore)
	if err != nil {
		t.Fatalf("the restore over an open session: %v", err)
	}
	if now.Activity.Kind != layout.ActIdle || now.Current == nil || *now.Current != *dead.Current || now.Position != dead.Position || now.History() != dead.History()+1 {
		t.Fatalf("after the restore: activity %+v, root %v (was %v), position %d (was %d), history %d; want idle, the same image, history %d",
			now.Activity, now.Current, dead.Current, now.Position, dead.Position, now.History(), dead.History()+1)
	}
	recordNow := func() string {
		t.Helper()
		h, _, err := s.ReadHead(ctx)
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := h.Encode()
		return string(raw)
	}
	left := recordNow()

	// The dead holder's late commit of its open session.
	if err := namedCommit(ctx, r, 2, map[uint64]*storage.ChunkRef{5: &open}); err == nil {
		t.Fatal("the dead holder's commit of its open session was accepted after the restore")
	}
	if got := recordNow(); got != left {
		t.Fatalf("the dead holder's late commit changed the record:\n before %s\n after  %s", left, got)
	}

	// The next cleaning.
	if _, err := cat.CleanNamed(ctx, v); err != nil {
		t.Fatalf("cleaning after the restore: %v", err)
	}
	if objectPresent(t, cat, v, objectOf(t, open)) {
		t.Fatal("after the restore the dead holder's open-session object survives cleaning: it is not garbage")
	}
	if !objectPresent(t, cat, v, objectOf(t, kept)) {
		t.Fatal("cleaning after the restore deleted an object of the image")
	}
	if got := recordNow(); got != left {
		t.Fatal("cleaning changed the record")
	}

	// A cold whole read by the restored holder.
	cold, err := NewLayoutRemote(cat, v, layout.HolderID{Epoch: now.Epoch, Holder: "srv-t", ClaimID: "k-t"})
	if err != nil {
		t.Fatal(err)
	}
	head, err := cold.GetHead(ctx)
	if err != nil {
		t.Fatalf("the restored holder's cold read of the record: %v", err)
	}
	if len(head.Chunks) != 1 {
		t.Fatalf("the image after the restore names %d chunks; want the one committed chunk and nothing of the open session", len(head.Chunks))
	}
	ref, ok := head.Chunks[3]
	if !ok {
		t.Fatal("the image after the restore does not name the committed chunk")
	}
	if got, err := cold.Get(ctx, ref.Key); err != nil || string(got) != "kept" {
		t.Fatalf("the committed chunk read cold after the restore: %q, %v; want the image's bytes", got, err)
	}
}
