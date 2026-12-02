package layout

import (
	"bytes"
	"context"
	"errors"
	"testing"
)

// v11Commit is the HEAD step of a v1.1 holder's cut (RunCommit's
// transition without the object checks): Commit, then the v1.1 manifest
// size step, which writes HEAD version 1.
func v11Commit(t *testing.T, st *memHead, snapshot string) Head {
	t.Helper()
	me := HolderID{Holder: "srv-a", Epoch: 3, ClaimID: "k-a"}
	root := RootName{Hash: Sum([]byte("image " + snapshot))}
	h, err := runTransition(WithFormatLevel(context.Background(), 1), st, CauseCommit, func(h Head) (Head, bool, error) { // a v1.1 holder runs at level 1
		next, changed, err := h.Commit(me, "s", root, h.Position+1, snapshot, SnapshotMeta{}, StateLive)
		if err == nil && changed {
			next = next.withManifestBytes(snapshot, nil, true)
		}
		return next, changed, err
	})
	if err != nil {
		t.Fatalf("v1.1 commit: %v", err)
	}
	return h
}

func openSnapHead() Head {
	h := idleHead()
	h.State = StateLive
	h.Activity = Activity{Kind: ActSnap, Session: "s"}
	return h
}

// A snapshot a v1.1 holder's cut creates carries the generation of the
// write that published it, so it can be deleted by its captured target.
func TestV11CutPublishesASnapshotThatCanBeDeletedByItsTarget(t *testing.T) {
	h := openSnapHead()
	st := &memHead{h: &h}
	after := v11Commit(t, st, "daily")
	gen := after.Snapshots["daily"].Gen
	if after.Version != HeadVersion1 || gen != h.Gen+1 {
		t.Fatalf("the cut's snapshot: version %d gen %d, want version 1 gen %d", after.Version, gen, h.Gen+1)
	}
	if _, err := RunDeleteSnapshotAt(context.Background(), st, "daily", gen); err != nil {
		t.Fatalf("delete by target: %v", err)
	}
	if _, ok := st.h.Snapshots["daily"]; ok {
		t.Fatal("the snapshot survived its delete by target")
	}
}

// A v1.0 volume's snapshots are stamped by the first write of a v1.1
// holder (its first cut, naming no snapshot), and each can then be deleted
// by its target.
func TestV11FirstCutStampsTheLegacySnapshots(t *testing.T) {
	h := openSnapHead()
	h.Snapshots = map[string]Snapshot{"a": {Root: RootName{}}, "b": {Root: RootName{}}}
	st := &memHead{h: &h}
	after := v11Commit(t, st, "")
	for _, n := range []string{"a", "b"} {
		if g := after.Snapshots[n].Gen; g != h.Gen+1 {
			t.Fatalf("legacy snapshot %s after the first v1.1 cut: gen %d, want %d", n, g, h.Gen+1)
		}
	}
	for _, n := range []string{"a", "b"} {
		if _, err := RunDeleteSnapshotAt(context.Background(), st, n, h.Gen+1); err != nil {
			t.Fatalf("delete legacy %s by target: %v", n, err)
		}
	}
	if len(st.h.Snapshots) != 0 {
		t.Fatalf("legacy snapshots left: %v", st.h.Snapshots)
	}
}

// The write check refuses a version-1 HEAD with an unstamped snapshot,
// while a read of one (written before stamping) still decodes, and the next
// write through runTransition stamps it instead of failing.
func TestVersion1UnstampedSnapshotIsRefusedOnWriteOnly(t *testing.T) {
	h := idleHead()
	h.State = StateLive
	h.Version = HeadVersion1
	h.Snapshots = map[string]Snapshot{"old": {Root: RootName{}}}
	if err := h.checkWrite(); !errors.Is(err, ErrMalformed) {
		t.Fatalf("write check on a version-1 HEAD with gen 0: %v, want ErrMalformed", err)
	}
	raw, err := h.Encode()
	if err != nil {
		t.Fatalf("encode (the read path's check): %v", err)
	}
	decoded, err := DecodeHead(raw, h.Gen, h.VolumeID)
	if err != nil || decoded.Snapshots["old"].Gen != 0 {
		t.Fatalf("decode of a version-1 HEAD written before stamping: %v", err)
	}
	again, err := decoded.Encode()
	if err != nil || !bytes.Equal(again, raw) {
		t.Fatalf("re-encode changed or refused: %v", err)
	}
	st := &memHead{h: &decoded}
	next, err := runTransition(context.Background(), st, CauseSnapshotRetire, func(h Head) (Head, bool, error) {
		n := h.clone()
		n.Position++ // any change
		return n, true, nil
	})
	if err != nil || next.Snapshots["old"].Gen != h.Gen+1 || st.h.Snapshots["old"].Gen != h.Gen+1 {
		t.Fatalf("the next write: %v; gen %d stored %d, want %d", err, next.Snapshots["old"].Gen, st.h.Snapshots["old"].Gen, h.Gen+1)
	}
	// A version-0 HEAD keeps gen 0: stamping is a v1.1 field.
	legacy := idleHead()
	legacy.Snapshots = map[string]Snapshot{"old": {Root: RootName{}}}
	if out, err := legacy.stampedForWrite(legacy.Gen); err != nil || out.Snapshots["old"].Gen != 0 || legacy.checkWrite() != nil {
		t.Fatalf("version 0 stamped or refused: %+v %v", out.Snapshots["old"], err)
	}
	exhausted := h.clone()
	exhausted.Gen = ^uint64(0)
	if _, err := exhausted.stampedForWrite(exhausted.Gen); err != ErrHeadGenerationExhausted {
		t.Fatalf("exhaustion: %v", err)
	}
}
