package chunkstore

import (
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// A session's generation is read from its name s-<g>, g >= 1, written
// canonically; any other name is an error, never a default 0 (0 would name
// the unnamed form, or the birth's empty image for an empty root).
func TestSessionGenIsAnErrorNeverADefault(t *testing.T) {
	for s, want := range map[string]uint64{"s-1": 1, "s-42": 42} {
		if g, err := sessionGen(s); err != nil || g != want {
			t.Fatalf("sessionGen(%q) = %d, %v; want %d", s, g, err, want)
		}
	}
	for _, s := range []string{"", "s-", "s-0", "s-00", "s-01", "s-x", "x-3", "c-3", "s3", "s-+3", "s-18446744073709551616"} {
		if g, err := sessionGen(s); !errors.Is(err, layout.ErrMalformed) || g != 0 {
			t.Fatalf("sessionGen(%q) = %d, %v; want ErrMalformed", s, g, err)
		}
	}
}

// Cleaning a record whose open session's name is malformed refuses and
// deletes nothing: it cannot tell the open session's objects apart, and
// reading the name as generation 0 would delete them.
func TestCleanNamedRefusesAMalformedOpenSession(t *testing.T) {
	ctx, ff, cat, v, r := namedVolume(t)
	poolDirs(t, ff, v)
	z := objectOf(t, namedPut(t, ctx, r, 3, "open"))
	h, _, err := cat.ReadHead(ctx, v)
	if err != nil || h.Activity.Kind != layout.ActSnap {
		t.Fatalf("fixture: %v %+v; want an open session", err, h.Activity)
	}
	h.Activity.Session = "s-x"
	plantRecordAt(t, ff, "/blocks/names", v.Name, h, h.Gen+1)
	ff.mu.Lock()
	deletes := ff.deletes
	ff.mu.Unlock()
	_, err = cat.CleanNamed(ctx, v)
	ff.mu.Lock()
	deleted := ff.deletes - deletes
	ff.mu.Unlock()
	// The cause is visible: the maintenance log line prints this error
	// (cmd/blockvolume chunk_maintenance.go, clean=named ... err=).
	if !errors.Is(err, ErrCleanUnreadable) || !strings.Contains(err.Error(), `open session: `) || !strings.Contains(err.Error(), `"s-x" names no generation`) || deleted != 0 || !objectPresent(t, cat, v, z) {
		t.Fatalf("clean of a malformed open session: %v, %d deletes, upload present %t; want ErrCleanUnreadable, none", err, deleted, objectPresent(t, cat, v, z))
	}
}

// The one named exception: ChunkKey keeps its string signature, and with no
// open session it spells the generation-0 (unnamed) form; that key never
// reaches a write: the upload refuses it (PutPaced's named/non-zero gate)
// before any object is created.
func TestAGenerationZeroKeyNeverReachesAWrite(t *testing.T) {
	ctx, ff, _, _, r := namedVolume(t)
	b := []byte("no session")
	key := r.ChunkKey(5, layout.Sum(b))
	if ref, err := ParseLayoutKey(key); err != nil || ref.Chunk.SessionGen != 0 {
		t.Fatalf("premise: key %q with no open session: %+v %v; want generation 0", key, ref, err)
	}
	w := &recordWrites{}
	w.install(ff)
	if err := r.Put(ctx, key, b); err == nil {
		t.Fatal("a generation-0 key was uploaded on an object-named volume")
	}
	if _, creates := w.counts(); creates != 0 {
		t.Fatalf("a refused generation-0 upload created %d objects", creates)
	}
}

// A malformed session (here a non-canonical alias of a real generation)
// writes NO segment and NO root: the generation is refused where it is
// computed, before the plan, so the plan's unnamed branch never runs on a
// named volume.
func TestAMalformedSessionWritesNoSegmentAndNoRoot(t *testing.T) {
	ctx, ff, cat, v, r := namedVolume(t)
	poolDirs(t, ff, v)
	a := namedPut(t, ctx, r, 1, "a") // opens s-<g>
	r.mu.Lock()
	g, err := sessionGen(r.session)
	r.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	before, _, err := cat.ReadHead(ctx, v)
	if err != nil {
		t.Fatal(err)
	}
	w := &recordWrites{}
	w.install(ff)
	for _, bad := range []string{"s-0" + strconv.FormatUint(g, 10), "s-x"} {
		r.mu.Lock()
		r.session = bad
		err := r.writeDeltaRootLocked(ctx, layout.CommitPlan{})
		r.mu.Unlock()
		if !errors.Is(err, layout.ErrMalformed) {
			t.Fatalf("root write in session %q: %v; want ErrMalformed", bad, err)
		}
		r.mu.Lock()
		r.session = bad
		r.mu.Unlock()
		if err := namedCommit(ctx, r, 1, map[uint64]*storage.ChunkRef{1: &a}); err == nil {
			t.Fatalf("commit in session %q succeeded", bad)
		}
	}
	if heads, creates := w.counts(); creates != 0 {
		t.Fatalf("malformed sessions created %d objects (%d record writes); want none", creates, heads)
	}
	h, _, err := cat.ReadHead(ctx, v)
	if err != nil || h.Current == nil || *h.Current != *before.Current || h.Position != before.Position {
		t.Fatalf("HEAD moved under a malformed session: %v %+v", err, h)
	}
}
