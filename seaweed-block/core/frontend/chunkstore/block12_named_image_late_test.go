package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"strconv"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// A LATE RECORD WRITE OF THE FORMER HOLDER, ARRIVING
// AFTER THE PUBLISH, IS REFUSED. Every record write the holder ever sent
// (its begins, its commit, its detach) is sent AGAIN, byte for byte with its
// own precondition, after the publish landed: each is refused by the
// conditional write and the record's bytes do not change. The holder's layer,
// still open, cuts and detaches again: refused or nothing sent, the record's
// bytes unchanged. The image then reads whole from the store alone.
func TestBlock12ALateWriteOfTheFormerHolderAfterThePublishIsRefused(t *testing.T) {
	ctx := context.Background()
	lh, s, l, r := namedLayerHost(t)
	defer s.Close()
	defer l.Close()
	record := "/blocks/" + layout.NamedRecordDir + "/" + lh.v.Name
	type sent struct {
		e   *filerpb.Entry
		gen uint64 // the generation the write was prepared on
	}
	var writes []sent
	lh.ff.sentUpdate = func(p string, e *filerpb.Entry) error {
		if p == record {
			g, _ := strconv.ParseUint(string(e.Extended[layoutGen]), 10, 64)
			writes = append(writes, sent{proto.Clone(e).(*filerpb.Entry), g - 1})
		}
		return nil
	}
	unbind := r.BindHead(lh.head())
	writeSync(t, s, map[uint32][]byte{lrChunkBlocks + 1: block(0x51)})
	cutUntilDone(t, l)
	if _, err := l.Detach(ctx); err != nil {
		t.Fatal(err)
	}
	unbind()
	lh.ff.sentUpdate = nil
	det := lh.head()
	if len(writes) < 3 || det.State != layout.StateDetached {
		t.Fatalf("fixture: the holder sent %d record writes and left the record %q; want its begin, commit and detach at least, Detached", len(writes), det.State)
	}
	img, err := lh.cat.PublishNamed(ctx, lh.v, layout.At{VolumeID: lh.v.ID, Gen: det.Gen})
	if err != nil {
		t.Fatalf("the publish: %v", err)
	}
	want := coldChunk(t, lh.cat, lh.v, img, 1)
	published := lh.recordBytes()

	for i, w := range writes {
		err := lh.ff.UpdateEntry(ctx, "/blocks/"+layout.NamedRecordDir, w.e, map[string][]byte{
			layoutGen: []byte(strconv.FormatUint(w.gen, 10)), layoutVolume: []byte(lh.v.ID.String())})
		if !errors.Is(err, ErrPrecondition) {
			t.Fatalf("the holder's record write %d of %d (prepared on generation %d), sent again after the publish: %v; want refused by its precondition", i+1, len(writes), w.gen, err)
		}
		if !bytes.Equal(lh.recordBytes(), published) {
			t.Fatalf("the holder's late record write %d changed the published record", i+1)
		}
	}
	// The same through the layout's own transitions, at the store.
	st, err := lh.cat.Store(lh.v)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateHead(ctx, det.Gen, det, layout.CauseCommit); !errors.Is(err, layout.ErrPrecondition) && !errors.Is(err, layout.ErrPublished) {
		t.Fatalf("a write prepared on the Detached record's generation, sent after the publish: %v; want refused", err)
	}
	// The former holder's layer, still open.
	if _, err := l.Cut(ctx); err == nil {
		t.Fatal("the former holder's cut after the publish answered without an error")
	}
	_, _ = l.Detach(ctx)
	if !bytes.Equal(lh.recordBytes(), published) {
		t.Fatal("the former holder's cut or detach after the publish changed the published record")
	}
	if got := coldChunk(t, lh.cat, lh.v, lh.head(), 1); len(want) == 0 || !bytes.Equal(got, want) {
		t.Fatal("the image does not read whole after the former holder's late writes")
	}
}

// THE SOURCE's CLEANING, AUTHORISED BEFORE THE
// PUBLISH, LISTS AND DELETES AFTER IT. Its garbage was derived from the
// Detached record; the publish names no new object and removes none from the
// image, so what was garbage is garbage in the image and what the image
// names was never garbage: after the late deletes a COLD read of the image
// returns its data, and every object the publish left that a root names is
// there. A cleaning STARTED on the image is refused before it lists: nothing
// is listed and nothing deleted.
func TestBlock12ACleaningAuthorisedBeforeThePublishLandsAfterIt(t *testing.T) {
	ctx := context.Background()
	lh, det := publishFixture(t)
	dir := "/blocks/" + lh.v.Dir() + "/"
	garbage := layout.NameChunk(2, []byte("an aborted upload of the source"))
	garbage.SessionGen = 2 // a session that ended in the Detached record
	poolDirs(t, lh.ff, lh.v)
	plantFile(lh.ff, dir+garbage.Path())
	before := lh.entriesUnder(dir)
	var img layout.Head
	cleanNamedAfterReadHook = func() { // the record R is read: the cleaning is authorised; nothing is listed yet
		cleanNamedAfterReadHook = nil
		var err error
		if img, err = lh.cat.PublishNamed(ctx, lh.v, layout.At{VolumeID: lh.v.ID, Gen: det.Gen}); err != nil {
			t.Errorf("the publish under the authorised cleaning: %v", err)
		}
	}
	t.Cleanup(func() { cleanNamedAfterReadHook = nil })
	res, err := lh.cat.CleanNamed(ctx, lh.v)
	if err != nil || res.RecordGen != det.Gen {
		t.Fatalf("the cleaning authorised on the Detached record: generation %d %v; want it to run on generation %d", res.RecordGen, err, det.Gen)
	}
	if img.State != layout.StatePublished || lh.head().State != layout.StatePublished {
		t.Fatalf("the publish did not land under the cleaning: %q", lh.head().State)
	}
	after := lh.entriesUnder(dir)
	if _, there := after[dir+garbage.Path()]; there || len(res.Deleted) == 0 {
		t.Fatalf("the late cleaning deleted %v; want the planted garbage gone (the deletes did land after the publish)", res.Deleted)
	}
	// What the image names: its root, that root's segments, and the chunks
	// under its own id. Each is there, unchanged; no delete named one.
	st, err := lh.cat.Store(lh.v)
	if err != nil {
		t.Fatal(err)
	}
	rd, err := layout.NewNamedReader("/blocks/"+layout.NamedObjectsDir, lh.v.ID, st.Fetch)
	if err != nil {
		t.Fatal(err)
	}
	open, err := rd.Open(ctx, *img.Current)
	if err != nil {
		t.Fatalf("a cold open of the image after the late deletes: %v", err)
	}
	named := map[string]bool{img.Current.Path(): true}
	for sh, sn := range open.Root().Segments {
		named[sn.Path()] = true
		seg, _, err := open.Segment(ctx, sh)
		if err != nil {
			t.Fatalf("a cold read of the image's segment %s after the late deletes: %v", sn, err)
		}
		for _, ref := range seg.Chunks {
			if ref.OwnerID == lh.v.ID {
				named[ref.Chunk.Path()] = true
			}
		}
	}
	if len(named) < 3 {
		t.Fatalf("the image names %d objects; want its root, a segment and a chunk at least", len(named))
	}
	for rel := range named {
		if v, was := before[dir+rel]; !was || after[dir+rel] != v {
			t.Fatalf("the late cleaning removed or changed %s, which the image names", rel)
		}
	}
	for _, rel := range res.Deleted {
		if named[rel] {
			t.Fatalf("the late cleaning reports deleting %s, which the image names", rel)
		}
	}
	if got := coldChunk(t, lh.cat, lh.v, img, 1); !bytes.Equal(got, coldChunkBytes(0x51)) {
		t.Fatal("a cold read of the image after the late deletes does not return its data")
	}
	// A cleaning started on the image: refused before it lists.
	plantFile(lh.ff, dir+garbage.Path())
	published, objects := lh.recordBytes(), lh.entriesUnder(dir)
	if _, err := lh.cat.CleanNamed(ctx, lh.v); !errors.Is(err, ErrCleanRecordState) {
		t.Fatalf("a cleaning started on the image: %v; want refused: the record is not Live or Detached", err)
	}
	if !bytes.Equal(lh.recordBytes(), published) || !sameEntries(lh.entriesUnder(dir), objects) {
		t.Fatal("a cleaning started on the image changed its record or removed an object under its id")
	}
}

// coldChunkBytes is the chunk publishFixture's one written block makes: the
// block at index 1 of chunk 1, the rest zeros.
func coldChunkBytes(fill byte) []byte {
	c := make([]byte, lrChunkBlocks*4096)
	copy(c[4096:], block(fill))
	return c
}

// publishAtFirstDelete runs do once, before the first delete it is asked for.
type publishAtFirstDelete struct {
	Filer
	do   func()
	done bool
}

func (f *publishAtFirstDelete) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	if !f.done {
		f.done = true
		f.do()
	}
	return f.Filer.DeleteEntry(ctx, dir, name, expected)
}

// imageNames is what the image img names under its own id: its root, that
// root's segments and its own chunks, read cold; and the image's chunk 1.
func imageNames(t *testing.T, lh *layoutHost, img layout.Head) (map[string]bool, []byte) {
	t.Helper()
	ctx := context.Background()
	st, err := lh.cat.Store(lh.v)
	if err != nil {
		t.Fatal(err)
	}
	rd, err := layout.NewNamedReader("/blocks/"+layout.NamedObjectsDir, lh.v.ID, st.Fetch)
	if err != nil {
		t.Fatal(err)
	}
	open, err := rd.Open(ctx, *img.Current)
	if err != nil {
		t.Fatalf("a cold open of the image: %v", err)
	}
	named := map[string]bool{img.Current.Path(): true}
	for sh, sn := range open.Root().Segments {
		named[sn.Path()] = true
		seg, _, err := open.Segment(ctx, sh)
		if err != nil {
			t.Fatalf("a cold read of the image's segment %s: %v", sn, err)
		}
		for _, ref := range seg.Chunks {
			if ref.OwnerID == lh.v.ID {
				named[ref.Chunk.Path()] = true
			}
		}
	}
	return named, coldChunk(t, lh.cat, lh.v, img, 1)
}

// THE
// SOURCE's CLEANING WHOSE VIEW IS OLDER THAN THE PUBLISH. The cleaning deletes
// by ONE predicate on the record R it read (clean_named.go): an object is
// garbage when NO ROOT OF R NAMES IT, ITS GENERATION IS AT OR BELOW R's, and
// IT IS NOT OF R's OPEN SESSION. Three positions of the publish against one
// cleaning, each ending with every object the image names present and a COLD
// read of the image returning its data:
//
//	late:    R is the Detached record; the publish lands after the cleaning's
//	         LISTING and before its FIRST DELETE.
//	bound g: R is read BEFORE THE FINAL SESSION BEGINS; the holder then
//	         writes, cuts, detaches, and the volume is published; only then
//	         the cleaning lists and deletes. The final session's objects are
//	         above R's generation: THE GENERATION BOUND keeps them.
//	open:    R is read WHILE THE FINAL SESSION IS OPEN (its commit is held in
//	         flight); the commit then lands, the holder detaches, the volume
//	         is published; then the cleaning lists and deletes. The final
//	         session's objects are at R's generation and no root of R names
//	         them: THE OPEN-SESSION BOUND keeps them.
func TestBlock12ACleaningOlderThanThePublishKeepsWhatTheImageNames(t *testing.T) {
	ctx := context.Background()
	check := func(t *testing.T, lh *layoutHost, res NamedCleanResult, before map[string]string) layout.Head {
		t.Helper()
		img := lh.head()
		if img.State != layout.StatePublished {
			t.Fatalf("the volume is %q after the cleaning; want published under it", img.State)
		}
		dir := "/blocks/" + lh.v.Dir() + "/"
		named, chunk := imageNames(t, lh, img)
		after := lh.entriesUnder(dir)
		if len(named) < 3 {
			t.Fatalf("the image names %d objects; want its root, a segment and a chunk at least", len(named))
		}
		for rel := range named {
			if _, there := after[dir+rel]; !there {
				t.Fatalf("the cleaning removed %s, which the image names", rel)
			}
		}
		for _, rel := range res.Deleted {
			if named[rel] {
				t.Fatalf("the cleaning reports deleting %s, which the image names", rel)
			}
		}
		if !bytes.Equal(chunk, coldChunkBytes(0x51)) {
			t.Fatal("a cold read of the image after the cleaning does not return its data")
		}
		return img
	}
	t.Run("late: the publish lands after the listing, before the first delete", func(t *testing.T) {
		lh, det := publishFixture(t)
		dir := "/blocks/" + lh.v.Dir() + "/"
		garbage := layout.NameChunk(2, []byte("an aborted upload of the source"))
		garbage.SessionGen = 2
		poolDirs(t, lh.ff, lh.v)
		plantFile(lh.ff, dir+garbage.Path())
		before := lh.entriesUnder(dir)
		hook := &publishAtFirstDelete{Filer: lh.ff, do: func() {
			if _, err := lh.cat.PublishNamed(ctx, lh.v, layout.At{VolumeID: lh.v.ID, Gen: det.Gen}); err != nil {
				t.Errorf("the publish before the first delete: %v", err)
			}
		}}
		cat, err := NewBCatalog(hook, lh.cat.b, "/blocks")
		if err != nil {
			t.Fatal(err)
		}
		res, err := cat.CleanNamed(ctx, lh.v)
		if err != nil || !hook.done || res.RecordGen != det.Gen || len(res.Deleted) == 0 {
			t.Fatalf("the cleaning: %v, a delete was sent %t, view generation %d, deleted %d; want it to run on the Detached record (generation %d) and delete after the publish", err, hook.done, res.RecordGen, len(res.Deleted), det.Gen)
		}
		check(t, lh, res, before)
	})
	t.Run("bound g: the view is older than the final session", func(t *testing.T) {
		lh, s, l, r := namedLayerHost(t)
		defer s.Close()
		defer l.Close()
		view := lh.head()
		before := lh.entriesUnder("/blocks/" + lh.v.Dir() + "/")
		cleanNamedAfterReadHook = func() { // R is read; nothing is listed yet
			cleanNamedAfterReadHook = nil
			unbind := r.BindHead(lh.head())
			writeSync(t, s, map[uint32][]byte{lrChunkBlocks + 1: block(0x51)})
			cutUntilDone(t, l)
			if _, err := l.Detach(ctx); err != nil {
				t.Errorf("the detach under the cleaning: %v", err)
			}
			unbind()
			det := lh.head()
			if _, err := lh.cat.PublishNamed(ctx, lh.v, layout.At{VolumeID: lh.v.ID, Gen: det.Gen}); err != nil {
				t.Errorf("the publish under the cleaning: %v", err)
			}
		}
		t.Cleanup(func() { cleanNamedAfterReadHook = nil })
		res, err := lh.cat.CleanNamed(ctx, lh.v)
		if err != nil || res.RecordGen != view.Gen {
			t.Fatalf("the cleaning: %v, view generation %d; want it to run on the record read before the final session (generation %d)", err, res.RecordGen, view.Gen)
		}
		img := check(t, lh, res, before)
		if img.Current.SessionGen <= res.RecordGen {
			t.Fatalf("the image's root is of session g%d, the view's generation is %d: the test did not put the final session above the view", img.Current.SessionGen, res.RecordGen)
		}
	})
	t.Run("open: the view shows the final session open", func(t *testing.T) {
		lh, s, l, r := namedLayerHost(t)
		defer s.Close()
		defer l.Close()
		record := "/blocks/" + layout.NamedRecordDir + "/" + lh.v.Name
		unbind := r.BindHead(lh.head())
		writeSync(t, s, map[uint32][]byte{lrChunkBlocks + 1: block(0x51)})
		held, release := make(chan struct{}), make(chan struct{})
		var seen int
		lh.ff.holdMu.Lock()
		lh.ff.holdUpdate = func(p string, _ *filerpb.Entry) {
			if p != record {
				return
			}
			lh.ff.holdMu.Lock()
			seen++
			n := seen
			lh.ff.holdMu.Unlock()
			if n == 1 {
				return // the begin
			}
			if n == 2 {
				close(held)
			}
			<-release // the commit (and any resend of it), in flight
		}
		lh.ff.holdMu.Unlock()
		cut := make(chan struct{})
		go func() {
			defer close(cut)
			cutUntilDone(t, l)
		}()
		<-held
		view := lh.head()
		if view.Activity.Kind != layout.ActSnap {
			t.Fatalf("fixture: with the cut's second record write held the record's activity is %s; want the session open", view.Activity.Kind)
		}
		before := lh.entriesUnder("/blocks/" + lh.v.Dir() + "/")
		cleanNamedAfterReadHook = func() { // R, with the session open, is read
			cleanNamedAfterReadHook = nil
			lh.ff.holdMu.Lock()
			lh.ff.holdUpdate = nil
			lh.ff.holdMu.Unlock()
			close(release)
			<-cut
			if _, err := l.Detach(ctx); err != nil {
				t.Errorf("the detach under the cleaning: %v", err)
			}
			unbind()
			det := lh.head()
			if _, err := lh.cat.PublishNamed(ctx, lh.v, layout.At{VolumeID: lh.v.ID, Gen: det.Gen}); err != nil {
				t.Errorf("the publish under the cleaning: %v", err)
			}
		}
		t.Cleanup(func() { cleanNamedAfterReadHook = nil })
		res, err := lh.cat.CleanNamed(ctx, lh.v)
		if err != nil || res.RecordGen != view.Gen {
			t.Fatalf("the cleaning: %v, view generation %d; want it to run on the record with the session open (generation %d)", err, res.RecordGen, view.Gen)
		}
		img := check(t, lh, res, before)
		// What the open-session bound alone kept: an object the image names,
		// of the view's open session (so at the view's generation or below),
		// that no root of the view names. (The image's ROOT is the detach's,
		// written after the view: the generation bound keeps that one.)
		open, err := sessionGen(view.Activity.Session)
		if err != nil {
			t.Fatal(err)
		}
		named, _ := imageNames(t, lh, img)
		kept := 0
		for rel := range named {
			if g, ok := namedObjectGen(rel); ok && g == open && g <= res.RecordGen {
				kept++
			}
		}
		if kept == 0 {
			t.Fatalf("the image names no object of the view's open session g%d (view generation %d): the open-session bound was not what kept anything", open, res.RecordGen)
		}
	})
}
