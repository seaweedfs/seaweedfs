package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// imageFixture is a PUBLISHED IMAGE "v" with one committed block, and the
// host it was made on.
func imageFixture(t *testing.T) (*layoutHost, layout.Head) {
	t.Helper()
	lh, det := publishFixture(t)
	img, err := lh.cat.PublishNamed(context.Background(), lh.v, layout.At{VolumeID: lh.v.ID, Gen: det.Gen})
	if err != nil {
		t.Fatalf("fixture: publish: %v", err)
	}
	return lh, img
}

// entriesUnder is every entry of the store under prefix, with its bytes.
func (h *layoutHost) entriesUnder(prefix string) map[string]string {
	h.ff.mu.Lock()
	defer h.ff.mu.Unlock()
	out := map[string]string{}
	for p, e := range h.ff.entries {
		if strings.HasPrefix(p, prefix) {
			out[p] = string(e.Content) + "|" + string(e.Extended[layoutGen])
		}
	}
	return out
}

func sameEntries(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// coldChunk reads chunk index of the named volume v's current image from
// the store alone.
func coldChunk(t *testing.T, cat *BCatalog, v VolumeRef, h layout.Head, index uint64) []byte {
	t.Helper()
	ctx := context.Background()
	st, err := cat.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	rd, err := layout.NewNamedReader("/blocks/"+layout.NamedObjectsDir, v.ID, st.Fetch)
	if err != nil {
		t.Fatal(err)
	}
	img, err := rd.Open(ctx, *h.Current)
	if err != nil {
		t.Fatalf("a cold open of %s's image %s: %v", v.Name, h.Current, err)
	}
	ref, zero, err := img.Resolve(ctx, index)
	if err != nil {
		t.Fatal(err)
	}
	if zero {
		return nil
	}
	b, err := rd.ReadRef(ctx, ref)
	if err != nil {
		t.Fatalf("a cold read of chunk %d of %s: %v", index, v.Name, err)
	}
	return b
}

// A START REFUSES A SOURCE THAT IS NOT PUBLISHED: a
// Detached volume, a Live one, a born one, no volume at all. Nothing is
// written: no record at the new name, no entry anywhere in the store.
func TestBlock12StartNamedFromRefusesASourceThatIsNotPublished(t *testing.T) {
	ctx := context.Background()
	t.Run("a Detached volume and a name with no volume", func(t *testing.T) {
		lh, _ := publishFixture(t) // Detached, idle, with an image: everything but the publish
		before := lh.entriesUnder("/")
		if _, err := lh.cat.StartNamedFrom(ctx, "w", "v"); !errors.Is(err, ErrNamedStartSource) {
			t.Fatalf("a start from a Detached volume: %v; want refused: not a published image", err)
		}
		if _, err := lh.cat.StartNamedFrom(ctx, "w", "nobody"); !errors.Is(err, layout.ErrHeadAbsent) {
			t.Fatalf("a start from a name with no volume: %v; want no such volume", err)
		}
		if !sameEntries(lh.entriesUnder("/"), before) {
			t.Fatal("a refused start wrote to the store")
		}
	})
	t.Run("a Live volume", func(t *testing.T) {
		lh, s, l, _ := namedLayerHost(t)
		defer s.Close()
		defer l.Close()
		before := lh.entriesUnder("/")
		if _, err := lh.cat.StartNamedFrom(ctx, "w", "v"); !errors.Is(err, ErrNamedStartSource) || !sameEntries(lh.entriesUnder("/"), before) {
			t.Fatalf("a start from a Live volume: %v, store changed %t; want refused, nothing written", err, !sameEntries(lh.entriesUnder("/"), before))
		}
	})
}

// A START FROM A PUBLISHED IMAGE. The new
// volume's first record is created by one exclusive create: its birth
// carries the image's id and geometry; its image is a root THIS START wrote
// under the new id; it is Detached, idle, unclaimed, at the image's
// position, with no snapshot. The image's record and everything under the
// image's id are untouched. A cold read of the new volume returns the
// image's data.
func TestBlock12StartNamedFromAPublishedImage(t *testing.T) {
	ctx := context.Background()
	lh, img := imageFixture(t)
	imageRecord := lh.recordBytes()
	imageObjects := lh.entriesUnder("/blocks/" + lh.v.Dir() + "/")
	res, err := lh.cat.StartNamedFrom(ctx, "w", "v")
	if err != nil || res.Outcome != NamedCreated {
		t.Fatalf("the start from the image: %+v %v; want CREATED", res.Outcome, err)
	}
	w, h, err := lh.cat.OpenNamed(ctx, "w")
	if err != nil {
		t.Fatal(err)
	}
	if w.ID == lh.v.ID || w.ID != res.Ref.ID || w.ID.IsZero() {
		t.Fatalf("the new volume's id %s (answered %s); want a new id, not the image's %s", w.ID, res.Ref.ID, lh.v.ID)
	}
	base, ok := h.BirthBase()
	geo, _ := h.Birth()
	imageGeo, _ := img.Birth()
	if !ok || base != lh.v.ID || geo != imageGeo {
		t.Fatalf("the born record's birth: base %s (%t), geometry %+v; want the image's id %s and geometry %+v", base, ok, geo, lh.v.ID, imageGeo)
	}
	if h.State != layout.StateDetached || h.Activity.Kind != layout.ActIdle || h.Holder != "" || h.Epoch != 0 || h.Gen != 1 || len(h.Snapshots) != 0 || h.Position != img.Position {
		t.Fatalf("the born record: state %q activity %s holder %q epoch %d generation %d snapshots %d position %d; want Detached, idle, unclaimed, generation 1, no snapshot, the image's position %d", h.State, h.Activity.Kind, h.Holder, h.Epoch, h.Gen, len(h.Snapshots), h.Position, img.Position)
	}
	if h.Current == nil || *h.Current == layout.EmptyRoot || *h.Current == *img.Current || h.Current.SessionGen != 1 {
		t.Fatalf("the born record's image %v; want a root this start wrote under the new id (generation 1), not the empty root and not the image's own root name %v", h.Current, img.Current)
	}
	if lh.entriesUnder("/blocks/" + w.Dir() + "/")["/blocks/"+w.Dir()+"/"+h.Current.Path()] == "" {
		t.Fatalf("the root %s is not an object under the new id", h.Current)
	}
	// The image: its record and every entry under its id, byte for byte.
	if !bytes.Equal(lh.recordBytes(), imageRecord) || !sameEntries(lh.entriesUnder("/blocks/"+lh.v.Dir()+"/"), imageObjects) {
		t.Fatal("the start wrote to the image: its record or an entry under its id changed")
	}
	// A cold read of the new volume = the image's data.
	want := coldChunk(t, lh.cat, lh.v, img, 1)
	got := coldChunk(t, lh.cat, w, h, 1)
	if len(want) == 0 || !bytes.Equal(got, want) {
		t.Fatalf("a cold read of the new volume's chunk 1: %d bytes; want the image's %d bytes", len(got), len(want))
	}
}

// startedObjects is every entry under ids/ that is not under the image's id:
// what starts wrote.
func (h *layoutHost) startedObjects() map[string]string {
	out := map[string]string{}
	image := "/blocks/" + h.v.Dir() + "/"
	for p, v := range h.entriesUnder("/blocks/" + layout.NamedObjectsDir + "/") {
		if !strings.HasPrefix(p, image) {
			out[p] = v
		}
	}
	return out
}

// imageUntouched fails when the image's record or any entry under its id
// differs from what was captured.
func (h *layoutHost) imageUntouched(t *testing.T, record []byte, objects map[string]string, what string) {
	t.Helper()
	if !bytes.Equal(h.recordBytes(), record) || !sameEntries(h.entriesUnder("/blocks/"+h.v.Dir()+"/"), objects) {
		t.Fatalf("%s wrote to the image: its record or an entry under its id changed", what)
	}
}

// THE ORDER. An object the start wrote under the new
// id that is not there at the read-back (each object in turn), or whose read
// does not answer, stops the call BEFORE the create: no record at the name.
func TestBlock12StartNamedFromCreatesNoRecordOverAnUnconfirmedObject(t *testing.T) {
	ctx := context.Background()
	lh, _ := imageFixture(t)
	record, objects := lh.recordBytes(), lh.entriesUnder("/blocks/"+lh.v.Dir()+"/")
	image := "/blocks/" + lh.v.Dir() + "/"
	own := func(p string) bool {
		return strings.HasPrefix(p, "/blocks/"+layout.NamedObjectsDir+"/") && !strings.HasPrefix(p, image)
	}
	// A clean run tells how many objects a start reads back.
	var reads int
	lh.ff.failLookup = func(p string) error {
		if own(p) {
			reads++
		}
		return nil
	}
	if _, err := lh.cat.StartNamedFrom(ctx, "counted", "v"); err != nil {
		t.Fatal(err)
	}
	if reads < 2 {
		t.Fatalf("a start read back %d objects; want its segment and its root at least", reads)
	}
	for _, how := range []string{"lost", "unanswered"} {
		for k := 0; k < reads; k++ {
			name := how + "-" + itoaTest(k)
			seen := 0
			lh.ff.failLookup = func(p string) error {
				if !own(p) {
					return nil
				}
				seen++
				if seen-1 != k {
					return nil
				}
				if how == "unanswered" {
					return errors.New("injected: the read does not answer")
				}
				delete(lh.ff.entries, p) // under the fake's lock: the object is gone
				return nil
			}
			_, err := lh.cat.StartNamedFrom(ctx, name, "v")
			lh.ff.failLookup = nil
			if !errors.Is(err, ErrNamedStartUnconfirmed) {
				t.Fatalf("a start whose object %d is %s: %v; want refused: not confirmed, no record created", k, how, err)
			}
			if _, _, err := lh.cat.OpenNamed(ctx, name); !errors.Is(err, layout.ErrHeadAbsent) {
				t.Fatalf("a start whose object %d is %s left a record at the name: %v", k, how, err)
			}
		}
	}
	lh.imageUntouched(t, record, objects, "a start that stopped before its create")
}

func itoaTest(n int) string { return string(rune('0' + n)) }

// THE NAME IS DECIDED AT THE ONE EXCLUSIVE
// CREATE. Two starts for ONE name, at once: one CREATED, the other answers by
// the record there, EXISTS (the same image and geometry), and the name holds
// the winner's id. Two starts from ONE image for TWO names, at once: both
// CREATED. Every start draws its own id (the plain create's source): no two
// share one and none is the image's. A name held by a plain volume answers a
// start CONFLICT, and a plain create at a started volume's name CONFLICT: the
// birth compared carries the image's id. The image is never written.
func TestBlock12StartNamedFromDecidesTheNameAtItsCreate(t *testing.T) {
	ctx := context.Background()
	lh, img := imageFixture(t)
	record, objects := lh.recordBytes(), lh.entriesUnder("/blocks/"+lh.v.Dir()+"/")
	type answer struct {
		res NamedCreateResult
		err error
	}
	race := func(names ...string) []answer {
		out := make([]answer, len(names))
		start := make(chan struct{})
		done := make(chan int, len(names))
		for i, n := range names {
			go func(i int, n string) {
				<-start
				out[i].res, out[i].err = lh.cat.StartNamedFrom(ctx, n, "v")
				done <- i
			}(i, n)
		}
		close(start)
		for range names {
			<-done
		}
		return out
	}
	ids := map[layout.VolumeID]string{lh.v.ID: "the image"}
	for round := 0; round < 8; round++ {
		name := "same-" + itoaTest(round)
		got := race(name, name)
		created, exists := 0, 0
		for _, a := range got {
			if a.err != nil {
				t.Fatalf("two starts for one name: %v", a.err)
			}
			switch a.res.Outcome {
			case NamedCreated:
				created++
			case NamedExists:
				exists++
			}
		}
		w, _, err := lh.cat.OpenNamed(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		if created != 1 || exists != 1 || got[0].res.Ref.ID != w.ID || got[1].res.Ref.ID != w.ID {
			t.Fatalf("two starts for one name: %d CREATED, %d EXISTS, answered ids %s and %s, the record's %s; want one of each, both naming the record's id", created, exists, got[0].res.Ref.ID, got[1].res.Ref.ID, w.ID)
		}
		if prev, dup := ids[w.ID]; dup {
			t.Fatalf("the id %s of %q is also %s's", w.ID, name, prev)
		}
		ids[w.ID] = name
	}
	for round := 0; round < 8; round++ {
		a, b := "left-"+itoaTest(round), "right-"+itoaTest(round)
		got := race(a, b)
		for i, n := range []string{a, b} {
			if got[i].err != nil || got[i].res.Outcome != NamedCreated {
				t.Fatalf("two starts from one image for two names: %q answered %s %v; want CREATED", n, got[i].res.Outcome, got[i].err)
			}
			w, h, err := lh.cat.OpenNamed(ctx, n)
			if err != nil {
				t.Fatal(err)
			}
			if prev, dup := ids[w.ID]; dup {
				t.Fatalf("the id %s of %q is also %s's", w.ID, n, prev)
			}
			ids[w.ID] = n
			if want, got := coldChunk(t, lh.cat, lh.v, img, 1), coldChunk(t, lh.cat, w, h, 1); len(want) == 0 || !bytes.Equal(got, want) {
				t.Fatalf("a cold read of %q does not return the image's data", n)
			}
		}
	}
	// The birth compared carries the image's id.
	geo, _ := img.Birth()
	if res, err := lh.cat.CreateNamed(ctx, "same-0", geo); !errors.Is(err, ErrNamedConflict) || res.Outcome != NamedConflict {
		t.Fatalf("a plain create at a started volume's name: %s %v; want CONFLICT", res.Outcome, err)
	}
	createNamed(t, ctx, lh.cat, "plain", geo)
	started := lh.startedObjects()
	if res, err := lh.cat.StartNamedFrom(ctx, "plain", "v"); !errors.Is(err, ErrNamedConflict) || res.Outcome != NamedConflict {
		t.Fatalf("a start at a plain volume's name: %s %v; want CONFLICT", res.Outcome, err)
	}
	// A name found taken is answered before anything is written.
	if after := lh.startedObjects(); !sameEntries(after, started) {
		t.Fatalf("a start at a name it found taken wrote objects: %d entries where %d were", len(after), len(started))
	}
	lh.imageUntouched(t, record, objects, "a start")
}

// AN INTERRUPTED START. (a) Stopped before its
// create (the create did not land): no record; the rerun draws a FRESH id and
// is CREATED; the first run's objects stay under the id no record names (the
// stated limit). (b) THE CREATE's REPLY IS LOST: a read settles it: the record
// there is this start's own (the id it drew): CREATED; or another's: this
// start is refused by that record. The id is drawn where a plain create draws
// its id. In all of it nothing is written to the image.
func TestBlock12StartNamedFromInterrupted(t *testing.T) {
	ctx := context.Background()
	lh, img := imageFixture(t)
	record, objects := lh.recordBytes(), lh.entriesUnder("/blocks/"+lh.v.Dir()+"/")
	at := func(name string) string { return "/blocks/" + layout.NamedRecordDir + "/" + name }
	var drawn []layout.VolumeID
	draw := newNamedID
	newNamedID = func() (layout.VolumeID, error) {
		id, err := draw()
		drawn = append(drawn, id)
		return id, err
	}
	t.Cleanup(func() { newNamedID = draw })

	// (a) the create is not applied.
	lh.ff.failCreate = func(p string) error {
		if p == at("w") {
			return errors.New("injected: the create did not land")
		}
		return nil
	}
	if _, err := lh.cat.StartNamedFrom(ctx, "w", "v"); err == nil {
		t.Fatal("a start whose create did not land answered without an error")
	}
	lh.ff.failCreate = nil
	if _, _, err := lh.cat.OpenNamed(ctx, "w"); !errors.Is(err, layout.ErrHeadAbsent) {
		t.Fatalf("a start whose create did not land left a record: %v", err)
	}
	first := lh.startedObjects()
	if len(drawn) != 1 || len(first) < 2 {
		t.Fatalf("the interrupted start drew %d ids and left %d objects; want one id from the plain create's source, and its segment and root", len(drawn), len(first))
	}
	for p := range first {
		if !strings.HasPrefix(p, "/blocks/"+layout.NamedObjectsDir+"/"+drawn[0].String()+"/") {
			t.Fatalf("the start wrote %s: not under the id it drew, %s", p, drawn[0])
		}
	}
	res, err := lh.cat.StartNamedFrom(ctx, "w", "v")
	if err != nil || res.Outcome != NamedCreated || len(drawn) != 2 || res.Ref.ID != drawn[1] || drawn[1] == drawn[0] {
		t.Fatalf("the rerun: %s %v, ids drawn %v, answered %s; want CREATED under a fresh id", res.Outcome, err, drawn, res.Ref.ID)
	}
	after := lh.startedObjects()
	for p, v := range first {
		if after[p] != v {
			t.Fatalf("the first run's object %s changed or went at the rerun", p)
		}
	}

	// (b) the create landed and its reply was lost: the record is this start's.
	lh.ff.failCreateAfterApply = func(p string) error {
		if p == at("x") {
			return errors.New("injected: the create's reply was lost")
		}
		return nil
	}
	res, err = lh.cat.StartNamedFrom(ctx, "x", "v")
	lh.ff.failCreateAfterApply = nil
	x, xh, oerr := lh.cat.OpenNamed(ctx, "x")
	if err != nil || oerr != nil || res.Outcome != NamedCreated || res.Ref.ID != x.ID || x.ID != drawn[2] {
		t.Fatalf("a start whose create's reply was lost: %s %v (record %v); want CREATED: the record there carries the id this start drew", res.Outcome, err, oerr)
	}
	if want, got := coldChunk(t, lh.cat, lh.v, img, 1), coldChunk(t, lh.cat, x, xh, 1); !bytes.Equal(got, want) {
		t.Fatal("the volume adopted after a lost reply does not read the image's data")
	}
	// (b) the create did not land, and ANOTHER's record is at the name when
	// this start reads: refused by that record.
	geo, _ := img.Birth()
	other := createNamed(t, ctx, lh.cat, "other", geo)
	lh.ff.failCreate = func(p string) error {
		if p != at("y") {
			return nil
		}
		e := proto.Clone(lh.ff.entries[at("other")]).(*filerpb.Entry) // under the fake's lock
		e.Name = "y"
		lh.ff.entries[p] = e
		return errors.New("injected: no answer")
	}
	res, err = lh.cat.StartNamedFrom(ctx, "y", "v")
	lh.ff.failCreate = nil
	if !errors.Is(err, ErrNamedConflict) || res.Ref.ID != other.ID {
		t.Fatalf("a start with no answer and another's record at the name: %s %v (id %s); want refused by that record (%s)", res.Outcome, err, res.Ref.ID, other.ID)
	}
	lh.imageUntouched(t, record, objects, "an interrupted start")
}

// THE TARGET NAME IS READ BEFORE ANYTHING IS
// WRITTEN. A name that holds a record answers by that record, with the plain
// create's comparison of births, and the start sends NOTHING to the store:
// EXISTS for a volume started from the same image (so a rerun of a start that
// succeeded writes nothing), CONFLICT for another birth, a refusal for a
// deleted volume's name; and a name whose record cannot be read stops the
// start. Shown with a store that REFUSES EVERY CREATE and counts them: the
// answers still come, zero creates are sent, and not an entry changes.
func TestBlock12StartNamedFromATakenNameWritesNothing(t *testing.T) {
	ctx := context.Background()
	lh, img := imageFixture(t)
	geo, _ := img.Birth()
	first, err := lh.cat.StartNamedFrom(ctx, "w", "v")
	if err != nil || first.Outcome != NamedCreated {
		t.Fatalf("fixture: the first start: %s %v", first.Outcome, err)
	}
	plain := createNamed(t, ctx, lh.cat, "plain", geo)
	gone := createNamed(t, ctx, lh.cat, "gone", geo)
	if _, err := lh.cat.DeleteNamedVolume(ctx, gone, layout.At{VolumeID: gone.ID, Gen: 1}); err != nil {
		t.Fatalf("fixture: the delete of gone: %v", err)
	}
	before, updates := lh.entriesUnder("/"), lh.ff.updates
	sends := 0
	lh.ff.failCreate = func(string) error {
		sends++
		return errors.New("injected: the store takes no write")
	}
	lh.ff.failLookup = func(p string) error {
		if p == "/blocks/"+layout.NamedRecordDir+"/unread" {
			return errors.New("injected: the read of the name does not answer")
		}
		return nil
	}
	defer func() { lh.ff.failCreate, lh.ff.failLookup = nil, nil }()

	if res, err := lh.cat.StartNamedFrom(ctx, "w", "v"); err != nil || res.Outcome != NamedExists || res.Ref.ID != first.Ref.ID || res.Ref.Base() != lh.v.ID {
		t.Fatalf("the rerun of a start that succeeded, on a store that takes no write: %s %v (id %s); want EXISTS of the volume there, %s", res.Outcome, err, res.Ref.ID, first.Ref.ID)
	}
	if res, err := lh.cat.StartNamedFrom(ctx, "plain", "v"); !errors.Is(err, ErrNamedConflict) || res.Outcome != NamedConflict || res.Ref.ID != plain.ID {
		t.Fatalf("a start at a plain volume's name: %s %v; want CONFLICT, by the record there", res.Outcome, err)
	}
	if _, err := lh.cat.StartNamedFrom(ctx, "gone", "v"); !errors.Is(err, ErrNamedDeleted) {
		t.Fatalf("a start at a deleted volume's name: %v; want refused: its record is kept", err)
	}
	if _, err := lh.cat.StartNamedFrom(ctx, "unread", "v"); err == nil || errors.Is(err, ErrNamedStartUnconfirmed) {
		t.Fatalf("a start at a name whose record cannot be read: %v; want the read's error, before anything is written", err)
	}
	if sends != 0 {
		t.Fatalf("starts at taken or unreadable names sent %d creates to the store; want none", sends)
	}
	if !sameEntries(lh.entriesUnder("/"), before) || lh.ff.updates != updates {
		t.Fatal("a start at a taken or unreadable name changed the store")
	}
}

// THE NEW VOLUME's ID IS NEVER ONE THAT EXISTS.
// The id is drawn where a plain create draws its own (16 bytes of the
// system's random source). A start writes objects under its id before a
// record names it, so it checks the id it drew before its first write: an id
// that has anything under ids/<id>/, or that a record under names/ carries,
// is refused and NOTHING IS WRITTEN, under that id or anywhere. Shown by
// making the draw return, in turn: the image's own id (objects and a
// record); a plain volume's id (a record, no object yet); the id of an
// interrupted start (objects, no record). A fresh draw then starts.
func TestBlock12StartNamedFromRefusesADrawnIDInUse(t *testing.T) {
	ctx := context.Background()
	lh, img := imageFixture(t)
	geo, _ := img.Birth()
	plain := createNamed(t, ctx, lh.cat, "plain", geo)
	// An interrupted start: its objects under an id no record names.
	at := "/blocks/" + layout.NamedRecordDir + "/dies"
	lh.ff.failCreate = func(p string) error {
		if p == at {
			return errors.New("injected: the create did not land")
		}
		return nil
	}
	draw := newNamedID
	var orphan layout.VolumeID
	newNamedID = func() (layout.VolumeID, error) {
		id, err := draw()
		orphan = id
		return id, err
	}
	t.Cleanup(func() { newNamedID = draw })
	if _, err := lh.cat.StartNamedFrom(ctx, "dies", "v"); err == nil {
		t.Fatal("fixture: the interrupted start answered without an error")
	}
	lh.ff.failCreate = nil
	if len(lh.entriesUnder("/blocks/"+layout.NamedObjectsDir+"/"+orphan.String()+"/")) == 0 {
		t.Fatal("fixture: the interrupted start left no object under its id")
	}

	before, updates := lh.entriesUnder("/"), lh.ff.updates
	for what, id := range map[string]layout.VolumeID{
		"the image's own id (objects and a record)":           lh.v.ID,
		"a plain volume's id (a record, no object)":           plain.ID,
		"the id of an interrupted start (objects, no record)": orphan,
	} {
		newNamedID = func() (layout.VolumeID, error) { return id, nil }
		res, err := lh.cat.StartNamedFrom(ctx, "w", "v")
		if !errors.Is(err, ErrNamedIDInUse) {
			t.Fatalf("a start that drew %s: %s %v; want refused: the id is in use", what, res.Outcome, err)
		}
		if !sameEntries(lh.entriesUnder("/"), before) || lh.ff.updates != updates {
			t.Fatalf("a start that drew %s wrote to the store", what)
		}
		if _, _, err := lh.cat.OpenNamed(ctx, "w"); !errors.Is(err, layout.ErrHeadAbsent) {
			t.Fatalf("a start that drew %s left a record at its name: %v", what, err)
		}
	}
	newNamedID = draw
	if res, err := lh.cat.StartNamedFrom(ctx, "w", "v"); err != nil || res.Outcome != NamedCreated || res.Ref.ID == lh.v.ID || res.Ref.ID == plain.ID || res.Ref.ID == orphan {
		t.Fatalf("the start with a fresh draw: %s %v (id %s); want CREATED under an id of its own", res.Outcome, err, res.Ref.ID)
	}
}

// A
// START NEVER TAKES A RECORD IT FOUND BEFORE ITS OWN SEND FOR ITS OWN CREATE.
// "This is my create" is said only after this call's create was sent and the
// record read back carries the id it drew (a lost reply). Before any send, a
// record at the target name answers by its state and birth alone, EVEN WHEN
// THE DRAW RETURNS THAT RECORD's OWN ID: EXISTS for the same image and
// geometry, CONFLICT for another birth, the refusal for a deleted volume;
// never CREATED, and nothing is sent. The draw is forced to the taken
// name's id in each case; the store refuses every create and counts them.
func TestBlock12StartNamedFromNeverAdoptsARecordFoundBeforeItsSend(t *testing.T) {
	ctx := context.Background()
	lh, img := imageFixture(t)
	geo, _ := img.Birth()
	started, err := lh.cat.StartNamedFrom(ctx, "w", "v")
	if err != nil || started.Outcome != NamedCreated {
		t.Fatalf("fixture: the first start: %s %v", started.Outcome, err)
	}
	plain := createNamed(t, ctx, lh.cat, "plain", geo)
	gone := createNamed(t, ctx, lh.cat, "gone", geo)
	if _, err := lh.cat.DeleteNamedVolume(ctx, gone, layout.At{VolumeID: gone.ID, Gen: 1}); err != nil {
		t.Fatalf("fixture: the delete of gone: %v", err)
	}
	before, updates := lh.entriesUnder("/"), lh.ff.updates
	sends := 0
	lh.ff.failCreate = func(string) error {
		sends++
		return errors.New("injected: the store takes no write")
	}
	draw := newNamedID
	t.Cleanup(func() { newNamedID = draw; lh.ff.failCreate = nil })

	newNamedID = func() (layout.VolumeID, error) { return started.Ref.ID, nil }
	if res, err := lh.cat.StartNamedFrom(ctx, "w", "v"); err != nil || res.Outcome != NamedExists || res.Ref.ID != started.Ref.ID {
		t.Fatalf("a start whose draw is the id of the volume already at its name (the same image): %s %v; want EXISTS, never CREATED: this call sent nothing", res.Outcome, err)
	}
	newNamedID = func() (layout.VolumeID, error) { return plain.ID, nil }
	if res, err := lh.cat.StartNamedFrom(ctx, "plain", "v"); !errors.Is(err, ErrNamedConflict) || res.Outcome != NamedConflict {
		t.Fatalf("a start whose draw is the id of the plain volume at its name: %s %v; want CONFLICT", res.Outcome, err)
	}
	newNamedID = func() (layout.VolumeID, error) { return gone.ID, nil }
	if res, err := lh.cat.StartNamedFrom(ctx, "gone", "v"); !errors.Is(err, ErrNamedDeleted) || res.Outcome == NamedCreated {
		t.Fatalf("a start whose draw is the id of the deleted volume at its name: %s %v; want refused: its record is kept", res.Outcome, err)
	}
	if sends != 0 || !sameEntries(lh.entriesUnder("/"), before) || lh.ff.updates != updates {
		t.Fatalf("starts at taken names with a forced draw sent %d creates or changed the store; want nothing", sends)
	}
	// A PUBLISHED IMAGE at the target name: refused (an image is not a volume
	// to start at); here the target is the image itself and the draw its id.
	newNamedID = func() (layout.VolumeID, error) { return lh.v.ID, nil }
	if res, err := lh.cat.StartNamedFrom(ctx, "v", "v"); !errors.Is(err, layout.ErrPublished) || res.Outcome != "" {
		t.Fatalf("a start at a name that holds a published image: %q %v; want refused: the name holds an image", res.Outcome, err)
	}
	if !sameEntries(lh.entriesUnder("/"), before) || lh.ff.updates != updates {
		t.Fatal("a start at an image's name changed the store")
	}
	newNamedID = draw
	// A LIVE volume of the same birth at the target name: EXISTS, and it
	// stays the holder's: nothing sent.
	lh.ff.failCreate = nil
	ws, err := lh.cat.Store(started.Ref)
	if err != nil {
		t.Fatal(err)
	}
	live := claimNamedAt(t, ctx, ws, geo)
	before, updates, sends = lh.entriesUnder("/"), lh.ff.updates, 0
	lh.ff.failCreate = func(string) error {
		sends++
		return errors.New("injected: the store takes no write")
	}
	newNamedID = func() (layout.VolumeID, error) { return started.Ref.ID, nil }
	if res, err := lh.cat.StartNamedFrom(ctx, "w", "v"); err != nil || res.Outcome != NamedExists || res.State != live.State || res.Gen != live.Gen {
		t.Fatalf("a start whose draw is the id of the LIVE volume at its name: %s %v (state %q generation %d); want EXISTS of the Live record at generation %d", res.Outcome, err, res.State, res.Gen, live.Gen)
	}
	if sends != 0 || !sameEntries(lh.entriesUnder("/"), before) || lh.ff.updates != updates {
		t.Fatalf("starts at a published and at a Live name sent %d creates or changed the store; want nothing", sends)
	}
}

// THE ID OF A NEW
// NAMED VOLUME IS DRAWN FROM THE SYSTEM's CRYPTOGRAPHIC SOURCE, for a plain
// create and for a start from an image alike: both call the one variable
// newNamedID, which is layout.NewVolumeID, and that function reads 16 bytes
// from crypto/rand. No clock, process or name seeds it: the file imports no
// other random source. Two draws differ.
func TestBlock12ANamedVolumesIDIsDrawnFromTheCryptographicSource(t *testing.T) {
	if reflect.ValueOf(newNamedID).Pointer() != reflect.ValueOf(layout.NewVolumeID).Pointer() {
		t.Fatal("newNamedID is not layout.NewVolumeID")
	}
	src, err := os.ReadFile(filepath.Join("layout", "volume.go"))
	if err != nil {
		t.Fatal(err)
	}
	f, err := parser.ParseFile(token.NewFileSet(), "volume.go", src, 0)
	if err != nil {
		t.Fatal(err)
	}
	crypto := false
	for _, imp := range f.Imports {
		switch p := strings.Trim(imp.Path.Value, `"`); {
		case p == "crypto/rand":
			crypto = true
		case strings.HasPrefix(p, "math/rand"), p == "time", p == "os":
			t.Fatalf("layout/volume.go imports %s: the id's draw must have no seeded or clock source beside it", p)
		}
	}
	if !crypto || !strings.Contains(string(src), "rand.Read(id[:])") {
		t.Fatal("layout.NewVolumeID does not read the id from crypto/rand")
	}
	for _, file := range []string{"named_create.go", "start_named_from.go"} {
		b, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if n := strings.Count(string(b), "newNamedID()"); n != 1 {
			t.Fatalf("%s draws an id %d times; want exactly one draw, by newNamedID: a fresh draw per attempt", file, n)
		}
	}
	a, _ := newNamedID()
	b, _ := newNamedID()
	if a == b || a.IsZero() {
		t.Fatalf("two draws: %s and %s", a, b)
	}
}

// THE RACE THAT ENDS ON A PUBLISHED RECORD. Start A reads
// its name ABSENT. Before A's create, start B takes the SAME name from the
// SAME image and its volume is PUBLISHED at once (a started volume is born
// Detached with an image). A's create is refused; the record A reads back
// is another's, PUBLISHED, with A's own birth. A IS REFUSED, as the read of
// the name before any write would have refused it: a start never answers
// EXISTS on an image's name. (A plain create at an image's name still
// answers by births: TestNoWriterOutsideTheKernelChangesAPublishedRecord.
// A's own lost reply is still adopted: TestBlock12StartNamedFromInterrupted.)
func TestBlock12StartNamedFromLosesItsNameToAPublishedVolume(t *testing.T) {
	ctx := context.Background()
	lh, _ := imageFixture(t)
	draw := newNamedID
	t.Cleanup(func() { newNamedID = draw })
	var winner layout.Head
	newNamedID = func() (layout.VolumeID, error) { // A's draw: after its read of the name, before any write
		newNamedID = draw
		b, err := lh.cat.StartNamedFrom(ctx, "w", "v")
		if err != nil || b.Outcome != NamedCreated {
			t.Errorf("fixture: start B: %s %v", b.Outcome, err)
		}
		if winner, err = lh.cat.PublishNamed(ctx, b.Ref, layout.At{VolumeID: b.Ref.ID, Gen: b.Gen}); err != nil {
			t.Errorf("fixture: the publish of B's volume: %v", err)
		}
		return draw()
	}
	res, err := lh.cat.StartNamedFrom(ctx, "w", "v")
	if winner.State != layout.StatePublished {
		t.Fatalf("fixture: B's volume is %q; want published under A", winner.State)
	}
	if !errors.Is(err, layout.ErrPublished) || res.Outcome == NamedExists || res.Outcome == NamedCreated {
		t.Fatalf("a start that lost its name to a volume published meanwhile: %q %v; want refused: the name holds a published image", res.Outcome, err)
	}
	if _, h, err := lh.cat.OpenNamed(ctx, "w"); err != nil || h.State != layout.StatePublished || h.VolumeID != winner.VolumeID || h.Gen != winner.Gen {
		t.Fatalf("the record at the name after A's refusal: state %q id %s generation %d (%v); want B's published record untouched", h.State, h.VolumeID, h.Gen, err)
	}
}
