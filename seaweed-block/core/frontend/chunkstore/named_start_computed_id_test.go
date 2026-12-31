package chunkstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"path"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// THE ID OF A VOLUME STARTED FROM AN IMAGE IS COMPUTED from its name and the
// image's id, so a start that broke off is tried again under the same id and
// goes on with the files the first try wrote.

// wantStartID is the rule, written here apart from the product: the first 16
// bytes of SHA-256 over three parts, each as its length (8 bytes, big endian)
// and its bytes: a fixed text, the image's 16 id bytes, the name.
func wantStartID(image layout.VolumeID, name string) layout.VolumeID {
	return hashParts("seaweed-block named start v1", string(image[:]), name)
}

func hashParts(parts ...string) layout.VolumeID {
	h := sha256.New()
	for _, p := range parts {
		var n [8]byte
		binary.BigEndian.PutUint64(n[:], uint64(len(p)))
		h.Write(n[:])
		h.Write([]byte(p))
	}
	var id layout.VolumeID
	copy(id[:], h.Sum(nil))
	return id
}

// runnerFiler is the way of one runner to the store. It counts what is sent;
// it can die (dieAt: the call of that number and all later ones fail, and
// that call is applied first if applied is set), and meet, if set, runs after
// a lookup that found nothing, outside the store's lock.
type runnerFiler struct {
	Filer
	mu      sync.Mutex
	calls   []string
	dieAt   int
	applied bool
	meet    func(p string)
}

var errDied = errors.New("injected: the runner died here")

func (f *runnerFiler) call(what string, do func() error) error {
	f.mu.Lock()
	f.calls = append(f.calls, what)
	n := len(f.calls)
	f.mu.Unlock()
	if f.dieAt > 0 && n >= f.dieAt {
		if n == f.dieAt && f.applied {
			_ = do()
		}
		return errDied
	}
	return do()
}

func (f *runnerFiler) LookupEntry(ctx context.Context, dir, name string) (e *filerpb.Entry, err error) {
	p := path.Join(dir, name)
	err = f.call("lookup "+p, func() error { var lerr error; e, lerr = f.Filer.LookupEntry(ctx, dir, name); return lerr })
	if errors.Is(err, ErrNotFound) && f.meet != nil {
		f.meet(p)
	}
	if err != nil {
		return nil, err
	}
	return e, nil
}

func (f *runnerFiler) CreateEntry(ctx context.Context, dir string, e *filerpb.Entry, excl bool) error {
	return f.call("create "+path.Join(dir, e.Name), func() error { return f.Filer.CreateEntry(ctx, dir, e, excl) })
}

func (f *runnerFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	return f.call("update "+path.Join(dir, e.Name), func() error { return f.Filer.UpdateEntry(ctx, dir, e, expected) })
}

func (f *runnerFiler) ListEntries(ctx context.Context, dir, prefix, after string, limit uint32) (es []*filerpb.Entry, err error) {
	err = f.call("list "+dir, func() error {
		var lerr error
		es, lerr = f.Filer.ListEntries(ctx, dir, prefix, after, limit)
		return lerr
	})
	return es, err
}

func (f *runnerFiler) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	return f.call("delete "+path.Join(dir, name), func() error { return f.Filer.DeleteEntry(ctx, dir, name, expected) })
}

func (f *runnerFiler) count(verb string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.calls {
		if strings.HasPrefix(c, verb+" ") {
			n++
		}
	}
	return n
}

// runner is a catalog of its own over lh's store: another process.
func (h *layoutHost) runner(t *testing.T) (*BCatalog, *runnerFiler) {
	t.Helper()
	pf := &runnerFiler{Filer: h.ff}
	cat, err := NewBCatalog(pf, h.cat.b, "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	return cat, pf
}

// startedIDs is every id that has objects, without the image's.
func (h *layoutHost) startedIDs() map[string]bool {
	out := map[string]bool{}
	for p := range h.startedObjects() {
		out[strings.SplitN(strings.TrimPrefix(p, "/blocks/"+layout.NamedObjectsDir+"/"), "/", 2)[0]] = true
	}
	return out
}

func recordPath(name string) string { return "/blocks/" + layout.NamedRecordDir + "/" + name }

// readsAsImage fails unless the volume at name reads the image's data cold.
func (h *layoutHost) readsAsImage(t *testing.T, name string, img layout.Head) (VolumeRef, layout.Head) {
	t.Helper()
	w, wh, err := h.cat.OpenNamed(context.Background(), name)
	if err != nil {
		t.Fatalf("no volume at %q: %v", name, err)
	}
	want, got := coldChunk(t, h.cat, h.v, img, 1), coldChunk(t, h.cat, w, wh, 1)
	if len(want) == 0 || string(want) != string(got) {
		t.Fatalf("a cold read of %q does not return the image's data", name)
	}
	return w, wh
}

// oldStart is a start as the 1.2 programs make it: a DRAWN id, the objects,
// then the record. atCreate runs between the two. The record's exclusive
// create decides; the error is the store's.
func (h *layoutHost) oldStart(t *testing.T, name string, img layout.Head, atCreate func()) (layout.VolumeID, error) {
	t.Helper()
	ctx := context.Background()
	id, err := layout.NewVolumeID()
	if err != nil {
		t.Error(err)
		return id, err
	}
	st, err := h.cat.Store(h.v)
	if err != nil {
		t.Error(err)
		return id, err
	}
	rd, err := layout.NewNamedReader("/blocks/"+layout.NamedObjectsDir, h.v.ID, st.Fetch)
	if err != nil {
		t.Error(err)
		return id, err
	}
	m := map[uint64]layout.Ref{}
	if err := rd.EachRef(ctx, *img.Current, layout.AllShards, func(i uint64, r layout.Ref) bool { m[i] = r; return true }); err != nil {
		t.Error(err)
		return id, err
	}
	root, segs, err := layout.BuildAt(m, 1)
	if err != nil {
		t.Error(err)
		return id, err
	}
	geo, _ := img.Birth()
	s, err := h.cat.Store(VolumeRef{Name: name, ID: id, named: true, geo: geo, base: h.v.ID})
	if err != nil {
		t.Error(err)
		return id, err
	}
	rn, err := layout.PrepareRootDeltaOnce(ctx, s, root, segs, "s-1", 1)
	if err != nil {
		t.Error(err)
		return id, err
	}
	rec, err := layout.NamedBirthOfImage(id, geo, h.v.ID, rn, img.Position, 1)
	if err != nil {
		t.Error(err)
		return id, err
	}
	raw, err := rec.Encode()
	if err != nil {
		t.Error(err)
		return id, err
	}
	e := layoutEntry(name, raw)
	e.Extended = map[string][]byte{layoutKind: []byte("head"), layoutGen: []byte("1"), layoutVolume: []byte(id.String())}
	if atCreate != nil {
		atCreate()
	}
	return id, h.ff.CreateEntry(ctx, "/blocks/"+layout.NamedRecordDir, e, true)
}

// Every place at which a start can break off: before and after the store
// applied each of its requests. The same call again gives the volume, with
// the files of ONE id in the store, and it reads as the image.
func TestStartFromImageTriedAgainGoesOnUnderTheSameID(t *testing.T) {
	ctx := context.Background()
	lh, img := imageFixture(t)
	record, objects := lh.recordBytes(), lh.entriesUnder("/blocks/"+lh.v.Dir()+"/")
	for _, applied := range []bool{false, true} {
		for at := 1; ; at++ {
			if at > 100 {
				t.Fatal("a start of one segment sends more than 100 requests")
			}
			name := fmt.Sprintf("w-%t-%d", applied, at)
			before := lh.startedIDs()
			dying, pf := lh.runner(t)
			pf.dieAt, pf.applied = at, applied
			_, err := dying.StartNamedFrom(ctx, name, "v")
			if len(pf.calls) < at { // it ended before the place: every place was tried
				if err != nil {
					t.Fatalf("the whole start: %v", err)
				}
				break
			}
			where := fmt.Sprintf("broken off at request %d (%s, applied %t)", at, pf.calls[at-1], applied)
			again, _ := lh.runner(t)
			res, err := again.StartNamedFrom(ctx, name, "v")
			if err != nil || res.Outcome != NamedCreated && res.Outcome != NamedExists {
				t.Fatalf("%s, then the same call again: %q %v; want the volume", where, res.Outcome, err)
			}
			w, _ := lh.readsAsImage(t, name, img)
			var fresh []string
			for id := range lh.startedIDs() {
				if !before[id] {
					fresh = append(fresh, id)
				}
			}
			sort.Strings(fresh)
			if len(fresh) != 1 || fresh[0] != w.ID.String() || w.ID != wantStartID(lh.v.ID, name) || res.Ref.ID != w.ID {
				t.Errorf("%s, then the same call again: files under the ids %v, the record's id %s; want files of one id only, the computed %s", where, fresh, w.ID, wantStartID(lh.v.ID, name))
			}
		}
	}
	lh.imageUntouched(t, record, objects, "a start tried again")
}

// CREATED is said only when the store accepted this call's create. A create
// that was applied and whose answer was lost is answered EXISTS, in the same
// call and in the next: a twin with the same id may have made the record.
func TestStartFromImageSaysCreatedOnlyForAnAcceptedCreate(t *testing.T) {
	ctx := context.Background()
	lh, img := imageFixture(t)
	lh.ff.failCreateAfterApply = func(p string) error {
		if p == recordPath("lost") {
			return errors.New("injected: the create's answer was lost")
		}
		return nil
	}
	res, err := lh.cat.StartNamedFrom(ctx, "lost", "v")
	lh.ff.failCreateAfterApply = nil
	if err != nil || res.Outcome != NamedExists {
		t.Errorf("a create applied, its answer lost: %q %v; want EXISTS", res.Outcome, err)
	}
	w, _ := lh.readsAsImage(t, "lost", img)
	if w.ID != wantStartID(lh.v.ID, "lost") {
		t.Errorf("the volume's id %s; want the computed %s", w.ID, wantStartID(lh.v.ID, "lost"))
	}
	before := lh.entriesUnder("/")
	again, pf := lh.runner(t)
	res, err = again.StartNamedFrom(ctx, "lost", "v")
	if err != nil || res.Outcome != NamedExists || res.Ref.ID != w.ID || pf.count("create") != 0 || !sameEntries(lh.entriesUnder("/"), before) {
		t.Errorf("the next call: %q %v, %d creates sent; want EXISTS of the same volume, nothing written", res.Outcome, err, pf.count("create"))
	}
	res, err = lh.cat.StartNamedFrom(ctx, "answered", "v")
	if err != nil || res.Outcome != NamedCreated || res.Ref.ID != wantStartID(lh.v.ID, "answered") {
		t.Errorf("a create applied and answered: %q %v (id %s); want CREATED under the computed id %s", res.Outcome, err, res.Ref.ID, wantStartID(lh.v.ID, "answered"))
	}
}

// A volume that a 1.2 program started keeps the id that program drew: the
// new program answers EXISTS with it, and CONFLICT for another image.
func TestStartFromImageFindsAVolumeWithADrawnID(t *testing.T) {
	ctx := context.Background()
	lh, img := imageFixture(t)
	drawn, err := lh.oldStart(t, "w", img, nil)
	if err != nil {
		t.Fatal(err)
	}
	lh.publishStarted(t, "other-image")
	before := lh.entriesUnder("/")
	if res, err := lh.cat.StartNamedFrom(ctx, "w", "v"); err != nil || res.Outcome != NamedExists || res.Ref.ID != drawn {
		t.Errorf("the same image: %q %v (id %s); want EXISTS with the drawn id %s", res.Outcome, err, res.Ref.ID, drawn)
	}
	if res, err := lh.cat.StartNamedFrom(ctx, "w", "other-image"); !errors.Is(err, ErrNamedConflict) || res.Outcome != NamedConflict {
		t.Errorf("another image: %q %v; want CONFLICT", res.Outcome, err)
	}
	if !sameEntries(lh.entriesUnder("/"), before) {
		t.Error("a start at a taken name wrote to the store")
	}
	lh.readsAsImage(t, "w", img)
}

// publishStarted makes a second published image: a volume started from the
// image v, published as it is.
func (h *layoutHost) publishStarted(t *testing.T, name string) VolumeRef {
	t.Helper()
	ctx := context.Background()
	res, err := h.cat.StartNamedFrom(ctx, name, "v")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.cat.PublishNamed(ctx, res.Ref, layout.At{VolumeID: res.Ref.ID, Gen: res.Gen}); err != nil {
		t.Fatal(err)
	}
	return res.Ref
}

// barrier returns a hook that holds the first n callers at p until all n are
// there.
func barrier(p string, n int) func(string) {
	var mu sync.Mutex
	in, open := 0, make(chan struct{})
	return func(at string) {
		if at != p {
			return
		}
		mu.Lock()
		in++
		if in == n {
			close(open)
		}
		mu.Unlock()
		<-open
	}
}

// Two runners start one name from one image, both having read the name
// absent. One record; one of them says CREATED, the other EXISTS; the store
// holds the files of one id.
func TestStartFromImageTwoRunnersAtOnce(t *testing.T) {
	ctx := context.Background()
	lh, img := imageFixture(t)
	for round := 0; round < 200; round++ {
		name := fmt.Sprintf("w%d", round)
		hold := barrier(recordPath(name), 2)
		var res [2]NamedCreateResult
		var errs [2]error
		var wg sync.WaitGroup
		for i := range res {
			cat, pf := lh.runner(t)
			pf.meet = hold
			wg.Add(1)
			go func() { defer wg.Done(); res[i], errs[i] = cat.StartNamedFrom(ctx, name, "v") }()
		}
		wg.Wait()
		said := map[NamedCreateOutcome]int{}
		for i := range res {
			if errs[i] != nil {
				t.Fatalf("round %d: runner %d: %v", round, i, errs[i])
			}
			said[res[i].Outcome]++
		}
		if said[NamedCreated] != 1 || said[NamedExists] != 1 {
			t.Fatalf("round %d: the answers %v; want one CREATED and one EXISTS", round, said)
		}
		w, _ := lh.readsAsImage(t, name, img)
		if res[0].Ref.ID != w.ID || res[1].Ref.ID != w.ID || w.ID != wantStartID(lh.v.ID, name) || len(lh.startedIDs()) != round+1 {
			t.Fatalf("round %d: answered %s and %s, the record's %s, the computed %s; ids with files %d, want %d", round, res[0].Ref.ID, res[1].Ref.ID, w.ID, wantStartID(lh.v.ID, name), len(lh.startedIDs()), round+1)
		}
	}
}

// A file under the computed id that does not hold what this start wrote stops
// it before the record: other bytes, too few bytes, or a file of another
// session. Each of the files in turn. The file is left as it is.
func TestStartFromImageRefusesAForeignFileUnderItsID(t *testing.T) {
	ctx := context.Background()
	lh, _ := imageFixture(t)
	probe, err := lh.cat.StartNamedFrom(ctx, "probe", "v")
	if err != nil {
		t.Fatal(err)
	}
	dir := "/blocks/" + probe.Ref.Dir() + "/"
	var rels []string
	for p := range lh.entriesUnder(dir) {
		rels = append(rels, strings.TrimPrefix(p, dir))
	}
	sort.Strings(rels)
	if len(rels) < 2 {
		t.Fatalf("fixture: a start writes %v; want a segment and a root", rels)
	}
	for _, how := range []string{"other bytes", "short", "another session"} {
		for i, rel := range rels {
			name := fmt.Sprintf("%s-%d", strings.ReplaceAll(how, " ", "-"), i)
			id := wantStartID(lh.v.ID, name)
			s, err := lh.cat.Store(VolumeRef{Name: name, ID: id, named: true, geo: probe.Ref.geo, base: lh.v.ID})
			if err != nil {
				t.Fatal(err)
			}
			at := "/blocks/" + layout.NamedObjectsDir + "/" + id.String() + "/" + rel
			good, found, err := s.Fetch(ctx, dir+rel)
			if err != nil || !found || len(good) == 0 {
				t.Fatalf("fixture: the probe's %s: %d bytes, found %t, %v", rel, len(good), found, err)
			}
			planted, session := bytes.Clone(good), "s-1"
			switch how {
			case "other bytes":
				planted[len(planted)/2] ^= 0xff
			case "short":
				planted = planted[:len(planted)-1]
			case "another session":
				session = "s-9"
			}
			if err := s.Create(ctx, rel, good, session); err != nil {
				t.Fatal(err)
			}
			lh.ff.mu.Lock() // the store writes no content its name does not fit: it is changed behind it
			e := lh.ff.entries[at]
			e.Chunks[0].Size, e.Attributes.FileSize = uint64(len(planted)), uint64(len(planted))
			blobs := lh.cat.b.(*fakeBlobs)
			blobs.mu.Lock()
			blobs.data[e.Chunks[0].FileId] = planted
			blobs.mu.Unlock()
			lh.ff.mu.Unlock()
			res, err := lh.cat.StartNamedFrom(ctx, name, "v")
			want := ErrNamedStartUnconfirmed
			if how == "another session" {
				want = layout.ErrExists
			}
			if !errors.Is(err, want) {
				t.Errorf("%s in %s: %q %v; want refused: %v", how, rel, res.Outcome, err, want)
			}
			if _, _, err := lh.cat.OpenNamed(ctx, name); !errors.Is(err, layout.ErrHeadAbsent) {
				t.Errorf("%s in %s: a record is at the name (%v)", how, rel, err)
			}
			if got, found, err := s.Fetch(ctx, at); err != nil || !found || !bytes.Equal(got, planted) {
				t.Errorf("%s in %s: the file was changed (found %t, %v)", how, rel, found, err)
			}
		}
	}
}

// A record that carries the computed id is not taken for this call's own: its
// birth is compared like any other's. Found before the start, or arrived
// between its read of the name and its create.
func TestStartFromImageComparesTheBirthOfARecordWithItsID(t *testing.T) {
	ctx := context.Background()
	lh, img := imageFixture(t)
	geo, _ := img.Birth()
	smaller := geo
	smaller.SizeBytes /= 2
	for _, late := range []bool{false, true} {
		for _, c := range []struct {
			what  string
			geo   layout.Geometry
			base  layout.VolumeID
			state string
			said  NamedCreateOutcome
			err   error
		}{
			{"the-same-birth", geo, lh.v.ID, layout.StateDetached, NamedExists, nil},
			{"a-plain-birth", geo, layout.VolumeID{}, layout.StateDetached, NamedConflict, ErrNamedConflict},
			{"another-image", geo, layout.VolumeID{7}, layout.StateDetached, NamedConflict, ErrNamedConflict},
			{"another-size", smaller, lh.v.ID, layout.StateDetached, NamedConflict, ErrNamedConflict},
			{"deleted", geo, lh.v.ID, layout.StateDeleted, "", ErrNamedDeleted},
			{"published", geo, lh.v.ID, layout.StatePublished, "", layout.ErrPublished},
		} {
			name := fmt.Sprintf("%s-%t", c.what, late)
			h, err := layout.NamedBirthFrom(wantStartID(lh.v.ID, name), c.geo, c.base)
			if err != nil {
				t.Fatal(err)
			}
			h.State = c.state
			plant := func() { plantRecordAt(t, lh.ff, "/blocks/"+layout.NamedRecordDir, name, h, 1) }
			cat, pf := lh.runner(t)
			if late {
				pf.meet = func(p string) {
					if p == recordPath(name) {
						plant()
					}
				}
			} else {
				plant()
			}
			res, err := cat.StartNamedFrom(ctx, name, "v")
			if res.Outcome != c.said || c.err == nil && err != nil || c.err != nil && !errors.Is(err, c.err) {
				t.Errorf("%s, arrived late %t: %q %v; want %q %v", c.what, late, res.Outcome, err, c.said, c.err)
			}
			if !late && pf.count("create") != 0 {
				t.Errorf("%s, found before the start: %d creates sent; want none", c.what, pf.count("create"))
			}
			if _, there, err := lh.cat.OpenNamed(ctx, name); err != nil || there.State != c.state || there.Gen != 1 || there.VolumeID != h.VolumeID {
				t.Errorf("%s, arrived late %t: the record changed: %q generation %d (%v)", c.what, late, there.State, there.Gen, err)
			}
		}
	}
}

// What a start costs does not grow with the volumes in the store: the same
// requests with 10,000 other records as with none, and no listing.
func TestStartFromImageDoesNotReadOtherRecords(t *testing.T) {
	ctx := context.Background()
	lh, img := imageFixture(t)
	geo, _ := img.Birth()
	requests := func(name string) (int, int) {
		cat, pf := lh.runner(t)
		if res, err := cat.StartNamedFrom(ctx, name, "v"); err != nil || res.Outcome != NamedCreated {
			t.Fatalf("the start of %s: %q %v", name, res.Outcome, err)
		}
		return len(pf.calls), pf.count("list")
	}
	few, _ := requests("few")
	for i := 0; i < 10000; i++ {
		id, err := layout.NewVolumeID()
		if err != nil {
			t.Fatal(err)
		}
		h, err := layout.NamedBirth(id, geo)
		if err != nil {
			t.Fatal(err)
		}
		plantRecordAt(t, lh.ff, "/blocks/"+layout.NamedRecordDir, fmt.Sprintf("o%05d", i), h, 1)
	}
	many, lists := requests("many")
	if many != few || lists != 0 {
		t.Errorf("a start sends %d requests beside no other record and %d beside 10,000, %d of them listings; want the same number, no listing", few, many, lists)
	}
}

// Known answers. The id a name and an image give is fixed for ever: a program
// that computes another one no longer finds the files of an earlier try.
func TestStartFromImageIDKnownAnswers(t *testing.T) {
	ctx := context.Background()
	image := layout.VolumeID{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	known := map[string]string{
		"w":       "dbf9f1a93f7967d51043d20e925be7be",
		"w2":      "a8bc15133031b5b86ae926ce95a9c02f",
		"pvc-0a1": "5fa07accead53fa83606b31a1e524e87",
	}
	for name, want := range known {
		if got := wantStartID(image, name); hex.EncodeToString(got[:]) != want {
			t.Fatalf("the rule as this test writes it gives %s for %q; want %s", got, name, want)
		}
	}
	if hashParts("ab", "c") == hashParts("a", "bc") {
		t.Fatal("two divisions of one text give one id")
	}
	// The product, with an image of exactly that id.
	draw := newNamedID
	newNamedID = func() (layout.VolumeID, error) { newNamedID = draw; return image, nil }
	t.Cleanup(func() { newNamedID = draw })
	lh, _ := imageFixture(t)
	if lh.v.ID != image {
		t.Fatalf("fixture: the image's id is %s", lh.v.ID)
	}
	for name, want := range known {
		res, err := lh.cat.StartNamedFrom(ctx, name, "v")
		if err != nil || res.Ref.ID.String() != want {
			t.Errorf("a start of %q: id %s, %v; want %s", name, res.Ref.ID, err, want)
		}
	}
	// Another image, the same name: another id.
	second := lh.publishStarted(t, "second")
	res, err := lh.cat.StartNamedFrom(ctx, "of-second", "second")
	if err != nil || res.Ref.ID != wantStartID(second.ID, "of-second") || res.Ref.ID == wantStartID(image, "of-second") {
		t.Errorf("a start from the second image: id %s, %v; want %s", res.Ref.ID, err, wantStartID(second.ID, "of-second"))
	}
}

// A 1.2 program and this one start the same name at the same time: the
// record's create decides, whichever comes first. One record; the loser's
// files stay under its own id and nothing names them.
func TestStartFromImageBesideAProgramThatDrawsItsID(t *testing.T) {
	ctx := context.Background()
	lh, img := imageFixture(t)
	for round := 0; round < 50; round++ {
		name := fmt.Sprintf("w%d", round)
		hold := barrier(recordPath(name), 2) // the new one has read the name, the old one stands before its create
		cat, pf := lh.runner(t)
		pf.meet = hold
		var res NamedCreateResult
		var err, oldErr error
		var drawn layout.VolumeID
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); res, err = cat.StartNamedFrom(ctx, name, "v") }()
		go func() {
			defer wg.Done()
			drawn, oldErr = lh.oldStart(t, name, img, func() { hold(recordPath(name)) })
		}()
		wg.Wait()
		w, _ := lh.readsAsImage(t, name, img)
		computed := wantStartID(lh.v.ID, name)
		switch {
		case err != nil:
			t.Fatalf("round %d: %v", round, err)
		case oldErr == nil && (res.Outcome != NamedExists || w.ID != drawn || res.Ref.ID != drawn):
			t.Fatalf("round %d: the old program won: %q, id %s; want EXISTS with its id %s", round, res.Outcome, res.Ref.ID, drawn)
		case oldErr != nil && (!errors.Is(oldErr, ErrExists) || res.Outcome != NamedCreated || w.ID != computed):
			t.Fatalf("round %d: the new program won: %q, record's id %s, the old one's error %v; want CREATED under %s", round, res.Outcome, w.ID, oldErr, computed)
		}
	}
	// Both orders, forced: the race above may show only one.
	cat, pf := lh.runner(t)
	var drawn layout.VolumeID
	pf.meet = func(p string) {
		if p == recordPath("old-first") {
			drawn, _ = lh.oldStart(t, "old-first", img, nil)
		}
	}
	if res, err := cat.StartNamedFrom(ctx, "old-first", "v"); err != nil || res.Outcome != NamedExists || res.Ref.ID != drawn {
		t.Errorf("the old program between the read and the create: %q %v (id %s); want EXISTS with %s", res.Outcome, err, res.Ref.ID, drawn)
	}
	var res NamedCreateResult
	_, oldErr := lh.oldStart(t, "new-first", img, func() { res, _ = lh.cat.StartNamedFrom(ctx, "new-first", "v") })
	if w, _ := lh.readsAsImage(t, "new-first", img); !errors.Is(oldErr, ErrExists) || res.Outcome != NamedCreated || w.ID != wantStartID(lh.v.ID, "new-first") {
		t.Errorf("the new program before the old one's create: %q, record's id %s, the old one %v; want CREATED under %s, the old one refused", res.Outcome, w.ID, oldErr, wantStartID(lh.v.ID, "new-first"))
	}
}
