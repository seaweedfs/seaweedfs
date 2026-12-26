package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// Block 1.2: a named volume's create is ONE exclusive create of its
// record at names/<name>. Its answer: CREATED, EXISTS (equal geometry: not
// claimed as the caller's, not claimed empty) or CONFLICT; a record in
// Deleting or Deleted is refused whatever its geometry. Only CREATED writes.

// writeLog counts every write a catalog sends, accepted or not.
type writeLog struct {
	Filer
	mu     sync.Mutex
	writes []string
}

func (w *writeLog) note(op, dir, name string) {
	w.mu.Lock()
	w.writes = append(w.writes, op+" "+path.Join(dir, name))
	w.mu.Unlock()
}

func (w *writeLog) CreateEntry(ctx context.Context, dir string, e *filerpb.Entry, excl bool) error {
	w.note("create", dir, e.Name)
	return w.Filer.CreateEntry(ctx, dir, e, excl)
}

func (w *writeLog) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	w.note("update", dir, e.Name)
	return w.Filer.UpdateEntry(ctx, dir, e, expected)
}

func (w *writeLog) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	w.note("delete", dir, name)
	return w.Filer.DeleteEntry(ctx, dir, name, expected)
}

func (w *writeLog) reset() { w.mu.Lock(); w.writes = nil; w.mu.Unlock() }

func (w *writeLog) sent() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string(nil), w.writes...)
}

func namedCreateFixture(t *testing.T) (context.Context, *fakeFiler, *writeLog, *BCatalog) {
	t.Helper()
	ff := newFakeFiler()
	w := &writeLog{Filer: ff}
	cat, err := NewBCatalog(w, newFakeBlobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	return context.Background(), ff, w, cat
}

// forceNamedIDs makes the next creates draw ids in order.
func forceNamedIDs(t *testing.T, ids ...layout.VolumeID) {
	t.Helper()
	var mu sync.Mutex
	old := newNamedID
	newNamedID = func() (layout.VolumeID, error) {
		mu.Lock()
		defer mu.Unlock()
		if len(ids) == 0 {
			return layout.NewVolumeID()
		}
		id := ids[0]
		ids = ids[1:]
		return id, nil
	}
	t.Cleanup(func() { newNamedID = old })
}

func recordBytes(ff *fakeFiler, name string) []byte {
	ff.mu.Lock()
	defer ff.mu.Unlock()
	e := ff.entries["/blocks/names/"+name]
	if e == nil {
		return nil
	}
	return append([]byte(nil), e.Content...)
}

func TestANamedCreateIsOneExclusiveCreateOfTheRecord(t *testing.T) {
	ctx, ff, w, cat := namedCreateFixture(t)
	res, err := cat.CreateNamed(ctx, "n", namedOpenGeo)
	if err != nil || res.Outcome != NamedCreated {
		t.Fatalf("create: %+v %v", res, err)
	}
	if got := w.sent(); len(got) != 1 || got[0] != "create /blocks/names/n" {
		t.Fatalf("writes %v, want the one create of /blocks/names/n", got)
	}
	ff.mu.Lock()
	n := len(ff.entries)
	ff.mu.Unlock()
	if n != 1 {
		t.Fatalf("%d entries after a create, want the record alone (no volume object)", n)
	}
	ref, h, err := cat.OpenNamed(ctx, "n")
	if err != nil || ref != res.Ref || h.VolumeID != res.Ref.ID {
		t.Fatalf("open after create: %+v %v", ref, err)
	}
	if g, ok := h.Birth(); !ok || g != namedOpenGeo {
		t.Fatalf("birth %+v %t", g, ok)
	}
}

func TestTwoNamedCreatesOfOneNameOneWins(t *testing.T) {
	ctx, _, _, cat := namedCreateFixture(t)
	a, _ := layout.NewVolumeID()
	b, _ := layout.NewVolumeID()
	forceNamedIDs(t, a, b) // each caller draws its own id
	var wg sync.WaitGroup
	out := make([]NamedCreateResult, 2)
	errs := make([]error, 2)
	for i := range out {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out[i], errs[i] = cat.CreateNamed(ctx, "n", namedOpenGeo)
		}()
	}
	wg.Wait()
	if errs[0] != nil || errs[1] != nil {
		t.Fatalf("errors %v", errs)
	}
	created := 0
	for _, r := range out {
		if r.Outcome == NamedCreated {
			created++
		} else if r.Outcome != NamedExists {
			t.Fatalf("outcome %q", r.Outcome)
		}
	}
	if created != 1 {
		t.Fatalf("%d callers were told CREATED, want exactly one: %+v", created, out)
	}
	if out[0].Ref.ID != out[1].Ref.ID {
		t.Fatalf("the two answers name ids %s and %s: the loser must report the winner's", out[0].Ref.ID, out[1].Ref.ID)
	}
}

func TestANamedCreateRerunWritesNothing(t *testing.T) {
	ctx, ff, w, cat := namedCreateFixture(t)
	first, err := cat.CreateNamed(ctx, "n", namedOpenGeo)
	if err != nil {
		t.Fatal(err)
	}
	before := recordBytes(ff, "n")
	w.reset()
	again, err := cat.CreateNamed(ctx, "n", namedOpenGeo)
	if err != nil || again.Outcome != NamedExists || again.Ref.ID != first.Ref.ID || again.Geometry != namedOpenGeo {
		t.Fatalf("rerun: %+v %v, want EXISTS with the first id", again, err)
	}
	other := layout.Geometry{SizeBytes: 128 * 4096, BlockSize: 4096, ChunkBytes: 4096}
	conflict, err := cat.CreateNamed(ctx, "n", other)
	if !errors.Is(err, ErrNamedConflict) || conflict.Outcome != NamedConflict || conflict.Geometry != namedOpenGeo || conflict.Ref.ID != first.Ref.ID {
		t.Fatalf("another size: %+v %v, want CONFLICT reporting the existing geometry", conflict, err)
	}
	for _, s := range w.sent() {
		if s != "create /blocks/names/n" { // the refused exclusive create is the question, not a write
			t.Fatalf("a rerun sent %q", s)
		}
	}
	if !bytes.Equal(before, recordBytes(ff, "n")) {
		t.Fatal("a rerun changed the record")
	}
}

func TestANamedCreateOverADeletingOrDeletedRecordIsRefused(t *testing.T) {
	other := layout.Geometry{SizeBytes: 128 * 4096, BlockSize: 4096, ChunkBytes: 4096}
	for _, state := range []string{layout.StateDeleting, layout.StateDeleted} {
		for name, g := range map[string]layout.Geometry{"equal geometry": namedOpenGeo, "another geometry": other} {
			t.Run(state+"/"+name, func(t *testing.T) {
				ctx, ff, _, cat := namedCreateFixture(t)
				id, _ := layout.NewVolumeID()
				h, err := layout.NamedBirth(id, namedOpenGeo)
				if err != nil {
					t.Fatal(err)
				}
				h.State = state
				plantRecord(t, ff, "/blocks/names", "n", h)
				before := recordBytes(ff, "n")
				res, err := cat.CreateNamed(ctx, "n", g)
				if !errors.Is(err, ErrNamedDeleted) || res.Outcome == NamedCreated || res.Outcome == NamedExists {
					t.Fatalf("create over a %s record: %+v %v, want ErrNamedDeleted", state, res, err)
				}
				if !bytes.Equal(before, recordBytes(ff, "n")) {
					t.Fatal("the record changed")
				}
			})
		}
	}
}

// A fork's side of the race is a plain exclusive create at the name: it and a
// named create race on that one entry, whichever comes first.
func TestAPlainExclusiveCreateAndANamedCreateRaceOnTheName(t *testing.T) {
	ctx, ff, _, cat := namedCreateFixture(t)
	forkID, _ := layout.NewVolumeID()
	mine, _ := layout.NewVolumeID()
	forceNamedIDs(t, mine)
	h, err := layout.NamedBirth(forkID, namedOpenGeo)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := h.Encode()
	e := layoutEntry("n", raw)
	e.Extended = map[string][]byte{layoutKind: []byte("head"), layoutGen: []byte("1"), layoutVolume: []byte(forkID.String())}
	if err := ff.CreateEntry(ctx, "/blocks/names", e, true); err != nil {
		t.Fatal(err)
	}
	res, err := cat.CreateNamed(ctx, "n", namedOpenGeo)
	if err != nil || res.Outcome != NamedExists || res.Ref.ID != forkID {
		t.Fatalf("create after the other's exclusive create: %+v %v, want EXISTS with its id", res, err)
	}
	// The reverse: after a named create, the plain exclusive create loses.
	if _, err := cat.CreateNamed(ctx, "m", namedOpenGeo); err != nil {
		t.Fatal(err)
	}
	e2 := layoutEntry("m", raw)
	e2.Extended = e.Extended
	if err := ff.CreateEntry(ctx, "/blocks/names", e2, true); !errors.Is(err, ErrExists) {
		t.Fatalf("exclusive create over a named create: %v, want ErrExists", err)
	}
}

// On the record a sole create persisted, with no attach in between: a cold
// read is zeros with no fetch, the cleaner reads the whole image and deletes
// nothing, and the volume is deleted from that very record.
func TestASoleCreateReadsAsZerosCleansNothingAndIsDeleted(t *testing.T) {
	ctx, ff, w, cat := namedCreateFixture(t)
	res, err := cat.CreateNamed(ctx, "n", namedOpenGeo)
	if err != nil {
		t.Fatal(err)
	}
	_, h, err := cat.OpenNamed(ctx, "n") // a cold read of the persisted record
	if err != nil || h.State != layout.StateDetached || h.Holder != "" || h.Current == nil {
		t.Fatalf("the persisted first record: %+v %v, want detached, unheld, with an image", h, err)
	}
	_, rd, err := cat.open(res.Ref)
	if err != nil {
		t.Fatal(err)
	}
	img, err := rd.Open(ctx, *h.Current)
	if err != nil {
		t.Fatalf("cold open of a created volume's image: %v", err)
	}
	for _, i := range []uint64{0, 1, 63} {
		c, err := img.Chunk(ctx, i)
		if err != nil || !c.Zero {
			t.Fatalf("chunk %d of a created volume: zero %t err %v", i, c.Zero, err)
		}
	}
	clean, err := cat.CleanNamed(ctx, res.Ref)
	if err != nil || len(clean.Deleted) != 0 {
		t.Fatalf("clean after a sole create: %+v %v, want nothing deleted", clean, err)
	}
	ff.mu.Lock()
	n := len(ff.entries)
	ff.mu.Unlock()
	if n != 1 {
		t.Fatalf("%d entries after a read and a clean, want the record alone", n)
	}
	w.reset()
	if _, err := cat.DeleteNamedVolume(ctx, res.Ref, delAt(t, ctx, cat, res.Ref)); err != nil {
		t.Fatalf("delete with no attach in between: %v", err)
	}
	if st := recordState(t, ctx, cat, "n"); st != layout.StateDeleted {
		t.Fatalf("record is %q", st)
	}
	if got := w.sent(); len(got) != 2 || got[0] != "update /blocks/names/n" || got[1] != "update /blocks/names/n" {
		t.Fatalf("the delete of an empty volume sent %v, want the two record writes", got)
	}
}

// A create whose accept came back as "exists" (a resent request found its own
// record) reads the record: it shows the id this call drew, so the answer is
// CREATED, with no further write.
func TestANamedCreateRecognisesItsOwnRecordByTheIDItDrew(t *testing.T) {
	ctx, ff, w, cat := namedCreateFixture(t)
	mine, _ := layout.NewVolumeID()
	forceNamedIDs(t, mine)
	ff.failCreateAfterApply = func(p string) error { return fmt.Errorf("%w: %s (the resent request)", ErrExists, p) }
	res, err := cat.CreateNamed(ctx, "n", namedOpenGeo)
	ff.failCreateAfterApply = nil
	if err != nil || res.Outcome != NamedCreated || res.Ref.ID != mine {
		t.Fatalf("create whose accept was reported as exists: %+v %v, want CREATED with the id it drew", res, err)
	}
	if got := w.sent(); len(got) != 1 {
		t.Fatalf("writes %v, want the one create", got)
	}
	// Another caller, another id, the same birth: EXISTS, never CREATED.
	other, _ := layout.NewVolumeID()
	forceNamedIDs(t, other)
	if again, err := cat.CreateNamed(ctx, "n", namedOpenGeo); err != nil || again.Outcome != NamedExists || again.Ref.ID != mine {
		t.Fatalf("another caller: %+v %v, want EXISTS with the first id", again, err)
	}
}

// The answer is not decided by geometry alone: a record of the same geometry
// that was born of an image (a base in its birth) is another birth than a
// plain create asks for. The plain create's rerun is CONFLICT, never EXISTS:
// its caller must not be handed a volume born of something it did not ask.
func TestANamedCreateComparesTheWholeBirthNotTheGeometryAlone(t *testing.T) {
	ctx, ff, w, cat := namedCreateFixture(t)
	id, _ := layout.NewVolumeID()
	image, _ := layout.NewVolumeID()
	h, err := layout.NamedBirthFrom(id, namedOpenGeo, image)
	if err != nil {
		t.Fatal(err)
	}
	plantRecord(t, ff, "/blocks/names", "n", h)
	before := recordBytes(ff, "n")
	w.reset()
	res, err := cat.CreateNamed(ctx, "n", namedOpenGeo)
	if !errors.Is(err, ErrNamedConflict) || res.Outcome != NamedConflict || res.Ref.ID != id {
		t.Fatalf("a plain create over a record of equal geometry born of an image: %+v %v, want CONFLICT", res, err)
	}
	if !bytes.Equal(before, recordBytes(ff, "n")) {
		t.Fatal("the record changed")
	}
	for _, s := range w.sent() {
		if s != "create /blocks/names/n" { // the refused exclusive create is the question
			t.Fatalf("the conflict sent %q", s)
		}
	}
}

// TWO INDEPENDENT CREATORS race for one name: two store clients (two
// catalogs), each drawing its own id, not one client replayed. Exactly ONE
// born record exists; the loser is TOLD so by the birth compare (EXISTS for
// the same birth, CONFLICT for another), never CREATED.
func TestTwoIndependentCreatorsRaceForOneName(t *testing.T) {
	other := layout.Geometry{SizeBytes: 128 * 4096, BlockSize: 4096, ChunkBytes: 4096}
	for name, second := range map[string]layout.Geometry{"the same birth": namedOpenGeo, "another birth": other} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			ff := newFakeFiler()
			cats := make([]*BCatalog, 2)
			for i := range cats {
				c, err := NewBCatalog(ff, newFakeBlobs(), "/blocks") // its own client state over the one store
				if err != nil {
					t.Fatal(err)
				}
				cats[i] = c
			}
			geos := []layout.Geometry{namedOpenGeo, second}
			out := make([]NamedCreateResult, 2)
			errs := make([]error, 2)
			var wg sync.WaitGroup
			for i := range cats {
				wg.Add(1)
				go func() {
					defer wg.Done()
					out[i], errs[i] = cats[i].CreateNamed(ctx, "n", geos[i])
				}()
			}
			wg.Wait()
			created := 0
			for i, r := range out {
				switch {
				case errs[i] == nil && r.Outcome == NamedCreated:
					created++
				case errs[i] == nil && r.Outcome == NamedExists && second == namedOpenGeo:
				case errors.Is(errs[i], ErrNamedConflict) && r.Outcome == NamedConflict && second != namedOpenGeo:
				default:
					t.Fatalf("creator %d: %+v %v", i, r, errs[i])
				}
			}
			if created != 1 {
				t.Fatalf("%d creators were told CREATED, want exactly one: %+v %v", created, out, errs)
			}
			if out[0].Ref.ID != out[1].Ref.ID {
				t.Fatalf("the two answers name ids %s and %s: the loser must report the one born record", out[0].Ref.ID, out[1].Ref.ID)
			}
			if got := entriesUnder(ff, "/"); len(got) != 1 || got[0] != "/blocks/names/n" {
				t.Fatalf("the store holds %v, want the one born record and nothing else", got)
			}
		})
	}
}

// A LOST FIRST REPLY: the create landed and its answer did not arrive. The
// caller, alive, reads the record and classifies BY THE ID IT DREW: CREATED
// only for that id. When it cannot read either, its error stands and it
// repeats: the repeat draws another id, finds the first one's record and is
// told EXISTS, never CREATED. One record; nothing under any id.
func TestANamedCreateWhoseFirstReplyWasLost(t *testing.T) {
	lost := errors.New("connection reset: the create's answer is lost")
	t.Run("the record can be read", func(t *testing.T) {
		ctx, ff, _, cat := namedCreateFixture(t)
		mine, _ := layout.NewVolumeID()
		forceNamedIDs(t, mine)
		ff.failCreateAfterApply = func(string) error { return lost }
		res, err := cat.CreateNamed(ctx, "n", namedOpenGeo)
		ff.failCreateAfterApply = nil
		if err != nil || res.Outcome != NamedCreated || res.Ref.ID != mine {
			t.Fatalf("lost reply, record readable: %+v %v, want CREATED for the id it drew", res, err)
		}
		if got := entriesUnder(ff, "/"); len(got) != 1 {
			t.Fatalf("the store holds %v", got)
		}
	})
	t.Run("the record cannot be read, the caller repeats", func(t *testing.T) {
		ctx, ff, _, cat := namedCreateFixture(t)
		first, _ := layout.NewVolumeID()
		second, _ := layout.NewVolumeID()
		forceNamedIDs(t, first, second)
		ff.failCreateAfterApply = func(string) error { return lost }
		ff.failLookup = func(string) error { return errors.New("the store is away") }
		if res, err := cat.CreateNamed(ctx, "n", namedOpenGeo); !errors.Is(err, lost) || res.Outcome != "" {
			t.Fatalf("lost reply, record unreadable: %+v %v, want the unknown outcome as an error", res, err)
		}
		ff.failCreateAfterApply, ff.failLookup = nil, nil
		res, err := cat.CreateNamed(ctx, "n", namedOpenGeo) // the repeat draws another id
		if err != nil || res.Outcome != NamedExists || res.Ref.ID != first {
			t.Fatalf("the repeat: %+v %v, want EXISTS with the first id, never CREATED", res, err)
		}
		if got := entriesUnder(ff, "/"); len(got) != 1 || got[0] != "/blocks/names/n" {
			t.Fatalf("the store holds %v, want the one record and no object under any id", got)
		}
	})
	t.Run("the create did not land", func(t *testing.T) {
		ctx, ff, _, cat := namedCreateFixture(t)
		ff.failCreate = func(string) error { return lost } // refused before it is applied
		if res, err := cat.CreateNamed(ctx, "n", namedOpenGeo); !errors.Is(err, lost) || res.Outcome != "" {
			t.Fatalf("a create that did not land: %+v %v, want its error", res, err)
		}
		if got := entriesUnder(ff, "/"); len(got) != 0 {
			t.Fatalf("the store holds %v", got)
		}
	})
}
