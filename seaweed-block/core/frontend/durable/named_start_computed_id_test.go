package durable

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// A volume started from an image has an id computed from its name and the
// image's id. These tests run the started volumes: real providers, one store.

// computedStartID is the rule, apart from the product (chunkstore's
// TestStartFromImageIDKnownAnswers fixes its answers).
func computedStartID(image layout.VolumeID, name string) (id layout.VolumeID) {
	h := sha256.New()
	for _, p := range []string{"seaweed-block named start v1", string(image[:]), name} {
		_ = binary.Write(h, binary.BigEndian, uint64(len(p)))
		h.Write([]byte(p))
	}
	copy(id[:], h.Sum(nil))
	return id
}

const (
	startChunkBlocks = 16
	startBlocks      = 256
)

// startStore is one store with published images and the volumes started from
// them.
type startStore struct {
	t     *testing.T
	ctx   context.Context
	f     *openAtFiler
	blobs *kzLayoutBlobs
	cat   *chunkstore.BCatalog
}

func newStartStore(t *testing.T) *startStore {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	t.Cleanup(cancel)
	s := &startStore{t: t, ctx: ctx, f: &openAtFiler{MemFiler: chunkstore.NewMemFiler()}, blobs: &kzLayoutBlobs{b: map[string][]byte{}}}
	s.cat = s.catalog(s.f)
	return s
}

func (s *startStore) catalog(f chunkstore.Filer) *chunkstore.BCatalog {
	s.t.Helper()
	cat, err := chunkstore.NewBCatalog(f, s.blobs, "/open-at")
	if err != nil {
		s.t.Fatal(err)
	}
	return cat
}

func (s *startStore) open(ref chunkstore.VolumeRef, root, holder string, gen uint64) *DurableProvider {
	s.t.Helper()
	p := openAtProvider(s.t, root, s.cat, ref, holder, noMaster)
	if _, err := p.EnsureStorage("v1"); err != nil {
		s.t.Fatal(err)
	}
	if err := p.OpenAt(s.ctx, "v1", layout.At{VolumeID: ref.ID, Gen: gen}); err != nil {
		s.t.Fatalf("the start of %s by %s at generation %d: %v", ref.Name, holder, gen, err)
	}
	return p
}

func (s *startStore) write(p *DurableProvider, chunk int64, fill byte) {
	s.t.Helper()
	if _, err := p.Backend("v1").Write(s.ctx, chunk*startChunkBlocks*4096, bytes.Repeat([]byte{fill}, 4096)); err != nil {
		s.t.Fatal(err)
	}
	if err := p.Backend("v1").Sync(s.ctx); err != nil {
		s.t.Fatal(err)
	}
}

func (s *startStore) guestReads(p *DurableProvider) []byte {
	s.t.Helper()
	got := make([]byte, startBlocks*4096)
	if _, err := p.Backend("v1").Read(s.ctx, 0, got); err != nil {
		s.t.Fatalf("the guest's read: %v", err)
	}
	return got
}

// detach detaches and closes, and returns the record.
func (s *startStore) detach(p *DurableProvider, ref chunkstore.VolumeRef) layout.Head {
	s.t.Helper()
	if _, _, err := p.DetachVolumePlain(s.ctx, "v1"); err != nil {
		s.t.Fatalf("the detach of %s: %v", ref.Name, err)
	}
	// The one known error of a seeded holder's close after its detach: the
	// seal stands (TestBlock12AVolumeStartedFromAnImageReadsItAndKeepsItsReferences).
	if err := p.Close(); err != nil && !(errors.Is(err, storage.ErrMapCoverageStale) && strings.Contains(err.Error(), "candidate_superseded")) {
		s.t.Fatalf("the close of %s: %v", ref.Name, err)
	}
	h := s.record(ref)
	if h.State != layout.StateDetached {
		s.t.Fatalf("%s after its detach: %q", ref.Name, h.State)
	}
	return h
}

func (s *startStore) record(ref chunkstore.VolumeRef) layout.Head {
	s.t.Helper()
	h, found, err := s.cat.ReadHead(s.ctx, ref)
	if err != nil || !found {
		s.t.Fatalf("the record of %s: found %t %v", ref.Name, found, err)
	}
	return h
}

func (s *startStore) recordBytes(name string) string {
	return storeTree(s.t, s.f, "/open-at/"+layout.NamedRecordDir)["/open-at/"+layout.NamedRecordDir+"/"+name]
}

func (s *startStore) filesUnder(id layout.VolumeID) map[string]string {
	return storeTree(s.t, s.f, path.Join("/open-at", layout.NamedObjectsDir, id.String()))
}

// cold is the record's image, read from the store alone, and every id its
// chunk references name.
func (s *startStore) cold(ref chunkstore.VolumeRef) ([]byte, map[layout.VolumeID]bool) {
	s.t.Helper()
	st, err := s.cat.Store(ref)
	if err != nil {
		s.t.Fatal(err)
	}
	rd, err := layout.NewNamedReader("/open-at/"+layout.NamedObjectsDir, ref.ID, st.Fetch)
	if err != nil {
		s.t.Fatal(err)
	}
	refs := map[uint64]layout.Ref{}
	if err := rd.EachRef(s.ctx, *s.record(ref).Current, layout.AllShards, func(i uint64, r layout.Ref) bool { refs[i] = r; return true }); err != nil {
		s.t.Fatalf("a cold read of %s: %v", ref.Name, err)
	}
	out, owners := make([]byte, startBlocks*4096), map[layout.VolumeID]bool{}
	for i, r := range refs {
		c, err := rd.ReadRef(s.ctx, r)
		if err != nil {
			s.t.Fatalf("a cold read of chunk %d of %s: %v", i, ref.Name, err)
		}
		copy(out[int(i)*startChunkBlocks*4096:], c)
		owners[r.OwnerID] = true
	}
	return out, owners
}

// image publishes an image named name with fill in chunks 0 and 3.
func (s *startStore) image(name string, fill byte) (chunkstore.VolumeRef, []byte) {
	s.t.Helper()
	c, err := s.cat.CreateNamed(s.ctx, name, layout.Geometry{SizeBytes: startBlocks * 4096, BlockSize: 4096, ChunkBytes: startChunkBlocks * 4096})
	if err != nil {
		s.t.Fatal(err)
	}
	p := s.open(c.Ref, s.t.TempDir(), "srv-img", 1)
	s.write(p, 0, fill)
	s.write(p, 3, fill+1)
	det := s.detach(p, c.Ref)
	if _, err := s.cat.PublishNamed(s.ctx, c.Ref, layout.At{VolumeID: c.Ref.ID, Gen: det.Gen}); err != nil {
		s.t.Fatal(err)
	}
	data, _ := s.cold(c.Ref)
	return c.Ref, data
}

// lateFiler is the way of a runner that dies at its last request: the create
// of a record never reaches the store in time. deliver sends every create of
// that runner (again), as requests still in the network do.
type lateFiler struct {
	chunkstore.Filer
	mu   sync.Mutex
	sent []struct {
		dir string
		e   *filerpb.Entry
	}
}

func (l *lateFiler) CreateEntry(ctx context.Context, dir string, e *filerpb.Entry, excl bool) error {
	l.mu.Lock()
	l.sent = append(l.sent, struct {
		dir string
		e   *filerpb.Entry
	}{dir, proto.Clone(e).(*filerpb.Entry)})
	l.mu.Unlock()
	if isRecordEntry(dir, e.Name) {
		return errors.New("injected: the runner died, its create is in the network")
	}
	return l.Filer.CreateEntry(ctx, dir, e, excl)
}

// deliver returns whether the record's create was accepted, and how many
// other files came to be.
func (l *lateFiler) deliver(t *testing.T) (record bool, files int) {
	t.Helper()
	records := 0
	for _, c := range l.sent {
		err := l.Filer.CreateEntry(context.Background(), c.dir, proto.Clone(c.e).(*filerpb.Entry), true)
		if err != nil && !errors.Is(err, chunkstore.ErrExists) {
			t.Fatal(err)
		}
		if isRecordEntry(c.dir, c.e.Name) {
			records++
			record = record || err == nil
		} else if err == nil {
			files++
		}
	}
	if records != 1 {
		t.Fatalf("fixture: the dead runner sent %d creates of a record; want one", records)
	}
	return record, files
}

// The requests of a first try arrive late: after the second try made the
// volume, after that was written to, checkpointed and cleaned, and after it
// was deleted. The record's create is refused each time and the record stays
// as it is; what the volume reads does not change; and files that come back
// after the delete go with the same delete asked again.
func TestStartFromImageFirstTryArrivesLate(t *testing.T) {
	s := newStartStore(t)
	img, data := s.image("img", 0xa0)
	late := &lateFiler{Filer: s.f}
	if _, err := s.catalog(late).StartNamedFrom(s.ctx, "w", "img"); err == nil {
		t.Fatal("fixture: the first try did not break off")
	}
	res, err := s.cat.StartNamedFrom(s.ctx, "w", "img")
	if err != nil || res.Outcome != chunkstore.NamedCreated {
		t.Fatalf("the second try: %q %v", res.Outcome, err)
	}
	w := res.Ref
	if w.ID != computedStartID(img.ID, "w") {
		t.Errorf("the volume's id %s; want the computed %s", w.ID, computedStartID(img.ID, "w"))
	}
	refused := func(when string) int {
		t.Helper()
		before := s.recordBytes("w")
		accepted, files := late.deliver(t)
		if accepted || s.recordBytes("w") != before || before == "" {
			t.Fatalf("%s: the first try's create: accepted %t, the record changed %t; want refused, unchanged", when, accepted, s.recordBytes("w") != before)
		}
		return files
	}
	refused("after the second try made the volume")
	if got, _ := s.cold(w); !bytes.Equal(got, data) {
		t.Fatal("the volume does not read as the image")
	}

	p := s.open(w, t.TempDir(), "srv-w", 1)
	s.write(p, 0, 0x11)
	if _, err := p.CutVolume(s.ctx, "v1", 0); err != nil {
		t.Fatal(err)
	}
	s.write(p, 3, 0x12)
	if _, err := p.CutVolume(s.ctx, "v1", 0); err != nil {
		t.Fatal(err)
	}
	want := s.guestReads(p)
	det := s.detach(p, w)
	if _, err := s.cat.CleanNamed(s.ctx, w); err != nil {
		t.Fatal(err)
	}
	cleaned := len(s.filesUnder(w.ID))
	back := refused("after it was written to, checkpointed and cleaned")
	t.Logf("files of the first try that came back under the detached volume: %d", back)
	if got, _ := s.cold(w); !bytes.Equal(got, want) {
		t.Fatal("after the first try's late requests the volume does not read what its guest wrote")
	}

	// The next cleaning pass takes away what came back and nothing else.
	if _, err := s.cat.CleanNamed(s.ctx, w); err != nil {
		t.Fatal(err)
	}
	if left := len(s.filesUnder(w.ID)); left != cleaned {
		t.Errorf("after the next cleaning pass %d files are under the volume's id; %d were before the late requests", left, cleaned)
	}
	if got, _ := s.cold(w); !bytes.Equal(got, want) {
		t.Fatal("after the next cleaning pass the volume does not read what its guest wrote")
	}

	at := layout.At{VolumeID: w.ID, Gen: det.Gen}
	if del, err := s.cat.DeleteNamedVolume(s.ctx, w, at); err != nil || del.Record.State != layout.StateDeleted {
		t.Fatalf("the delete: %q %v", del.Record.State, err)
	}
	back = refused("after it was deleted")
	if back != len(s.filesUnder(w.ID)) || back == 0 {
		t.Errorf("after the delete %d files of the first try came back, %d are under the volume's id; want the same, and not none", back, len(s.filesUnder(w.ID)))
	}
	if _, err := s.cat.DeleteNamedVolume(s.ctx, w, at); err != nil || len(s.filesUnder(w.ID)) != 0 {
		t.Errorf("the same delete again: %v, %d files left; want none", err, len(s.filesUnder(w.ID)))
	}
	if _, err := s.cat.StartNamedFrom(s.ctx, "w", "img"); !errors.Is(err, chunkstore.ErrNamedDeleted) {
		t.Errorf("a start at the deleted volume's name: %v; want refused", err)
	}
	if got, _ := s.cold(img); !bytes.Equal(got, data) {
		t.Error("the image does not read whole")
	}
}

// Two names started from one image at the same moment are two volumes with
// two ids. One is deleted to its end: the other reads all its data, after a
// cleaning pass and after a new start of its server on an empty disk.
func TestStartFromImageTwoNamesDeleteOfOneKeepsTheOther(t *testing.T) {
	s := newStartStore(t)
	img, data := s.image("img", 0xa0)
	names := []string{"w1", "w2"}
	var refs [2]chunkstore.VolumeRef
	var errs [2]error
	begin := make(chan struct{})
	var wg sync.WaitGroup
	for i, n := range names {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-begin
			res, err := s.cat.StartNamedFrom(s.ctx, n, "img")
			refs[i], errs[i] = res.Ref, err
		}()
	}
	close(begin)
	wg.Wait()
	for i, n := range names {
		if errs[i] != nil {
			t.Fatalf("the start of %s: %v", n, errs[i])
		}
		if refs[i].ID != computedStartID(img.ID, n) {
			t.Errorf("the id of %s is %s; want the computed %s", n, refs[i].ID, computedStartID(img.ID, n))
		}
	}
	if refs[0].ID == refs[1].ID {
		t.Fatalf("both volumes have the id %s", refs[0].ID)
	}
	p1, p2 := s.open(refs[0], t.TempDir(), "srv-1", 1), s.open(refs[1], t.TempDir(), "srv-2", 1)
	s.write(p1, 5, 0x31)
	s.write(p2, 5, 0x32)
	for _, p := range []*DurableProvider{p1, p2} {
		if _, err := p.CutVolume(s.ctx, "v1", 0); err != nil {
			t.Fatal(err)
		}
	}
	want := s.guestReads(p2)
	if !bytes.Equal(want[:4096], data[:4096]) || want[5*startChunkBlocks*4096] != 0x32 {
		t.Fatal("fixture: the second volume does not hold the image's data and its own write")
	}
	det1 := s.detach(p1, refs[0])
	if del, err := s.cat.DeleteNamedVolume(s.ctx, refs[0], layout.At{VolumeID: refs[0].ID, Gen: det1.Gen}); err != nil || del.Record.State != layout.StateDeleted {
		t.Fatalf("the delete of the first: %q %v", del.Record.State, err)
	}
	if n := len(s.filesUnder(refs[0].ID)); n != 0 {
		t.Fatalf("the delete left %d files of the first", n)
	}
	if got, _ := s.cold(refs[1]); !bytes.Equal(got, want) {
		t.Fatal("after the delete of the first the second does not read its data")
	}
	det2 := s.detach(p2, refs[1])
	if _, err := s.cat.CleanNamed(s.ctx, refs[1]); err != nil {
		t.Fatal(err)
	}
	p3 := s.open(refs[1], t.TempDir(), "srv-3", det2.Gen)
	if !bytes.Equal(s.guestReads(p3), want) {
		t.Fatal("after a cleaning pass and a new start on an empty disk the second does not read its data")
	}
}

// A name is started from image X and breaks off, then it is started from
// image Y: the volume is Y's. The files of X stay under their own id and the
// volume refers to none of them.
func TestStartFromImageAnotherImageAfterABrokenTry(t *testing.T) {
	s := newStartStore(t)
	x, _ := s.image("x", 0xa0)
	y, dataY := s.image("y", 0xb0)
	late := &lateFiler{Filer: s.f}
	if _, err := s.catalog(late).StartNamedFrom(s.ctx, "w", "x"); err == nil {
		t.Fatal("fixture: the first try did not break off")
	}
	left := s.filesUnder(computedStartID(x.ID, "w"))
	if len(left) == 0 {
		t.Errorf("the broken try left nothing under the computed id %s", computedStartID(x.ID, "w"))
	}
	res, err := s.cat.StartNamedFrom(s.ctx, "w", "y")
	if err != nil || res.Outcome != chunkstore.NamedCreated {
		t.Fatalf("the start from y: %q %v", res.Outcome, err)
	}
	if res.Ref.ID != computedStartID(y.ID, "w") || res.Ref.Base() != y.ID {
		t.Errorf("the volume: id %s, image %s; want the computed %s of image %s", res.Ref.ID, res.Ref.Base(), computedStartID(y.ID, "w"), y.ID)
	}
	got, owners := s.cold(res.Ref)
	if !bytes.Equal(got, dataY) || len(owners) != 1 || !owners[y.ID] {
		t.Errorf("the volume reads as y: %t; its references name the ids %v; want only y's %s", bytes.Equal(got, dataY), owners, y.ID)
	}
	if !sameTree(s.filesUnder(computedStartID(x.ID, "w")), left) {
		t.Error("the files of the broken try changed")
	}
	if accepted, _ := late.deliver(t); accepted {
		t.Error("the late create of the try from x was accepted")
	}
}
