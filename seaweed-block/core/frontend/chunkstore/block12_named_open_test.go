package chunkstore

import (
	"context"
	"errors"
	"path"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/retain"
)

// Block 1.2: a named volume's record is found BY NAME ALONE at
// names/<name>; everything else of the volume is under ids/<full id>/. The
// path is the mark, and the two namespaces never fall back to each other.

var namedOpenGeo = layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4096}

// lookupLog records every path a catalog looks up or updates.
type lookupLog struct {
	Filer
	mu      sync.Mutex
	lookups []string
	updates []string
}

func (l *lookupLog) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	l.mu.Lock()
	l.lookups = append(l.lookups, path.Join(dir, name))
	l.mu.Unlock()
	return l.Filer.LookupEntry(ctx, dir, name)
}

func (l *lookupLog) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	l.mu.Lock()
	l.updates = append(l.updates, path.Join(dir, e.Name))
	l.mu.Unlock()
	return l.Filer.UpdateEntry(ctx, dir, e, expected)
}

func (l *lookupLog) under(prefix string) (n int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, p := range l.lookups {
		if strings.HasPrefix(p, prefix) {
			n++
		}
	}
	return n
}

// plantRecord writes h at dir/name with the metadata a record carries, at
// generation 1.
func plantRecord(t *testing.T, ff *fakeFiler, dir, name string, h layout.Head) {
	t.Helper()
	plantRecordAt(t, ff, dir, name, h, 1)
}

// plantRecordAt is plantRecord at generation gen.
func plantRecordAt(t *testing.T, ff *fakeFiler, dir, name string, h layout.Head, gen uint64) {
	t.Helper()
	raw, err := h.Encode()
	if err != nil {
		t.Fatal(err)
	}
	e := layoutEntry(name, raw)
	e.Extended = map[string][]byte{layoutKind: []byte("head"), layoutGen: []byte(strconv.FormatUint(gen, 10)), layoutVolume: []byte(h.VolumeID.String())}
	ff.mu.Lock()
	ff.entries[path.Join(dir, name)] = e
	ff.mu.Unlock()
}

func namedOpenFixture(t *testing.T, name string) (context.Context, *fakeFiler, *lookupLog, *BCatalog, layout.VolumeID) {
	t.Helper()
	ff := newFakeFiler()
	log := &lookupLog{Filer: ff}
	cat, err := NewBCatalog(log, newFakeBlobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	id, err := layout.NewVolumeID()
	if err != nil {
		t.Fatal(err)
	}
	h, err := layout.NamedBirth(id, namedOpenGeo)
	if err != nil {
		t.Fatal(err)
	}
	plantRecord(t, ff, "/blocks/names", name, h)
	return context.Background(), ff, log, cat, id
}

func TestOpenNamedFindsTheRecordByNameAlone(t *testing.T) {
	ctx, _, _, cat, id := namedOpenFixture(t, "n")
	ref, h, err := cat.OpenNamed(ctx, "n")
	if err != nil {
		t.Fatalf("open by name: %v", err)
	}
	if !ref.IsNamed() || ref.Name != "n" || ref.ID != id || h.VolumeID != id {
		t.Fatalf("ref %+v head id %s, want the record's id %s", ref, h.VolumeID, id)
	}
	if g, ok := h.Birth(); !ok || g != namedOpenGeo {
		t.Fatalf("birth %+v %t", g, ok)
	}
	if want := "ids/" + id.String(); ref.Dir() != want {
		t.Fatalf("object directory %q, want %q", ref.Dir(), want)
	}
	got, found, err := cat.ReadHead(ctx, ref)
	if err != nil || !found || got.VolumeID != id {
		t.Fatalf("read through the ref: %+v %t %v", got.VolumeID, found, err)
	}
}

func TestANamedRecordIsWrittenAtItsNameAndObjectsUnderItsID(t *testing.T) {
	ctx, ff, log, cat, id := namedOpenFixture(t, "n")
	ref, _, err := cat.OpenNamed(ctx, "n")
	if err != nil {
		t.Fatal(err)
	}
	s, err := cat.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	me := layout.HolderID{Epoch: 1, Holder: "a", ClaimID: "k"}
	h, err := layout.RunClaim(ctx, s, okClaimLease{}, me)
	if err != nil || h.Holder != "a" {
		t.Fatalf("claim: %+v %v", h.Holder, err)
	}
	if len(log.updates) != 1 || log.updates[0] != "/blocks/names/n" {
		t.Fatalf("record writes %v, want one at /blocks/names/n", log.updates)
	}
	if g, ok := h.Birth(); !ok || g != namedOpenGeo {
		t.Fatalf("birth after a write: %+v %t", g, ok)
	}
	data := []byte("x")
	if err := s.Create(ctx, layout.NameChunk(0, data).Path(), data, "s"); err != nil {
		t.Fatalf("object create: %v", err)
	}
	objs := 0
	ff.mu.Lock()
	for p := range ff.entries {
		switch {
		case p == "/blocks/names/n":
		case strings.HasPrefix(p, "/blocks/ids/"+id.String()+"/"):
			objs++
		default:
			t.Errorf("an entry outside names/n and ids/<id>/: %s", p)
		}
	}
	ff.mu.Unlock()
	if objs == 0 {
		t.Fatal("no object under ids/<id>/")
	}
}

func TestANamedStoreRefusesARecordOfAnotherIdentity(t *testing.T) {
	other := layout.Geometry{SizeBytes: 128 * 4096, BlockSize: 4096, ChunkBytes: 4096}
	for name, swap := range map[string]func(id layout.VolumeID) (layout.VolumeID, layout.Geometry){
		"another id": func(layout.VolumeID) (layout.VolumeID, layout.Geometry) {
			id, _ := layout.NewVolumeID()
			return id, namedOpenGeo
		},
		"another geometry": func(id layout.VolumeID) (layout.VolumeID, layout.Geometry) { return id, other },
	} {
		t.Run(name, func(t *testing.T) {
			ctx, ff, log, cat, id := namedOpenFixture(t, "n")
			ref, _, err := cat.OpenNamed(ctx, "n") // the cold first open fixes the identity
			if err != nil {
				t.Fatal(err)
			}
			nid, ng := swap(id)
			h, err := layout.NamedBirth(nid, ng)
			if err != nil {
				t.Fatal(err)
			}
			plantRecord(t, ff, "/blocks/names", "n", h)
			if _, _, err := cat.ReadHead(ctx, ref); !errors.Is(err, layout.ErrIdentity) {
				t.Fatalf("read of a record of another identity: %v, want ErrIdentity", err)
			}
			s, err := cat.Store(ref)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := layout.RunClaim(ctx, s, okClaimLease{}, layout.HolderID{Epoch: 1, Holder: "a", ClaimID: "k"}); err == nil {
				t.Fatal("a write went through on a record of another identity")
			}
			if len(log.updates) != 0 {
				t.Fatalf("writes sent: %v, want none", log.updates)
			}
		})
	}
}

func TestTheTwoNamespacesNeverFallBack(t *testing.T) {
	ctx, _, log, cat, id := namedOpenFixture(t, "n")
	// An unnamed ref with the named volume's spelling and id reads its own
	// path only: nothing is there, and names/ and ids/ are not looked at.
	if _, found, err := cat.ReadHead(ctx, VolumeRef{Name: "n", ID: id}); err != nil || found {
		t.Fatalf("unnamed read of a named spelling: found %t err %v, want absent", found, err)
	}
	if n := log.under("/blocks/names") + log.under("/blocks/ids"); n != 0 {
		t.Fatalf("an unnamed read looked %d times under names/ or ids/", n)
	}
	// A named open of an unnamed volume's spelling reads names/ only.
	u := newRef(t, "u")
	if _, err := cat.CreateVolume(ctx, u, namedOpenGeo); err != nil {
		t.Fatal(err)
	}
	log.mu.Lock()
	log.lookups = nil
	log.mu.Unlock()
	if _, _, err := cat.OpenNamed(ctx, "u"); !errors.Is(err, layout.ErrHeadAbsent) {
		t.Fatalf("named open of an unnamed spelling: %v, want ErrHeadAbsent", err)
	}
	if n := log.under("/blocks/" + u.Dir()); n != 0 {
		t.Fatalf("a named open looked %d times in the unnamed volume's directory", n)
	}
}

func TestARecordInTheWrongNamespaceIsRefused(t *testing.T) {
	ctx, ff, _, cat, _ := namedOpenFixture(t, "n")
	id, _ := layout.NewVolumeID()
	// An unnamed-form record (no birth) under names/.
	plantRecord(t, ff, "/blocks/names", "x", layout.Unclaimed(id, nil))
	if _, _, err := cat.OpenNamed(ctx, "x"); !errors.Is(err, layout.ErrMalformed) {
		t.Fatalf("a record without birth under names/: %v, want ErrMalformed", err)
	}
	// A named-form record at an unnamed path.
	h, err := layout.NamedBirth(id, namedOpenGeo)
	if err != nil {
		t.Fatal(err)
	}
	u := VolumeRef{Name: "y", ID: id}
	plantRecord(t, ff, "/blocks/"+u.Dir(), layout.HeadName, h)
	if _, _, err := cat.ReadHead(ctx, u); !errors.Is(err, layout.ErrMalformed) {
		t.Fatalf("a record with birth at an unnamed path: %v, want ErrMalformed", err)
	}
}

func TestAnUnnamedOnlyOperationRefusesANamedRef(t *testing.T) {
	ctx, _, log, cat, id := namedOpenFixture(t, "n")
	ref, _, err := cat.OpenNamed(ctx, "n")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cat.Usage(ctx, ref); !errors.Is(err, ErrNamedVolume) {
		t.Fatalf("usage of a named volume: %v, want ErrNamedVolume", err)
	}
	if n := log.under("/blocks/ids/" + id.String() + "/" + layout.VolumeName); n != 0 {
		t.Fatalf("the refusal read a VOLUME %d times: the path is the mark", n)
	}
}

// The two writers that reach a store with no named form are refused for a
// named volume, with no write: retention's policy write and the operator's
// release. (Limits: a named volume's policy cannot be set, and the release is
// an unnamed volume's tool.)
func TestRetentionWriteAndReleaseRefuseANamedVolume(t *testing.T) {
	ctx, ff, w, cat := namedCreateFixture(t)
	res, err := cat.CreateNamed(ctx, "n", namedOpenGeo)
	if err != nil {
		t.Fatal(err)
	}
	src := newRef(t, "src")
	if _, err := cat.CreateVolume(ctx, src, namedOpenGeo); err != nil {
		t.Fatal(err)
	}
	before := len(entriesUnder(ff, "/"))
	w.reset()
	if err := cat.SetRetention(ctx, res.Ref, retain.Policy{KeepNewest: 1}); !errors.Is(err, ErrNamedVolume) {
		t.Fatalf("retention write on a named volume: %v, want ErrNamedVolume", err)
	}
	if _, err := cat.ReleaseTarget(ctx, src, res.Ref); !errors.Is(err, ErrNamedVolume) {
		t.Fatalf("release pointed at a named target: %v, want ErrNamedVolume", err)
	}
	if _, err := cat.ReleaseTarget(ctx, res.Ref, src); !errors.Is(err, ErrNamedVolume) {
		t.Fatalf("release pointed at a named source: %v, want ErrNamedVolume", err)
	}
	if got := w.sent(); len(got) != 0 || len(entriesUnder(ff, "/")) != before {
		t.Fatalf("a refused call wrote: %v", got)
	}
	// By spelling in the unnamed namespace the release is the legacy tool: it
	// may write under name-id8, never under names/ or ids/.
	spelled := VolumeRef{Name: "n", ID: res.Ref.ID}
	_, _ = cat.ReleaseTarget(ctx, src, spelled)
	for _, s := range w.sent() {
		if strings.Contains(s, "/blocks/names") || strings.Contains(s, "/blocks/ids") {
			t.Fatalf("the legacy release wrote in the named namespace: %s", s)
		}
	}
}

// No code path creates a volume object of the old named layout (format 2):
// the unnamed create refuses to write one, and refuses to complete one it
// finds (a VOLUME left without its record), writing nothing.
func TestTheUnnamedCreateNeitherWritesNorCompletesTheOldNamedLayout(t *testing.T) {
	ctx, ff, w, cat := namedCreateFixture(t)
	v := newRef(t, "v")
	s, err := cat.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	old := layout.Volume{ID: v.ID, Name: "v", Format: layout.VolumeFormatNamed, Geometry: namedOpenGeo}
	if _, err := layout.CreateVolume(ctx, s, old); !errors.Is(err, layout.ErrIdentity) {
		t.Fatalf("a create of the old named layout: %v, want refused", err)
	}
	if got := w.sent(); len(got) != 0 {
		t.Fatalf("the refused create sent %v", got)
	}
	// A VOLUME of that layout left behind, with no record: the ordinary
	// create over it (same id, same geometry) does not write the record.
	if err := s.CreateVolumeRecord(ctx, old); err != nil {
		t.Fatal(err)
	}
	before := len(entriesUnder(ff, "/"))
	if _, err := cat.CreateVolume(ctx, v, namedOpenGeo); !errors.Is(err, layout.ErrIdentity) {
		t.Fatalf("the ordinary create over an old named VOLUME: %v, want refused", err)
	}
	if _, found, _ := cat.ReadHead(ctx, v); found || len(entriesUnder(ff, "/")) != before {
		t.Fatal("the refused create wrote a record")
	}
}
