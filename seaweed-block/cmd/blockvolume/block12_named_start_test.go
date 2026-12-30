package main

import (
	"context"
	"errors"
	"fmt"
	"path"
	"path/filepath"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// The start of a named volume's process, the parts a unit test reaches:
// the store read before anything local, the exits of a refused start, the
// opening at the exact version, the attach check against the birth, and a
// host configured with no master. (The process itself is tested on Linux.)

func TestStartNamedVolumeReadsTheRecordBeforeTheHostAndBeforeAnythingLocal(t *testing.T) {
	ctx, cat, res, f := namedOpenFixture(t)
	base := f.durableRoot
	closed := false
	ns, out := startNamedVolume(ctx, &f, func(chunkFlags) (chunkWiring, error) {
		return chunkWiring{bCatalog: cat, close: func() error { closed = true; return nil }}, nil
	})
	if out != nil {
		t.Fatalf("a Detached record at the version named: exit %d %s: %s", out.code, out.reason, out.detail)
	}
	if !ns.open.ref.IsNamed() || ns.open.ref.ID != res.Ref.ID || ns.chunk.bCatalog != cat || closed {
		t.Fatalf("the start keeps reference %+v, catalog kept %t, wiring closed %t", ns.open.ref, ns.chunk.bCatalog == cat, closed)
	}
	// What the record said is what the rest of the run uses.
	if want := filepath.Join(base, res.Ref.ID.String()); f.durableRoot != want {
		t.Fatalf("the durable root is %q; want the record's own directory %q", f.durableRoot, want)
	}
	if f.durableBlocks != 3072 || f.durableBlockSize != 4096 {
		t.Fatalf("the create geometry is %d blocks of %d; want the record's birth, 3072 of 4096", f.durableBlocks, f.durableBlockSize)
	}
	rootIsEmpty(t, base) // nothing local yet: the store is opened later, by the provider
}

func TestStartNamedVolumeExits(t *testing.T) {
	t.Run("a refusal is final: exit 78, nothing created, the wiring closed", func(t *testing.T) {
		ctx, cat, _, f := namedOpenFixture(t)
		base := f.durableRoot
		f.namedOpen.Gen = 9 // the record is Detached at 1
		closed := false
		_, out := startNamedVolume(ctx, &f, func(chunkFlags) (chunkWiring, error) {
			return chunkWiring{bCatalog: cat, close: func() error { closed = true; return nil }}, nil
		})
		if out == nil || out.code != exitWorkspaceSuperseded || out.reason != "named_open_refused" {
			t.Fatalf("exit %+v; want %d %s (the shipped units do not restart it)", out, exitWorkspaceSuperseded, "named_open_refused")
		}
		if !strings.Contains(out.detail, "generation 1") || !strings.Contains(out.detail, "no local store was created") || !closed || f.durableRoot != base {
			t.Fatalf("detail %q, wiring closed %t, durable root %q", out.detail, closed, f.durableRoot)
		}
		rootIsEmpty(t, base)
	})
	t.Run("the store cannot be dialled: the restartable exit", func(t *testing.T) {
		_, _, _, f := namedOpenFixture(t)
		_, out := startNamedVolume(context.Background(), &f, func(chunkFlags) (chunkWiring, error) {
			return chunkWiring{}, errors.New("connection refused")
		})
		if out == nil || out.code != exitWorkspaceRetry || out.reason != "named_store_unavailable" {
			t.Fatalf("exit %+v; want %d %s", out, exitWorkspaceRetry, "named_store_unavailable")
		}
		rootIsEmpty(t, f.durableRoot)
	})
	t.Run("the record cannot be read: the restartable exit, not a refusal", func(t *testing.T) {
		ctx := context.Background()
		mf := chunkstore.NewMemFiler()
		failing := &lookupFails{MemFiler: mf}
		cat, err := chunkstore.NewBCatalog(failing, mf.Blobs(), defaultChunkPath)
		if err != nil {
			t.Fatal(err)
		}
		res, err := cat.CreateNamed(ctx, "n1", namedOpenTestGeo)
		if err != nil {
			t.Fatal(err)
		}
		f := flags{namedVolume: "n1", volumeID: "n1", durableRoot: t.TempDir(), namedOpen: layout.At{VolumeID: res.Ref.ID, Gen: res.Gen}}
		failing.fail = true
		_, out := startNamedVolume(ctx, &f, func(chunkFlags) (chunkWiring, error) {
			return chunkWiring{bCatalog: cat, close: func() error { return nil }}, nil
		})
		if out == nil || out.code != exitWorkspaceRetry || out.reason != "named_store_unavailable" {
			t.Fatalf("exit %+v; want %d %s: a failed read is not the record's refusal", out, exitWorkspaceRetry, "named_store_unavailable")
		}
		rootIsEmpty(t, f.durableRoot)
	})
}

// The name of a record with NO birth (a volume born before 1.2, its
// record planted at names/<name>): refused AT THE READ BY NAME, for good,
// BEFORE ANY SEED OR WRITE: zero record writes, zero objects, nothing local,
// exit 78. It never reaches an opening.
//
// The opening itself (layout.StartAt) still accepts a matching old-birth
// volume object: an old-birth record is kept out BY THIS PATH, not by a
// guard in the opening. So the refusal must be the read's own (OpenNamed,
// layout.DecodeNamedHead: "needs version 1 and its birth"): a named start
// that got past the read another way fails this test, and the number of
// production callers of the opening is pinned at one
// (TestTheOpenAtStartHasOneProductionCaller).
func TestStartNamedVolumeRefusesARecordWithNoBirth(t *testing.T) {
	ctx := context.Background()
	mem := chunkstore.NewMemFiler()
	mf := &lookupFails{MemFiler: mem}
	blobs := &countedBlobs{Blobs: mem.Blobs()}
	cat, err := chunkstore.NewBCatalog(mf, blobs, defaultChunkPath)
	if err != nil {
		t.Fatal(err)
	}
	id, _ := layout.NewVolumeID()
	if _, err := cat.CreateVolume(ctx, chunkstore.VolumeRef{Name: "old", ID: id}, namedOpenTestGeo); err != nil {
		t.Fatal(err)
	}
	old, err := mf.LookupEntry(ctx, path.Join(defaultChunkPath, layout.VolumeDir("old", id)), layout.HeadName)
	if err != nil {
		t.Fatal(err)
	}
	entry, err := layout.NamedRecordEntry("old")
	if err != nil {
		t.Fatal(err)
	}
	planted := &filerpb.Entry{Name: entry, Content: old.Content, Extended: old.Extended}
	if err := mf.CreateEntry(ctx, path.Join(defaultChunkPath, layout.NamedRecordDir), planted, true); err != nil {
		t.Fatal(err)
	}
	writes, puts := mf.writes, blobs.puts
	f := flags{namedVolume: "old", volumeID: "old", durableRoot: t.TempDir(), namedOpen: layout.At{VolumeID: id, Gen: 1}}
	if _, err := openNamedVolume(ctx, cat, f); !errors.Is(err, layout.ErrMalformed) || !strings.Contains(err.Error(), "needs version 1 and its birth") {
		t.Fatalf("the named open of an old-birth record: %v; want the read's own refusal (malformed: needs version 1 and its birth)", err)
	}
	_, out := startNamedVolume(ctx, &f, func(chunkFlags) (chunkWiring, error) {
		return chunkWiring{bCatalog: cat, close: func() error { return nil }}, nil
	})
	if out == nil || out.code != exitWorkspaceSuperseded || out.reason != "named_open_refused" || !strings.Contains(out.detail, "needs version 1 and its birth") {
		t.Fatalf("exit %+v; want %d %s, the refusal of the read by name (needs version 1 and its birth)", out, exitWorkspaceSuperseded, "named_open_refused")
	}
	if mf.writes != writes || blobs.puts != puts {
		t.Fatalf("the refused start wrote to the store: %d entry writes (was %d), %d objects (was %d); want none", mf.writes, writes, blobs.puts, puts)
	}
	rootIsEmpty(t, f.durableRoot)
}

// countedBlobs counts every object written.
type countedBlobs struct {
	chunkstore.Blobs
	puts int
}

func (b *countedBlobs) Put(ctx context.Context, data []byte) (string, error) {
	b.puts++
	return b.Blobs.Put(ctx, data)
}

// lookupFails is the in-memory filer with a read that can fail and a count
// of every entry write.
type lookupFails struct {
	*chunkstore.MemFiler
	fail   bool
	writes int
	// lists and deletes count ListEntries and DeleteEntry calls;
	// afterRecordRead, when set, runs ONCE right after the next read of a
	// named record (an entry of names/) has returned.
	lists, deletes  int
	afterRecordRead func()
}

func (l *lookupFails) ListEntries(ctx context.Context, dir, prefix, startAfter string, limit uint32) ([]*filerpb.Entry, error) {
	l.lists++
	return l.MemFiler.ListEntries(ctx, dir, prefix, startAfter, limit)
}

func (l *lookupFails) CreateEntry(ctx context.Context, dir string, e *filerpb.Entry, oExcl bool) error {
	l.writes++
	return l.MemFiler.CreateEntry(ctx, dir, e, oExcl)
}

func (l *lookupFails) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	l.writes++
	return l.MemFiler.UpdateEntry(ctx, dir, e, expected)
}

func (l *lookupFails) UpdateEntryIfChunks(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte, fids []string) error {
	l.writes++
	return l.MemFiler.UpdateEntryIfChunks(ctx, dir, e, expected, fids)
}

func (l *lookupFails) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	l.writes++
	l.deletes++
	return l.MemFiler.DeleteEntry(ctx, dir, name, expected)
}

func (l *lookupFails) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	if l.fail {
		return nil, errors.New("the filer did not answer")
	}
	e, err := l.MemFiler.LookupEntry(ctx, dir, name)
	if hook := l.afterRecordRead; hook != nil && path.Base(dir) == layout.NamedRecordDir {
		l.afterRecordRead = nil
		hook()
	}
	return e, err
}

type fakeNamedOpener struct {
	ensureErr, openErr error
	volume             string
	at                 layout.At
	opens              int
}

func (o *fakeNamedOpener) EnsureStorage(v string) (storage.LogicalStorage, error) {
	return nil, o.ensureErr
}

func (o *fakeNamedOpener) OpenAt(_ context.Context, v string, at layout.At) error {
	o.opens++
	o.volume, o.at = v, at
	return o.openErr
}

// The opening at the exact version: bound and serving, or ONE of three exits:
// refused for good (78, not restarted), stopped by a refused or unanswered
// opening write (75, restarted), a local failure (1).
func TestOpenNamedDurableExits(t *testing.T) {
	id, _ := layout.ParseVolumeID(namedFlagID)
	f := flags{namedVolume: "n1", volumeID: "n1", namedOpen: layout.At{VolumeID: id, Gen: 3}}
	ok := &fakeNamedOpener{}
	if out := openNamedDurable(context.Background(), ok, f); out != nil {
		t.Fatalf("an accepted opening: exit %+v; want none", out)
	}
	if ok.opens != 1 || ok.volume != "n1" || ok.at != f.namedOpen {
		t.Fatalf("the opening was asked %d times for %q at %+v; want once, n1, the version of --at", ok.opens, ok.volume, ok.at)
	}
	for name, c := range map[string]struct {
		opener *fakeNamedOpener
		code   int
		reason string
	}{
		"refused for good by the provider":     {&fakeNamedOpener{openErr: fmt.Errorf("%w: stale", durable.ErrNamedOpeningRefused)}, exitWorkspaceSuperseded, "opening_refused"},
		"not at the version named":             {&fakeNamedOpener{openErr: fmt.Errorf("%w: moved on", layout.ErrNotAtVersion)}, exitWorkspaceSuperseded, "opening_refused"},
		"the opening write refused or unknown": {&fakeNamedOpener{openErr: fmt.Errorf("%w: no answer", durable.ErrOpeningStopped)}, exitWorkspaceRetry, "opening_stopped"},
		"the store does not sync the record":   {&fakeNamedOpener{openErr: fmt.Errorf("claim: %w", &chunkstore.CatalogError{Code: "store_not_synced", Err: storage.ErrChunkStoreNotSynced})}, exitWorkspaceSuperseded, "store_not_synced"},
		"the store did not say so":             {&fakeNamedOpener{openErr: fmt.Errorf("claim: %w", &chunkstore.CatalogError{Code: "store_sync_unknown", Retryable: true})}, exitWorkspaceRetry, "store_sync_unknown"},
		"the local store did not open":         {&fakeNamedOpener{ensureErr: errors.New("disk")}, 1, "named_open_failed"},
		"another failure of the opening":       {&fakeNamedOpener{openErr: errors.New("recovery failed")}, 1, "named_open_failed"},
	} {
		out := openNamedDurable(context.Background(), c.opener, f)
		if out == nil || out.code != c.code || out.reason != c.reason || out.detail == "" {
			t.Errorf("%s: exit %+v; want %d %s with a detail", name, out, c.code, c.reason)
		}
	}
	if o := (&fakeNamedOpener{ensureErr: errors.New("disk")}); openNamedDurable(context.Background(), o, f) == nil || o.opens != 0 {
		t.Errorf("the opening was asked though the local store did not open")
	}
}

func TestNamedAttachCheckComparesWithTheBirth(t *testing.T) {
	ctx, cat, _, f := namedOpenFixture(t)
	o, err := openNamedVolume(ctx, cat, f)
	if err != nil {
		t.Fatal(err)
	}
	check := namedAttachCheck(o)
	birth := durable.ChunkGeometry{NumBlocks: 3072, BlockSize: 4096, ChunkBlocks: 1024}
	if err := check(ctx, "n1", birth); err != nil {
		t.Fatalf("the birth's own geometry: %v", err)
	}
	other := birth
	other.NumBlocks = 4096
	if err := check(ctx, "n1", other); !errors.Is(err, layout.ErrGeometryMismatch) {
		t.Fatalf("another size: %v; want a geometry mismatch", err)
	}
	if err := check(ctx, "another", birth); !errors.Is(err, layout.ErrIdentity) {
		t.Fatalf("another volume's name: %v; want refused", err)
	}
	unnamed := namedOpen{ref: chunkstore.VolumeRef{Name: "n1", ID: o.ref.ID}, geometry: o.geometry}
	if err := namedAttachCheck(unnamed)(ctx, "n1", birth); !errors.Is(err, layout.ErrIdentity) {
		t.Fatalf("a reference not made by OpenNamed: %v; want refused", err)
	}
}

func TestANamedVolumesHostIsConfiguredWithNoMaster(t *testing.T) {
	f := flags{namedVolume: "n1", volumeID: "n1", serverID: "s1", replicaID: "r1", dataAddr: "127.0.0.1:1", ctrlAddr: "127.0.0.1:2"}
	hc := hostConfig(f, nil)
	if !hc.Named || hc.MasterAddr != "" || hc.WorkspaceLease {
		t.Fatalf("host config: named %t, master %q, lease %t; want a named host with no master and no lease", hc.Named, hc.MasterAddr, hc.WorkspaceLease)
	}
	f = flags{volumeID: "v1", masterAddr: "127.0.0.1:9333"}
	if hc := hostConfig(f, nil); hc.Named {
		t.Fatal("an unnamed volume's host is configured as named")
	}
}

// Found by the first Linux run of a refused named start ("ERROR unregistered
// exit reason named_open_refused"): every exit the named start can choose is
// a REGISTERED reason, with the status the registry gives it.
func TestEveryNamedStartExitIsARegisteredReason(t *testing.T) {
	for reason, code := range map[string]int{
		"named_open_refused": exitWorkspaceSuperseded, "named_store_unavailable": exitWorkspaceRetry, "named_local_copy_unknown": exitWorkspaceRetry,
		"opening_refused": exitWorkspaceSuperseded, "opening_stopped": exitWorkspaceRetry, "named_open_failed": 1,
		"store_not_synced": exitWorkspaceSuperseded, "store_sync_unknown": exitWorkspaceRetry,
	} {
		if got, ok := holderExitReasons[reason]; !ok || got != code {
			t.Errorf("exit reason %q: registered %t with status %d; want registered with status %d", reason, ok, got, code)
		}
	}
}
