package chunkstore

import (
	"context"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

func TestMemFiler_Contract(t *testing.T) {
	ctx := context.Background()
	m := NewMemFiler()
	ent := func(name, v string) *filerpb.Entry {
		return &filerpb.Entry{Name: name, Extended: map[string][]byte{"k": []byte(v)}}
	}
	for _, n := range []string{"b", "a", "c"} {
		if err := m.CreateEntry(ctx, "/d", ent(n, "1"), true); err != nil {
			t.Fatal(err)
		}
	}
	if err := m.CreateEntry(ctx, "/d", ent("a", "2"), true); !errors.Is(err, ErrExists) {
		t.Fatalf("exclusive create over an entry: %v", err)
	}
	if err := m.CreateEntry(ctx, "/d/sub", ent("x", "1"), true); err != nil {
		t.Fatal(err)
	}
	// The filer makes parent directory entries on create (weed/filer/filer.go
	// ensureParentDirectoryEntry), so the create of /d/sub/x made the
	// directory /d/sub: a child of /d. Its own child x is not.
	list, err := m.ListEntries(ctx, "/d", "", "a", 10)
	if err != nil || len(list) != 3 || list[0].Name != "b" || list[1].Name != "c" || list[2].Name != "sub" || !list[2].GetIsDirectory() {
		t.Fatalf("list after a: %v %v (children only, in name order, the made directory sub included)", list, err)
	}
	for _, e := range list {
		if e.Name == "x" {
			t.Fatalf("list after a: %v lists the grandchild x", list)
		}
	}
	if err := m.UpdateEntry(ctx, "/d", ent("a", "3"), map[string][]byte{"k": []byte("9")}); !errors.Is(err, ErrPrecondition) {
		t.Fatalf("update with a wrong expectation: %v", err)
	}
	if err := m.UpdateEntry(ctx, "/d", ent("a", "3"), map[string][]byte{"k": []byte("1")}); err != nil {
		t.Fatal(err)
	}
	if e, err := m.LookupEntry(ctx, "/d", "a"); err != nil || string(e.Extended["k"]) != "3" {
		t.Fatalf("lookup after update: %v %v", e, err)
	}
	if err := m.DeleteEntry(ctx, "/d", "a", map[string][]byte{"k": []byte("1")}); !errors.Is(err, ErrPrecondition) {
		t.Fatalf("delete with a wrong expectation: %v", err)
	}
	if err := m.DeleteEntry(ctx, "/d", "a", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := m.LookupEntry(ctx, "/d", "a"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("lookup after delete: %v", err)
	}
}

// Degraded growth never goes below two copies (degradedGrowthMinCopies in
// weed/topology/volume_growth_degraded.go; degradedPlacements tries totals
// from copies-1 down to it), so a two-copy placement such as 010 never
// degrades: with a rack down it is refused even with degraded growth on.
// A three-copy placement (020) with a rack down degrades to two copies in
// the racks left.
func TestMemFiler_TwoCopyPlacementNeverDegrades(t *testing.T) {
	ctx := context.Background()
	m := NewMemFiler()
	b := m.Blobs()
	m.SetTopology([]string{"rackA", "rackA", "rackB"}, 2, true)
	fid, err := b.Put(ctx, []byte("x"))
	if got := m.CopyRacks(fid); err != nil || len(got) != 2 || got[0] == got[1] {
		t.Fatalf("010 with two racks up: %v %v, want one copy in each rack", got, err)
	}
	m.SetTopology([]string{"rackA", "rackA"}, 2, true)
	if fid, err := b.Put(ctx, []byte("x")); err == nil || errors.Is(err, storage.ErrChunkRemoteFull) {
		t.Fatalf("010 with one rack up and degraded growth on: fid %q err %v, want an unplaceable refusal (no degradation below two copies)", fid, err)
	}
	m.SetTopology([]string{"rackA", "rackB"}, 3, true)
	fid, err = b.Put(ctx, []byte("x"))
	if got := m.CopyRacks(fid); err != nil || len(got) != 2 || got[0] != "rackA" || got[1] != "rackB" {
		t.Fatalf("020 with rackC down and degraded growth on: %v %v, want [rackA rackB]", got, err)
	}
	m.SetTopology([]string{"rackA", "rackB"}, 3, false)
	if _, err := b.Put(ctx, []byte("x")); err == nil {
		t.Fatal("020 with rackC down, no degraded growth: placed, want refused")
	}
}

// The real filer frees an update's garbage by identity-set membership
// (weed/filer/filechunks.go DoMinusChunks): a fid the new entry still names
// is never freed, however many times the old entry listed it. Immediate and
// delayed frees both keep it; a fid the new entry drops is still freed.
func TestMemFiler_RetainedDuplicateChunkIsNotFreed(t *testing.T) {
	for _, delay := range []string{"immediate", "delayed"} {
		t.Run(delay, func(t *testing.T) {
			ctx := context.Background()
			m := NewMemFiler()
			if delay == "delayed" {
				m.SetFreeDelay(-1)
			}
			b := m.Blobs()
			f, err := b.Put(ctx, []byte("kept"))
			if err != nil {
				t.Fatal(err)
			}
			g, err := b.Put(ctx, []byte("dropped"))
			if err != nil {
				t.Fatal(err)
			}
			if err := m.CreateEntry(ctx, "/d", ctEntry("e", nil, f, f, g), true); err != nil {
				t.Fatal(err)
			}
			if err := m.UpdateEntry(ctx, "/d", ctEntry("e", nil, f), nil); err != nil {
				t.Fatal(err)
			}
			m.FlushFrees()
			if _, err := b.Get(ctx, f); err != nil {
				t.Fatalf("[f,f,g] -> [f]: f freed while the entry still names it: %v", err)
			}
			if _, err := b.Get(ctx, g); err == nil {
				t.Fatal("[f,f,g] -> [f]: g, which the entry dropped, is still readable after the frees ran")
			}
		})
	}
}

// An empty rack list is a topology with no volume server up, not an
// unconfigured one: every put is refused as unplaceable (not a full store),
// with or without degraded growth. Only nil turns placement off.
func TestMemFiler_NoRackUpIsUnplaceable(t *testing.T) {
	ctx := context.Background()
	for _, degraded := range []bool{false, true} {
		m := NewMemFiler()
		b := m.Blobs()
		m.SetTopology([]string{}, 3, degraded)
		if fid, err := b.Put(ctx, []byte("x")); err == nil || errors.Is(err, storage.ErrChunkRemoteFull) {
			t.Fatalf("no rack up, degraded growth %v: fid %q err %v, want an unplaceable refusal", degraded, fid, err)
		}
		m.SetTopology(nil, 3, degraded)
		fid, err := b.Put(ctx, []byte("x"))
		if err != nil || m.CopyRacks(fid) != nil {
			t.Fatalf("no topology, degraded growth %v: fid %q err %v copies %v, want placed with no placement", degraded, fid, err, m.CopyRacks(fid))
		}
	}
}

// flakyBlobs fails the put numbered failAt (0-based) once with an error that
// is not a capacity refusal; every other call goes to the store.
type flakyBlobs struct {
	Blobs
	n, failAt int
}

func (f *flakyBlobs) Put(ctx context.Context, data []byte) (string, error) {
	n := f.n
	f.n++
	if n == f.failAt {
		return "", errors.New("transient: connection reset")
	}
	return f.Blobs.Put(ctx, data)
}

// ctFillToFull marks each object with its place among the puts that
// succeeded, so a transient failure in between does not shift what a kept
// object must read back as (the E5 delete cell reads fids[1] as marker 1).
func TestCtFillToFullMarksTheSuccessfulPuts(t *testing.T) {
	m := NewMemFiler()
	m.SetCap(1<<20, 0)
	b := &flakyBlobs{Blobs: m.Blobs(), failAt: 1}
	fids := ctFillToFull(t, memContractTarget(t), b)
	if len(fids) < 2 {
		t.Fatalf("filled with %d objects, want at least 2", len(fids))
	}
	kept := make([]byte, ctFillObject)
	kept[0] = 1
	ctReadsBack(t, b, fids[1], kept, "the second object put")
}
