package main

import (
	"context"
	"fmt"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	filerpb "github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// stallFiler holds the volume's VOLUME lookup (lookup) or every pool listing
// (list) until the call's deadline: a store that takes the call and never
// answers.
type stallFiler struct {
	*memChunkStore
	lookup, list bool
}

func (f *stallFiler) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	if f.lookup && (name == layout.VolumeName || path.Base(dir) == layout.NamedRecordDir) && !inStartupProbe(dir, name) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return f.memChunkStore.LookupEntry(ctx, dir, name)
}

func (f *stallFiler) ListEntries(ctx context.Context, dir, prefix, startAfter string, limit uint32) ([]*filerpb.Entry, error) {
	if f.list && strings.Contains(dir, "/"+layout.PoolDir) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return f.memChunkStore.ListEntries(ctx, dir, prefix, startAfter, limit)
}

// cliNamedVolume creates a named volume by the one create, with one
// committed chunk, Detached.
func cliNamedVolume(t *testing.T, store *memChunkStore, name string) chunkstore.VolumeRef {
	t.Helper()
	cat, err := chunkstore.NewBCatalog(store, store, defaultChunkPathCLI)
	if err != nil {
		t.Fatal(err)
	}
	geo := layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}
	res, err := cat.CreateNamed(context.Background(), name, geo)
	if err != nil {
		t.Fatal(err)
	}
	v := res.Ref
	// Claimed, one chunk committed by change and detached, through the
	// holder's own remote (as a holder runs them).
	ctx := context.Background()
	s, err := cat.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	me := layout.HolderID{Epoch: 1, Holder: "s/r", ClaimID: "k"}
	// The birth decides the path: the born record is claimed at its exact
	// version (StartAt), never through layout.Start.
	born, _, err := s.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	h, err := layout.StartAt(ctx, s, "s/r", layout.Endpoint{}, layout.LocalRoot{Geometry: geo, ClaimID: "k", Fresh: true, Position: born.Position, CanStartFrom: anyStart}, layout.At{VolumeID: born.VolumeID, Gen: born.Gen})
	if err != nil {
		t.Fatal(err)
	}
	r, err := chunkstore.NewLayoutRemote(cat, v, me)
	if err != nil {
		t.Fatal(err)
	}
	defer r.BindHead(h)()
	if _, err := r.Begin(ctx); err != nil {
		t.Fatal(err)
	}
	data := []byte("chunk of " + name)
	key := r.ChunkKey(1, layout.Sum(data))
	if err := r.Put(ctx, key, data); err != nil {
		t.Fatal(err)
	}
	commit := func(next storage.ChunkHead, changes map[uint64]*storage.ChunkRef) {
		t.Helper()
		cur, err := r.GetHead(ctx)
		if err != nil {
			t.Fatal(err)
		}
		exp := storage.ChunkHeadVersion{Gen: cur.Gen, Epoch: 1}
		if err := r.CheckCommitDelta(ctx, exp, next, changes); err != nil {
			t.Fatal(err)
		}
		if _, err := r.CASHeadDelta(ctx, exp, next, changes); err != nil {
			t.Fatal(err)
		}
	}
	commit(storage.ChunkHead{Epoch: 1, RemoteLSN: 1}, map[uint64]*storage.ChunkRef{1: {Key: key, SHA256: layout.Sum(data), Encoding: "full"}})
	commit(storage.ChunkHead{Epoch: 1, RemoteLSN: 2, State: "detached"}, map[uint64]*storage.ChunkRef{})
	return v
}

// The volume delete's format read and its named sweep stay inside the
// command's budget: a stalled VOLUME lookup or a stalled pool listing makes
// the command exit within --timeout, for a named and for an unnamed volume;
// an interrupted named sweep is finished by a rerun from Deleting.
func TestBlock12VolumeDeleteBoundedOnAStalledStore(t *testing.T) {
	const bound = 600 * time.Millisecond
	for _, c := range []struct {
		name         string
		named        bool
		lookup, list bool
	}{
		{"named, stalled lookup", true, true, false},
		{"unnamed, stalled lookup", false, true, false},
		{"named, stalled listing", true, false, true},
		{"unnamed, stalled listing", false, false, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			store := newMemChunkStore()
			useMemChunkStore(t, store)
			var v chunkstore.VolumeRef
			if c.named {
				v = cliNamedVolume(t, store, "bounded-named")
			} else {
				v = cliVolume(t, store, "bounded-unnamed", "daily")
				cliDetach(t, store, v)
			}
			f := &stallFiler{memChunkStore: store, lookup: c.lookup, list: c.list}
			dialChunkFiler = func(string, link.TLSFiles) (chunkstore.Filer, func() error, error) {
				return f, func() error { return nil }, nil
			}
			addr := startFakeLifecycle(t, &fakeLifecycle{})
			args := cliArgs("volume-delete", volArgs("volume", v), []string{"--master", addr, "--request-id", "bounded-delete", "--timeout", bound.String()})
			if c.named { // the named delete: by name, against the store, no master
				ncat, err := chunkstore.NewBCatalog(store, store, defaultChunkPathCLI)
				if err != nil {
					t.Fatal(err)
				}
				nh, _, err := ncat.ReadHead(context.Background(), v)
				if err != nil {
					t.Fatal(err)
				}
				args = []string{"named-delete", "--chunk-filer", "filer:18888", "--name", v.Name, "--at", fmt.Sprintf("%s,%d", v.ID, nh.Gen), "--timeout", bound.String()}
			}
			start := time.Now()
			code, out, _ := runChunkWithin(t, bound+5*time.Second, args...)
			if code == 0 {
				t.Fatalf("the delete succeeded against a stalled store: %s", out)
			}
			if e := chunkErrorOut(t, out); !e.Retryable {
				t.Fatalf("a stalled store's answer is not retryable: %d %s", code, out)
			}
			if took := time.Since(start); took > bound+3*time.Second {
				t.Fatalf("the command took %s against a %s budget", took, bound)
			}
			if !c.named || !c.list {
				return
			}
			cat, err := chunkstore.NewBCatalog(store, store, defaultChunkPathCLI)
			if err != nil {
				t.Fatal(err)
			}
			if h, _, err := cat.ReadHead(context.Background(), v); err != nil || h.State != layout.StateDeleting {
				t.Fatalf("after the interrupted sweep: HEAD %q, %v; want Deleting", h.State, err)
			}
			f.list = false
			if code, out, _ := runChunkWithin(t, bound+5*time.Second, args...); code != 0 {
				t.Fatalf("the rerun from Deleting: %d %s", code, out)
			}
			if h, _, err := cat.ReadHead(context.Background(), v); err != nil || h.State != layout.StateDeleted {
				t.Fatalf("after the rerun: HEAD %q, %v; want Deleted", h.State, err)
			}
		})
	}
}
