package chunkstore

import (
	"context"
	"fmt"
	"path"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// segTouches records, while armed, the shards whose segment objects a
// commit looked up or created, and the pool chunks and roots it created.
type segTouches struct {
	mu      sync.Mutex
	armed   bool
	shards  map[string]bool // shard of every segment path looked up or created
	created map[string]int  // "seg", "root", "pool": objects created
}

func (s *segTouches) install(ff *fakeFiler) {
	seg := func(p string) {
		if s.armed && strings.Contains(p, "/seg/") {
			if sh, _, ok := strings.Cut(path.Base(p), "-"); ok {
				s.shards[sh] = true
			}
		}
	}
	ff.afterLookup = func(p string) { s.mu.Lock(); seg(p); s.mu.Unlock() }
	ff.beforeCreate = func(p string) {
		s.mu.Lock()
		defer s.mu.Unlock()
		seg(p)
		if !s.armed {
			return
		}
		for _, kind := range []string{"seg", "root", "pool"} {
			if strings.Contains(p, "/"+kind+"/") {
				s.created[kind]++
			}
		}
	}
}

func (s *segTouches) arm() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.armed, s.shards, s.created = true, map[string]bool{}, map[string]int{}
}

func (s *segTouches) touched() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	for sh := range s.shards {
		out = append(out, sh)
	}
	sort.Strings(out)
	return out
}

// threeShardVolume is a started volume whose HEAD names one chunk in each
// of three shards, committed by a full commit, and the remote that holds it.
func threeShardVolume(t *testing.T) (context.Context, *fakeFiler, *LayoutRemote, storage.ChunkHead) {
	t.Helper()
	ctx := context.Background()
	ff := newFakeFiler()
	cat, err := NewBCatalog(ff, newFakeBlobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	geo := layout.Geometry{SizeBytes: 3 * layout.ShardSize * 4096, BlockSize: 4096, ChunkBytes: 4096}
	v := newRef(t, "v")
	if _, err := cat.CreateVolume(ctx, v, geo); err != nil {
		t.Fatal(err)
	}
	s, err := cat.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	me := layout.HolderID{Epoch: 1, Holder: "a", ClaimID: "k-a"}
	if _, err := layout.Start(ctx, s, okClaimLease{}, layout.HolderID{Epoch: 1, Holder: "a"}, layout.LocalRoot{Geometry: geo, ClaimID: "k-a", Fresh: true, CanStartFrom: anyStart}); err != nil {
		t.Fatal(err)
	}
	r, err := NewLayoutRemote(cat, v, me)
	if err != nil {
		t.Fatal(err)
	}
	h0, err := r.GetHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	first := storage.ChunkHead{Epoch: 1, RemoteLSN: 1, Chunks: map[uint64]storage.ChunkRef{}}
	for sh := uint64(0); sh < 3; sh++ {
		i := sh*layout.ShardSize + 7
		first.Chunks[i] = putChunk(t, ctx, r, i, "first")
	}
	exp := storage.ChunkHeadVersion{Gen: h0.Gen, Epoch: 1}
	if err := r.CheckCommit(ctx, exp, first); err != nil {
		t.Fatal(err)
	}
	if _, err := r.CASHead(ctx, exp, first); err != nil {
		t.Fatal(err)
	}
	h1, err := r.GetHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return ctx, ff, r, h1
}

func putChunk(t *testing.T, ctx context.Context, r *LayoutRemote, i uint64, tag string) storage.ChunkRef {
	t.Helper()
	data := []byte(fmt.Sprintf("%s-%d", tag, i))
	key := r.ChunkKey(i, layout.Sum(data))
	if err := r.Put(ctx, key, data); err != nil {
		t.Fatal(err)
	}
	return storage.ChunkRef{Key: key, SHA256: layout.Sum(data), Encoding: "full"}
}

// A one-chunk commit by change on a volume of three shards touches only the
// changed shard's segments (its previous one read, its new one written) and
// writes one segment and one root: the other two shards' segments are not
// read, written or looked up. The HEAD it installs names exactly the chunk
// map the full commit of the same change would. The full commit of the
// same change touches every shard (the S-sized work this removes).
func TestOneChunkCommitByChangeTouchesOnlyItsShard(t *testing.T) {
	for _, byChange := range []bool{true, false} {
		name := map[bool]string{true: "by change", false: "full"}[byChange]
		t.Run(name, func(t *testing.T) {
			ctx, ff, r, h1 := threeShardVolume(t)
			tr := &segTouches{}
			tr.install(ff)
			i := uint64(layout.ShardSize + 9) // a new chunk in shard 1
			ref := putChunk(t, ctx, r, i, "second")
			next := storage.ChunkHead{Epoch: 1, RemoteLSN: 2}
			exp := storage.ChunkHeadVersion{Gen: h1.Gen, Epoch: 1}
			tr.arm()
			var err error
			if byChange {
				changes := map[uint64]*storage.ChunkRef{i: &ref}
				if err = r.CheckCommitDelta(ctx, exp, next, changes); err == nil {
					_, err = r.CASHeadDelta(ctx, exp, next, changes)
				}
			} else {
				next.Chunks = storage.ApplyChunkChanges(h1.Chunks, map[uint64]*storage.ChunkRef{i: &ref})
				if err = r.CheckCommit(ctx, exp, next); err == nil {
					_, err = r.CASHead(ctx, exp, next)
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			touched := tr.touched()
			t.Logf("%s: segment shards touched %v, created %v", name, touched, tr.created)
			if byChange {
				if !reflect.DeepEqual(touched, []string{"1"}) || tr.created["seg"] != 1 || tr.created["root"] != 1 {
					t.Fatalf("a one-chunk commit by change touched shards %v and created %v; want shard 1 only, one segment and one root", touched, tr.created)
				}
			} else if len(touched) != 3 {
				t.Fatalf("the full commit touched shards %v; this control expects all three", touched)
			}
			got, err := r.GetHead(ctx)
			if err != nil {
				t.Fatal(err)
			}
			want := storage.ApplyChunkChanges(h1.Chunks, map[uint64]*storage.ChunkRef{i: &ref})
			if !reflect.DeepEqual(got.Chunks, want) || got.RemoteLSN != 2 {
				t.Fatalf("HEAD after the commit names %d chunks at %d; want the full new map at 2", len(got.Chunks), got.RemoteLSN)
			}
		})
	}
}

// A commit by change that zeroes a shard's only chunk drops the shard from
// the root and writes no segment; one that rewrites a chunk with the same
// reference writes no segment either. Both install the HEAD the full commit
// would.
func TestCommitByChangeOfZerosAndUnchangedRefs(t *testing.T) {
	ctx, ff, r, h1 := threeShardVolume(t)
	tr := &segTouches{}
	tr.install(ff)
	same := h1.Chunks[7]
	changes := map[uint64]*storage.ChunkRef{2*layout.ShardSize + 7: nil, 7: &same}
	exp := storage.ChunkHeadVersion{Gen: h1.Gen, Epoch: 1}
	next := storage.ChunkHead{Epoch: 1, RemoteLSN: 2}
	tr.arm()
	if err := r.CheckCommitDelta(ctx, exp, next, changes); err != nil {
		t.Fatal(err)
	}
	if _, err := r.CASHeadDelta(ctx, exp, next, changes); err != nil {
		t.Fatal(err)
	}
	if tr.created["seg"] != 0 || tr.created["root"] != 1 {
		t.Fatalf("created %v; want no segment and one root", tr.created)
	}
	got, err := r.GetHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if want := storage.ApplyChunkChanges(h1.Chunks, changes); !reflect.DeepEqual(got.Chunks, want) {
		t.Fatalf("HEAD names %v; want %v", got.Chunks, want)
	}
}
