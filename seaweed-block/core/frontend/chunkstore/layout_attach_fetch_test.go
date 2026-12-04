package chunkstore

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// slowObjects serves a manifest's root and segments, each fetch taking
// delay (stall for the one path containing stallOn), and counts fetches.
type slowObjects struct {
	objs    map[string][]byte // by path relative to the volume
	delay   time.Duration
	stallOn string
	mu      sync.Mutex
	fetches int
}

func (s *slowObjects) fetch(ctx context.Context, p string) ([]byte, bool, error) {
	s.mu.Lock()
	s.fetches++
	s.mu.Unlock()
	d := s.delay
	if s.stallOn != "" && strings.Contains(p, s.stallOn) {
		d = time.Hour
	}
	select {
	case <-ctx.Done():
		return nil, false, ctx.Err()
	case <-time.After(d):
	}
	for rel, b := range s.objs {
		if strings.HasSuffix(p, "/"+rel) {
			return b, true, nil
		}
	}
	return nil, false, nil
}

// manifestOfShards builds a manifest with one chunk in each of n shards
// (n segments), and the objects a reader of it fetches.
func manifestOfShards(t *testing.T, v VolumeRef, n int) (layout.RootName, map[string][]byte, []string) {
	t.Helper()
	m := map[uint64]layout.Ref{}
	for i := 0; i < n; i++ {
		idx := uint64(i) * layout.ShardSize
		m[idx] = layout.Ref{Owner: v.Name, OwnerID: v.ID, Chunk: layout.NameChunk(idx, []byte{byte(i)})}
	}
	root, segs, err := layout.Build(m)
	if err != nil {
		t.Fatal(err)
	}
	rn, rb, err := layout.NameRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	objs := map[string][]byte{rn.Path(): rb}
	var segPaths []string
	for sn, b := range segs {
		objs[sn.Path()] = b
		segPaths = append(segPaths, sn.Path())
	}
	return rn, objs, segPaths
}

// A whole-manifest read within an attach is a root fetch and one fetch per
// segment, each under its own bound, never one bound around the read: 27
// segments (1 TiB) each just under the bound complete although the read
// takes far longer than the bound, reporting every segment as it lands;
// one segment that stalls past its bound fails the read.
func TestAttachManifestReadBoundsEachFetch(t *testing.T) {
	v := VolumeRef{Name: "v", ID: layout.VolumeID{7}}
	rn, objs, segPaths := manifestOfShards(t, v, 27)
	const bound = 60 * time.Millisecond
	src := &slowObjects{objs: objs, delay: 40 * time.Millisecond}
	r, err := layout.NewReader("/blocks", v.Dir(), src.fetch)
	if err != nil {
		t.Fatal(err)
	}
	var reports []uint64
	start := time.Now()
	m, err := boundedManifest(context.Background(), r, rn, storage.AttachFetch{Bound: bound, Done: func(n uint64) { reports = append(reports, n) }})
	took := time.Since(start)
	if err != nil {
		t.Fatalf("a read of 27 segments each within its bound failed after %s: %v", took, err)
	}
	if len(m) != 27 || len(reports) != 27 || took < 10*bound {
		t.Fatalf("entries %d, segment reports %d, took %s (want 27, 27, well over the %s bound)", len(m), len(reports), took, bound)
	}
	for _, n := range reports {
		if n != 1 {
			t.Fatalf("segment reports %v: each segment holds one entry here", reports)
		}
	}

	// An outer deadline of its own, far above the expected run: without the
	// per-fetch bound (the regression) the read ends here, not at the suite's.
	outer, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	src2 := &slowObjects{objs: objs, delay: time.Millisecond, stallOn: segPaths[13]}
	r2, _ := layout.NewReader("/blocks", v.Dir(), src2.fetch)
	var got int
	start = time.Now()
	_, err = boundedManifest(outer, r2, rn, storage.AttachFetch{Bound: bound, Done: func(uint64) { got++ }})
	if time.Since(start) > 10*time.Second {
		t.Fatalf("a stalled segment fetch held the read %s: no per-fetch bound", time.Since(start))
	}
	if err == nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a stalled segment fetch: %v (want its own deadline)", err)
	}
	if got >= 27 {
		t.Fatalf("a stalled read reported every segment (%d)", got)
	}
}

// stallHeadStore is a layout store whose HEAD read never answers.
type stallHeadStore struct{ sessionStore }

func (stallHeadStore) ReadHead(ctx context.Context) (layout.Head, bool, error) {
	<-ctx.Done()
	return layout.Head{}, false, ctx.Err()
}

// The real GetHead reads HEAD (and rolls back a crashed session) before the
// manifest: within an attach that object call is bounded on its own too, so
// a stalled HEAD read fails the attempt instead of holding it.
func TestAttachGetHeadBoundsTheHeadRead(t *testing.T) {
	l := &LayoutRemote{st: stallHeadStore{}, vol: VolumeRef{Name: "v", ID: layout.VolumeID{7}}, me: layout.HolderID{Epoch: 1, Holder: "h", ClaimID: "k"}}
	outer, cancel := context.WithTimeout(context.Background(), 20*time.Second) // independent of the bound under test
	defer cancel()
	start := time.Now()
	_, err := l.GetHead(storage.WithAttachFetch(outer, storage.AttachFetch{Bound: 50 * time.Millisecond}))
	if took := time.Since(start); took > 10*time.Second {
		t.Fatalf("a stalled HEAD read held GetHead %s: no bound on it", took)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a stalled HEAD read: %v (want its own deadline)", err)
	}
}
