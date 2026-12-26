package chunkstore

import (
	"context"
	"errors"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// THE RETRY AFTER A FAILED UPLOAD IS A FRESH BEGIN UNDER ITS OWN GENERATION
// (the condition on the retry-after-T rule, the abort
// pair's own rule): a named volume's cut sends one object, then the store
// refuses the next (mid-upload). The retry, in the same process, begins a
// NEW session (its generation above the failed one's), and the image it
// commits references NO object of the failed attempt's generation: a key
// (index, SHA-256, generation) names its own session, so nothing the failed
// attempt sent is adopted, only sent again under the new generation.
func TestBlock12RetryAfterAFailedUploadIsAFreshGeneration(t *testing.T) {
	lh, s, l, r := namedLayerHost(t)
	defer func() { _ = l.Close(); _ = s.Close() }()
	unbind := r.BindHead(lh.head())
	defer unbind()
	w := map[uint32][]byte{}
	for c := uint32(0); c < 4; c++ {
		w[c*lrChunkBlocks+5] = block(byte(0xB0 + c))
	}
	writeSync(t, s, w)
	var mu sync.Mutex
	sent := map[string]bool{}
	lh.ff.mu.Lock()
	lh.ff.failCreate = func(p string) error {
		if strings.Contains(p, "/"+layout.PoolDir+"/") {
			mu.Lock()
			defer mu.Unlock()
			if len(sent) >= 1 {
				return errors.New("store full")
			}
			sent[path.Base(p)] = true
		}
		return nil
	}
	lh.ff.mu.Unlock()
	attempt, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_, err := l.Cut(attempt)
	cancel()
	lh.ff.mu.Lock()
	lh.ff.failCreate = nil
	lh.ff.mu.Unlock()
	if err == nil {
		t.Fatal("the attempt refused mid-upload committed")
	}
	mu.Lock()
	var failed []layout.ChunkName
	for name := range sent {
		n, err := layout.ParseChunkName(name)
		if err != nil {
			t.Fatal(err)
		}
		failed = append(failed, n)
	}
	mu.Unlock()
	if len(failed) != 1 || failed[0].SessionGen == 0 {
		t.Fatalf("the failed attempt sent %v; want exactly one object of a named session", failed)
	}
	gF := failed[0].SessionGen
	cutUntilDone(t, l) // the retry
	h := lh.head()
	if h.Activity.Kind != layout.ActIdle || h.Current == nil {
		t.Fatalf("after the retry HEAD is %+v; want a committed image, idle", h.Activity)
	}
	if h.Current.SessionGen <= gF {
		t.Fatalf("the retry committed its root under session g%d; the failed attempt was g%d: want a NEW generation above it", h.Current.SessionGen, gF)
	}
	cur, err := r.GetHead(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(cur.Chunks) < len(w) {
		t.Fatalf("the committed image has %d chunks; want %d", len(cur.Chunks), len(w))
	}
	for idx, ref := range cur.Chunks {
		if g := objectOf(t, ref).SessionGen; g == gF || g <= gF {
			t.Fatalf("chunk %d of the commit names session g%d, the failed attempt's g%d or older: want every object sent again under the new generation", idx, g, gF)
		}
	}
	lh.readBack("retry.bin", w)
}
