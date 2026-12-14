package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// oneTiBChunks is a 1 TiB volume's chunk count (4 MiB chunks).
const oneTiBChunks = 262144

// commitWindow watches a fake filer: every lookup of a pool chunk, a
// segment or a root while armed, and the time between the last HEAD read
// and each HEAD update (the HEAD step's window).
type commitWindow struct {
	mu       sync.Mutex
	armed    bool
	objects  int
	lastRead time.Time
	windows  []time.Duration
}

func (w *commitWindow) install(ff *fakeFiler) {
	ff.afterLookup = func(p string) {
		w.mu.Lock()
		defer w.mu.Unlock()
		switch {
		case strings.HasSuffix(p, "/HEAD"):
			w.lastRead = time.Now()
		case w.armed && (strings.Contains(p, "/pool/") || strings.Contains(p, "/seg/") || strings.Contains(p, "/root/")):
			w.objects++
		}
	}
}

func (w *commitWindow) update() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.lastRead.IsZero() {
		w.windows = append(w.windows, time.Since(w.lastRead))
	}
}

func (w *commitWindow) arm() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.armed, w.objects, w.windows = true, 0, nil
}

// The holder's whole commit call at 1 TiB, through the HEAD step budget the
// storage layer sets: after a passed check, the call reuses the check's
// preparation (no pool chunk, segment or root is read or written again) and
// only its HEAD step runs inside the 2 s budget. An update lost before it
// applies is proposed again in the same session the same way. The window
// between the step's HEAD read and its update stays far below the budget at
// this size.
func TestHolderCommitAtOneTiBKeepsItsPreparationOutOfTheHeadStep(t *testing.T) {
	if testing.Short() {
		t.Skip("stores 262,144 chunks")
	}
	ctx := context.Background()
	ff := newFakeFiler()
	cat, err := NewBCatalog(ff, newFakeBlobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	geo := layout.Geometry{SizeBytes: oneTiBChunks * 4096, BlockSize: 4096, ChunkBytes: 4096}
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
	next := storage.ChunkHead{Epoch: 1, RemoteLSN: 1, Chunks: make(map[uint64]storage.ChunkRef, oneTiBChunks)}
	setup := time.Now()
	for i := uint64(0); i < oneTiBChunks; i++ {
		data := []byte(fmt.Sprintf("c%d", i))
		key := r.ChunkKey(i, layout.Sum(data))
		if err := r.Put(ctx, key, data); err != nil {
			t.Fatal(err)
		}
		next.Chunks[i] = storage.ChunkRef{Key: key, SHA256: layout.Sum(data), Encoding: "full"}
	}
	t.Logf("stored %d chunks in %v", oneTiBChunks, time.Since(setup).Round(time.Millisecond))
	expected := storage.ChunkHeadVersion{Gen: h0.Gen, Epoch: 1}

	start := time.Now()
	if err := r.CheckCommit(ctx, expected, next); err != nil { // the cut's budget: no step budget
		t.Fatal(err)
	}
	t.Logf("the check (preparation and %d lookups, outside the HEAD step) took %v", oneTiBChunks, time.Since(start).Round(time.Millisecond))

	w := &commitWindow{}
	w.install(ff)
	var lost bool
	ff.failUpdate = func(p string) error { // under ff.mu
		if strings.HasSuffix(p, "/HEAD") {
			w.update() // under ff.mu, then w.mu: the same order as afterLookup
			if !lost {
				lost = true
				return errors.New("connection reset: the update's reply is lost")
			}
		}
		return nil
	}
	stepCtx := storage.WithChunkHeadStepBudget(ctx, 2*time.Second)

	w.arm()
	call := time.Now()
	if _, err := r.CASHead(stepCtx, expected, next); err == nil {
		t.Fatal("setup: the commit whose HEAD update was lost reported success")
	}
	first := time.Since(call)
	call = time.Now()
	gen, err := r.CASHead(stepCtx, expected, next)
	if err != nil {
		t.Fatalf("the re-proposal after the lost update: %v", err)
	}
	second := time.Since(call)
	w.mu.Lock()
	objects, windows := w.objects, append([]time.Duration(nil), w.windows...)
	w.mu.Unlock()
	if objects != 0 {
		t.Fatalf("the commit calls after a passed check read or wrote %d pool chunks, segments or roots; want 0 (the check's preparation reused)", objects)
	}
	if len(windows) != 2 {
		t.Fatalf("saw %d HEAD updates, want 2 (the lost one and the re-proposal)", len(windows))
	}
	for i, d := range windows {
		if d > 250*time.Millisecond {
			t.Fatalf("HEAD step %d of a %d-chunk commit took %v from its HEAD read to its update, want under 250ms", i+1, oneTiBChunks, d)
		}
	}
	if gen <= h0.Gen {
		t.Fatalf("committed generation %d, want above %d", gen, h0.Gen)
	}
	t.Logf("HEAD steps %v; whole calls %v and %v", windows, first.Round(time.Millisecond), second.Round(time.Millisecond))
}
