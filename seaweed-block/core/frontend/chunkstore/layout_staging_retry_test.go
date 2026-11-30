package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

type cutCompareLog struct {
	mu sync.Mutex
	bytes.Buffer
}

func (w *cutCompareLog) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.Buffer.Write(p)
}
func (w *cutCompareLog) counts() []int {
	w.mu.Lock()
	defer w.mu.Unlock()
	var counts []int
	for _, line := range strings.Split(w.Buffer.String(), "\n") {
		if !strings.Contains(line, `volume="r5-combined"`) {
			continue
		}
		_, tail, ok := strings.Cut(line, " candidates=")
		if !ok {
			continue
		}
		var count int
		if _, err := fmt.Sscanf(tail, "%d", &count); err == nil {
			counts = append(counts, count)
		}
	}
	return counts
}

type timedOutThenRefusedRemote struct {
	*LayoutRemote
	checks  atomic.Int32
	refused atomic.Bool
}

func (r *timedOutThenRefusedRemote) CheckCommit(ctx context.Context, expected storage.ChunkHeadVersion, next storage.ChunkHead) error {
	if r.checks.Add(1) <= 2 {
		return context.DeadlineExceeded
	}
	return r.LayoutRemote.CheckCommit(ctx, expected, next)
}
func (r *timedOutThenRefusedRemote) CASHead(ctx context.Context, expected storage.ChunkHeadVersion, next storage.ChunkHead) (uint64, error) {
	if r.refused.CompareAndSwap(false, true) {
		return 0, storage.ErrChunkHeadPrecondition
	}
	return r.LayoutRemote.CASHead(ctx, expected, next)
}

// Real layout adoption and engine progress compose: two request timeouts,
// then a refused commit, do not repeat the seven equal comparisons. The
// final request stages exactly the one chunk that differs and publishes.
func TestTimedOutRequestsThenRefusedCommitKeepEqualWork(t *testing.T) {
	ctx := context.Background()
	lh := newLayoutHost(t)
	source, sourceLayer, _ := lh.attach("source", true, true)
	want := make(map[uint32][]byte)
	for lba := uint32(0); lba < lrBlocks; lba++ {
		want[lba] = block(byte(lba + 1))
	}
	writeSync(t, source, want)
	baseline, err := sourceLayer.Cut(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := sourceLayer.Close(); err != nil {
		t.Fatal(err)
	}
	if err := source.Close(); err != nil {
		t.Fatal(err)
	}
	s, err := storage.CreateWALStoreWithOptions(filepath.Join(lh.dir, "retry"), lrBlocks, 4096, storage.WALStoreOptions{ChunkBlocks: lrChunkBlocks})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	inner, err := NewLayoutRemote(lh.cat, lh.v, lh.me)
	if err != nil {
		t.Fatal(err)
	}
	remote := &timedOutThenRefusedRemote{LayoutRemote: inner}
	smallSpill := false
	cfg := storage.ChunkLayerConfig{VolumeID: "r5-combined", ChunkBlocks: lrChunkBlocks, Epoch: lh.me.Epoch, Holder: lh.me.Holder, FreshFromHead: true, COWSpillFree: func() (int64, error) {
		if smallSpill {
			return 2 * ((1 << 30) + lrChunkBlocks*4096), nil
		}
		return 8 << 30, nil
	}}
	layer, err := storage.AttachChunkLayer(s, remote, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = layer.Close(); _ = s.Close() })
	// BASE is installed only after attach; it makes the complete local map
	// UNKNOWN so this is a real full comparison, not a clean-fill shortcut.
	handle, err := storage.BeginInstall(s, baseline.H+1, [16]byte{0xA7})
	if err != nil {
		t.Fatal(err)
	}
	want[lrChunkBlocks] = block(0xE7)
	for lba := uint32(0); lba < lrBlocks; lba++ {
		if err := handle.WriteBase(lba, want[lba]); err != nil {
			t.Fatal(err)
		}
	}
	if err := handle.MarkBaseComplete(); err != nil {
		t.Fatal(err)
	}
	var comparisons cutCompareLog
	previousLog := log.Writer()
	log.SetOutput(io.MultiWriter(previousLog, &comparisons))
	defer log.SetOutput(previousLog)
	for attempt := 0; attempt < 2; attempt++ {
		if _, err := layer.Cut(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("request %d: %v", attempt, err)
		}
		counts := comparisons.counts()
		if len(counts) != attempt+1 {
			t.Fatalf("request %d has %d phase records", attempt, len(counts))
		}
		if got := counts[attempt]; got != []int{8, 1}[attempt] {
			t.Fatalf("request %d compared %d chunks", attempt, got)
		}
		if outcome, err := inner.AbortOpenSession(ctx); err != nil || (outcome != SessionAborted && (attempt == 0 || outcome != SessionIdle)) {
			t.Fatalf("settle request %d: %s %v", attempt, outcome, err)
		}
		inner.Abort()
	}
	if _, err := layer.Cut(ctx); !errors.Is(err, storage.ErrChunkHeadPrecondition) {
		t.Fatalf("commit refusal: %v", err)
	}
	counts := comparisons.counts()
	if len(counts) != 3 {
		t.Fatalf("refusal has %d phase records", len(counts))
	}
	if got := counts[2]; got != 1 {
		t.Fatalf("refused commit compared %d chunks, want 1", got)
	}
	smallSpill = true
	result, err := layer.Cut(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if result.Stats.StagedChunks != 1 || result.Stats.CandidateChunks != 1 {
		t.Fatalf("final retry staged %d, compared %d; want 1 and 1", result.Stats.StagedChunks, result.Stats.CandidateChunks)
	}
	if lh.head().Position != result.H {
		t.Fatal("final request did not publish")
	}
	lh.readBack("reader", want)
}
