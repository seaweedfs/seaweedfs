package volume

import (
	"bytes"
	"context"
	"errors"
	"path"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// recordFiler counts the writes of the record that reach the store.
type recordFiler struct {
	*chunkstore.MemFiler
	mu     sync.Mutex
	gate   *frontend.FaultGate
	writes int
	late   int // of them, after the gate has closed
}

func (f *recordFiler) come(dir, name string) {
	if name != layout.HeadName && path.Base(dir) != layout.NamedRecordDir {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.writes++
	if f.gate.Closed() {
		f.late++
	}
}

func (f *recordFiler) CreateEntry(ctx context.Context, dir string, e *filerpb.Entry, oExcl bool) error {
	f.come(dir, e.GetName())
	return f.MemFiler.CreateEntry(ctx, dir, e, oExcl)
}

func (f *recordFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	f.come(dir, e.GetName())
	return f.MemFiler.UpdateEntry(ctx, dir, e, expected)
}

// A disk fault comes while the save of an agentsync call stands right before a
// write of the record: the gate closes in the very question that asks for leave.
// Two calls wait for that save. No write of the record comes to the store after
// it, and neither call is told that its writes are in the store.
func TestChunkSyncADiskFaultBeforeTheRecordWrite(t *testing.T) {
	writes := 0 // that one save makes; the case without a fault comes first
	for at := 0; at == 0 || at <= writes; at++ {
		ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
		gate := new(frontend.FaultGate)
		f := &recordFiler{MemFiler: chunkstore.NewMemFiler(), gate: gate}
		cat, err := chunkstore.NewBCatalog(f, f.Blobs(), "/blocks")
		if err != nil {
			t.Fatal(err)
		}
		var mu sync.Mutex
		armed, asked := false, 0
		cat.AskBeforeRecordWrite(func() bool {
			mu.Lock()
			defer mu.Unlock()
			if armed {
				if asked++; asked == at {
					gate.Close()
				}
			}
			return gate.Give()
		})
		born, err := cat.CreateNamed(ctx, "v1", layout.Geometry{SizeBytes: 256 * 4096, BlockSize: 4096, ChunkBytes: 16 * 4096})
		if err != nil {
			t.Fatal(err)
		}
		p := restoreTokenProvider(t, cat, born.Ref, "srv-a")
		if err := p.OpenAt(ctx, "v1", layout.At{VolumeID: born.Ref.ID, Gen: born.Gen}); err != nil {
			t.Fatal(err)
		}
		if _, err := p.Backend("v1").Write(ctx, 0, bytes.Repeat([]byte{0x5a}, 4096)); err != nil {
			t.Fatal(err)
		}
		record := func() layout.Head {
			h, _, err := cat.ReadHead(ctx, born.Ref)
			if err != nil {
				t.Fatal(err)
			}
			return h
		}
		was := record()
		c := NewChunkControl(p, cat, born.Ref).(*chunkControl)

		// Both calls wait before the save begins: the test has the capture.
		capture, err := p.AdmitManualCut(ctx, "v1", 0, "the test")
		if err != nil {
			t.Fatal(err)
		}
		answers := make(chan synced, 2)
		for range 2 {
			go func() { r, err := c.syncToStore(ctx, "v1"); answers <- synced{r, err} }()
		}
		if err := waits.Poll(ctx, "both calls wait for the next save", time.Millisecond, func(context.Context) (bool, error) {
			c.opMu.Lock()
			defer c.opMu.Unlock()
			return len(c.syncNext) == 2, nil
		}); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		armed = true
		mu.Unlock()
		f.mu.Lock()
		f.writes = 0
		f.mu.Unlock()
		gone, leave := context.WithCancel(ctx)
		leave()
		_, _ = capture(gone) // gives it back and saves nothing

		for i := range 2 {
			a, err := waits.Recv(ctx, "the answer of a call", answers)
			if err != nil {
				t.Fatal(err)
			}
			if at == 0 {
				if a.err != nil || a.r.CutLSN != record().Position || a.r.CutLSN <= was.Position {
					t.Fatalf("without a fault, answer %d: up to %d, %v; the record is at %d, was at %d", i+1, a.r.CutLSN, a.err, record().Position, was.Position)
				}
			} else if a.err == nil {
				t.Errorf("a fault before record write %d, answer %d: in the store, up to %d", at, i+1, a.r.CutLSN)
			} else if errors.Is(a.err, storage.ErrChunkCASOutcomeUnknown) {
				t.Errorf("a fault before record write %d, answer %d: a write that was not sent is unknown: %v", at, i+1, a.err)
			}
		}
		if err := c.closeSnapshotOperations(ctx); err != nil {
			t.Error(err)
		}
		_ = p.Close()
		f.mu.Lock()
		if at == 0 {
			writes = f.writes
		}
		n, late := f.writes, f.late
		f.mu.Unlock()
		if at == 0 && writes < 2 {
			t.Fatalf("NOT VALID: a save makes %d record writes; want its begin and its commit", writes)
		}
		if at != 0 && (late != 0 || n != at-1 || record().Position != was.Position || !gate.Closed()) {
			t.Errorf("a fault before record write %d: %d record writes came, %d of them after it; the record is at %d, was at %d", at, n, late, record().Position, was.Position)
		}
		cancel()
	}
	t.Logf("%d places of the fault", writes)
}
