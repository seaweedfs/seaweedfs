package durable_test

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// Cut triggers through the provider, on a real chunk layer: the level is the
// log distance (HeadLSN - RemoteLSN) in blocks, a guest write never waits.

func levelProvider(t *testing.T, g *gatedRemote, distanceBytes int64) (*durable.DurableProvider, storage.LogicalStorage) {
	t.Helper()
	p := chunkProvider(t, t.TempDir(), g, v1View(), 0, func(c *durable.ProviderConfig) { c.ChunkCutDistanceBytes = distanceBytes })
	return p, openRecovered(t, p)
}

func waitPosition(t *testing.T, g *gatedRemote, atLeast uint64, within time.Duration) uint64 {
	t.Helper()
	ctx, cancel := waits.Deadline(t, context.Background(), within)
	defer cancel()
	var pos uint64
	if err := waits.Poll(ctx, "the accepted position", 20*time.Millisecond, func(context.Context) (bool, error) {
		pos = layoutHead(t, g.fixture).Position
		return pos >= atLeast, nil
	}); err != nil {
		t.Fatalf("accepted position %d; want at least %d: %v", pos, atLeast, err)
	}
	return pos
}

// noCut checks the accepted position stays 0 for window.
func noCut(t *testing.T, g *gatedRemote, what string, window time.Duration) {
	t.Helper()
	ctx, cancel := waits.Deadline(t, context.Background(), 10*time.Second)
	defer cancel()
	if err := waits.Absent(ctx, what, window, func() bool { return layoutHead(t, g.fixture).Position != 0 }); err != nil {
		t.Fatal(err)
	}
}

// Test 1: a write never waits for a cut. The level is set and the store
// stalls (every upload held): writes far past the level all complete at the
// local rate while the level's cut is held.
func TestCutTrigger_AWriteNeverWaitsForACut(t *testing.T) {
	g := newGated(storage.NewMemChunkRemote())
	g.holdPut = make(chan struct{})
	t.Cleanup(g.release)
	_, s := levelProvider(t, g, 4*4096)
	defer g.release()
	for lba := uint32(0); lba < 4; lba++ {
		if _, err := s.Write(lba, block(1)); err != nil {
			t.Fatal(err)
		}
	}
	waitEntered(t, g, "put") // the level's cut runs, its upload held
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := time.Now()
	for i := 0; i < 64; i++ {
		if err := triggerWriteCtx(t, s, ctx, uint32(4+i%200), byte(i)); err != nil {
			t.Fatalf("write %d while the store stalls: %v", i, err)
		}
	}
	if took := time.Since(start); took > 3*time.Second {
		t.Fatalf("64 writes took %s while the store stalled: a write waited", took)
	}
}

// Test 2: the level starts a cut at distance x, not below it, counted per
// block: with 4k writes after x/4k commands, with 64 KiB writes after
// x/64 KiB commands (one log position per block, not per command).
func TestCutTrigger_TheLevelStartsAtDistanceXPerBlock(t *testing.T) {
	for _, tc := range []struct {
		name   string
		blocks int // blocks per command
	}{{"4k", 1}, {"64k", 16}} {
		t.Run(tc.name, func(t *testing.T) {
			const x = 32 * 4096 // 32 blocks
			g := newGated(storage.NewMemChunkRemote())
			_, s := levelProvider(t, g, x)
			cmds := 32 / tc.blocks
			bw, ok := s.(storage.WriteBatcher)
			if !ok {
				t.Fatal("the storage takes no native batch")
			}
			cmd := func(i int) {
				t.Helper()
				blocks := make([][]byte, tc.blocks)
				for k := range blocks {
					blocks[k] = bytes.Repeat([]byte{7}, 4096)
				}
				if _, err := bw.WriteBatch(uint32(i*tc.blocks), blocks); err != nil {
					t.Fatal(err)
				}
			}
			for i := 0; i < cmds-1; i++ {
				cmd(i)
			}
			noCut(t, g, fmt.Sprintf("a cut below the level after %d of %d commands", cmds-1, cmds), 500*time.Millisecond) // five polls
			cmd(cmds - 1)
			if pos := waitPosition(t, g, 32, 5*time.Second); pos < 32 {
				t.Fatalf("position %d", pos)
			}
		})
	}
}

// Test 4: a writer that stops before any cut (T = 0, no snapshots, no
// maintenance) gets one covering cut with no further write: the loop starts
// on the level alone, at the first attach.
func TestCutTrigger_AWriterThatStopsBeforeAnyCutGetsOneCoveringCut(t *testing.T) {
	g := newGated(storage.NewMemChunkRemote())
	_, s := levelProvider(t, g, 8*4096)
	for lba := uint32(0); lba < 8; lba++ {
		if _, err := s.Write(lba, block(3)); err != nil {
			t.Fatal(err)
		}
	}
	waitPosition(t, g, 8, 5*time.Second)
}

// Test 10: x = 0, T = 0: nothing starts, whatever is written.
func TestCutTrigger_InertWithBothOff(t *testing.T) {
	g := newGated(storage.NewMemChunkRemote())
	_, s := levelProvider(t, g, 0)
	for lba := uint32(0); lba < 64; lba++ {
		if _, err := s.Write(lba, block(4)); err != nil {
			t.Fatal(err)
		}
	}
	noCut(t, g, "a cut with x = 0 and T = 0", 500*time.Millisecond)
}

func triggerWriteCtx(t *testing.T, s storage.LogicalStorage, ctx context.Context, lba uint32, fill byte) error {
	t.Helper()
	w, ok := s.(storage.ContextWriter)
	if !ok {
		t.Fatal("the storage takes no write context")
	}
	_, err := w.WriteContext(ctx, lba, block(fill))
	return err
}
