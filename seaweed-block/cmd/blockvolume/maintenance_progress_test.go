package main

import (
	"bytes"
	"context"
	"path"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"

	"github.com/seaweedfs/seaweed-block/internal/testutil/block12"
)

type progressingPreparationFiler struct {
	chunkstore.Filer
	mu                                         sync.Mutex
	enabled                                    bool
	seen                                       map[string]bool
	removeDelay                                time.Duration
	prepStart, prepEnd, removeStart, removeEnd time.Time
}

func (f *progressingPreparationFiler) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	f.mu.Lock()
	key := path.Join(dir, name)
	delay := f.enabled && strings.Contains(dir, "/pool/") && !f.seen[key]
	if delay {
		f.seen[key] = true
		if f.prepStart.IsZero() {
			f.prepStart = time.Now()
		}
	}
	f.mu.Unlock()
	if delay {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(15 * time.Second):
		}
	}
	entry, err := f.Filer.LookupEntry(ctx, dir, name)
	if delay && err == nil {
		f.mu.Lock()
		f.prepEnd = time.Now()
		f.mu.Unlock()
	}
	return entry, err
}

func (f *progressingPreparationFiler) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	delay := f.removeDelay
	slow := delay > 0 && strings.Contains(dir, "/pool/")
	if slow {
		f.mu.Lock()
		if f.removeStart.IsZero() {
			f.removeStart = time.Now()
		}
		f.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
	err := f.Filer.DeleteEntry(ctx, dir, name, expected)
	if slow && err == nil {
		f.mu.Lock()
		f.removeEnd = time.Now()
		f.mu.Unlock()
	}
	return err
}

// A real callback, catalog sweep and provider status cross the old total bound.
func TestRealMaintenanceProgressingPastOneMinuteCompletes(t *testing.T) {
	t.Skip(block12.NotHolderWriterSkip)
	testRealMaintenanceProgress(t, 0)
}

func TestRealMaintenancePreparationAndRemovalEachOutliveWindow(t *testing.T) {
	t.Skip(block12.NotHolderWriterSkip)
	testRealMaintenanceProgress(t, 500*time.Millisecond)
}

func testRealMaintenanceProgress(t *testing.T, removeDelay time.Duration) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		fixture := testutil.NewLayoutFixture(t, "v1", 4096, 16)
		cfg := durable.ProviderConfig{Impl: durable.ImplWALStoreChunk, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: 4096, ChunkBlocks: 16, ChunkMaintenanceInterval: time.Hour, ChunkMaintenanceTimeout: time.Minute, ChunkStagger: true}
		fixture.Configure(&cfg)
		slow := &progressingPreparationFiler{Filer: fixture.Filer, seen: map[string]bool{}, removeDelay: removeDelay}
		cat, err := chunkstore.NewBCatalog(slow, fixture.Blobs, "/provider-test")
		if err != nil {
			t.Fatal(err)
		}
		var p *durable.DurableProvider
		cfg.ChunkMaintenance = newChunkMaintenance(cat, fixture.Ref, func(ctx context.Context) (layoutCleaner, error) {
			r, e := p.LayoutRemote(ctx, "v1")
			if e != nil {
				return nil, e
			}
			return r.(layoutCleaner), nil
		}, true, time.Now)
		p, err = durable.NewDurableProvider(cfg, cleaningView{})
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		if _, err = p.EnsureStorage("v1"); err != nil {
			t.Fatal(err)
		}
		if _, err = p.RecoverVolume(ctx, "v1"); err != nil {
			t.Fatal(err)
		}
		st, err := cat.Store(fixture.Ref)
		if err != nil {
			t.Fatal(err)
		}
		if err = fixture.Filer.CreateEntry(ctx, path.Join("/provider-test", fixture.Ref.Dir(), layout.PoolDir), &filerpb.Entry{Name: "0", IsDirectory: true}, false); err != nil {
			t.Fatal(err)
		}
		for i := uint64(0); i < 192; i++ {
			data := bytes.Repeat([]byte{byte(i + 1)}, 4096)
			n := layout.NameChunk(i, data)
			if err = layout.EnsureObject(ctx, st, n.Path(), data, "ended"); err != nil {
				t.Fatal(err)
			}
		}
		slow.mu.Lock()
		slow.enabled = true
		slow.mu.Unlock()
		if !p.KickMaintenance("v1") {
			t.Fatal("kick refused")
		}
		time.Sleep(95*time.Second + 192*removeDelay)
		synctest.Wait()
		m := maintenanceJSON(t, p)
		if m["passesOk"] != float64(1) {
			t.Fatalf("real progressing sweep failed to complete: %v", m)
		}
		slow.mu.Lock()
		prep, removal := slow.prepEnd.Sub(slow.prepStart), slow.removeEnd.Sub(slow.removeStart)
		slow.mu.Unlock()
		t.Logf("completed phases: preparation=%v removal=%v window=1m", prep, removal)
		if prep <= time.Minute || removeDelay > 0 && removal <= time.Minute {
			t.Fatalf("fixture did not cross both phase windows: preparation=%v removal=%v", prep, removal)
		}
		last := m["lastPass"].(map[string]any)
		if last["removedChunks"] != float64(192) || last["processed"].(float64) < 192 || last["error"] != "" {
			t.Fatalf("real sweep counts: %v", last)
		}
	})
}
