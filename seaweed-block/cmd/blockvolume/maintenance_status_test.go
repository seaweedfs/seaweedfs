package main

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
	"path"
	"testing"
	"time"
)

func maintenanceJSON(t *testing.T, p *durable.DurableProvider) map[string]any {
	t.Helper()
	b, err := json.Marshal(p.DurableStatuses())
	if err != nil {
		t.Fatal(err)
	}
	var v []map[string]any
	if err = json.Unmarshal(b, &v); err != nil {
		t.Fatal(err)
	}
	c := v[0]["Chunk"].(map[string]any)
	m, ok := c["Maintenance"].(map[string]any)
	if !ok {
		t.Fatalf("maintenance loop has no status: %s", b)
	}
	return m
}

func TestMaintenanceStatusRealPassAndTimeout(t *testing.T) {
	for _, timeout := range []bool{false, true} {
		t.Run(map[bool]string{false: "completed", true: "timeout"}[timeout], func(t *testing.T) {
			ctx := context.Background()
			fixture := testutil.NewLayoutFixture(t, "v1", 256, 16)
			cfg := durable.ProviderConfig{Impl: durable.ImplWALStoreChunk, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: 256, ChunkBlocks: 16, ChunkMaintenanceInterval: time.Hour, ChunkMaintenanceTimeout: 100 * time.Millisecond, ChunkStagger: true}
			fixture.Configure(&cfg)
			var p *durable.DurableProvider
			entered, release := make(chan struct{}), make(chan struct{})
			pass := newChunkMaintenance(fixture.Catalog, fixture.Ref, func(ctx context.Context) (layoutCleaner, error) {
				r, e := p.LayoutRemote(ctx, "v1")
				if e != nil {
					return nil, e
				}
				return r.(layoutCleaner), nil
			}, true, time.Now)
			cfg.ChunkMaintenance = func(ctx context.Context, v string) error {
				close(entered)
				if timeout {
					<-ctx.Done()
					return ctx.Err()
				}
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
				return pass(ctx, v)
			}
			var err error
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
			m := maintenanceJSON(t, p)
			if m["passesOk"] != float64(0) || m["inProgress"] != false || m["currentStartNs"] != float64(0) || m["lastPass"] != nil {
				t.Fatalf("initial=%v", m)
			}
			if !timeout {
				st, e := fixture.Catalog.Store(fixture.Ref)
				if e != nil {
					t.Fatal(e)
				}
				data := bytes.Repeat([]byte{99}, 4096)
				if e = fixture.Filer.CreateEntry(ctx, path.Join("/provider-test", fixture.Ref.Dir(), layout.PoolDir), &filerpb.Entry{Name: "0", IsDirectory: true}, false); e != nil {
					t.Fatal(e)
				}
				if e = layout.EnsureObject(ctx, st, layout.NameChunk(0, data).Path(), data, "ended-session"); e != nil {
					t.Fatal(e)
				}
			}
			before, _, err := fixture.Catalog.ReadHead(ctx, fixture.Ref)
			if err != nil {
				t.Fatal(err)
			}
			if !p.KickMaintenance("v1") {
				t.Fatal("kick refused")
			}
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("not entered")
			}
			m = maintenanceJSON(t, p)
			if m["inProgress"] != true || m["currentStartNs"].(float64) <= 0 {
				t.Fatalf("running=%v", m)
			}
			if !timeout {
				close(release)
			}
			deadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(deadline) {
				m = maintenanceJSON(t, p)
				if m["lastPass"] != nil {
					break
				}
				time.Sleep(time.Millisecond)
			}
			last, ok := m["lastPass"].(map[string]any)
			if !ok {
				t.Fatalf("no completion: %v", m)
			}
			if m["inProgress"] != false || m["currentStartNs"] != float64(0) || last["atNs"].(float64) <= 0 {
				t.Fatalf("ended=%v", m)
			}
			if timeout {
				if m["passesOk"] != float64(0) || last["error"] == "" {
					t.Fatalf("timeout=%v", m)
				}
				return
			}
			after, _, err := fixture.Catalog.ReadHead(ctx, fixture.Ref)
			if err != nil {
				t.Fatal(err)
			}
			if after.Gen != before.Gen+2 || m["passesOk"] != float64(1) || last["error"] != "" || last["headGen"].(float64) != float64(before.Gen+1) {
				t.Fatalf("before=%d after=%d status=%v", before.Gen, after.Gen, m)
			}
			if last["planned"] != float64(1) || last["removed"] != float64(1) {
				t.Fatalf("chunk counts=%v", last)
			}
			if _, ok := last["planned"]; !ok {
				t.Fatal("planned absent")
			}
			if _, ok := last["removed"]; !ok {
				t.Fatal("removed absent")
			}
		})
	}
}

func TestMaintenanceStatusAbsentWithoutLoop(t *testing.T) {
	fixture := testutil.NewLayoutFixture(t, "v1", 256, 16)
	cfg := durable.ProviderConfig{Impl: durable.ImplWALStoreChunk, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: 256, ChunkBlocks: 16}
	fixture.Configure(&cfg)
	p, err := durable.NewDurableProvider(cfg, cleaningView{})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if _, err = p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if _, err = p.RecoverVolume(context.Background(), "v1"); err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(p.DurableStatuses())
	if err != nil {
		t.Fatal(err)
	}
	var v []map[string]any
	if err = json.Unmarshal(b, &v); err != nil {
		t.Fatal(err)
	}
	if _, exists := v[0]["Chunk"].(map[string]any)["Maintenance"]; exists {
		t.Fatalf("disabled loop exposed Maintenance")
	}
}
