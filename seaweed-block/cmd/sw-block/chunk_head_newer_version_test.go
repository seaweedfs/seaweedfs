package main

import (
	"bytes"
	"context"
	"path"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// countingChunkStore counts every mutating filer call and blob put.
type countingChunkStore struct {
	*memChunkStore
	writes atomic.Int64
}

func (c *countingChunkStore) CreateEntry(ctx context.Context, dir string, e *filerpb.Entry, oExcl bool) error {
	c.writes.Add(1)
	return c.memChunkStore.CreateEntry(ctx, dir, e, oExcl)
}

func (c *countingChunkStore) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	c.writes.Add(1)
	return c.memChunkStore.UpdateEntry(ctx, dir, e, expected)
}

func (c *countingChunkStore) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	c.writes.Add(1)
	return c.memChunkStore.DeleteEntry(ctx, dir, name, expected)
}

func (c *countingChunkStore) Put(ctx context.Context, data []byte) (string, error) {
	c.writes.Add(1)
	return c.memChunkStore.Put(ctx, data)
}

// plantNewerHead rewrites v's HEAD as a newer format writes it (a version
// field first, a size and an ext object), in place.
func plantNewerHead(t *testing.T, store *memChunkStore, v chunkstore.VolumeRef) {
	t.Helper()
	ctx := context.Background()
	dir := path.Join(defaultChunkPathCLI, v.Dir())
	e, err := store.LookupEntry(ctx, dir, layout.HeadName)
	if err != nil {
		t.Fatal(err)
	}
	b := e.Content
	if _, err := layout.DecodeHead(b, 1, v.ID); err != nil {
		t.Fatalf("setup: %v", err)
	}
	newer := append([]byte(`{"version":1,`), b[1:len(b)-1]...)
	e.Content = append(newer, []byte(`,"current_bytes":10,"ext":{"later":1}}`)...)
	if err := store.MemFiler.UpdateEntry(ctx, dir, e, nil); err != nil {
		t.Fatal(err)
	}
}

// A v1.0.x CLI meeting a HEAD written by a newer format: every chunk verb
// that reads HEAD from the filer refuses with the newer-version text (use a
// newer binary; never corruption, restore or recreate), and writes nothing:
// no entry is created, updated or deleted and no blob is put. cut, snapshot
// and detach are requests to the holder, whose Start refuses the HEAD
// (TestFinalLayoutStartRefusalTable).
func TestOpsChunkEveryVerbRefusesANewerHeadAndWritesNothing(t *testing.T) {
	mem := newMemChunkStore()
	store := &countingChunkStore{memChunkStore: mem}
	useMemChunkStore(t, mem)
	dialChunkFiler = func(string) (chunkstore.Filer, func() error, error) { return store, func() error { return nil }, nil }
	src := cliVolume(t, mem, "src", "daily")
	plantNewerHead(t, mem, src)
	tid, _ := layout.NewVolumeID()
	tgt := chunkstore.VolumeRef{Name: "t", ID: tid}
	lc := &fakeLifecycle{}
	addr := startFakeLifecycle(t, lc)
	verbs := map[string][]string{
		"snapshots":        cliArgs("snapshots", volArgs("volume", src)),
		"show":             cliArgs("show", volArgs("volume", src)),
		"usage":            cliArgs("usage", volArgs("volume", src)),
		"snapshot-delete":  cliArgs("snapshot-delete", volArgs("volume", src), []string{"--name", "daily"}),
		"retain":           cliArgs("retain", volArgs("volume", src)),
		"retain --dry-run": cliArgs("retain", volArgs("volume", src), []string{"--dry-run"}),
		"release":          cliArgs("release", volArgs("source", src), volArgs("target", tgt)),
		"verify":           cliArgs("verify", volArgs("volume", src)),
		"restore":          cliArgs("restore", volArgs("source", src), volArgs("target", tgt), []string{"--snapshot", "daily"}),
		"volume-delete":    cliArgs("volume-delete", volArgs("volume", src), []string{"--master", addr, "--request-id", "r1"}),
	}
	for name, args := range verbs {
		t.Run(name, func(t *testing.T) {
			before := store.writes.Load()
			var out, errb bytes.Buffer
			code := run(append([]string{"ops", "chunk"}, args...), &out, &errb)
			all := out.String() + errb.String()
			if code == 0 || !strings.Contains(all, "written by a newer version: use a newer binary") {
				t.Fatalf("exit %d, out %q err %q; want the newer-version refusal", code, out.String(), errb.String())
			}
			for _, bad := range []string{"corrupt", "recreate", "restore or"} {
				if strings.Contains(strings.ToLower(all), bad) {
					t.Fatalf("the refusal says %q: %s", bad, all)
				}
			}
			if n := store.writes.Load() - before; n != 0 {
				t.Fatalf("%d filer writes; want none", n)
			}
		})
	}
}
