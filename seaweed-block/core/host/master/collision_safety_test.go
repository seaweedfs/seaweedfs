package master

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"google.golang.org/protobuf/proto"
	"path/filepath"
	"sort"
	"testing"
	"time"
)

type safetyFiler struct {
	*chunkstore.MemFiler
	entries map[string][]byte
	writes  int
}

func (f *safetyFiler) CreateEntry(c context.Context, d string, e *filerpb.Entry, x bool) error {
	err := f.MemFiler.CreateEntry(c, d, e, x)
	if err == nil {
		b, _ := proto.MarshalOptions{Deterministic: true}.Marshal(e)
		f.entries[d+"/"+e.Name] = b
		f.writes++
	}
	return err
}
func (f *safetyFiler) UpdateEntry(c context.Context, d string, e *filerpb.Entry, x map[string][]byte) error {
	err := f.MemFiler.UpdateEntry(c, d, e, x)
	if err == nil {
		b, _ := proto.MarshalOptions{Deterministic: true}.Marshal(e)
		f.entries[d+"/"+e.Name] = b
		f.writes++
	}
	return err
}
func (f *safetyFiler) DeleteEntry(c context.Context, d, n string, x map[string][]byte) error {
	err := f.MemFiler.DeleteEntry(c, d, n, x)
	if err == nil {
		delete(f.entries, d+"/"+n)
		f.writes++
	}
	return err
}

type safetyBlobs struct {
	data map[string][]byte
	puts int
}

func (b *safetyBlobs) Put(_ context.Context, d []byte) (string, error) {
	b.puts++
	id := fmt.Sprint(b.puts)
	b.data[id] = append([]byte(nil), d...)
	return id, nil
}
func (b *safetyBlobs) Get(_ context.Context, id string) ([]byte, error) {
	d, ok := b.data[id]
	if !ok {
		return nil, fmt.Errorf("missing %s", id)
	}
	return append([]byte(nil), d...), nil
}

type safetyLease struct{}

func (safetyLease) OldLeaseEnded(context.Context, uint64) error { return nil }
func safetyDigest(m map[string][]byte) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	h := sha256.New()
	for _, k := range keys {
		fmt.Fprintf(h, "%d:%s:%d:", len(k), k, len(m[k]))
		h.Write(m[k])
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

func TestCollisionExistingVolumeSafety(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	h := newTestMaster(t, t.TempDir())
	defer closeTestMaster(t, h)
	h.cfg.WorkspaceRPC = true
	f := &safetyFiler{MemFiler: chunkstore.NewMemFiler(), entries: map[string][]byte{}}
	b := &safetyBlobs{data: map[string][]byte{}}
	cat, err := chunkstore.NewBCatalog(f, b, "/collision")
	if err != nil {
		t.Fatal(err)
	}
	var foreign chunkstore.VolumeRef
	var g layout.Geometry
	var beforeMeta, beforeData string
	var beforeWrites, beforePuts int
	me := layout.HolderID{Epoch: 1, Holder: "existing-holder", ClaimID: "existing-claim"}
	attach := func(name string) (*storage.WALStore, storage.ChunkLayer) {
		t.Helper()
		s, e := storage.CreateWALStoreWithOptions(filepath.Join(t.TempDir(), name), uint32(g.SizeBytes/uint64(g.BlockSize)), int(g.BlockSize), storage.WALStoreOptions{ChunkBlocks: uint32(g.ChunkBytes / uint64(g.BlockSize))})
		if e != nil {
			t.Fatal(e)
		}
		if _, e = s.Recover(); e != nil {
			t.Fatal(e)
		}
		r, e := chunkstore.NewLayoutRemote(cat, foreign, me)
		if e != nil {
			t.Fatal(e)
		}
		l, e := storage.AttachChunkLayer(s, r, storage.ChunkLayerConfig{ChunkBlocks: uint32(g.ChunkBytes / uint64(g.BlockSize)), Epoch: me.Epoch, Holder: me.Holder, FreshFromHead: true})
		if e != nil {
			t.Fatal(e)
		}
		return s, l
	}
	want := bytes.Repeat([]byte{0xa7}, 4096)
	attempts := 0
	h.cfg.LayoutCreateVolume = func(c context.Context, spec lifecycle.VolumeSpec) error {
		id, e := layout.ParseVolumeID(spec.LayoutID)
		if e != nil {
			return e
		}
		ref := chunkstore.VolumeRef{Name: spec.VolumeID, ID: id}
		attempts++
		if attempts == 1 {
			foreign = ref
			foreign.ID[15] ^= 1
			g = layout.Geometry{SizeBytes: spec.SizeBytes, BlockSize: spec.BlockSize, ChunkBytes: spec.ChunkBytes}
			if _, e = cat.CreateVolume(c, foreign, g); e != nil {
				return e
			}
			st, _ := cat.Store(foreign)
			if _, e = layout.Start(c, st, safetyLease{}, layout.HolderID{Epoch: 1, Holder: me.Holder}, layout.LocalRoot{Geometry: g, ClaimID: me.ClaimID, Fresh: true, CanStartFrom: func(layout.Head) error { return nil }}); e != nil {
				return e
			}
			s, l := attach("seed")
			if _, e = s.Write(0, want); e != nil {
				t.Fatal(e)
			}
			if _, e = s.Sync(); e != nil {
				t.Fatal(e)
			}
			if _, e = l.Capture(ctx); e != nil {
				t.Fatal(e)
			}
			if e = s.Close(); e != nil {
				t.Fatal(e)
			}
			beforeMeta = safetyDigest(f.entries)
			beforeData = safetyDigest(b.data)
			beforeWrites = f.writes
			beforePuts = b.puts
		}
		_, e = cat.CreateVolume(c, ref, g)
		return e
	}
	req := &control.CreateVolumeRequest{VolumeId: "v", SizeBytes: 1 << 20, ReplicationFactor: 1}
	for i := 0; i < 1; i++ {
		if _, e := newServices(h).CreateVolume(ctx, req); e == nil {
			t.Fatal("collision unexpectedly healed; reassess witness")
		}
	}
	if safetyDigest(f.entries) != beforeMeta || safetyDigest(b.data) != beforeData || f.writes != beforeWrites || b.puts != beforePuts {
		t.Fatalf("SAFETY FAILURE metadata/data changed: writes %d->%d puts %d->%d", beforeWrites, f.writes, beforePuts, b.puts)
	}
	head, found, e := cat.ReadHead(ctx, foreign)
	if e != nil || !found || head.Activity.Kind != layout.ActIdle {
		t.Fatalf("HEAD lock/activity left: %+v %v", head, e)
	}
	t.Logf("BYTE_IDENTICAL metadata_sha256=%s blobs_sha256=%s successful_mutations=0 puts=0 directory=%s activity=idle", beforeMeta, beforeData, foreign.Dir())
	s, l := attach("after-collision")
	defer s.Close()
	got, e := s.Read(0)
	if e != nil || !bytes.Equal(got, want) {
		t.Fatalf("reattach/read old data failed: %v", e)
	}
	next := bytes.Repeat([]byte{0x3c}, 4096)
	if _, e = s.Write(1, next); e != nil {
		t.Fatal(e)
	}
	if _, e = s.Sync(); e != nil {
		t.Fatal(e)
	}
	if _, e = l.Capture(ctx); e != nil {
		t.Fatal(e)
	}
	got, e = s.Read(1)
	if e != nil || !bytes.Equal(got, next) {
		t.Fatalf("serve new write/read failed: %v", e)
	}
	t.Log("ATTACH_AND_SERVE_PASS old nonzero data read; new write synced, cut committed, read back; no lock left")
}
