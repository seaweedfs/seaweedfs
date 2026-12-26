package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// writesFiler counts every metadata write a command sends.
type writesFiler struct {
	*chunkstore.MemFiler
	writes int
}

func (f *writesFiler) CreateEntry(ctx context.Context, dir string, e *filerpb.Entry, excl bool) error {
	f.writes++
	return f.MemFiler.CreateEntry(ctx, dir, e, excl)
}

func (f *writesFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	f.writes++
	return f.MemFiler.UpdateEntry(ctx, dir, e, expected)
}

func (f *writesFiler) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	f.writes++
	return f.MemFiler.DeleteEntry(ctx, dir, name, expected)
}

type recordingAuthority struct{ calls int }

func (a *recordingAuthority) Reserve(context.Context) error     { a.calls++; return nil }
func (a *recordingAuthority) NoLiveLease(context.Context) error { a.calls++; return nil }

func namedCatalog(t *testing.T) (*writesFiler, *chunkstore.BCatalog, chunkstore.VolumeRef) {
	t.Helper()
	mf := chunkstore.NewMemFiler()
	f := &writesFiler{MemFiler: mf}
	cat, err := chunkstore.NewBCatalog(f, mf.Blobs(), "/swblock/chunks")
	if err != nil {
		t.Fatal(err)
	}
	id, _ := layout.ParseVolumeID("00112233445566778899aabbccddeeff")
	ref := chunkstore.VolumeRef{Name: "v1", ID: id}
	// A volume object of the old named layout (format 2): the unnamed
	// commands refuse it. (A named volume of Block 1.2 has no volume object
	// and these commands never look under names/.)
	s, err := cat.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	// No code creates this layout any more: the two objects are written as they were.
	if err := s.CreateVolumeRecord(context.Background(), layout.Volume{ID: id, Name: "v1", Format: layout.VolumeFormatNamed,
		Geometry: layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 8 * 4096}}); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateHead(context.Background(), layout.Unclaimed(id, nil), layout.CauseCreate); err != nil {
		t.Fatal(err)
	}
	f.writes = 0
	return f, cat, ref
}

// From the command's entries: each refusal of a named
// volume is decided before the operation writes anything, entered where the
// operation begins: snapshot delete at its admission (the command's and the
// holder's), volume delete before its authority is asked or anything marked.
func TestBlock12NamedVolumeRefusedAtTheCommandEntries(t *testing.T) {
	ctx := context.Background()
	t.Run("snapshot delete (operation admission)", func(t *testing.T) {
		f, cat, ref := namedCatalog(t)
		_, err := chunkAdmitCatalogSnapshotDelete(ctx, cat, ref, "req-1", "s1", 0, true, io.Discard)
		if !errors.Is(err, chunkstore.ErrNamedVolume) || f.writes != 0 {
			t.Fatalf("snapshot delete of a named volume: %v, %d writes; want ErrNamedVolume and none", err, f.writes)
		}
	})
	t.Run("volume delete", func(t *testing.T) {
		f, cat, ref := namedCatalog(t)
		auth := &recordingAuthority{}
		_, err := deleteVolumeWithProgress(ctx, cat, ref, auth, time.Minute, io.Discard)
		if !errors.Is(err, chunkstore.ErrNamedVolume) || f.writes != 0 || auth.calls != 0 {
			t.Fatalf("volume delete of a named volume: %v, %d writes, %d authority calls; want ErrNamedVolume, none", err, f.writes, auth.calls)
		}
	})
}

// The typed refusal reaches the operator as its own final code, not
// "internal" (for usage and verify too).
func TestBlock12NamedVolumeRefusalCode(t *testing.T) {
	for _, name := range []string{"usage", "verify", "snapshot-delete"} {
		var out, diag bytes.Buffer
		exit := chunkResult(name, nil, fmt.Errorf("x: %w", chunkstore.ErrNamedVolume), &out, &diag)
		got := chunkErrorOut(t, out.String())
		if exit == 0 || got.Code != "named_volume_unsupported" || got.Retryable {
			t.Fatalf("%s: exit %d, answer %+v; want named_volume_unsupported, not retryable", name, exit, got)
		}
	}
}
