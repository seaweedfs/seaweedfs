package main

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// Rule 4 (a local error is
// outside the model): the record is Live and names this host, and the local
// copy's directory CANNOT BE EXAMINED (a transient I/O error on an intact
// copy that holds acknowledged writes past the record's position). That is
// not "there is no copy here": it is not final, it advises no recovery, and
// it writes and seeds nothing. Once the error is gone the same disk goes on;
// a path that does not exist still refuses for good.
func TestOpenNamedVolumeSplitsAnUnknownLocalErrorFromNoCopy(t *testing.T) {
	ctx := context.Background()
	mem := chunkstore.NewMemFiler()
	mf := &lookupFails{MemFiler: mem}
	blobs := &countedBlobs{Blobs: mem.Blobs()}
	cat, err := chunkstore.NewBCatalog(mf, blobs, defaultChunkPath)
	if err != nil {
		t.Fatal(err)
	}
	res, err := cat.CreateNamed(ctx, "n1", namedOpenTestGeo)
	if err != nil {
		t.Fatal(err)
	}
	f := flags{namedVolume: "n1", volumeID: "n1", durableRoot: t.TempDir(), serverID: "s1", replicaID: "r1",
		namedOpen: layout.At{VolumeID: res.Ref.ID, Gen: res.Gen}}
	s, err := cat.Store(res.Ref)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := layout.StartAt(ctx, s, "s1/r1", layout.Endpoint{}, layout.LocalRoot{Geometry: namedOpenTestGeo, ClaimID: "k", Fresh: true}, f.namedOpen); err != nil {
		t.Fatal(err)
	}
	copyDir := filepath.Join(f.durableRoot, res.Ref.ID.String())
	if err := os.Mkdir(copyDir, 0o755); err != nil { // this host's intact copy
		t.Fatal(err)
	}
	dial := func(chunkFlags) (chunkWiring, error) {
		return chunkWiring{bCatalog: cat, close: func() error { return nil }}, nil
	}

	// 1. The examination fails with an I/O error.
	stat := statNamedCopy
	statNamedCopy = func(p string) (os.FileInfo, error) {
		return nil, &fs.PathError{Op: "stat", Path: p, Err: errors.New("input/output error")}
	}
	defer func() { statNamedCopy = stat }()
	writes, puts := mf.writes, blobs.puts
	if _, err := openNamedVolume(ctx, cat, f); !errors.Is(err, errNamedCopyUnknown) || errors.Is(err, layout.ErrNotAtVersion) {
		t.Fatalf("an I/O error examining the local copy: %v; want 'could not be examined', not the record's refusal", err)
	}
	start := f
	_, out := startNamedVolume(ctx, &start, dial)
	if out == nil || out.code != exitWorkspaceRetry || out.reason != "named_local_copy_unknown" {
		t.Fatalf("exit %+v; want %d %s (restarted, not final)", out, exitWorkspaceRetry, "named_local_copy_unknown")
	}
	if d := strings.ToLower(out.detail); strings.Contains(d, "recover") || strings.Contains(d, "isolat") || !strings.Contains(d, "input/output error") {
		t.Fatalf("the detail %q; want the local error and NO advice to recover", out.detail)
	}
	if mf.writes != writes || blobs.puts != puts {
		t.Fatalf("it wrote to the store: %d entry writes (was %d), %d objects (was %d)", mf.writes, writes, blobs.puts, puts)
	}
	if es, err := os.ReadDir(f.durableRoot); err != nil || len(es) != 1 || es[0].Name() != res.Ref.ID.String() {
		t.Fatalf("the durable root after the failed examination: %v (%v); want the one copy, untouched", es, err)
	}

	// 2. The error is gone: the same disk goes on to the opening.
	statNamedCopy = stat
	if _, err := openNamedVolume(ctx, cat, f); err != nil {
		t.Fatalf("the same disk once it can be examined: %v; want it passed on to the opening", err)
	}

	// 3. A path that does not exist still refuses, for good, with the advice.
	if err := os.Remove(copyDir); err != nil {
		t.Fatal(err)
	}
	if _, err := openNamedVolume(ctx, cat, f); !errors.Is(err, layout.ErrNotAtVersion) || !strings.Contains(err.Error(), "no local copy") {
		t.Fatalf("no local copy: %v; want the final refusal", err)
	}
	start = f
	if _, out := startNamedVolume(ctx, &start, dial); out == nil || out.code != exitWorkspaceSuperseded {
		t.Fatalf("no local copy: exit %+v; want %d", out, exitWorkspaceSuperseded)
	}
}
