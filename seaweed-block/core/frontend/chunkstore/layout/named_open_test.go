package layout

import (
	"context"
	"path"
	"sync"
	"testing"
)

// Block 1.2: a named volume's reader. Objects live under the full id,
// so a chunk owned by another named volume is read at ids/<owner id>/ with no
// VOLUME read: the path is the identity.

// countingFetch holds objects by path and records every fetch.
type countingFetch struct {
	mu    sync.Mutex
	objs  map[string][]byte
	paths []string
}

func (f *countingFetch) fetch(_ context.Context, p string) ([]byte, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.paths = append(f.paths, p)
	b, ok := f.objs[p]
	return b, ok, nil
}

func TestNamedReaderReadsAnOwnersChunkUnderItsFullID(t *testing.T) {
	ctx := context.Background()
	owner := idFor("owner")
	data := []byte("chunk bytes")
	name := NameChunk(3, data)
	name.SessionGen = 4
	want := path.Join("/b/ids", owner.String(), name.Path())
	f := &countingFetch{objs: map[string][]byte{want: data}}
	r, err := NewNamedReader("/b/ids", idFor("reader"), f.fetch)
	if err != nil {
		t.Fatal(err)
	}
	got, err := r.ReadRef(ctx, Ref{Owner: "owner", OwnerID: owner, Chunk: name})
	if err != nil || string(got) != string(data) {
		t.Fatalf("read: %q %v", got, err)
	}
	if len(f.paths) != 1 || f.paths[0] != want {
		t.Fatalf("fetched %v, want only %s (no VOLUME read)", f.paths, want)
	}
}

// An unnamed reader is unchanged: it reads the owner's VOLUME under name-id8.
func TestUnnamedReaderStillChecksTheOwnersVolume(t *testing.T) {
	ctx := context.Background()
	owner := idFor("owner")
	f := &countingFetch{objs: map[string][]byte{}}
	r, err := NewReader("/b", VolumeDir("reader", idFor("reader")), f.fetch)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.ReadRef(ctx, Ref{Owner: "owner", OwnerID: owner, Chunk: NameChunk(3, []byte("x"))}); err == nil {
		t.Fatal("read with no VOLUME there succeeded")
	}
	if want := path.Join("/b", VolumeDir("owner", owner), VolumeName); len(f.paths) != 1 || f.paths[0] != want {
		t.Fatalf("fetched %v, want only %s", f.paths, want)
	}
}
