package storage

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
)

// sessionKeyer is a content-named remote whose keys carry the session its
// begin opened, as an object-named layout volume's do: a key asked before
// the begin returned names no session.
type sessionKeyer struct {
	*MemChunkRemote
	mu      sync.Mutex
	session string
	early   int
}

func (k *sessionKeyer) Begin(ctx context.Context) (string, error) {
	s, err := k.MemChunkRemote.Begin(ctx)
	if err == nil {
		k.mu.Lock()
		k.session = s
		k.mu.Unlock()
	}
	return s, err
}

func (k *sessionKeyer) ChunkKey(idx uint64, sum [32]byte) string {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.session == "" {
		k.early++
	}
	return fmt.Sprintf("named/%s/%d-%x", k.session, idx, sum)
}

// At the caller (Block 1.2 object naming): the cut makes a chunk's key
// only after its session's begin returned, on both upload paths.
func TestBlock12CutKeysOnlyAfterTheBegin(t *testing.T) {
	const blocksPerChunk = 8
	s, err := CreateWALStoreWithOptions(filepath.Join(t.TempDir(), "volume"), 4*blocksPerChunk, 4096, WALStoreOptions{ChunkBlocks: blocksPerChunk})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if _, err = s.Recover(); err != nil {
		t.Fatal(err)
	}
	k := &sessionKeyer{MemChunkRemote: NewMemChunkRemote()}
	layer, err := AttachChunkLayer(s, k, ChunkLayerConfig{ChunkBlocks: blocksPerChunk, Epoch: 1, Holder: "a", FreshFromHead: true})
	if err != nil {
		t.Fatal(err)
	}
	for round := 0; round < 3; round++ {
		for c := uint32(0); c < 4; c++ {
			if _, err := s.Write(c*blocksPerChunk, makeBlock(4096, byte(1+round*4+int(c)))); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := s.Sync(); err != nil {
			t.Fatal(err)
		}
		k.mu.Lock()
		k.session = "" // each cut opens its own session
		k.mu.Unlock()
		if _, err := layer.Cut(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.early != 0 {
		t.Fatalf("%d chunk keys were made before the cut's begin returned", k.early)
	}
}
