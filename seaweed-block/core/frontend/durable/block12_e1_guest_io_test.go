package durable

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// At the guest: the answer a holder's
// cleaner gives when it reads a record OLDER than its own
// (chunkstore.ErrCleanStaleRecord, from CleanNamed; its zero deletes are
// TestCleanNamedOlderRecordFencesTheHolder), handed on as the maintenance
// does (LayoutErr, then the layer's ObserveRemoteError), fences the layer,
// and the NEXT GUEST WRITE through the backend is refused. Control: an
// ordinary read timeout does not fence and the write goes through.
func TestBlock12OlderRecordRefusesTheNextGuestWrite(t *testing.T) {
	for _, c := range []struct {
		name  string
		err   error
		fence bool
	}{
		{"record went back", fmt.Errorf("%w: read generation 4, the holder's 6", chunkstore.ErrCleanStaleRecord), true},
		{"read timeout (control)", context.DeadlineExceeded, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, err := storage.CreateWALStoreWithOptions(filepath.Join(t.TempDir(), "v.bin"), 64, 4096, storage.WALStoreOptions{ChunkBlocks: 8})
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if _, err := s.Recover(); err != nil {
				t.Fatal(err)
			}
			layer, err := storage.AttachChunkLayer(s, storage.NewMemChunkRemote(), storage.ChunkLayerConfig{ChunkBlocks: 8, Epoch: 1, Holder: "a", FreshFromHead: true})
			if err != nil {
				t.Fatal(err)
			}
			defer layer.Close()
			b := precopyTestBackend(s)
			b.mu.Lock()
			b.chunkFenced = layer.Fenced // as the provider installs it at attach
			b.mu.Unlock()
			obs, ok := layer.(interface{ ObserveRemoteError(error) error })
			if !ok {
				t.Fatal("the layer observes no remote error")
			}
			_ = obs.ObserveRemoteError(chunkstore.LayoutErr(c.err)) // as the maintenance hands it on
			_, werr := b.Write(context.Background(), 0, make([]byte, 4096))
			if c.fence && !errors.Is(werr, frontend.ErrStalePrimary) {
				t.Fatalf("the next guest write after an older record: %v; want ErrStalePrimary", werr)
			}
			if !c.fence && werr != nil {
				t.Fatalf("the next guest write after a read timeout: %v; want it admitted", werr)
			}
		})
	}
}
