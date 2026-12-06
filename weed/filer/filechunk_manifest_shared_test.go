package filer

import (
	"errors"
	"fmt"
	"io"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// sharedChunks returns n chunks the way a mount holds them: id string and id
// object both set, end to end from offset 0, size bytes each. Every other one
// names a source chunk, as a copy's chunks do.
func sharedChunks(n int, size uint64) []*filer_pb.FileChunk {
	chunks := make([]*filer_pb.FileChunk, n)
	for i := range chunks {
		c := testChunk(7, uint64(i+1), uint32(0x1000+i), int64(i)*int64(size), size, int64(i+1))
		c.FileId = fmt.Sprintf("7,%x%08x", c.Fid.FileKey, c.Fid.Cookie)
		if i%2 == 1 {
			c.SourceFileId = fmt.Sprintf("8,%x%08x", i+1, 9)
		}
		chunks[i] = c
	}
	return chunks
}

func cloneChunks(chunks []*filer_pb.FileChunk) []*filer_pb.FileChunk {
	clones := make([]*filer_pb.FileChunk, len(chunks))
	for i, c := range chunks {
		clones[i] = proto.Clone(c).(*filer_pb.FileChunk)
	}
	return clones
}

// A fold leaves the chunks it is given as they are: a mount folds the chunks
// of an open file while its uploads read them. The manifest still holds them
// in compact form, byte for byte as before.
func TestManifestizeLeavesTheChunksItFoldsAlone(t *testing.T) {
	for _, tc := range []struct {
		name string
		n    int
		size uint64
	}{
		{"small chunks", SmallChunkManifestBatch, 4096},
		{"manifest batch", ManifestBatch, smallChunkSize},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newTestManifestStore()
			chunks := sharedChunks(tc.n, tc.size)
			before := cloneChunks(chunks)

			folded, err := MaybeManifestize(store.saveFunc(), nil, chunks)
			require.NoError(t, err)
			require.Len(t, folded, 1)
			require.True(t, folded[0].IsChunkManifest)
			for i := range chunks {
				require.Truef(t, proto.Equal(before[i], chunks[i]), "chunk %d changed to %v, was %v", i, chunks[i], before[i])
			}

			compact := cloneChunks(before)
			filer_pb.BeforeEntrySerialization(compact)
			want, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: compact})
			require.NoError(t, err)
			require.Equal(t, want, store.stored[folded[0].GetFileIdString()], "the manifest's bytes")
		})
	}

	t.Run("failed fold", func(t *testing.T) {
		chunks := sharedChunks(SmallChunkManifestBatch, 4096)
		before := cloneChunks(chunks)
		failing := func(reader io.Reader, name string, offset int64, tsNs int64, size uint64) (*filer_pb.FileChunk, error) {
			return nil, errors.New("volume unavailable")
		}

		kept, err := MaybeManifestize(failing, nil, chunks)
		require.Error(t, err)
		require.Len(t, kept, len(chunks))
		for i := range kept {
			require.Truef(t, proto.Equal(before[i], kept[i]), "kept chunk %d is %v, was %v", i, kept[i], before[i])
		}
	})
}

// A reader goes over the chunks while they are folded, as an upload attaching
// to a mount's ChunkGroup (removeGarbageChunks) reads the chunks of the file a
// flush folds. It must find each id string every time; -race also reports a
// fold that writes to the chunks.
func TestManifestizeRacesNoReaderOfTheChunks(t *testing.T) {
	store := newTestManifestStore()
	chunks := sharedChunks(SmallChunkManifestBatch, 4096)

	var passes, missing atomic.Int64
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-done:
				return
			default:
			}
			for i, c := range chunks {
				if c.FileId == "" || i%2 == 1 && c.SourceFileId == "" {
					missing.Add(1)
				}
			}
			passes.Add(1)
		}
	}()
	waitPasses := func(n int64) {
		for target := passes.Load() + n; passes.Load() < target; {
			runtime.Gosched()
		}
	}
	waitPasses(2)

	folded, err := MaybeManifestize(store.saveFunc(), nil, chunks)
	waitPasses(2)
	close(done)
	wg.Wait()
	require.NoError(t, err)
	require.Len(t, folded, 1)
	require.Zero(t, missing.Load(), "the reader found chunks without their id string")
}
