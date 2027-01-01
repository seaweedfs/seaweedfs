package weed_server

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// A gateway can encrypt its chunks when the filer does not encrypt its own. The
// filer must not fold their keys into a manifest that is stored in the clear.
func TestFilerFoldKeepsChunkKeysEncrypted(t *testing.T) {
	const n = filer.SmallChunkManifestBatch
	folds := map[string]func(*testing.T, *FilerServer, []*filer_pb.FileChunk){
		"create": func(t *testing.T, fs *FilerServer, chunks []*filer_pb.FileChunk) {
			entry := walEntry(n)
			entry.Chunks = chunks
			resp, err := fs.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{Directory: "/test", Entry: entry, SkipCheckParentDirectory: true})
			require.NoError(t, err)
			require.Empty(t, resp.Error)
		},
		"append": func(t *testing.T, fs *FilerServer, chunks []*filer_pb.FileChunk) {
			_, err := fs.AppendToEntry(context.Background(), &filer_pb.AppendToEntryRequest{Directory: "/test", EntryName: "wal.log", Chunks: chunks})
			require.NoError(t, err)
		},
	}
	for name, fold := range folds {
		for _, encrypted := range []bool{true, false} {
			t.Run(name+map[bool]string{true: " encrypted", false: " plain"}[encrypted], func(t *testing.T) {
				server := newScopeFoldServer(t)
				fs, store := server.fs, server.store
				chunks := walChunks(n)
				keys := make(map[string][]byte)
				for _, chunk := range chunks {
					if encrypted {
						chunk.CipherKey = util.GenCipherKey()
						keys[filer.ChunkIdentity(chunk.GetFileIdString())] = chunk.CipherKey
					}
				}
				fold(t, fs, chunks)

				stored, err := store.FindEntry(context.Background(), "/test/wal.log")
				require.NoError(t, err)
				require.Len(t, stored.GetChunks(), 1)
				manifest := stored.GetChunks()[0]
				require.True(t, manifest.IsChunkManifest)
				require.Equal(t, encrypted, len(manifest.CipherKey) > 0, "manifest is encrypted")

				held, _, err := filer.ResolveChunkManifest(context.Background(), fs.lookupFileId, stored.GetChunks(), 0, 1<<62, nil, false)
				require.NoError(t, err)
				require.Len(t, held, n)
				for _, chunk := range held {
					require.Equal(t, keys[filer.ChunkIdentity(chunk.GetFileIdString())], chunk.CipherKey)
				}
			})
		}
	}
}

// A WebDAV server that does not encrypt can write to a file that a gateway did.
func TestWebDavFoldKeepsChunkKeysEncrypted(t *testing.T) {
	for _, encrypted := range []bool{true, false} {
		t.Run(map[bool]string{true: "encrypted", false: "plain"}[encrypted], func(t *testing.T) {
			const n = filer.SmallChunkManifestBatch + 1
			entry := walEntry(n)
			if encrypted {
				for _, chunk := range entry.Chunks {
					chunk.CipherKey = util.GenCipherKey()
				}
			}
			f := newUploadFiler(t)
			f.existing = map[string]*filer_pb.Entry{"/wal.log": entry}
			fs := newTestDavFS(t, f)
			fs.option.MaxMB = 1

			file, err := fs.OpenFile(context.Background(), "/wal.log", os.O_RDWR, 0644)
			require.NoError(t, err)
			_, err = file.Write([]byte("HE"))
			require.NoError(t, err)
			require.NoError(t, file.Close())

			require.NotNil(t, f.updated)
			manifests, _ := filer.SeparateManifestChunks(f.updated.GetChunks())
			require.Len(t, manifests, 1)
			require.Equal(t, encrypted, len(manifests[0].CipherKey) > 0, "manifest is encrypted")
		})
	}
}
