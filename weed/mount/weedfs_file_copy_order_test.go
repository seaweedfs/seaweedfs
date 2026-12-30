//go:build !freebsd

package mount

import (
	"bytes"
	"context"
	"errors"
	"math/rand/v2"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// A filer before 4.57 gives the chunks it copies no time, and what overwrote a
// part of the file may read as it was before. The mount makes that copy.
func TestCopyFileRangeByAFilerThatDropsChunkTimes(t *testing.T) {
	chunk := func(key uint64, offset int64, size uint64, tsNs int64) *filer_pb.FileChunk {
		return &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 1, FileKey: key, Cookie: 1}, Offset: offset, Size: size, ModifiedTsNs: tsNs}
	}
	whole, part, tail := make([]byte, 200), make([]byte, 50), make([]byte, 100)
	stored := map[string][]byte{}
	random := rand.NewChaCha8([32]byte{})
	for i, body := range [][]byte{whole, part, tail} {
		random.Read(body)
		stored[chunk(uint64(i+1), 0, 0, 0).GetFileIdString()] = body
	}
	manifest := func(key uint64, held []*filer_pb.FileChunk) []*filer_pb.FileChunk {
		body, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: held})
		if err != nil {
			t.Fatal(err)
		}
		c := chunk(key, 0, 300, 0)
		c.IsChunkManifest = true
		stored[c.GetFileIdString()] = body
		return []*filer_pb.FileChunk{c}
	}
	// The part is newer than the whole, and listed before it.
	overwritten := func(times int64) []*filer_pb.FileChunk {
		return []*filer_pb.FileChunk{chunk(2, 20, 50, 20*times), chunk(1, 0, 200, 10*times), chunk(3, 200, 100, 30*times)}
	}
	apart := func(times int64) []*filer_pb.FileChunk { return overwritten(times)[1:] }
	for _, tc := range []struct {
		name           string
		source, copied []*filer_pb.FileChunk
		unreadable     bool   // the copy's manifest
		byMount        uint32 // bytes, before a signal ends it if not all
	}{
		{"overlapping without times", overwritten(1), overwritten(0), false, 300},
		{"overlapping without times, interrupted", overwritten(1), overwritten(0), false, 128},
		{"overlapping", overwritten(1), overwritten(1), false, 0},
		{"not overlapping without times", apart(1), apart(0), false, 0},
		{"manifest without times", manifest(4, overwritten(1)), manifest(5, overwritten(0)), false, 300},
		{"manifest", manifest(4, overwritten(1)), manifest(6, overwritten(1)), false, 0},
		{"manifest that cannot be read", manifest(4, overwritten(1)), manifest(6, overwritten(1)), true, 300},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entry := func(name string, inode uint64, chunks []*filer_pb.FileChunk) *filer_pb.Entry {
				e := &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{Inode: inode, FileMode: 0644}, CommitTsNs: 100}
				if chunks != nil {
					e.Attributes.FileSize = 300
				}
				for _, c := range chunks {
					e.Chunks = append(e.Chunks, proto.Clone(c).(*filer_pb.FileChunk))
				}
				return e
			}
			vol := &proxyVolume{stored: map[string][]byte{}}
			for fid, body := range stored {
				vol.stored[fid] = body
			}
			w, src, _ := openProxyHandle(t, vol, entry("file", 42, tc.source), vol)
			w.copyBufferPool.New = func() any { return make([]byte, 128) }
			w.inodeToPath.Lookup("/dir/copy", 1, false, false, 43, true)
			dst, _, _, _ := w.fhMap.AcquireFileHandle(w, 43, entry("copy", 43, nil), 0, 0)
			t.Cleanup(dst.dirtyPages.Destroy)
			dst.RememberPath("/dir/copy")
			if tc.unreadable {
				resolver := truncateManifestResolver
				t.Cleanup(func() { truncateManifestResolver = resolver })
				truncateManifestResolver = func(context.Context, *WFS, *filer_pb.FileChunk) ([]*filer_pb.FileChunk, error) {
					return nil, errors.New("not read")
				}
			}
			originalCopy := performServerSideWholeFileCopy
			t.Cleanup(func() { performServerSideWholeFileCopy = originalCopy })
			performServerSideWholeFileCopy = func(<-chan struct{}, *WFS, wholeFileServerCopyRequest) (*filer_pb.Entry, entryVersion, serverSideWholeFileCopyOutcome, error) {
				vol.g6ConditionalPeer.mu.Lock()
				defer vol.g6ConditionalPeer.mu.Unlock()
				vol.entry = entry("copy", 43, tc.copied)
				return entry("copy", 43, tc.copied), entryVersion{tsNs: 200}, serverSideWholeFileCopyCommitted, nil
			}

			cancel, size := make(chan struct{}), uint32(300)
			if tc.byMount != 0 && tc.byMount != size {
				size = tc.byMount
				dst.dirtyPages.randomWriter = &interruptingDirtyPages{dst.dirtyPages.randomWriter, func() { close(cancel) }}
			}
			if written, status := w.CopyFileRange(cancel, &fuse.CopyFileRangeIn{FhIn: uint64(src.fh), FhOut: uint64(dst.fh), Len: 4096}); status != fuse.OK || written != size {
				t.Fatalf("CopyFileRange = %d, %v; want %d", written, status, size)
			}
			if dst.dirtyContent != (tc.byMount != 0) {
				t.Fatalf("copied by the mount = %v, want %v", dst.dirtyContent, tc.byMount != 0)
			}
			if tc.byMount == 0 {
				return
			}
			if status := w.doFlush(context.Background(), dst, 0, 0, false, 0); status != fuse.OK {
				t.Fatalf("flush = %v", status)
			}
			want := append(append([]byte{}, whole...), tail...)
			copy(want[20:], part)
			if _, content := vol.committed(t); !bytes.Equal(content, want[:size]) {
				t.Fatalf("the copy of %d bytes does not hold the first %d of the file", len(content), size)
			}
		})
	}
}
