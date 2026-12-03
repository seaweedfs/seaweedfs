package sftpd

import (
	"context"
	"fmt"
	"io"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	filer_pb "github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util/chunk_cache"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// downloads is what all downloads share: a FilerClient as WebDAV's reads
// use, and a ReaderCache with as many downloaders as S3's.
type downloads struct {
	lookup      wdclient.LookupFileIdFunctionType
	readerCache *filer.ReaderCache
}

func newDownloads(options *SFTPServiceOptions) *downloads {
	fc := wdclient.NewFilerClient([]pb.ServerAddress{options.Filer}, options.GrpcDialOption, options.DataCenter, &wdclient.FilerClientOption{
		FilerTokenSource: security.FilerAdminToken,
	})
	return &downloads{fc.GetLookupFileIdFunction(), filer.NewReaderCache(256, (*chunk_cache.TieredChunkCache)(nil), fc.GetLookupFileIdFunction(), fc)}
}

// newFileReaderAt reads FileSize bytes of the file, with zeros where no
// chunk or inline content stores data.
func (fs *SftpServer) newFileReaderAt(ctx context.Context, absPath string, entry *filer_pb.Entry) (io.ReaderAt, error) {
	size := int64(entry.GetAttributes().GetFileSize())
	if len(entry.GetChunks()) == 0 {
		if remote := entry.GetRemoteEntry(); len(entry.Content) == 0 && remote != nil && remote.RemoteSize > 0 {
			return nil, fmt.Errorf("content of %s is not readable", absPath)
		}
		return inlineReaderAt{entry.Content, size}, nil
	}
	visible, err := filer.NonOverlappingVisibleIntervals(ctx, fs.downloads.lookup, entry.GetChunks(), 0, size)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", absPath, err)
	}
	views := filer.ViewFromVisibleIntervals(visible, 0, size)
	return chunkReaderAt{filer.NewChunkReaderAtFromClient(ctx, fs.downloads.readerCache, views, size, filer.DefaultPrefetchCount)}, nil
}

// chunkReaderAt leaves the shared cache alone on close, as S3 does.
type chunkReaderAt struct{ *filer.ChunkReadAt }

func (r chunkReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, fmt.Errorf("negative offset %d", off)
	}
	return r.ChunkReadAt.ReadAt(p, off)
}

func (r chunkReaderAt) Close() error {
	r.ReleaseStream()
	return nil
}

// inlineReaderAt reads inline content up to size, then zeros.
type inlineReaderAt struct {
	content []byte
	size    int64
}

func (r inlineReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, fmt.Errorf("negative offset %d", off)
	}
	if off >= r.size {
		return 0, io.EOF
	}
	n := int(min(int64(len(p)), r.size-off))
	clear(p[:n])
	if off < int64(len(r.content)) {
		copy(p[:n], r.content[off:])
	}
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}
