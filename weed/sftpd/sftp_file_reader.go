package sftpd

import (
	"context"
	"fmt"
	"io"
	"math"
	"sync"

	"github.com/pkg/sftp"
	"golang.org/x/sync/semaphore"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	filer_pb "github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/chunk_cache"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// downloads is what all downloads share, as in the FUSE mount: volume
// lookups that can be invalidated, and one memory budget (the mount's
// default -readerCacheSizeMB) for every open file's read buffers.
type downloads struct {
	filerClient *wdclient.FilerClient
	budget      *filer.ReaderCacheBudget
	hashing     sync.Map // username -> *semaphore.Weighted
}

func newDownloads(options *SFTPServiceOptions) *downloads {
	fc := wdclient.NewFilerClient([]pb.ServerAddress{options.Filer}, options.GrpcDialOption, options.DataCenter, &wdclient.FilerClientOption{
		FilerTokenSource: security.FilerAdminToken,
	})
	return &downloads{filerClient: fc, budget: filer.NewReaderCacheBudget(256 << 20)}
}

// hashTurn waits until none of the user's other md5sum or sha1sum commands
// is reading content. A hash reads the whole file on the server and sends
// back only the digest, and a file grown with setstat stores nothing, so
// without turns every channel a user opens could keep a CPU busy.
func (dl *downloads) hashTurn(ctx context.Context, username string) (release func(), err error) {
	v, _ := dl.hashing.LoadOrStore(username, semaphore.NewWeighted(1))
	turn := v.(*semaphore.Weighted)
	if err := turn.Acquire(ctx, 1); err != nil {
		return nil, err
	}
	return func() { turn.Release(1) }, nil
}

// errEncryptedContent refuses the content of an object S3 stored with
// server-side encryption, as the filer would hand out ciphertext. When [s3.sse]
// is configured, SFTP decrypts SSE-S3 objects for reads; SSE-KMS and SSE-C
// objects stay refused. A mount refuses these reads too; its -sseS3Read option
// borrows one set of S3 credentials, which SFTP's many accounts don't have.
// SFTP also refuses writes that start from the stored bytes, and size changes,
// even when [s3.sse] is configured: it does not write encrypted objects yet, so
// either would store the plaintext in place of the encrypted object.
var errEncryptedContent = fmt.Errorf("S3 server-side encrypted object: only S3 can access its content: %w", sftp.ErrSSHFxOpUnsupported)

// checkReadable refuses to read an encrypted object, except an SSE-S3 one
// when SSE-S3 is enabled from [s3.sse].
func (fs *SftpServer) checkReadable(entry *filer_pb.Entry) error {
	switch entry.SSEType() {
	case filer_pb.SSEType_NONE:
		return nil
	case filer_pb.SSEType_SSE_S3:
		if fs.sseKeyManager != nil && fs.sseKeyManager.IsConfigured() {
			return nil
		}
	}
	return errEncryptedContent
}

// newFileReaderAt reads FileSize bytes of the file, with zeros where no
// chunk or inline content stores data, decrypted for an SSE-S3 object. It
// also returns the plaintext size of the entry the reader was built from,
// which may differ from the caller's entry when a remote-only object was
// concurrently replaced during caching.
func (fs *SftpServer) newFileReaderAt(ctx context.Context, absPath string, entry *filer_pb.Entry) (io.ReaderAt, int64, error) {
	if err := fs.checkReadable(entry); err != nil {
		return nil, 0, err
	}
	if isDroppedLocalCopy(entry) {
		var err error
		if entry, err = fs.downloadRemoteEntry(ctx, absPath); err != nil {
			return nil, 0, err
		}
		// The filer returns the path's current entry, which S3 may have
		// replaced with an encrypted object since the lookup.
		if err := fs.checkReadable(entry); err != nil {
			return nil, 0, err
		}
	}
	encrypted := entry.SSEType() != filer_pb.SSEType_NONE
	rawSize := filer.FileSize(entry)
	if rawSize > math.MaxInt64 {
		return nil, 0, fmt.Errorf("read %s: size %d is out of range", absPath, rawSize)
	}
	size := int64(rawSize)
	if len(entry.GetChunks()) == 0 {
		if encrypted {
			plain, err := s3_sse.NewReaderAt(entry, nil, nil, fs.sseKeyManager)
			if err != nil {
				return nil, 0, err
			}
			return plain, size, nil
		}
		return inlineReaderAt{entry.Content, size}, size, nil
	}
	if fs.downloads == nil {
		return nil, 0, fmt.Errorf("read %s: downloads are not set up", absPath)
	}
	// Like a mount's file handle: 64 MiB sections keep each read's chunk
	// lookup short however large the file is.
	dl := fs.downloads
	lookup := dl.filerClient.GetLookupFileIdFunction()
	// Resolve manifests here, under the request context and recursively.
	chunks, _, err := filer.ResolveChunkManifest(ctx, lookup, entry.GetChunks(), 0, math.MaxInt64, dl.filerClient, true)
	if err != nil {
		return nil, 0, fmt.Errorf("read %s: %w", absPath, err)
	}
	group, err := filer.NewChunkGroup(lookup, (*chunk_cache.TieredChunkCache)(nil), chunks, 0, dl.filerClient, nil, dl.budget)
	if err != nil {
		return nil, 0, fmt.Errorf("read %s: %w", absPath, err)
	}
	stored := chunkReaderAt{ctx, group, size}
	if !encrypted {
		return stored, size, nil
	}
	// The group reads the stored bytes through the shared chunk buffers;
	// each read decrypts only the range it returns.
	plain, err := s3_sse.NewReaderAt(entry, chunks, stored, fs.sseKeyManager)
	if err != nil {
		_ = group.Close()
		return nil, 0, fmt.Errorf("read %s: %w", absPath, err)
	}
	return plain, size, nil
}

// isDroppedLocalCopy reports an entry whose content only its remote object
// holds. A truncate drops the local chunks too but moves the size off the
// object's, as filer.remote.sync tells them apart, and then reads as zeros.
func isDroppedLocalCopy(entry *filer_pb.Entry) bool {
	return !filer.HasData(entry) && entry.IsInRemoteOnly() && entry.GetAttributes().GetFileSize() == uint64(entry.RemoteEntry.RemoteSize)
}

// downloadRemoteEntry has the filer copy content only a remote store holds
// into the cluster, as a mount's read does, and returns the cached entry.
func (fs *SftpServer) downloadRemoteEntry(ctx context.Context, absPath string) (*filer_pb.Entry, error) {
	dir, name := util.FullPath(absPath).DirAndName()
	var entry *filer_pb.Entry
	err := fs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		resp, err := client.CacheRemoteObjectToLocalCluster(ctx, &filer_pb.CacheRemoteObjectToLocalClusterRequest{Directory: dir, Name: name})
		entry = resp.GetEntry()
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("download %s from its remote store: %w", absPath, err)
	}
	if entry == nil || entry.IsInRemoteOnly() {
		return nil, fmt.Errorf("content of %s is not readable", absPath)
	}
	return entry, nil
}

type chunkReaderAt struct {
	ctx   context.Context
	group *filer.ChunkGroup
	size  int64
}

func (r chunkReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, fmt.Errorf("negative offset %d", off)
	}
	n, _, err := r.group.ReadDataAt(r.ctx, r.size, p, off)
	if err == nil && n < len(p) {
		if off+int64(n) < r.size {
			return n, io.ErrUnexpectedEOF
		}
		err = io.EOF
	}
	return n, err
}

func (r chunkReaderAt) Close() error { return r.group.Close() }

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
