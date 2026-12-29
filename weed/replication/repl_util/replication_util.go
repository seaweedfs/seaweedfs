package repl_util

import (
	"context"
	"fmt"
	"io"
	"math"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse"
	"github.com/seaweedfs/seaweedfs/weed/security"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// CopyInlineContent writes the decrypted content and any trailing hole left
// by growing an inline file. A smaller recorded size never cuts off content.
func CopyInlineContent(entry *filer_pb.Entry, writeFunc func([]byte) error) error {
	content, err := MaybeDecryptContent(entry.Content, entry)
	if err != nil {
		return fmt.Errorf("decrypt inline SSE content: %w", err)
	}
	if err := writeFunc(content); err != nil {
		return err
	}
	size := int64(entry.GetAttributes().GetFileSize())
	if size > int64(len(content)) && entry.IsInlineFile() {
		return writeBackupZeros(writeFunc, size-int64(len(content)))
	}
	return nil
}

// ViewFromChunks is filer.ViewFromChunks over the first size bytes of a
// source file, resolving its manifests with the source filer's credential.
func ViewFromChunks(filerSource *source.FilerSource, chunks []*filer_pb.FileChunk, size int64) (*filer.IntervalList[*filer.ChunkView], error) {
	ctx := context.Background()
	chunks, _, err := filer.ResolveChunkManifestWithFilerJwt(ctx, filerSource.LookupFileId, filerSource.FilerJwt(), chunks, 0, size, nil, true)
	if err != nil {
		return nil, err
	}
	return filer.ViewFromChunks(ctx, nil, chunks, 0, size)
}

// CopyFromChunkViews copies chunk data with optional SSE decryption.
// If entry has SSE-encrypted chunks, data is decrypted before writing.
func CopyFromChunkViews(chunkViews *filer.IntervalList[*filer.ChunkView], filerSource *source.FilerSource, writeFunc func(data []byte) error, entry *filer_pb.Entry) error {
	if entry != nil {
		sseType, err := s3_sse.DetectSSEType(entry)
		if err != nil {
			return err
		}
		if sseType != filer_pb.SSEType_NONE {
			return copyWithDecryption(filerSource, entry, writeFunc)
		}
		if entry.IsInRemoteOnly() {
			glog.Warningf("skip copying remote-only file %q: its data is not cached locally", entry.Name)
			return nil
		}
	}
	return copyChunkViews(chunkViews, filerSource.LookupFileId, filerSource.FilerJwt(), writeFunc, int64(max(filer.TotalSize(entry.GetChunks()), entry.GetAttributes().GetFileSize())))
}

// SkipRemoteOnly reports, with a warning, a file whose data is only in remote
// storage: a sink writing it would replace its copy with an empty object.
// SSE metadata that would fail the copy is returned as an error instead.
func SkipRemoteOnly(key string, entry *filer_pb.Entry) (bool, error) {
	if len(entry.GetContent()) > 0 || !entry.IsInRemoteOnly() {
		return false, nil
	}
	sseType, err := s3_sse.DetectSSEType(entry)
	if err != nil {
		return false, err
	}
	if sseType == filer_pb.SSEType_SSE_C {
		return false, s3_sse.ErrSSECNotDecryptable
	}
	glog.Warningf("skip copying remote-only file %q: its data is not cached locally", key)
	return true, nil
}

func copyWithDecryption(filerSource *source.FilerSource, entry *filer_pb.Entry, writeFunc func(data []byte) error) error {
	if filer.HasChunkManifest(entry.GetChunks()) {
		chunks, _, err := filer.ResolveChunkManifestWithFilerJwt(context.Background(), filerSource.LookupFileId, filerSource.FilerJwt(), entry.GetChunks(), 0, math.MaxInt64, nil, true)
		if err != nil {
			return fmt.Errorf("resolve chunk manifests: %w", err)
		}
		entry = proto.Clone(entry).(*filer_pb.Entry)
		entry.Chunks = chunks
	}
	reader := filer.NewFileReader(filerSource, entry)
	decrypted, err := MaybeDecryptReader(reader, entry, filerSource.LookupFileId)
	if err != nil {
		CloseReader(reader)
		return err
	}
	defer CloseMaybeDecryptedReader(reader, decrypted)
	buf := make([]byte, 128*1024)
	for {
		n, readErr := decrypted.Read(buf)
		if n > 0 {
			if writeErr := writeFunc(buf[:n]); writeErr != nil {
				return writeErr
			}
		}
		if readErr == io.EOF {
			return nil
		}
		if readErr != nil {
			return readErr
		}
	}
}

func copyChunkFromReplicas(chunk *filer.ChunkView, fileUrls []string, filerJwt security.FilerJwtProvider, writeFunc func([]byte) error) error {
	if len(fileUrls) == 0 {
		return fmt.Errorf("no locations for chunk %s", chunk.FileId)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	jwt := filer.ChunkReadJwt(fileUrls, chunk.FileId)
	if filerJwt != nil && util_http.IsProxyChunkUrl(fileUrls[0]) {
		jwt = string(filerJwt(false))
	}
	var lastErr error
	for _, fileURL := range fileUrls {
		var written uint64
		var writeErr error
		retryable, err := util_http.ReadUrlAsStream(ctx, fileURL, jwt, chunk.CipherKey, chunk.IsGzipped, chunk.IsFullChunk(), chunk.OffsetInChunk, int(chunk.ViewSize), func(data []byte) {
			if writeErr != nil {
				return
			}
			if writeErr = writeFunc(data); writeErr != nil {
				cancel()
				return
			}
			written += uint64(len(data))
		})
		if writeErr != nil {
			return writeErr
		}
		if err == nil {
			if written == chunk.ViewSize {
				return nil
			}
			err, retryable = io.ErrUnexpectedEOF, true
		}
		// The sink cannot rewind bytes already delivered, and a failed
		// read can report a bad checksum after its last callback.
		if written != 0 || !retryable {
			return err
		}
		glog.V(1).Infof("read from %s: %v", fileURL, err)
		lastErr = err
	}
	return lastErr
}

// CloseReader closes r if it implements io.Closer.
func CloseReader(r io.Reader) {
	if closer, ok := r.(io.Closer); ok {
		closer.Close()
	}
}

// CloseMaybeDecryptedReader closes the decrypted reader if it implements io.Closer,
// otherwise falls back to closing the original reader.
func CloseMaybeDecryptedReader(original, decrypted io.Reader) {
	if closer, ok := decrypted.(io.Closer); ok {
		closer.Close()
	} else {
		CloseReader(original)
	}
}

func copyChunkViews(chunkViews *filer.IntervalList[*filer.ChunkView], lookupFileId wdclient.LookupFileIdFunctionType, filerJwt security.FilerJwtProvider, writeFunc func(data []byte) error, fileSize int64) error {

	var offset int64
	for x := chunkViews.Front(); x != nil; x = x.Next {
		chunk := x.Value

		if fileSize > 0 && offset < chunk.ViewOffset {
			if err := writeBackupZeros(writeFunc, chunk.ViewOffset-offset); err != nil {
				return err
			}
		}
		offset = chunk.ViewOffset + int64(chunk.ViewSize)

		fileUrls, err := lookupFileId(context.Background(), chunk.FileId)
		if err != nil {
			return err
		}

		if err := copyChunkFromReplicas(chunk, fileUrls, filerJwt, writeFunc); err != nil {
			return err
		}
	}
	return writeBackupZeros(writeFunc, fileSize-offset)
}

func writeBackupZeros(writeFunc func([]byte) error, size int64) error {
	if size <= 0 {
		return nil
	}
	zeros := make([]byte, min(size, 256*1024))
	for size > 0 {
		n := min(size, int64(len(zeros)))
		if err := writeFunc(zeros[:n]); err != nil {
			return err
		}
		size -= n
	}
	return nil
}
