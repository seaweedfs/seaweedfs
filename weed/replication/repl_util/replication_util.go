package repl_util

import (
	"context"
	"fmt"
	"io"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

// CopyFromChunkViews copies chunk data with optional SSE decryption.
// If entry has SSE-encrypted chunks, data is decrypted before writing.
func CopyFromChunkViews(chunkViews *filer.IntervalList[*filer.ChunkView], filerSource *source.FilerSource, writeFunc func(data []byte) error, entry *filer_pb.Entry) error {
	if entry != nil {
		sseType, err := detectSSEType(entry)
		if err != nil {
			return err
		}
		if sseType != filer_pb.SSEType_NONE {
			return copyWithDecryption(filerSource, entry, writeFunc)
		}
	}
	return copyChunkViews(chunkViews, filerSource, writeFunc)
}

func copyWithDecryption(filerSource *source.FilerSource, entry *filer_pb.Entry, writeFunc func(data []byte) error) error {
	reader := filer.NewFileReader(filerSource, entry)
	decrypted, err := MaybeDecryptReader(reader, entry)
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

func copyChunkFromReplicas(chunk *filer.ChunkView, fileUrls []string, writeFunc func([]byte) error) error {
	if len(fileUrls) == 0 {
		return fmt.Errorf("no locations for chunk %s", chunk.FileId)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	jwt := filer.ChunkReadJwt(fileUrls, chunk.FileId)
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

func copyChunkViews(chunkViews *filer.IntervalList[*filer.ChunkView], filerSource *source.FilerSource, writeFunc func(data []byte) error) error {

	for x := chunkViews.Front(); x != nil; x = x.Next {
		chunk := x.Value

		fileUrls, err := filerSource.LookupFileId(context.Background(), chunk.FileId)
		if err != nil {
			return err
		}

		if err := copyChunkFromReplicas(chunk, fileUrls, writeFunc); err != nil {
			return err
		}
	}
	return nil
}
