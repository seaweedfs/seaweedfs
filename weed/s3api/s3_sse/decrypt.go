package s3_sse

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// ErrSSECNotDecryptable is MaybeDecryptReader's error for an SSE-C object: the
// customer key is not stored, so it cannot be decrypted.
var ErrSSECNotDecryptable = errors.New("SSE-C encrypted object cannot be decrypted during replication (customer key not available)")

// MaybeDecryptReader wraps reader with SSE decryption if the entry has encrypted chunks.
// Returns the original reader unchanged if no SSE encryption is detected.
// lookupFileId resolves chunk manifests; it may be nil for inline content.
func MaybeDecryptReader(ctx context.Context, reader io.Reader, entry *filer_pb.Entry, lookupFileId wdclient.LookupFileIdFunctionType) (io.Reader, error) {
	if entry == nil {
		return reader, nil
	}

	sseType, err := DetectSSEType(entry)
	if err != nil {
		return nil, err
	}
	if sseType == filer_pb.SSEType_NONE {
		return reader, nil
	}

	switch sseType {
	case filer_pb.SSEType_SSE_S3:
		return decryptSSES3(ctx, reader, entry, lookupFileId)
	case filer_pb.SSEType_SSE_KMS:
		return decryptSSEKMS(ctx, reader, entry, lookupFileId)
	case filer_pb.SSEType_SSE_C:
		return nil, ErrSSECNotDecryptable
	}

	return nil, fmt.Errorf("unsupported SSE type: %v", sseType)
}

// MaybeDecryptContent decrypts inline entry content if SSE-encrypted.
// Returns the original content unchanged if no SSE encryption is detected.
func MaybeDecryptContent(ctx context.Context, content []byte, entry *filer_pb.Entry) ([]byte, error) {
	if entry == nil || len(content) == 0 {
		return content, nil
	}

	sseType, err := DetectSSEType(entry)
	if err != nil {
		return nil, err
	}
	if sseType == filer_pb.SSEType_NONE {
		return content, nil
	}

	reader := bytes.NewReader(content)
	decrypted, err := MaybeDecryptReader(ctx, reader, entry, nil)
	if err != nil {
		return nil, err
	}
	return io.ReadAll(decrypted)
}

// DetectSSEType reports how entry is server-side encrypted: by its chunks' SSE
// type, or for an entry without encrypted chunks by its SSE key metadata. Chunks
// of mixed SSE types, or more than one kind of SSE key metadata, are an error.
func DetectSSEType(entry *filer_pb.Entry) (filer_pb.SSEType, error) {
	// Check chunk metadata first
	var detected filer_pb.SSEType
	for _, chunk := range entry.GetChunks() {
		if chunk.SseType != filer_pb.SSEType_NONE {
			if detected == filer_pb.SSEType_NONE {
				detected = chunk.SseType
			} else if chunk.SseType != detected {
				return filer_pb.SSEType_NONE, fmt.Errorf("mixed SSE types in chunks: %v and %v", detected, chunk.SseType)
			}
		}
	}
	if detected != filer_pb.SSEType_NONE {
		return detected, nil
	}

	// Fall back to extended metadata for inline objects (no chunks)
	if entry.Extended != nil {
		hasS3 := len(entry.Extended[s3_constants.SeaweedFSSSES3Key]) > 0
		hasKMS := len(entry.Extended[s3_constants.SeaweedFSSSEKMSKey]) > 0
		hasC := len(entry.Extended[s3_constants.SeaweedFSSSEIV]) > 0
		count := 0
		if hasS3 {
			count++
		}
		if hasKMS {
			count++
		}
		if hasC {
			count++
		}
		if count > 1 {
			return filer_pb.SSEType_NONE, fmt.Errorf("conflicting SSE metadata in entry: multiple SSE key types present")
		}
		if hasS3 {
			return filer_pb.SSEType_SSE_S3, nil
		}
		if hasKMS {
			return filer_pb.SSEType_SSE_KMS, nil
		}
		if hasC {
			return filer_pb.SSEType_SSE_C, nil
		}
	}
	return filer_pb.SSEType_NONE, nil
}

// resolveSSEChunks expands chunk manifests so per-chunk SSE metadata is visible.
func resolveSSEChunks(ctx context.Context, chunks []*filer_pb.FileChunk, lookupFileId wdclient.LookupFileIdFunctionType, sse string) ([]*filer_pb.FileChunk, error) {
	if !filer.HasChunkManifest(chunks) {
		return chunks, nil
	}
	if lookupFileId == nil {
		return nil, fmt.Errorf("%s entry has chunk manifests but no lookup to resolve them", sse)
	}
	chunks, _, err := filer.ResolveChunkManifest(ctx, lookupFileId, chunks, 0, math.MaxInt64, nil, true)
	if err != nil {
		return nil, fmt.Errorf("resolve %s chunk manifests: %w", sse, err)
	}
	return chunks, nil
}

func decryptSSES3(ctx context.Context, reader io.Reader, entry *filer_pb.Entry, lookupFileId wdclient.LookupFileIdFunctionType) (io.Reader, error) {
	chunks, err := resolveSSEChunks(ctx, entry.GetChunks(), lookupFileId, "SSE-S3")
	if err != nil {
		return nil, err
	}
	if len(entry.Extended[s3_constants.MountSSES3LayoutKey]) > 0 {
		for _, chunk := range chunks {
			if chunk.GetSseType() != filer_pb.SSEType_SSE_S3 || len(chunk.GetSseMetadata()) == 0 {
				return nil, fmt.Errorf("missing SSE-S3 metadata for tracked chunk %s", chunk.GetFileIdString())
			}
		}
	}
	if ReadsByChunk(chunks, filer.FileSize(entry), filer_pb.SSEType_SSE_S3) {
		keyManager := GetSSES3KeyManager()
		return decryptSSEChunks(ctx, reader, chunks, filer_pb.SSEType_SSE_S3, "SSE-S3", func(chunk *filer_pb.FileChunk) (func(io.Reader) (io.Reader, error), error) {
			key, err := DeserializeSSES3Metadata(chunk.GetSseMetadata(), keyManager)
			if err != nil {
				return nil, err
			}
			if err := ValidateIV(key.IV, "SSE-S3 chunk IV"); err != nil {
				return nil, err
			}
			return func(part io.Reader) (io.Reader, error) {
				return CreateSSES3DecryptedReader(part, key, key.IV)
			}, nil
		})
	}

	if entry.Extended == nil {
		return nil, fmt.Errorf("SSE-S3 encrypted entry has no extended metadata")
	}

	keyData := entry.Extended[s3_constants.SeaweedFSSSES3Key]
	if len(keyData) == 0 {
		return nil, fmt.Errorf("SSE-S3 key metadata not found in entry")
	}

	keyManager := GetSSES3KeyManager()
	sseS3Key, err := DeserializeSSES3Metadata(keyData, keyManager)
	if err != nil {
		return nil, fmt.Errorf("deserialize SSE-S3 metadata: %w", err)
	}

	iv, err := GetSSES3IV(entry, sseS3Key, keyManager)
	if err != nil {
		return nil, fmt.Errorf("get SSE-S3 IV: %w", err)
	}

	return CreateSSES3DecryptedReader(reader, sseS3Key, iv)
}

// FullLengthReader reads exactly N bytes and fails when R ends before them.
// Readers that go on to the next chunk, or a sink that takes what it gets,
// would otherwise accept shorter or shifted content as a successful copy.
type FullLengthReader struct{ io.LimitedReader }

func (r *FullLengthReader) Read(p []byte) (int, error) {
	n, err := r.LimitedReader.Read(p)
	if err == io.EOF && r.N != 0 {
		err = io.ErrUnexpectedEOF
	}
	return n, err
}

// HasOwnKey reports whether a chunk of chunks is encrypted with a key or IV of
// its own. The chunks beside it that are not encrypted are plain data then.
// Without any, all chunks are one stream under the key of the entry.
func HasOwnKey(chunks []*filer_pb.FileChunk, sseType filer_pb.SSEType) bool {
	return slices.ContainsFunc(chunks, func(chunk *filer_pb.FileChunk) bool {
		return chunk.GetSseType() == sseType && len(chunk.GetSseMetadata()) > 0
	})
}

// ReadsByChunk reports whether a full read of an object of fileSize bytes
// decrypts chunk by chunk. An object of one chunk is read with the key of the
// entry.
func ReadsByChunk(chunks []*filer_pb.FileChunk, fileSize uint64, sseType filer_pb.SSEType) bool {
	if len(chunks) == 1 && chunks[0].GetOffset() == 0 && chunks[0].GetSize() >= fileSize {
		return false
	}
	return HasOwnKey(chunks, sseType)
}

// DecryptFrom returns the plaintext of body, the stored bytes of a chunk from
// offset skip on. decrypt takes the chunk from its start: zeros stand in for
// the bytes before body, to move the keystream forward.
func DecryptFrom(body io.Reader, skip int64, decrypt func(io.Reader) (io.Reader, error)) (io.Reader, error) {
	if skip == 0 {
		return decrypt(body)
	}
	plain, err := decrypt(io.MultiReader(io.LimitReader(zeroReader{}, skip), body))
	if err != nil {
		return nil, err
	}
	if _, err := io.CopyN(io.Discard, plain, skip); err != nil {
		return nil, fmt.Errorf("skip to offset %d: %w", skip, err)
	}
	return plain, nil
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

// lazyReader opens its reader when the copy reaches it, so an SSE-KMS object
// asks KMS for one data key at a time, as GET does.
type lazyReader struct {
	open func() (io.Reader, error)
	r    io.Reader
}

func (l *lazyReader) Read(p []byte) (int, error) {
	if l.r == nil {
		r, err := l.open()
		if err != nil {
			return 0, err
		}
		l.r = r
	}
	return l.r.Read(p)
}

// Multipart parts and mount range writes each start their own encryption
// stream, so every chunk is decrypted with its own key and IV, as on GET.
// reader has the newest stored bytes of every offset and zeros for holes, which
// stay as they are, as do chunks that are not encrypted. Chunk metadata is
// checked before any data is read.
func decryptSSEChunks(ctx context.Context, reader io.Reader, chunks []*filer_pb.FileChunk, sseType filer_pb.SSEType, sse string, prepare func(*filer_pb.FileChunk) (func(io.Reader) (io.Reader, error), error)) (io.Reader, error) {
	views, err := filer.ViewFromChunks(ctx, nil, chunks, 0, math.MaxInt64)
	if err != nil {
		return nil, err
	}
	byFileId := make(map[string]*filer_pb.FileChunk, len(chunks))
	for _, chunk := range chunks {
		byFileId[chunk.GetFileIdString()] = chunk
	}
	var readers []io.Reader
	next := func(size int64) io.Reader {
		return &FullLengthReader{io.LimitedReader{R: reader, N: size}}
	}
	var offset int64
	for x := views.Front(); x != nil; x = x.Next {
		view := x.Value
		if view.ViewOffset > offset {
			readers = append(readers, next(view.ViewOffset-offset))
		}
		offset = view.ViewOffset + int64(view.ViewSize)
		part := next(int64(view.ViewSize))
		chunk := byFileId[view.FileId]
		if chunk.GetSseType() != sseType {
			readers = append(readers, part)
			continue
		}
		if len(chunk.GetSseMetadata()) == 0 {
			return nil, fmt.Errorf("%s chunk %s missing per-chunk metadata", sse, view.FileId)
		}
		decrypt, err := prepare(chunk)
		if err != nil {
			return nil, fmt.Errorf("decrypt %s chunk %s: %w", sse, view.FileId, err)
		}
		readers = append(readers, &lazyReader{open: func() (io.Reader, error) {
			plain, err := DecryptFrom(part, view.OffsetInChunk, decrypt)
			if err != nil {
				return nil, fmt.Errorf("decrypt %s chunk %s: %w", sse, view.FileId, err)
			}
			return plain, nil
		}})
	}
	// A hole at the end.
	readers = append(readers, reader)
	return io.MultiReader(readers...), nil
}

// sameSSEKMSStream reports whether a and b describe the same SSE-KMS key and
// base IV, so an entry-level key commitment covers the chunk's stream.
func sameSSEKMSStream(a, b *SSEKMSKey) bool {
	return a.KeyID == b.KeyID &&
		bytes.Equal(a.EncryptedDataKey, b.EncryptedDataKey) &&
		bytes.Equal(a.IV, b.IV) &&
		maps.Equal(a.EncryptionContext, b.EncryptionContext)
}

// decryptSSEKMS decrypts an SSE-KMS object. Every multipart part has its own
// data key and the entry keeps only the first part's. Each chunk's metadata
// holds its stream's base IV and its offset in that stream, which
// CreateSSEKMSDecryptedReader applies, as decryptSSEKMSChunkView does on GET.
func decryptSSEKMS(ctx context.Context, reader io.Reader, entry *filer_pb.Entry, lookupFileId wdclient.LookupFileIdFunctionType) (io.Reader, error) {
	chunks, err := resolveSSEChunks(ctx, entry.GetChunks(), lookupFileId, "SSE-KMS")
	if err != nil {
		return nil, err
	}
	if ReadsByChunk(chunks, filer.FileSize(entry), filer_pb.SSEType_SSE_KMS) {
		var entryKey *SSEKMSKey
		if kmsMetadata := entry.Extended[s3_constants.SeaweedFSSSEKMSKey]; len(kmsMetadata) > 0 {
			if k, err := DeserializeSSEKMSMetadata(kmsMetadata); err == nil && len(k.KeyCommitment) > 0 {
				entryKey = k
			}
		}
		return decryptSSEChunks(ctx, reader, chunks, filer_pb.SSEType_SSE_KMS, "SSE-KMS", func(chunk *filer_pb.FileChunk) (func(io.Reader) (io.Reader, error), error) {
			key, err := DeserializeSSEKMSMetadata(chunk.GetSseMetadata())
			if err != nil {
				return nil, err
			}
			if err := ValidateIV(key.IV, "SSE-KMS chunk IV"); err != nil {
				return nil, err
			}
			// Existing single-part PUTs stored KeyCommitment only on the entry.
			if len(key.KeyCommitment) == 0 && entryKey != nil && sameSSEKMSStream(key, entryKey) {
				key.KeyCommitment = entryKey.KeyCommitment
			}
			return func(part io.Reader) (io.Reader, error) {
				return CreateSSEKMSDecryptedReader(ctx, part, key)
			}, nil
		})
	}

	if entry.Extended == nil {
		return nil, fmt.Errorf("SSE-KMS encrypted entry has no extended metadata")
	}

	kmsMetadata := entry.Extended[s3_constants.SeaweedFSSSEKMSKey]
	if len(kmsMetadata) == 0 {
		return nil, fmt.Errorf("SSE-KMS key metadata not found in entry")
	}

	sseKMSKey, err := DeserializeSSEKMSMetadata(kmsMetadata)
	if err != nil {
		return nil, fmt.Errorf("deserialize SSE-KMS metadata: %w", err)
	}

	return CreateSSEKMSDecryptedReader(ctx, reader, sseKMSKey)
}
