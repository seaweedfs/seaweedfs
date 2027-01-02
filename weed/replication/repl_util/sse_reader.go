package repl_util

import (
	"context"
	"errors"
	"io"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// MaybeDecryptReader wraps reader with SSE decryption if the entry has encrypted chunks.
// Returns the original reader unchanged if no SSE encryption is detected.
// lookupFileId resolves chunk manifests; it may be nil for inline content.
func MaybeDecryptReader(ctx context.Context, reader io.Reader, entry *filer_pb.Entry, lookupFileId wdclient.LookupFileIdFunctionType) (io.Reader, error) {
	return s3_sse.MaybeDecryptReader(ctx, reader, entry, lookupFileId)
}

// MaybeDecryptContent decrypts inline entry content if SSE-encrypted.
// Returns the original content unchanged if no SSE encryption is detected.
func MaybeDecryptContent(ctx context.Context, content []byte, entry *filer_pb.Entry) ([]byte, error) {
	return s3_sse.MaybeDecryptContent(ctx, content, entry)
}

// KeyFiler is the filer that DecryptContent loads the keys from.
type KeyFiler interface {
	WithFilerClient(streamingMode bool, fn func(filer_pb.SeaweedFilerClient) error) error
}

// DecryptContent is MaybeDecryptContent for a process that may not have the
// keys: where they are missing, they are loaded as for a replication, unless ctx
// has ended.
func DecryptContent(ctx context.Context, filer KeyFiler, content []byte, entry *filer_pb.Entry) ([]byte, error) {
	plain, err := s3_sse.MaybeDecryptContent(ctx, content, entry)
	if err == nil || ctx.Err() != nil || errors.Is(err, s3_sse.ErrSSECNotDecryptable) {
		return plain, err
	}
	initErr := InitializeSSEForReplication(keyFilerClient{filer})
	if plain, err = s3_sse.MaybeDecryptContent(ctx, content, entry); err != nil {
		return nil, errors.Join(initErr, err)
	}
	return plain, nil
}

// keyFilerClient is a KeyFiler for the key manager, which reads no chunks.
type keyFilerClient struct{ KeyFiler }

func (c keyFilerClient) AdjustedUrl(location *filer_pb.Location) string { return location.Url }
func (c keyFilerClient) GetDataCenter() string                          { return "" }
