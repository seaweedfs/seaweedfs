package s3api

import (
	"bytes"
	"context"
	"io"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse"
)

// EncryptTableFile encrypts a file that a catalog writes to a table bucket with
// the default encryption of the bucket, as an upload would be. record notes on
// the entry and on its chunks how to decrypt it, and is nil without encryption.
func (s3a *S3ApiServer) EncryptTableFile(ctx context.Context, bucket, object string, content []byte) (stored []byte, record func(*filer_pb.Entry) error, err error) {
	applied, err := s3a.applyBucketDefaultEncryption(ctx, bucket, object, bytes.NewReader(content))
	if err != nil {
		return nil, nil, err
	}
	sse := &PutToFilerEncryptionResult{SSES3Key: applied.SSES3Key, SSEKMSKey: applied.SSEKMSKey}
	switch {
	case sse.SSES3Key != nil:
		sse.SSES3Metadata, err = SerializeSSES3Metadata(sse.SSES3Key)
	case sse.SSEKMSKey != nil:
		sse.SSEKMSMetadata, err = SerializeSSEKMSMetadata(sse.SSEKMSKey)
	default:
		return content, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	if stored, err = io.ReadAll(applied.DataReader); err != nil {
		return nil, nil, err
	}
	return stored, func(entry *filer_pb.Entry) error {
		storeSSEMetadata(entry, sse)
		for _, chunk := range entry.Chunks {
			var err error
			if sse.SSES3Key != nil {
				err = s3_sse.StampChunkSSES3(chunk, s3_sse.SSES3ChunkKey(sse.SSES3Key, sse.SSES3Key.IV, chunk.Offset))
			} else {
				err = s3_sse.StampChunkSSEKMS(chunk, s3_sse.SSEKMSChunkKey(sse.SSEKMSKey, chunk.Offset))
			}
			if err != nil {
				return err
			}
		}
		return nil
	}, nil
}
