package s3_sse

import (
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// SSES3ChunkKey returns the key for a chunk that starts offset bytes into a
// stream encrypted with key from baseIV: a copy of key whose IV is the CTR
// counter at that offset.
func SSES3ChunkKey(key *SSES3Key, baseIV []byte, offset int64) *SSES3Key {
	chunkIV, _ := CalculateIVWithOffset(baseIV, offset)
	return &SSES3Key{
		Key:       key.Key,
		KeyID:     key.KeyID,
		Algorithm: key.Algorithm,
		IV:        chunkIV,
	}
}

// SSEKMSChunkKey returns the key for a chunk that starts offset bytes into a
// stream encrypted with key: a copy of key with that offset for its IV.
func SSEKMSChunkKey(key *SSEKMSKey, offset int64) *SSEKMSKey {
	return &SSEKMSKey{
		KeyID:             key.KeyID,
		EncryptedDataKey:  key.EncryptedDataKey,
		EncryptionContext: key.EncryptionContext,
		BucketKeyEnabled:  key.BucketKeyEnabled,
		IV:                key.IV,
		ChunkOffset:       offset,
		KeyCommitment:     key.KeyCommitment,
	}
}

// StampChunkSSES3 marks chunk as SSE-S3 encrypted and stores key as its
// per-chunk metadata. The chunk is marked even when serializing fails.
func StampChunkSSES3(chunk *filer_pb.FileChunk, key *SSES3Key) error {
	chunk.SseType = filer_pb.SSEType_SSE_S3
	metadata, err := SerializeSSES3Metadata(key)
	if err != nil {
		return err
	}
	chunk.SseMetadata = metadata
	return nil
}

// StampChunkSSEKMS marks chunk as SSE-KMS encrypted and stores key as its
// per-chunk metadata. The chunk is marked even when serializing fails.
func StampChunkSSEKMS(chunk *filer_pb.FileChunk, key *SSEKMSKey) error {
	chunk.SseType = filer_pb.SSEType_SSE_KMS
	metadata, err := SerializeSSEKMSMetadata(key)
	if err != nil {
		return err
	}
	chunk.SseMetadata = metadata
	return nil
}
