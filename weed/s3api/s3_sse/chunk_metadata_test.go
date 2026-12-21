package s3_sse

import (
	"bytes"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

func TestSSES3ChunkKey(t *testing.T) {
	key := &SSES3Key{Key: bytes.Repeat([]byte{1}, SSES3KeySize), KeyID: "k", Algorithm: SSES3Algorithm, KeyCommitment: []byte("c")}
	baseIV := bytes.Repeat([]byte{0xff}, 16)

	chunkKey := SSES3ChunkKey(key, baseIV, 40)
	wantIV, _ := CalculateIVWithOffset(baseIV, 40)
	if !bytes.Equal(chunkKey.IV, wantIV) {
		t.Fatalf("IV = %x, want %x", chunkKey.IV, wantIV)
	}
	if !bytes.Equal(chunkKey.Key, key.Key) || chunkKey.KeyID != key.KeyID || chunkKey.Algorithm != key.Algorithm {
		t.Fatalf("chunk key %+v does not carry %+v", chunkKey, key)
	}
	if chunkKey.KeyCommitment != nil {
		t.Fatal("chunk key keeps the object's commitment; serializing computes the chunk's own")
	}
	if !bytes.Equal(baseIV, bytes.Repeat([]byte{0xff}, 16)) {
		t.Fatal("base IV modified")
	}
}

func TestStampChunkSSES3(t *testing.T) {
	km := initSSES3KeyManagerForTest(t)
	key, err := GenerateSSES3Key()
	if err != nil {
		t.Fatal(err)
	}
	chunk := &filer_pb.FileChunk{Offset: 32}
	if err := StampChunkSSES3(chunk, SSES3ChunkKey(key, bytes.Repeat([]byte{7}, 16), chunk.Offset)); err != nil {
		t.Fatalf("StampChunkSSES3: %v", err)
	}
	if chunk.SseType != filer_pb.SSEType_SSE_S3 {
		t.Fatalf("SseType = %v", chunk.SseType)
	}
	got, err := DeserializeSSES3Metadata(chunk.SseMetadata, km)
	if err != nil {
		t.Fatalf("DeserializeSSES3Metadata: %v", err)
	}
	wantIV, _ := CalculateIVWithOffset(bytes.Repeat([]byte{7}, 16), 32)
	if !bytes.Equal(got.Key, key.Key) || !bytes.Equal(got.IV, wantIV) || len(got.KeyCommitment) == 0 {
		t.Fatalf("stamped key %+v, want key %x IV %x with a commitment", got, key.Key, wantIV)
	}

	// Without a KEK serializing fails: the chunk is marked but carries no metadata.
	km.SetSuperKeyForTest(nil)
	unstamped := &filer_pb.FileChunk{}
	if err := StampChunkSSES3(unstamped, key); err == nil {
		t.Fatal("StampChunkSSES3 without a KEK succeeded")
	}
	if unstamped.SseType != filer_pb.SSEType_SSE_S3 || unstamped.SseMetadata != nil {
		t.Fatalf("failed stamp left SseType=%v metadata=%q", unstamped.SseType, unstamped.SseMetadata)
	}
}

func TestStampChunkSSEKMS(t *testing.T) {
	key := &SSEKMSKey{KeyID: "kms-key", EncryptedDataKey: []byte("wrapped"), IV: bytes.Repeat([]byte{3}, 16), ChunkOffset: 64}
	chunk := &filer_pb.FileChunk{}
	if err := StampChunkSSEKMS(chunk, key); err != nil {
		t.Fatalf("StampChunkSSEKMS: %v", err)
	}
	if chunk.SseType != filer_pb.SSEType_SSE_KMS {
		t.Fatalf("SseType = %v", chunk.SseType)
	}
	got, err := DeserializeSSEKMSMetadata(chunk.SseMetadata)
	if err != nil {
		t.Fatalf("DeserializeSSEKMSMetadata: %v", err)
	}
	if got.KeyID != key.KeyID || !bytes.Equal(got.IV, key.IV) || got.ChunkOffset != 64 || !bytes.Equal(got.EncryptedDataKey, key.EncryptedDataKey) {
		t.Fatalf("stamped key %+v, want %+v", got, key)
	}

	unstamped := &filer_pb.FileChunk{}
	if err := StampChunkSSEKMS(unstamped, nil); err == nil {
		t.Fatal("StampChunkSSEKMS(nil) succeeded")
	}
	if unstamped.SseType != filer_pb.SSEType_SSE_KMS || unstamped.SseMetadata != nil {
		t.Fatalf("failed stamp left SseType=%v metadata=%q", unstamped.SseType, unstamped.SseMetadata)
	}
}
