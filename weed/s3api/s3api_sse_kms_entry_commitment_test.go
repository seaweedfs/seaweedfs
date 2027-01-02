package s3api

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// An object can have its key commitment only on the entry. Its chunks stay
// readable when commitments are required.
func TestSSEKMSChunksUseEntryKeyCommitment(t *testing.T) {
	kmsKey := SetupTestKMS(t)
	defer kmsKey.Cleanup()
	prev := SetRequireKeyCommitment(true)
	t.Cleanup(func() { SetRequireKeyCommitment(prev) })

	plaintext := bytes.Repeat([]byte("0123456789abcdef"), 8)
	encrypted, key, err := CreateSSEKMSEncryptedReaderWithBucketKey(context.Background(), bytes.NewReader(plaintext), kmsKey.KeyID, BuildEncryptionContext("b", "o", false), false)
	if err != nil {
		t.Fatal(err)
	}
	ciphertext, err := io.ReadAll(encrypted)
	if err != nil {
		t.Fatal(err)
	}
	entryMetadata, err := SerializeSSEKMSMetadata(key)
	if err != nil {
		t.Fatal(err)
	}

	volume := startFakeVolumeServer(t)
	s3a := newPutTestServer(t, startFakeFiler(t, &ambiguousPutFiler{volume: volume, entries: map[string]*filer_pb.Entry{}}))
	const chunkSize = 64
	entry := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(plaintext))},
		Extended:   map[string][]byte{s3_constants.SeaweedFSSSEKMSKey: entryMetadata},
	}
	for offset := 0; offset < len(ciphertext); offset += chunkSize {
		chunkKey := *key
		chunkKey.ChunkOffset, chunkKey.KeyCommitment = int64(offset), nil
		metadata, err := SerializeSSEKMSMetadata(&chunkKey)
		if err != nil {
			t.Fatal(err)
		}
		fid := fmt.Sprintf("1,%02x637037d6", offset/chunkSize+1)
		volume.stored[fid] = ciphertext[offset : offset+chunkSize]
		entry.Chunks = append(entry.Chunks, &filer_pb.FileChunk{FileId: fid, Offset: int64(offset), Size: chunkSize, SseType: filer_pb.SSEType_SSE_KMS, SseMetadata: metadata})
	}

	ctx := context.Background()
	reader, err := s3a.createMultipartSSEKMSDecryptedReaderDirect(ctx, nil, entry, 0, int64(len(plaintext)))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := io.ReadAll(reader); err != nil || !bytes.Equal(got, plaintext) {
		t.Errorf("full read: %d bytes, %v", len(got), err)
	}

	var ranged bytes.Buffer
	if _, err := s3a.streamDecryptedRangeFromChunks(ctx, &ranged, entry, 10, 100, s3_constants.SSETypeKMS, key); err != nil || !bytes.Equal(ranged.Bytes(), plaintext[10:110]) {
		t.Errorf("range read: %d bytes, %v", ranged.Len(), err)
	}

	source, err := s3a.openSSEKMSSourcePlaintextReader(ctx, entry, 10, 100)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	if got, err := io.ReadAll(source); err != nil || !bytes.Equal(got, plaintext[10:110]) {
		t.Errorf("part copy source: %d bytes, %v", len(got), err)
	}

	other := *key
	other.EncryptedDataKey = append([]byte{0}, key.EncryptedDataKey...)
	resolved, err := resolveChunkSSEKMSKey(entry.Chunks[0], &other)
	if err != nil {
		t.Fatal(err)
	}
	if len(resolved.KeyCommitment) != 0 {
		t.Error("took the commitment of another data key")
	}
}
