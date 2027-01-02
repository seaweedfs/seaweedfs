package repl_util

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/kms"
	"github.com/seaweedfs/seaweedfs/weed/kms/local"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse"
	"google.golang.org/protobuf/proto"
)

// kmsTestChunkSize stands in for the S3 chunk size. It is a multiple of the
// AES block size, as every configured chunk size is.
const kmsTestChunkSize = 48

func setupLocalKMS(t *testing.T) string {
	t.Helper()
	provider, err := local.NewLocalKMSProvider(nil)
	if err != nil {
		t.Fatal(err)
	}
	key, err := provider.(*local.LocalKMSProvider).CreateKey("replication test key", nil)
	if err != nil {
		t.Fatal(err)
	}
	kms.SetGlobalKMSProvider(provider)
	t.Cleanup(func() {
		kms.SetGlobalKMSProvider(nil)
		provider.Close()
	})
	return key.KeyID
}

type kmsUpload struct {
	keyID      string
	context    map[string]string
	baseIV     []byte
	chunks     []*filer_pb.FileChunk
	ciphertext []byte
	entryKey   []byte // what the first part leaves in the entry's extended attributes
}

func newKMSUpload(t *testing.T, keyID string) *kmsUpload {
	baseIV := make([]byte, s3_constants.AESBlockSize)
	if _, err := io.ReadFull(rand.Reader, baseIV); err != nil {
		t.Fatal(err)
	}
	return &kmsUpload{
		keyID:   keyID,
		context: kms.BuildS3EncryptionContext("bucket", "object", false),
		baseIV:  baseIV,
	}
}

// addPart encrypts plaintext the way putToFiler encrypts a PUT or an
// UploadPart: one stream with its own data key from offset 0, split into
// chunks that each carry that key and their offset within the stream.
func (u *kmsUpload) addPart(t *testing.T, plaintext []byte, multipart bool) {
	t.Helper()
	var encrypted io.Reader
	var key *s3_sse.SSEKMSKey
	var err error
	if multipart {
		encrypted, key, err = s3_sse.CreateSSEKMSEncryptedReaderWithBaseIVAndOffset(bytes.NewReader(plaintext), u.keyID, u.context, false, u.baseIV, 0)
	} else {
		encrypted, key, err = s3_sse.CreateSSEKMSEncryptedReaderWithBucketKey(context.Background(), bytes.NewReader(plaintext), u.keyID, u.context, false)
	}
	if err != nil {
		t.Fatal(err)
	}
	ciphertext, err := io.ReadAll(encrypted)
	if err != nil {
		t.Fatal(err)
	}
	if u.entryKey == nil {
		if u.entryKey, err = s3_sse.SerializeSSEKMSMetadata(key); err != nil {
			t.Fatal(err)
		}
	}
	partStart := int64(len(u.ciphertext))
	for offset := int64(0); offset < int64(len(ciphertext)); offset += kmsTestChunkSize {
		size := min(int64(kmsTestChunkSize), int64(len(ciphertext))-offset)
		metadata, err := s3_sse.SerializeSSEKMSMetadata(&s3_sse.SSEKMSKey{
			KeyID:             key.KeyID,
			EncryptedDataKey:  key.EncryptedDataKey,
			EncryptionContext: key.EncryptionContext,
			BucketKeyEnabled:  key.BucketKeyEnabled,
			IV:                key.IV,
			ChunkOffset:       offset,
			KeyCommitment:     key.KeyCommitment,
		})
		if err != nil {
			t.Fatal(err)
		}
		u.chunks = append(u.chunks, &filer_pb.FileChunk{
			FileId:      fmt.Sprintf("1,%x", partStart+offset+1),
			Offset:      partStart + offset,
			Size:        uint64(size),
			SseType:     filer_pb.SSEType_SSE_KMS,
			SseMetadata: metadata,
		})
	}
	u.ciphertext = append(u.ciphertext, ciphertext...)
}

func (u *kmsUpload) entry() *filer_pb.Entry {
	return &filer_pb.Entry{
		Chunks:   u.chunks,
		Extended: map[string][]byte{s3_constants.SeaweedFSSSEKMSKey: u.entryKey},
	}
}

func decryptAll(t *testing.T, ciphertext []byte, entry *filer_pb.Entry, lookup func(context.Context, string) ([]string, error)) []byte {
	t.Helper()
	decrypted, err := MaybeDecryptReader(context.Background(), bytes.NewReader(ciphertext), entry, lookup)
	if err != nil {
		t.Fatalf("MaybeDecryptReader: %v", err)
	}
	result, err := io.ReadAll(decrypted)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	return result
}

func randomPlaintext(t *testing.T, n int) []byte {
	b := make([]byte, n)
	if _, err := io.ReadFull(rand.Reader, b); err != nil {
		t.Fatal(err)
	}
	return b
}

func TestMaybeDecryptReader_SSEKMSMultipart(t *testing.T) {
	keyID := setupLocalKMS(t)

	// Each part has its own data key; the entry keeps only the first one.
	upload := newKMSUpload(t, keyID)
	first, second := randomPlaintext(t, 2*kmsTestChunkSize+5), randomPlaintext(t, kmsTestChunkSize+7)
	upload.addPart(t, first, true)
	upload.addPart(t, second, true)
	want := append(bytes.Clone(first), second...)

	entry := upload.entry()
	if got := decryptAll(t, upload.ciphertext, entry, nil); !bytes.Equal(got, want) {
		t.Fatalf("multipart: plaintext differs from byte %d", firstDifference(got, want))
	}

	// Chunk order in the entry does not follow the object's byte order.
	shuffled := upload.entry()
	shuffled.Chunks = append([]*filer_pb.FileChunk{entry.Chunks[3]}, append(entry.Chunks[:3:3], entry.Chunks[4:]...)...)
	if got := decryptAll(t, upload.ciphertext, shuffled, nil); !bytes.Equal(got, want) {
		t.Fatalf("unordered chunks: plaintext differs from byte %d", firstDifference(got, want))
	}

	manifest, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: entry.Chunks})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write(manifest)
	}))
	defer srv.Close()
	lookup := func(_ context.Context, fileId string) ([]string, error) {
		return []string{srv.URL + "/" + fileId}, nil
	}
	folded := &filer_pb.Entry{
		Chunks:   []*filer_pb.FileChunk{{FileId: "9,abc", Size: uint64(len(want)), IsChunkManifest: true}},
		Extended: entry.Extended,
	}
	if got := decryptAll(t, upload.ciphertext, folded, lookup); !bytes.Equal(got, want) {
		t.Fatalf("manifest: plaintext differs from byte %d", firstDifference(got, want))
	}
	if _, err := MaybeDecryptReader(context.Background(), bytes.NewReader(upload.ciphertext), folded, nil); err == nil {
		t.Error("accepted a manifest it cannot resolve")
	}

	decrypted, err := MaybeDecryptReader(context.Background(), bytes.NewReader(upload.ciphertext[:len(upload.ciphertext)-1]), entry, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(decrypted); err != io.ErrUnexpectedEOF {
		t.Errorf("truncated ciphertext: %v", err)
	}

	metadata := entry.Chunks[2].SseMetadata
	entry.Chunks[2].SseMetadata = nil
	if _, err := MaybeDecryptReader(context.Background(), bytes.NewReader(nil), entry, nil); err == nil {
		t.Error("accepted an SSE-KMS chunk without its metadata")
	}
	entry.Chunks[2].SseMetadata = metadata

	// What is beside the one chunk with a key is plain: a hole, and a chunk
	// written by other means.
	last := entry.Chunks[len(entry.Chunks)-1]
	start, size := last.Offset, int64(last.Size)
	beside := []byte("plain")
	last.Offset = 2
	entry.Chunks = []*filer_pb.FileChunk{last, {FileId: "2,1", Offset: 2 + size, Size: uint64(len(beside))}}
	stored := slices.Concat(make([]byte, 2), upload.ciphertext[start:], beside)
	want = slices.Concat(make([]byte, 2), want[start:], beside)
	if got := decryptAll(t, stored, entry, nil); !bytes.Equal(got, want) {
		t.Errorf("one chunk with a key: plaintext differs from byte %d", firstDifference(got, want))
	}
}

func TestMaybeDecryptReader_SSEKMSSinglePart(t *testing.T) {
	keyID := setupLocalKMS(t)

	for _, size := range []int{3*kmsTestChunkSize + 11, kmsTestChunkSize - 3} {
		upload := newKMSUpload(t, keyID)
		plaintext := randomPlaintext(t, size)
		upload.addPart(t, plaintext, false)
		if got := decryptAll(t, upload.ciphertext, upload.entry(), nil); !bytes.Equal(got, plaintext) {
			t.Errorf("%d chunks: plaintext differs from byte %d", len(upload.chunks), firstDifference(got, plaintext))
		}

		// Older entries carry the key only at the entry level.
		legacy := upload.entry()
		for _, chunk := range legacy.Chunks {
			chunk.SseMetadata = nil
		}
		if got := decryptAll(t, upload.ciphertext, legacy, nil); !bytes.Equal(got, plaintext) {
			t.Errorf("%d chunks without chunk metadata: plaintext differs from byte %d", len(upload.chunks), firstDifference(got, plaintext))
		}

		inline := &filer_pb.Entry{Content: upload.ciphertext, Extended: legacy.Extended}
		got, err := MaybeDecryptContent(context.Background(), inline.Content, inline)
		if err != nil || !bytes.Equal(got, plaintext) {
			t.Errorf("inline: %v, plaintext differs from byte %d", err, firstDifference(got, plaintext))
		}
	}
}

func TestMaybeDecryptReader_SSEKMSRequireKeyCommitment(t *testing.T) {
	keyID := setupLocalKMS(t)
	prev := s3_sse.SetRequireKeyCommitment(true)
	t.Cleanup(func() { s3_sse.SetRequireKeyCommitment(prev) })

	stripChunkCommitments := func(chunks []*filer_pb.FileChunk) []*filer_pb.FileChunk {
		stripped := make([]*filer_pb.FileChunk, len(chunks))
		for i, c := range chunks {
			clone := proto.Clone(c).(*filer_pb.FileChunk)
			k, err := s3_sse.DeserializeSSEKMSMetadata(clone.SseMetadata)
			if err != nil {
				t.Fatal(err)
			}
			k.KeyCommitment = nil
			clone.SseMetadata, err = s3_sse.SerializeSSEKMSMetadata(k)
			if err != nil {
				t.Fatal(err)
			}
			stripped[i] = clone
		}
		return stripped
	}

	// New multipart upload with per-chunk key commitments succeeds in strict mode.
	mp := newKMSUpload(t, keyID)
	part1, part2 := randomPlaintext(t, 2*kmsTestChunkSize+5), randomPlaintext(t, kmsTestChunkSize+7)
	mp.addPart(t, part1, true)
	part1Chunks := len(mp.chunks)
	mp.addPart(t, part2, true)
	wantMP := append(bytes.Clone(part1), part2...)
	if got := decryptAll(t, mp.ciphertext, mp.entry(), nil); !bytes.Equal(got, wantMP) {
		t.Fatalf("strict multipart: plaintext differs from byte %d", firstDifference(got, wantMP))
	}

	// Existing multi-chunk single-part upload whose commitment lives only on the
	// entry still succeeds in strict mode.
	sp := newKMSUpload(t, keyID)
	wantSP := randomPlaintext(t, 3*kmsTestChunkSize+11)
	sp.addPart(t, wantSP, false)
	entryOnly := &filer_pb.Entry{
		Chunks:   stripChunkCommitments(sp.chunks),
		Extended: map[string][]byte{s3_constants.SeaweedFSSSEKMSKey: sp.entryKey},
	}
	if got := decryptAll(t, sp.ciphertext, entryOnly, nil); !bytes.Equal(got, wantSP) {
		t.Fatalf("strict single-part entry-level commitment: plaintext differs from byte %d", firstDifference(got, wantSP))
	}

	// Missing commitment on both entry and chunks must still be rejected.
	entryKey, err := s3_sse.DeserializeSSEKMSMetadata(sp.entryKey)
	if err != nil {
		t.Fatal(err)
	}
	entryKey.KeyCommitment = nil
	noCommitmentEntryKey, err := s3_sse.SerializeSSEKMSMetadata(entryKey)
	if err != nil {
		t.Fatal(err)
	}
	noCommitment := &filer_pb.Entry{
		Chunks:   entryOnly.Chunks,
		Extended: map[string][]byte{s3_constants.SeaweedFSSSEKMSKey: noCommitmentEntryKey},
	}
	r, err := MaybeDecryptReader(context.Background(), bytes.NewReader(sp.ciphertext), noCommitment, nil)
	if err == nil {
		_, err = io.ReadAll(r)
	}
	if err == nil {
		t.Error("strict mode accepted multi-chunk object with no key commitment")
	}

	// Entry commitment belongs to part 1's key and must not satisfy part 2 when
	// part 2's chunks omit KeyCommitment.
	mpMissingPart2 := &filer_pb.Entry{
		Chunks:   append(slices.Clone(mp.chunks[:part1Chunks]), stripChunkCommitments(mp.chunks[part1Chunks:])...),
		Extended: map[string][]byte{s3_constants.SeaweedFSSSEKMSKey: mp.entryKey},
	}
	r, err = MaybeDecryptReader(context.Background(), bytes.NewReader(mp.ciphertext), mpMissingPart2, nil)
	if err == nil {
		_, err = io.ReadAll(r)
	}
	if err == nil {
		t.Error("strict mode accepted multipart part 2 without key commitment")
	}

	// A tampered per-chunk commitment must not be replaced by the entry's.
	tampered := proto.Clone(sp.chunks[1]).(*filer_pb.FileChunk)
	tk, err := s3_sse.DeserializeSSEKMSMetadata(tampered.SseMetadata)
	if err != nil {
		t.Fatal(err)
	}
	tk.KeyCommitment[0] ^= 0xff
	tampered.SseMetadata, err = s3_sse.SerializeSSEKMSMetadata(tk)
	if err != nil {
		t.Fatal(err)
	}
	tamperedEntry := &filer_pb.Entry{
		Chunks:   []*filer_pb.FileChunk{sp.chunks[0], tampered, sp.chunks[2], sp.chunks[3]},
		Extended: map[string][]byte{s3_constants.SeaweedFSSSEKMSKey: sp.entryKey},
	}
	r, err = MaybeDecryptReader(context.Background(), bytes.NewReader(sp.ciphertext), tamperedEntry, nil)
	if err == nil {
		_, err = io.ReadAll(r)
	}
	if err == nil {
		t.Error("strict mode accepted a tampered per-chunk key commitment")
	}
}

func firstDifference(a, b []byte) int {
	for i := range min(len(a), len(b)) {
		if a[i] != b[i] {
			return i
		}
	}
	return min(len(a), len(b))
}
