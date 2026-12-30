package s3api

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/kms"
	"github.com/seaweedfs/seaweedfs/weed/kms/local"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/stretchr/testify/require"
)

type sseKMSCopySource struct {
	t        *testing.T
	s3a      *S3ApiServer
	filer    *ambiguousPutFiler
	volume   *fakeVolumeServer
	keyID    string
	nextFid  int
	readMu   sync.Mutex
	readFids []string
}

func newSSEKMSCopySource(t *testing.T) *sseKMSCopySource {
	provider, err := local.NewLocalKMSProvider(nil)
	require.NoError(t, err)
	kms.SetGlobalKMSProvider(provider)
	t.Cleanup(func() {
		kms.SetGlobalKMSProvider(nil)
		require.NoError(t, provider.Close())
	})
	key, err := provider.(*local.LocalKMSProvider).CreateKey("copy source", nil)
	require.NoError(t, err)

	util_http.InitGlobalHttpClient()
	src := &sseKMSCopySource{t: t, keyID: key.KeyID, volume: startFakeVolumeServer(t)}
	src.volume.beforeRead = func(fid string) {
		src.readMu.Lock()
		defer src.readMu.Unlock()
		src.readFids = append(src.readFids, fid)
	}
	src.filer = &ambiguousPutFiler{volume: src.volume, apply: true, entries: map[string]*filer_pb.Entry{}}
	src.s3a = newPutTestServer(t, startFakeFiler(t, src.filer))
	return src
}

// encryptPart encrypts a part under one data key the way putToFiler does and
// cuts the ciphertext into chunkSize chunks placed at objectOffset, each
// carrying the part's key with its offset inside the part.
func (s *sseKMSCopySource) encryptPart(part []byte, objectOffset int64, chunkSize int) ([]*filer_pb.FileChunk, *SSEKMSKey) {
	baseIV := make([]byte, s3_constants.AESBlockSize)
	_, err := rand.Read(baseIV)
	require.NoError(s.t, err)
	encReader, key, err := CreateSSEKMSEncryptedReaderWithBaseIVAndOffset(bytes.NewReader(part), s.keyID, BuildEncryptionContext("b", "src", false), false, baseIV, 0)
	require.NoError(s.t, err)
	ciphertext, err := io.ReadAll(encReader)
	require.NoError(s.t, err)

	var chunks []*filer_pb.FileChunk
	for off := 0; off < len(part); off += chunkSize {
		end := min(off+chunkSize, len(part))
		chunkKey := *key
		chunkKey.ChunkOffset = int64(off)
		metadata, err := SerializeSSEKMSMetadata(&chunkKey)
		require.NoError(s.t, err)
		s.nextFid++
		// volume 4: the fake filer assigns uploads on volume 3
		fid := fmt.Sprintf("4,%016x%08x", s.nextFid, 1)
		s.volume.mu.Lock()
		s.volume.stored[fid] = ciphertext[off:end]
		s.volume.mu.Unlock()
		chunks = append(chunks, &filer_pb.FileChunk{
			FileId:      fid,
			Offset:      objectOffset + int64(off),
			Size:        uint64(end - off),
			SseType:     filer_pb.SSEType_SSE_KMS,
			SseMetadata: metadata,
		})
	}
	return chunks, key
}

func (s *sseKMSCopySource) reads() []string {
	s.readMu.Lock()
	defer s.readMu.Unlock()
	return slices.Clone(s.readFids)
}

func randomBytes(t *testing.T, n int) []byte {
	b := make([]byte, n)
	_, err := rand.Read(b)
	require.NoError(t, err)
	return b
}

func sseKMSSourceEntry(size int, chunks []*filer_pb.FileChunk) *filer_pb.Entry {
	return &filer_pb.Entry{
		Name:       "src",
		Attributes: &filer_pb.FuseAttributes{FileSize: uint64(size)},
		Chunks:     chunks,
		Extended: map[string][]byte{
			s3_constants.AmzServerSideEncryption: []byte(s3_constants.SSEAlgorithmKMS),
		},
	}
}

func TestOpenSourcePlaintextReaderSSEKMS(t *testing.T) {
	src := newSSEKMSCopySource(t)

	// A two-part multipart object: each part has its own data key, and its
	// chunks' offsets in the key metadata start over at the part.
	part1 := randomBytes(t, 200)
	part2 := randomBytes(t, 150)
	plaintext := append(slices.Clone(part1), part2...)
	chunks1, _ := src.encryptPart(part1, 0, 64)
	chunks2, _ := src.encryptPart(part2, int64(len(part1)), 64)
	// listed out of order: the reader must go by offset
	entry := sseKMSSourceEntry(len(plaintext), append(chunks2, chunks1...))

	ranges := [][2]int64{
		{0, 349},
		{0, 0},
		{10, 70},
		{64, 127},
		{130, 349},
		{190, 210},
		{200, 349},
		{349, 349},
	}
	for _, rng := range ranges {
		t.Run(fmt.Sprintf("%d-%d", rng[0], rng[1]), func(t *testing.T) {
			reader, err := src.s3a.openSourcePlaintextReader(context.Background(), entry, nil, rng[0], rng[1])
			require.NoError(t, err)
			got, err := io.ReadAll(reader)
			require.NoError(t, reader.Close())
			require.NoError(t, err)
			require.Equal(t, plaintext[rng[0]:rng[1]+1], got)
		})
	}

	// a range in the second part fetches none of the first part's chunks
	before := len(src.reads())
	reader, err := src.s3a.openSourcePlaintextReader(context.Background(), entry, nil, 210, 349)
	require.NoError(t, err)
	_, err = io.ReadAll(reader)
	require.NoError(t, err)
	require.NoError(t, reader.Close())
	for _, fid := range src.reads()[before:] {
		for _, c := range chunks1 {
			require.NotEqual(t, c.GetFileIdString(), fid, "range in part 2 fetched a part 1 chunk")
		}
	}
}

func TestOpenSourcePlaintextReaderSSEKMSEntryLevelKey(t *testing.T) {
	src := newSSEKMSCopySource(t)

	plaintext := randomBytes(t, 100)
	chunks, key := src.encryptPart(plaintext, 0, 128)
	src.volume.mu.Lock()
	ciphertext := src.volume.stored[chunks[0].GetFileIdString()]
	src.volume.mu.Unlock()
	keyData, err := SerializeSSEKMSMetadata(key)
	require.NoError(t, err)

	// inline content with only the entry-level key, as GET also reads it
	entry := sseKMSSourceEntry(len(plaintext), nil)
	entry.Content = ciphertext
	entry.Extended[s3_constants.SeaweedFSSSEKMSKey] = keyData

	reader, err := src.s3a.openSourcePlaintextReader(context.Background(), entry, nil, 5, 60)
	require.NoError(t, err)
	got, err := io.ReadAll(reader)
	require.NoError(t, reader.Close())
	require.NoError(t, err)
	require.Equal(t, plaintext[5:61], got)
}

func TestCopyObjectPartFromSSEKMSSource(t *testing.T) {
	src := newSSEKMSCopySource(t)

	plaintext := randomBytes(t, 300)
	chunks, _ := src.encryptPart(plaintext, 0, 64)
	entry := sseKMSSourceEntry(len(plaintext), chunks)

	r := httptest.NewRequest(http.MethodPut, "/b/dst?partNumber=1&uploadId=u1", nil)
	etag, _, code := src.s3a.copyObjectPartViaReencryption(r, entry, 50, 249, "b", "dst", "u1", 1, &filer_pb.Entry{})
	require.Equal(t, s3err.ErrNone, code)

	var partEntry *filer_pb.Entry
	src.filer.mu.Lock()
	for key, e := range src.filer.entries {
		if strings.Contains(key, "u1") {
			partEntry = e
		}
	}
	src.filer.mu.Unlock()
	require.NotNil(t, partEntry)

	// the destination upload has no SSE, so the part holds the plaintext
	require.Len(t, partEntry.GetChunks(), 1)
	chunk := partEntry.GetChunks()[0]
	require.Equal(t, filer_pb.SSEType_NONE, chunk.GetSseType())
	fid := chunk.GetFid()
	src.volume.mu.Lock()
	stored := src.volume.stored[fmt.Sprintf("%d,%016x%08x", fid.GetVolumeId(), fid.GetFileKey(), fid.GetCookie())]
	src.volume.mu.Unlock()
	// the fake volume keeps the whole multipart form body
	require.True(t, bytes.Contains(stored, plaintext[50:250]), "part chunk doesn't hold the source range's plaintext")
	wantMd5 := md5.Sum(plaintext[50:250])
	require.Equal(t, hex.EncodeToString(wantMd5[:]), strings.Trim(etag, `"`))
}

func TestOpenSourcePlaintextReaderSSES3StartsAtRangeChunk(t *testing.T) {
	src := newSSEKMSCopySource(t)
	initSSES3KeyManagerForTest(t)
	key, err := GenerateSSES3Key()
	require.NoError(t, err)
	baseIV := randomBytes(t, s3_constants.AESBlockSize)

	plaintext := randomBytes(t, 256)
	encReader, _, err := CreateSSES3EncryptedReaderWithBaseIV(bytes.NewReader(plaintext), key, baseIV, 0)
	require.NoError(t, err)
	ciphertext, err := io.ReadAll(encReader)
	require.NoError(t, err)

	var chunks []*filer_pb.FileChunk
	for off := 0; off < len(plaintext); off += 64 {
		chunkIV, _ := calculateIVWithOffset(baseIV, int64(off))
		metadata, err := SerializeSSES3Metadata(&SSES3Key{Key: key.Key, KeyID: key.KeyID, Algorithm: key.Algorithm, IV: chunkIV})
		require.NoError(t, err)
		src.nextFid++
		fid := fmt.Sprintf("4,%016x%08x", src.nextFid, 1)
		src.volume.mu.Lock()
		src.volume.stored[fid] = ciphertext[off : off+64]
		src.volume.mu.Unlock()
		chunks = append(chunks, &filer_pb.FileChunk{
			FileId:      fid,
			Offset:      int64(off),
			Size:        64,
			SseType:     filer_pb.SSEType_SSE_S3,
			SseMetadata: metadata,
		})
	}
	entry := &filer_pb.Entry{
		Name:       "src",
		Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(plaintext))},
		Chunks:     chunks,
		Extended: map[string][]byte{
			s3_constants.AmzServerSideEncryption: []byte(s3_constants.SSEAlgorithmAES256),
		},
	}

	reader, err := src.s3a.openSourcePlaintextReader(context.Background(), entry, nil, 140, 220)
	require.NoError(t, err)
	got, err := io.ReadAll(reader)
	require.NoError(t, reader.Close())
	require.NoError(t, err)
	require.Equal(t, plaintext[140:221], got)
	require.Equal(t, []string{chunks[2].GetFileIdString(), chunks[3].GetFileIdString()}, src.reads())
}

func TestCopyObjectPartFromSSEKMSSourceWithAMissingKeyIsKMSKeyNotFound(t *testing.T) {
	src := newSSEKMSCopySource(t)

	plaintext := randomBytes(t, 300)
	chunks, key := src.encryptPart(plaintext, 0, 64)
	keyData, err := SerializeSSEKMSMetadata(key)
	require.NoError(t, err)
	inline := sseKMSSourceEntry(len(plaintext), nil)
	src.volume.mu.Lock()
	for _, c := range chunks {
		inline.Content = append(inline.Content, src.volume.stored[c.GetFileIdString()]...)
	}
	src.volume.mu.Unlock()
	inline.Extended[s3_constants.SeaweedFSSSEKMSKey] = keyData

	// the KMS reading the source no longer holds its key
	setupKMSWithoutOnDemandKeys(t)

	cases := []struct {
		name       string
		entry      *filer_pb.Entry
		start, end int64
	}{
		{"chunks from the start", sseKMSSourceEntry(len(plaintext), chunks), 0, 199},
		{"chunks from inside a chunk", sseKMSSourceEntry(len(plaintext), chunks), 70, 199},
		{"entry-level key", inline, 10, 199},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPut, "/b/dst?partNumber=1&uploadId=u1", nil)
			_, _, code := src.s3a.copyObjectPartViaReencryption(r, tc.entry, tc.start, tc.end, "b", "dst", "u1", i+1, &filer_pb.Entry{})
			require.Equal(t, s3err.ErrKMSKeyNotFound, code)
		})
	}
}

func TestOpenSourcePlaintextReaderSSEKMSRefusesOtherSSEChunks(t *testing.T) {
	src := newSSEKMSCopySource(t)

	chunks, _ := src.encryptPart(randomBytes(t, 128), 0, 64)
	chunks = append(chunks, &filer_pb.FileChunk{FileId: "4,ff00000001", Offset: 128, Size: 64, SseType: filer_pb.SSEType_SSE_S3, SseMetadata: []byte("{}")})
	entry := sseKMSSourceEntry(192, chunks)

	_, err := src.s3a.openSourcePlaintextReader(context.Background(), entry, nil, 130, 191)
	require.Error(t, err)
	require.Empty(t, src.reads())
}

// ssecPart encrypts a part under customerKey the way UploadPart does and cuts
// the ciphertext into chunkSize chunks placed at objectOffset, each carrying the
// part's IV with its offset inside the part.
func (s *sseKMSCopySource) ssecPart(part []byte, objectOffset int64, chunkSize int, customerKey *SSECustomerKey) ([]*filer_pb.FileChunk, []byte) {
	encReader, iv, err := CreateSSECEncryptedReader(bytes.NewReader(part), customerKey)
	require.NoError(s.t, err)
	ciphertext, err := io.ReadAll(encReader)
	require.NoError(s.t, err)

	var chunks []*filer_pb.FileChunk
	for off := 0; off < len(part); off += chunkSize {
		end := min(off+chunkSize, len(part))
		metadata, err := SerializeSSECMetadata(iv, customerKey.KeyMD5, int64(off))
		require.NoError(s.t, err)
		s.nextFid++
		fid := fmt.Sprintf("4,%016x%08x", s.nextFid, 1)
		s.volume.mu.Lock()
		s.volume.stored[fid] = ciphertext[off:end]
		s.volume.mu.Unlock()
		chunks = append(chunks, &filer_pb.FileChunk{
			FileId:      fid,
			Offset:      objectOffset + int64(off),
			Size:        uint64(end - off),
			SseType:     filer_pb.SSEType_SSE_C,
			SseMetadata: metadata,
		})
	}
	return chunks, iv
}

func ssecSourceEntry(size int, chunks []*filer_pb.FileChunk, iv []byte, keyPair *TestKeyPair) *filer_pb.Entry {
	return &filer_pb.Entry{
		Name:       "src",
		Attributes: &filer_pb.FuseAttributes{FileSize: uint64(size)},
		Chunks:     chunks,
		Extended: map[string][]byte{
			s3_constants.AmzServerSideEncryptionCustomerAlgorithm: []byte("AES256"),
			s3_constants.AmzServerSideEncryptionCustomerKeyMD5:    []byte(keyPair.KeyMD5),
			s3_constants.SeaweedFSSSEIV:                           iv,
		},
	}
}

func TestOpenSourcePlaintextReaderSSEC(t *testing.T) {
	src := newSSEKMSCopySource(t)
	keyPair := GenerateTestSSECKey(1)
	customerKey := &SSECustomerKey{Algorithm: s3_constants.SSEAlgorithmAES256, Key: keyPair.Key, KeyMD5: keyPair.KeyMD5}
	copyRequest := httptest.NewRequest(http.MethodPut, "/b/dst", nil)
	SetupTestSSECCopyHeaders(copyRequest, keyPair)

	// Two parts with their own IVs, listed out of order.
	plaintext := randomBytes(t, 350)
	chunks1, iv := src.ssecPart(plaintext[:200], 0, 64, customerKey)
	chunks2, _ := src.ssecPart(plaintext[200:], 200, 64, customerKey)
	multipart := ssecSourceEntry(len(plaintext), append(chunks2, chunks1...), iv, keyPair)

	chunks, iv := src.ssecPart(plaintext, 0, len(plaintext), customerKey)
	oneChunk := ssecSourceEntry(len(plaintext), chunks, iv, keyPair)

	inline := ssecSourceEntry(len(plaintext), nil, iv, keyPair)
	src.volume.mu.Lock()
	inline.Content = src.volume.stored[chunks[0].GetFileIdString()]
	src.volume.mu.Unlock()

	for name, entry := range map[string]*filer_pb.Entry{"multipart": multipart, "one chunk": oneChunk, "inline": inline} {
		for _, rng := range [][2]int64{{0, 349}, {0, 0}, {10, 70}, {130, 349}, {190, 210}, {349, 349}} {
			t.Run(fmt.Sprintf("%s %d-%d", name, rng[0], rng[1]), func(t *testing.T) {
				reader, err := src.s3a.openSourcePlaintextReader(context.Background(), entry, copyRequest.Header, rng[0], rng[1])
				require.NoError(t, err)
				got, err := io.ReadAll(reader)
				require.NoError(t, reader.Close())
				require.NoError(t, err)
				require.Equal(t, plaintext[rng[0]:rng[1]+1], got)
			})
		}
	}
}

func TestCopyObjectPartFromSSECSource(t *testing.T) {
	src := newSSEKMSCopySource(t)
	keyPair := GenerateTestSSECKey(1)
	customerKey := &SSECustomerKey{Algorithm: s3_constants.SSEAlgorithmAES256, Key: keyPair.Key, KeyMD5: keyPair.KeyMD5}

	plaintext := randomBytes(t, 300)
	chunks, iv := src.ssecPart(plaintext, 0, 64, customerKey)

	r := httptest.NewRequest(http.MethodPut, "/b/dst?partNumber=1&uploadId=u1", nil)
	SetupTestSSECCopyHeaders(r, keyPair)
	etag, _, code := src.s3a.copyObjectPartViaReencryption(r, ssecSourceEntry(len(plaintext), chunks, iv, keyPair), 50, 249, "b", "dst", "u1", 1, &filer_pb.Entry{})
	require.Equal(t, s3err.ErrNone, code)

	wantMd5 := md5.Sum(plaintext[50:250])
	require.Equal(t, hex.EncodeToString(wantMd5[:]), strings.Trim(etag, `"`))
}

// A "dir/" marker takes the plaintext of an SSE-C source that is stored in chunks.
func TestCopyObjectFromChunkedSSECSourceOntoADirectoryKey(t *testing.T) {
	s3a, filer, volume := newHeaderTestServer(t, "")
	src := &sseKMSCopySource{t: t, s3a: s3a, filer: filer, volume: volume}
	keyPair := GenerateTestSSECKey(1)
	customerKey := &SSECustomerKey{Algorithm: s3_constants.SSEAlgorithmAES256, Key: keyPair.Key, KeyMD5: keyPair.KeyMD5}

	plaintext := randomBytes(t, 300)
	chunks, iv := src.ssecPart(plaintext, 0, 64, customerKey)
	source := ssecSourceEntry(len(plaintext), chunks, iv, keyPair)
	source.Name = "q"
	filer.mu.Lock()
	filer.entries["/buckets/b/q"] = source
	filer.mu.Unlock()

	req := httptest.NewRequest(http.MethodPut, "/b/s/", nil)
	req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": "s/"})
	req.Header.Set("X-Amz-Copy-Source", "/b/q")
	SetupTestSSECCopyHeaders(req, keyPair)
	rr := httptest.NewRecorder()
	s3a.CopyObjectHandler(rr, req)

	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	filer.mu.Lock()
	defer filer.mu.Unlock()
	require.Equal(t, plaintext, filer.entries["/buckets/b/s"].GetContent())
}

// UploadPartCopy takes an SSE-C source only with the key it was stored with.
func TestCopyObjectPartFromSSECSourceNeedsItsKey(t *testing.T) {
	stored := GenerateTestSSECKey(1)
	for _, tc := range []struct {
		name string
		key  *TestKeyPair
		want s3err.ErrorCode
	}{
		{"no key", nil, s3err.ErrInvalidRequest},
		{"another key", GenerateTestSSECKey(2), s3err.ErrAccessDenied},
		{"its key", stored, s3err.ErrNone},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3a, filer, copies := keepAliveCopyServer(t, time.Minute, "", func() error { return nil })
			source := filer.entries["/buckets/"+keepAliveSrc+"/"+keepAliveObject]
			source.Extended = ssecSourceEntry(4, nil, make([]byte, s3_constants.AESBlockSize), stored).Extended

			req := partCopyRequest(s3a, filer, nil)
			if tc.key != nil {
				SetupTestSSECCopyHeaders(req, tc.key)
			}
			rr := httptest.NewRecorder()
			s3a.CopyObjectPartHandler(rr, req)

			if tc.want != s3err.ErrNone {
				requireS3Error(t, rr, tc.want)
				require.Zero(t, copies.Load())
				return
			}
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			require.EqualValues(t, 1, copies.Load())
		})
	}
}

// A source chunk shorter than its record fails the part copy. In an SSE source
// the chunks after it would otherwise move up and fill the range.
func TestCopyObjectPartFromAShortSourceChunk(t *testing.T) {
	src := newSSEKMSCopySource(t)
	keyPair := GenerateTestSSECKey(1)
	customerKey := &SSECustomerKey{Algorithm: s3_constants.SSEAlgorithmAES256, Key: keyPair.Key, KeyMD5: keyPair.KeyMD5}
	plaintext := randomBytes(t, 300)

	ssec := func(chunkSize int) *filer_pb.Entry {
		chunks, iv := src.ssecPart(plaintext, 0, chunkSize, customerKey)
		return ssecSourceEntry(len(plaintext), chunks, iv, keyPair)
	}
	kms := func(chunkSize int) *filer_pb.Entry {
		chunks, _ := src.encryptPart(plaintext, 0, chunkSize)
		return sseKMSSourceEntry(len(plaintext), chunks)
	}
	plain := func(chunkSize int) *filer_pb.Entry {
		entry := ssec(chunkSize)
		entry.Extended = nil
		for _, c := range entry.Chunks {
			c.SseType, c.SseMetadata = filer_pb.SSEType_NONE, nil
		}
		return entry
	}
	for _, tc := range []struct {
		name  string
		entry *filer_pb.Entry
		short int
		end   int64
	}{
		{"SSE-C, last chunk", ssec(64), 4, 299},
		{"SSE-C, chunk inside the range", ssec(64), 1, 199},
		{"SSE-C, only chunk", ssec(300), 0, 299},
		{"SSE-KMS, chunk inside the range", kms(64), 1, 199},
		{"plain, chunk inside the range", plain(64), 1, 199},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fid := tc.entry.Chunks[tc.short].GetFileIdString()
			src.volume.mu.Lock()
			src.volume.stored[fid] = src.volume.stored[fid][:10]
			src.volume.mu.Unlock()

			r := httptest.NewRequest(http.MethodPut, "/b/dst?partNumber=1&uploadId=u1", nil)
			SetupTestSSECCopyHeaders(r, keyPair)
			_, _, code := src.s3a.copyObjectPartViaReencryption(r, tc.entry, 0, tc.end, "b", "dst", "u1", 1, &filer_pb.Entry{})
			require.Equal(t, s3err.ErrInternalError, code)
		})
	}
}
