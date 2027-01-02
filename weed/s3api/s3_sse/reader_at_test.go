package s3_sse

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

func randomBytes(t *testing.T, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return b
}

func encryptCTR(t *testing.T, key *SSES3Key, iv, plain []byte) []byte {
	t.Helper()
	enc, err := CreateSSES3DecryptedReader(bytes.NewReader(plain), key, iv) // CTR is symmetric
	if err != nil {
		t.Fatal(err)
	}
	out, err := io.ReadAll(enc)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func newSSES3Key(t *testing.T) *SSES3Key {
	t.Helper()
	key, err := GenerateSSES3Key()
	if err != nil {
		t.Fatal(err)
	}
	key.IV = randomBytes(t, aes.BlockSize)
	return key
}

func entryMarkers(t *testing.T, key *SSES3Key) map[string][]byte {
	t.Helper()
	meta, err := SerializeSSES3Metadata(key)
	if err != nil {
		t.Fatal(err)
	}
	return map[string][]byte{
		s3_constants.AmzServerSideEncryption: []byte(s3_constants.SSEAlgorithmAES256),
		s3_constants.SeaweedFSSSES3Key:       meta,
	}
}

// storedChunk is a chunk and the bytes a volume server stores for it.
type storedChunk struct {
	chunk  *filer_pb.FileChunk
	cipher []byte
}

// rawLayout is the stored bytes at file offsets, as filer.ChunkGroup reads
// them: newer chunks over older ones, zeros in holes. It records the reads.
type rawLayout struct {
	data  []byte
	mu    sync.Mutex
	reads [][2]int64
}

func newRawLayout(size int64, chunks []storedChunk) *rawLayout {
	ordered := append([]storedChunk(nil), chunks...)
	sort.SliceStable(ordered, func(i, j int) bool { return ordered[i].chunk.ModifiedTsNs < ordered[j].chunk.ModifiedTsNs })
	data := make([]byte, size)
	for _, c := range ordered {
		if c.chunk.Offset < size {
			copy(data[c.chunk.Offset:], c.cipher)
		}
	}
	return &rawLayout{data: data}
}

func (r *rawLayout) ReadAt(p []byte, off int64) (int, error) {
	r.mu.Lock()
	r.reads = append(r.reads, [2]int64{off, int64(len(p))})
	r.mu.Unlock()
	if off >= int64(len(r.data)) {
		return 0, io.EOF
	}
	n := copy(p, r.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

type sseFixture struct {
	entry *filer_pb.Entry
	raw   *rawLayout
	plain []byte
}

func (f sseFixture) chunks() []*filer_pb.FileChunk { return f.entry.GetChunks() }

// singlePartFixture is an object as S3 PUT stores it: one stream encrypted
// from the object IV, cut into chunks that each carry the IV at their offset.
// S3 chunks are MiB-sized, so all but the last are whole AES blocks:
// SSES3ChunkKey keeps no position inside a block, and S3 GET decrypts each
// chunk from its stored IV.
func singlePartFixture(t *testing.T, sizes ...int) sseFixture {
	key := newSSES3Key(t)
	var plain []byte
	for _, n := range sizes {
		plain = append(plain, randomBytes(t, n)...)
	}
	ct := encryptCTR(t, key, key.IV, plain)
	var stored []storedChunk
	var chunks []*filer_pb.FileChunk
	off := int64(0)
	for i, n := range sizes {
		c := &filer_pb.FileChunk{FileId: fmt.Sprintf("3,%02x", i+1), Offset: off, Size: uint64(n), ModifiedTsNs: 1}
		if err := StampChunkSSES3(c, SSES3ChunkKey(key, key.IV, off)); err != nil {
			t.Fatal(err)
		}
		stored = append(stored, storedChunk{c, ct[off : off+int64(n)]})
		chunks = append(chunks, c)
		off += int64(n)
	}
	entry := &filer_pb.Entry{Name: "o", Chunks: chunks, Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(plain))}, Extended: entryMarkers(t, key)}
	return sseFixture{entry, newRawLayout(int64(len(plain)), stored), plain}
}

// multipartFixture is an object as S3 multipart upload stores it: every part
// a stream from the upload's base IV, its chunks at part-local IVs.
func multipartFixture(t *testing.T, parts ...[]int) sseFixture {
	key := newSSES3Key(t)
	baseIV := key.IV
	var plain []byte
	var stored []storedChunk
	var chunks []*filer_pb.FileChunk
	id := 0
	for _, sizes := range parts {
		partStart := int64(len(plain))
		var partPlain []byte
		for _, n := range sizes {
			partPlain = append(partPlain, randomBytes(t, n)...)
		}
		enc, iv, err := CreateSSES3EncryptedReaderWithBaseIV(bytes.NewReader(partPlain), key, baseIV, 0)
		if err != nil {
			t.Fatal(err)
		}
		ct, _ := io.ReadAll(enc)
		local := int64(0)
		for _, n := range sizes {
			id++
			c := &filer_pb.FileChunk{FileId: fmt.Sprintf("3,%02x", id), Offset: partStart + local, Size: uint64(n), ModifiedTsNs: 1}
			if err := StampChunkSSES3(c, SSES3ChunkKey(key, iv, local)); err != nil {
				t.Fatal(err)
			}
			stored = append(stored, storedChunk{c, ct[local : local+int64(n)]})
			chunks = append(chunks, c)
			local += int64(n)
		}
		plain = append(plain, partPlain...)
	}
	entry := &filer_pb.Entry{Name: "o", Chunks: chunks, Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(plain))}, Extended: entryMarkers(t, &SSES3Key{Key: key.Key, KeyID: key.KeyID, Algorithm: key.Algorithm, IV: baseIV})}
	return sseFixture{entry, newRawLayout(int64(len(plain)), stored), plain}
}

// ownKeyChunk is a chunk with a key and IV of its own, as mount range writes
// store them, written at ts.
func ownKeyChunk(t *testing.T, id string, off int64, plain []byte, ts int64) storedChunk {
	key := newSSES3Key(t)
	c := &filer_pb.FileChunk{FileId: id, Offset: off, Size: uint64(len(plain)), ModifiedTsNs: ts}
	if err := StampChunkSSES3(c, key); err != nil {
		t.Fatal(err)
	}
	return storedChunk{c, encryptCTR(t, key, key.IV, plain)}
}

// checkAllRanges reads every range of the object, block-unaligned starts
// and ends and ranges across chunks included, and checks that each read
// fetches exactly its own stored bytes.
func checkAllRanges(t *testing.T, ra *ReaderAt, raw *rawLayout, want []byte, step int) {
	t.Helper()
	size := int64(len(want))
	for off := int64(0); off <= size; off += int64(step) {
		for _, n := range []int64{1, 15, 16, 17, 33, 100, size} {
			p := make([]byte, n)
			if raw != nil {
				raw.mu.Lock()
				raw.reads = nil
				raw.mu.Unlock()
			}
			got, err := ra.ReadAt(p, off)
			end := min(off+n, size)
			if wantN := int(max(end-off, 0)); got != wantN {
				t.Fatalf("ReadAt(%d, %d) = %d bytes, want %d (err %v)", n, off, got, wantN, err)
			}
			if off+n > size && err != io.EOF || off+n <= size && err != nil {
				t.Fatalf("ReadAt(%d, %d) err = %v", n, off, err)
			}
			if !bytes.Equal(p[:got], want[off:end]) {
				t.Fatalf("ReadAt(%d, %d) plaintext differs", n, off)
			}
			if raw != nil && got > 0 {
				raw.mu.Lock()
				reads := raw.reads
				raw.mu.Unlock()
				if len(reads) != 1 || reads[0] != [2]int64{off, int64(got)} {
					t.Fatalf("ReadAt(%d, %d) read stored %v, want exactly [%d %d]", n, off, reads, off, got)
				}
			}
		}
	}
}

func TestReaderAtSinglePart(t *testing.T) {
	km := initSSES3KeyManagerForTest(t)
	for _, sizes := range [][]int{{1000}, {96, 48, 256, 37}} {
		f := singlePartFixture(t, sizes...)
		ra, err := NewReaderAt(f.entry, f.chunks(), f.raw, km)
		if err != nil {
			t.Fatal(err)
		}
		checkAllRanges(t, ra, f.raw, f.plain, 7)
		// a key for the object alone, without the per-chunk keys, reads the
		// same: objects written before chunks carried their own keys
		for _, c := range f.entry.Chunks {
			c.SseType, c.SseMetadata = filer_pb.SSEType_NONE, nil
		}
		f.entry.Extended[s3_constants.AmzServerSideEncryption] = []byte(s3_constants.SSEAlgorithmAES256)
		legacy, err := NewReaderAt(f.entry, f.chunks(), f.raw, km)
		if err != nil {
			t.Fatal(err)
		}
		checkAllRanges(t, legacy, f.raw, f.plain, 13)
		// and matches what replication decrypts
		repl, err := MaybeDecryptReader(context.Background(), bytes.NewReader(f.raw.data), f.entry, nil)
		if err != nil {
			t.Fatal(err)
		}
		if got, _ := io.ReadAll(repl); !bytes.Equal(got, f.plain) {
			t.Fatal("replication decrypts the legacy object differently")
		}
	}
}

func TestReaderAtMultipart(t *testing.T) {
	km := initSSES3KeyManagerForTest(t)
	f := multipartFixture(t, []int{64, 40}, []int{33}, []int{16, 32, 99})
	ra, err := NewReaderAt(f.entry, f.chunks(), f.raw, km)
	if err != nil {
		t.Fatal(err)
	}
	checkAllRanges(t, ra, f.raw, f.plain, 5)
	repl, err := MaybeDecryptReader(context.Background(), bytes.NewReader(f.raw.data), f.entry, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := io.ReadAll(repl); !bytes.Equal(got, f.plain) {
		t.Fatal("replication decrypts the multipart object differently")
	}
}

// Mount range writes: chunks with their own keys that overlap (the newer
// wins) and leave holes, which read as zeros; the size past the last chunk
// reads as zeros too.
func TestReaderAtOverlapsAndHoles(t *testing.T) {
	km := initSSES3KeyManagerForTest(t)
	a, b, c := randomBytes(t, 100), randomBytes(t, 30), randomBytes(t, 20)
	chunks := []storedChunk{
		ownKeyChunk(t, "3,0a", 0, a, 1),
		ownKeyChunk(t, "3,0b", 30, b, 2),
		ownKeyChunk(t, "3,0c", 140, c, 3),
	}
	const size = 180
	want := make([]byte, size)
	copy(want, a)
	copy(want[30:], b)
	copy(want[140:], c)
	entry := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileSize: size}, Extended: map[string][]byte{s3_constants.AmzServerSideEncryption: []byte(s3_constants.SSEAlgorithmAES256)}}
	for _, sc := range chunks {
		entry.Chunks = append(entry.Chunks, sc.chunk)
	}
	raw := newRawLayout(size, chunks)
	ra, err := NewReaderAt(entry, entry.Chunks, raw, km)
	if err != nil {
		t.Fatal(err)
	}
	checkAllRanges(t, ra, raw, want, 3)
}

func TestReaderAtInline(t *testing.T) {
	km := initSSES3KeyManagerForTest(t)
	key := newSSES3Key(t)
	plain := randomBytes(t, 45)
	for _, size := range []int{45, 20, 70} {
		entry := &filer_pb.Entry{Content: encryptCTR(t, key, key.IV, plain), Attributes: &filer_pb.FuseAttributes{FileSize: uint64(size)}, Extended: entryMarkers(t, key)}
		ra, err := NewReaderAt(entry, nil, nil, km)
		if err != nil {
			t.Fatal(err)
		}
		want := make([]byte, size)
		copy(want, plain)
		checkAllRanges(t, ra, nil, want, 1)
	}
}

func TestReaderAtZeroBytes(t *testing.T) {
	km := initSSES3KeyManagerForTest(t)
	entry := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{}, Extended: entryMarkers(t, newSSES3Key(t))}
	ra, err := NewReaderAt(entry, nil, nil, km)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := ra.ReadAt(make([]byte, 10), 0); n != 0 || err != io.EOF {
		t.Fatalf("ReadAt = %d, %v, want 0, EOF", n, err)
	}
}

// pkg/sftp reads a handle from several goroutines at once.
func TestReaderAtConcurrentReads(t *testing.T) {
	km := initSSES3KeyManagerForTest(t)
	f := multipartFixture(t, []int{1008, 1000}, []int{777})
	ra, err := NewReaderAt(f.entry, f.chunks(), f.raw, km)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for off := int64(g); off < int64(len(f.plain)); off += 97 {
				p := make([]byte, 50)
				want := f.plain[off:min(off+int64(len(p)), int64(len(f.plain)))]
				n, err := ra.ReadAt(p, off)
				wantEOF := len(want) < len(p)
				if (!wantEOF && err != nil) || (wantEOF && err != io.EOF) {
					t.Errorf("concurrent read at %d: err = %v, wantEOF = %v", off, err, wantEOF)
					return
				}
				if n != len(want) || !bytes.Equal(p[:n], want) {
					t.Errorf("concurrent read at %d: got %d bytes, want %d matching bytes", off, n, len(want))
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

// A random IV whose low 64 bits overflow inside the object: the keystream
// carries into the high half, as cipher.NewCTR does.
func TestCTRCarriesAcross128Bits(t *testing.T) {
	block, err := aes.NewCipher(randomBytes(t, 32))
	if err != nil {
		t.Fatal(err)
	}
	var iv [16]byte
	copy(iv[:], randomBytes(t, 8))
	for i := 8; i < 16; i++ {
		iv[i] = 0xff
	}
	iv[15] = 0xfd
	for _, high := range []byte{0x00, 0xff} { // and wrapping all 128 bits
		if high == 0xff {
			for i := 0; i < 8; i++ {
				iv[i] = 0xff
			}
		}
		stream := make([]byte, 200)
		cipher.NewCTR(block, iv[:]).XORKeyStream(stream, stream)
		k := &ctrKey{block: block, iv: iv}
		for pos := 0; pos < len(stream); pos++ {
			got := make([]byte, len(stream)-pos)
			k.xorAt(got, int64(pos))
			if !bytes.Equal(got, stream[pos:]) {
				t.Fatalf("keystream at %d (high %#x) differs from cipher.NewCTR", pos, high)
			}
		}
	}
}

// Without the KEK, a tampered key commitment, or a chunk the object key does
// not cover, reads fail and hand out nothing, ciphertext least of all.
func TestReaderAtFailsClosed(t *testing.T) {
	km := initSSES3KeyManagerForTest(t)
	f := singlePartFixture(t, 64, 64)
	ra, err := NewReaderAt(f.entry, f.chunks(), f.raw, km)
	if err != nil {
		t.Fatal(err)
	}
	kek := km.SetSuperKeyForTest(nil)
	p := bytes.Repeat([]byte{'x'}, 100)
	if n, err := ra.ReadAt(p, 10); n != 0 || err == nil || !bytes.Equal(p, make([]byte, 100)) {
		t.Fatalf("read without KEK = %d, %v, buffer %q", n, err, p[:16])
	}
	km.SetSuperKeyForTest(kek)

	// another IV, but the commitment to the one the chunk was written with
	tampered := singlePartFixture(t, 64)
	var meta map[string]string
	if err := json.Unmarshal(tampered.entry.Chunks[0].SseMetadata, &meta); err != nil {
		t.Fatal(err)
	}
	meta["iv"] = base64.StdEncoding.EncodeToString(randomBytes(t, aes.BlockSize))
	tampered.entry.Chunks[0].SseMetadata, _ = json.Marshal(meta)
	ra, err = NewReaderAt(tampered.entry, tampered.chunks(), tampered.raw, km)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := ra.ReadAt(make([]byte, 10), 0); n != 0 || err == nil {
		t.Fatalf("read with a tampered IV = %d, %v", n, err)
	}

	tracked := singlePartFixture(t, 64, 64)
	tracked.entry.Extended[s3_constants.MountSSES3LayoutKey] = []byte("layout")
	tracked.entry.Chunks[1].SseType, tracked.entry.Chunks[1].SseMetadata = filer_pb.SSEType_NONE, nil
	ra, err = NewReaderAt(tracked.entry, tracked.chunks(), tracked.raw, km)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := ra.ReadAt(make([]byte, 10), 70); n != 0 || err == nil {
		t.Fatalf("read of a tracked chunk without its key = %d, %v", n, err)
	}
}

func TestNewReaderAtRefusesOtherTypes(t *testing.T) {
	km := initSSES3KeyManagerForTest(t)
	kms := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileSize: 1}, Extended: map[string][]byte{
		s3_constants.AmzServerSideEncryption: []byte(s3_constants.SSEAlgorithmKMS),
		s3_constants.SeaweedFSSSEKMSKey:      []byte("k"),
	}}
	ssec := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileSize: 1}, Extended: map[string][]byte{
		s3_constants.AmzServerSideEncryptionCustomerAlgorithm: []byte("AES256"),
		s3_constants.SeaweedFSSSEIV:                           []byte("iv"),
	}}
	plain := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileSize: 1}, Content: []byte("x")}
	for name, e := range map[string]*filer_pb.Entry{"kms": kms, "ssec": ssec, "plain": plain} {
		if _, err := NewReaderAt(e, nil, nil, km); !errors.Is(err, ErrUnsupportedSSE) {
			t.Errorf("%s: NewReaderAt err = %v, want ErrUnsupportedSSE", name, err)
		}
	}
	f := singlePartFixture(t, 10)
	if _, err := NewReaderAt(f.entry, f.chunks(), f.raw, nil); err == nil {
		t.Error("nil key manager was accepted")
	}
	if _, err := NewReaderAt(f.entry, f.chunks(), f.raw, NewSSES3KeyManager()); err == nil {
		t.Error("unconfigured key manager was accepted")
	}
	f.entry.Chunks = append(f.entry.Chunks, &filer_pb.FileChunk{FileId: "3,ff", Offset: 10, Size: 1, SseType: filer_pb.SSEType_SSE_KMS})
	if _, err := NewReaderAt(f.entry, f.chunks(), f.raw, km); err == nil {
		t.Error("an SSE-KMS chunk in an SSE-S3 object was accepted")
	}
	manifest := singlePartFixture(t, 10)
	manifest.entry.Chunks[0].IsChunkManifest = true
	if _, err := NewReaderAt(manifest.entry, manifest.chunks(), manifest.raw, km); err == nil {
		t.Error("unresolved chunk manifest was accepted")
	}
}
