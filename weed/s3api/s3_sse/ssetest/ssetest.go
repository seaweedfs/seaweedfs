// Package ssetest builds SSE-S3 objects the way the S3 gateway stores them,
// and a volume server that serves their chunks, for tests of the gateways
// that read them.
package ssetest

import (
	"bytes"
	"crypto/rand"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// UseKEK gives the global SSE-S3 key manager a random KEK until t ends (so
// fixture builders calling SerializeSSES3Metadata use it) and returns a
// separate private key manager configured with the same KEK for gateway reads.
func UseKEK(t testing.TB) *s3_sse.SSES3KeyManager {
	t.Helper()
	kek := Random(t, 32)
	km := s3_sse.GetSSES3KeyManager()
	previous := km.SetSuperKeyForTest(kek)
	t.Cleanup(func() { km.SetSuperKeyForTest(previous) })
	privateKM := s3_sse.NewSSES3KeyManager()
	privateKM.SetSuperKeyForTest(kek)
	return privateKM
}

// Random returns n random bytes.
func Random(t testing.TB, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return b
}

// Volume stores chunks by file id and serves them like a volume server,
// Range requests included.
type Volume struct {
	t      testing.TB
	mu     sync.Mutex
	chunks map[string][]byte
	next   int
	Server *httptest.Server
}

// NewVolume starts a volume server that lives until t ends.
func NewVolume(t testing.TB) *Volume {
	v := &Volume{t: t, chunks: map[string][]byte{}}
	v.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		v.mu.Lock()
		data, ok := v.chunks[strings.TrimPrefix(r.URL.Path, "/")]
		v.mu.Unlock()
		if !ok {
			http.NotFound(w, r)
			return
		}
		http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(data))
	}))
	t.Cleanup(v.Server.Close)
	return v
}

// Addr is the volume server's host:port.
func (v *Volume) Addr() string { return v.Server.Listener.Addr().String() }

// put stores data as a new chunk; with cipher, encrypted the way a filer
// with -encryptVolumeData stores it.
func (v *Volume) put(off int64, data []byte, cipher bool) *filer_pb.FileChunk {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.next++
	chunk := &filer_pb.FileChunk{FileId: fmt.Sprintf("3,%04x", v.next), Offset: off, Size: uint64(len(data)), ModifiedTsNs: int64(v.next)}
	if cipher {
		chunk.CipherKey = util.GenCipherKey()
		var err error
		if data, err = util.Encrypt(data, chunk.CipherKey); err != nil {
			v.t.Fatal(err)
		}
	}
	v.chunks[chunk.FileId] = data
	return chunk
}

// Plain stores data as a chunk that S3 did not encrypt.
func (v *Volume) Plain(off int64, data []byte) *filer_pb.FileChunk {
	return v.put(off, data, false)
}

// Stored is what the volume holds for the chunk.
func (v *Volume) Stored(fileID string) []byte {
	v.mu.Lock()
	defer v.mu.Unlock()
	return bytes.Clone(v.chunks[fileID])
}

func newKey(t testing.TB) *s3_sse.SSES3Key {
	key, err := s3_sse.GenerateSSES3Key()
	if err != nil {
		t.Fatal(err)
	}
	key.IV = Random(t, 16)
	return key
}

// ctr encrypts (or decrypts) data with key from iv, as S3 does.
func ctr(t testing.TB, key *s3_sse.SSES3Key, iv, data []byte) []byte {
	r, err := s3_sse.CreateSSES3DecryptedReader(bytes.NewReader(data), key, iv)
	if err != nil {
		t.Fatal(err)
	}
	out, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func entry(t testing.TB, key *s3_sse.SSES3Key, size int, chunks []*filer_pb.FileChunk) *filer_pb.Entry {
	meta, err := s3_sse.SerializeSSES3Metadata(key)
	if err != nil {
		t.Fatal(err)
	}
	return &filer_pb.Entry{
		Chunks:     chunks,
		Attributes: &filer_pb.FuseAttributes{FileSize: uint64(size), FileMode: 0o644, Mtime: 1},
		Extended: map[string][]byte{
			s3_constants.AmzServerSideEncryption: []byte(s3_constants.SSEAlgorithmAES256),
			s3_constants.SeaweedFSSSES3Key:       meta,
		},
	}
}

// Inline is a small object S3 stores in the entry itself.
func Inline(t testing.TB, plain []byte) *filer_pb.Entry {
	key := newKey(t)
	e := entry(t, key, len(plain), nil)
	e.Content = ctr(t, key, key.IV, plain)
	return e
}

// Empty is a 0-byte SSE-S3 object.
func Empty(t testing.TB) *filer_pb.Entry {
	return entry(t, newKey(t), 0, nil)
}

// SinglePart is an object S3 PUT stores: one stream from the object IV, cut
// into chunkSize chunks (a multiple of 16, as S3's MiB-sized chunks are),
// each carrying the IV at its offset. With cipher the volume encrypts the
// chunks again, as -encryptVolumeData does.
func (v *Volume) SinglePart(t testing.TB, plain []byte, chunkSize int, cipher bool) *filer_pb.Entry {
	key := newKey(t)
	ct := ctr(t, key, key.IV, plain)
	var chunks []*filer_pb.FileChunk
	for off := 0; off < len(ct); off += chunkSize {
		chunk := v.put(int64(off), ct[off:min(off+chunkSize, len(ct))], cipher)
		if err := s3_sse.StampChunkSSES3(chunk, s3_sse.SSES3ChunkKey(key, key.IV, int64(off))); err != nil {
			t.Fatal(err)
		}
		chunks = append(chunks, chunk)
	}
	return entry(t, key, len(plain), chunks)
}

// Multipart is an object S3 multipart upload stores: each part a stream from
// the upload's base IV, its chunks carrying part-local IVs.
func (v *Volume) Multipart(t testing.TB, parts [][]byte, chunkSize int) *filer_pb.Entry {
	key := newKey(t)
	baseIV := key.IV
	var chunks []*filer_pb.FileChunk
	size := 0
	for _, part := range parts {
		enc, iv, err := s3_sse.CreateSSES3EncryptedReaderWithBaseIV(bytes.NewReader(part), key, baseIV, 0)
		if err != nil {
			t.Fatal(err)
		}
		ct, _ := io.ReadAll(enc)
		for local := 0; local < len(ct); local += chunkSize {
			chunk := v.put(int64(size+local), ct[local:min(local+chunkSize, len(ct))], false)
			if err := s3_sse.StampChunkSSES3(chunk, s3_sse.SSES3ChunkKey(key, iv, int64(local))); err != nil {
				t.Fatal(err)
			}
			chunks = append(chunks, chunk)
		}
		size += len(part)
	}
	return entry(t, key, size, chunks)
}

// Manifest moves the entry's chunks into a chunk manifest, as the filer does
// for objects with many chunks.
func (v *Volume) Manifest(t testing.TB, e *filer_pb.Entry) *filer_pb.Entry {
	data, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: e.Chunks})
	if err != nil {
		t.Fatal(err)
	}
	manifest := v.put(0, data, false)
	manifest.IsChunkManifest = true
	manifest.Size = e.Attributes.FileSize
	e.Chunks = []*filer_pb.FileChunk{manifest}
	return e
}

// Overlapping is an object written in ranges, as a mount with -sseS3Write
// writes: chunks with keys of their own, a later one over part of an earlier
// one, a hole between them, and a size past the last.
func (v *Volume) Overlapping(t testing.TB) (*filer_pb.Entry, []byte) {
	const size = 3000
	plain := make([]byte, size)
	var chunks []*filer_pb.FileChunk
	for _, r := range [][2]int{{0, 1000}, {300, 333}, {1500, 1200}} {
		data := Random(t, r[1])
		copy(plain[r[0]:], data)
		key := newKey(t)
		chunk := v.put(int64(r[0]), ctr(t, key, key.IV, data), false)
		if err := s3_sse.StampChunkSSES3(chunk, key); err != nil {
			t.Fatal(err)
		}
		chunks = append(chunks, chunk)
	}
	e := entry(t, newKey(t), size, chunks)
	return e, plain
}
