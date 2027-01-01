package s3api

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/xml"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

// piece is a write of data at an offset of a file, which adds one chunk.
type piece struct {
	offset int64
	data   []byte
}

// writePieces writes the pieces to /b/key in this order and without encryption,
// as a mount or the filer does, and returns what the file has then.
func (m *sseS3MultipartTest) writePieces(key string, size int, pieces ...piece) []byte {
	m.t.Helper()
	m.settleUploads()
	m.filer.mu.Lock()
	defer m.filer.mu.Unlock()
	path := "/buckets/b/" + key
	entry := m.filer.entries[path]
	if entry == nil {
		entry = &filer_pb.Entry{Name: key, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{}}
		m.filer.entries[path] = entry
	}
	content := make([]byte, size)
	m.volume.mu.Lock()
	defer m.volume.mu.Unlock()
	for _, p := range pieces {
		fid := needle.NewFileId(4, uint64(len(m.volume.stored)+1), 0xff).String()
		m.volume.stored[fid] = p.data
		if m.settled == nil {
			m.settled = map[string]bool{}
		}
		m.settled[fid] = true
		var newest int64
		for _, chunk := range entry.Chunks {
			newest = max(newest, chunk.ModifiedTsNs)
		}
		entry.Chunks = append(entry.Chunks, &filer_pb.FileChunk{FileId: fid, Offset: p.offset, Size: uint64(len(p.data)), ModifiedTsNs: newest + 1})
		copy(content[p.offset:], p.data)
	}
	entry.Attributes.FileSize = uint64(size)
	return content
}

// foldChunks moves the chunks of /b/key into a manifest chunk.
func (m *sseS3MultipartTest) foldChunks(key string) {
	m.t.Helper()
	m.filer.mu.Lock()
	defer m.filer.mu.Unlock()
	entry := m.filer.entries["/buckets/b/"+key]
	data, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: entry.Chunks})
	require.NoError(m.t, err)
	fid := needle.NewFileId(4, 0xfff, 0xff).String()
	m.volume.mu.Lock()
	m.volume.stored[fid] = data
	m.settled[fid] = true
	m.volume.mu.Unlock()
	entry.Chunks = []*filer_pb.FileChunk{{FileId: fid, Size: filer.TotalSize(entry.Chunks), IsChunkManifest: true, ModifiedTsNs: entry.Chunks[len(entry.Chunks)-1].ModifiedTsNs}}
}

// send sends a request for /b/key with the headers to handler.
func (m *sseS3MultipartTest) send(handler http.HandlerFunc, method, key, query string, headers ...map[string]string) *httptest.ResponseRecorder {
	m.t.Helper()
	r := mux.SetURLVars(httptest.NewRequest(method, "/b/"+key+"?"+query, nil), map[string]string{"bucket": "b", "object": key})
	for _, set := range headers {
		for name, value := range set {
			r.Header.Set(name, value)
		}
	}
	w := httptest.NewRecorder()
	handler(w, r)
	m.settleUploads()
	return w
}

// requireReads checks that every way to read /b/key returns want.
func (m *sseS3MultipartTest) requireReads(key string, want []byte, headers map[string]string) {
	m.t.Helper()
	w := m.send(m.s3a.HeadObjectHandler, http.MethodHead, key, "", headers)
	require.Equal(m.t, http.StatusOK, w.Code)
	require.Equal(m.t, strconv.Itoa(len(want)), w.Header().Get("Content-Length"))

	same := func(what string, want []byte, w *httptest.ResponseRecorder) {
		m.t.Helper()
		got := w.Body.Bytes()
		require.Equal(m.t, strconv.Itoa(len(want)), w.Header().Get("Content-Length"), what)
		require.True(m.t, bytes.Equal(want, got), "%s: %d of %d bytes, differs at byte %d", what, len(got), len(want), firstMismatch(want, got))
	}
	for _, r := range [][2]int{{0, len(want) - 1}, {0, 0}, {1, 1500}, {1003, 1003}, {1500, 2900}, {len(want) - 1, len(want) - 1}} {
		ranged := m.send(m.s3a.GetObjectHandler, http.MethodGet, key, "", headers, map[string]string{"Range": fmt.Sprintf("bytes=%d-%d", r[0], r[1])})
		require.Equal(m.t, http.StatusPartialContent, ranged.Code)
		same(fmt.Sprintf("range %d-%d", r[0], r[1]), want[r[0]:r[1]+1], ranged)
	}
	full := m.send(m.s3a.GetObjectHandler, http.MethodGet, key, "", headers)
	require.Equal(m.t, http.StatusOK, full.Code)
	same("full", want, full)
	same("part", want, m.send(m.s3a.GetObjectHandler, http.MethodGet, key, "partNumber=1", headers))
}

// sseModes are the headers to write and to read an object in every mode, and to
// copy from it.
func sseModes(t *testing.T) map[string]struct{ write, read, source map[string]string } {
	kmsKey := SetupTestKMS(t)
	t.Cleanup(kmsKey.Cleanup)
	key := GenerateTestSSECKey(1)
	customer := map[string]string{
		s3_constants.AmzServerSideEncryptionCustomerAlgorithm: "AES256",
		s3_constants.AmzServerSideEncryptionCustomerKey:       key.KeyB64,
		s3_constants.AmzServerSideEncryptionCustomerKeyMD5:    key.KeyMD5,
	}
	return map[string]struct{ write, read, source map[string]string }{
		"SSE-S3":  {write: map[string]string{s3_constants.AmzServerSideEncryption: "AES256"}},
		"SSE-KMS": {write: map[string]string{s3_constants.AmzServerSideEncryption: "aws:kms", s3_constants.AmzServerSideEncryptionAwsKmsKeyId: kmsKey.KeyID}},
		"SSE-C": {customer, customer, map[string]string{
			s3_constants.AmzCopySourceServerSideEncryptionCustomerAlgorithm: "AES256",
			s3_constants.AmzCopySourceServerSideEncryptionCustomerKey:       key.KeyB64,
			s3_constants.AmzCopySourceServerSideEncryptionCustomerKeyMD5:    key.KeyMD5,
		}},
	}
}

// A file that is written in place has chunks that overlap, and it can have holes.
// Its encrypted copy keeps both, and reads as the file does.
func TestEncryptedObjectReadsAsTheFileItWasCopiedFrom(t *testing.T) {
	modes := sseModes(t)
	random := func(n int) []byte { return makeRandomPlaintext(t, n) }
	for name, file := range map[string]struct {
		size   int
		pieces []piece
	}{
		"one after the other": {8192, []piece{{0, random(4096)}, {4096, random(4096)}}},
		"end written again":   {5099, []piece{{0, random(4096)}, {1003, random(4096)}}},
		"start written again": {5000, []piece{{1003, random(3997)}, {0, random(1500)}}},
		"middle written again": {8192, []piece{{0, random(8192)}, {1003, random(7)}, {1008, random(100)}, {4096, random(33)},
			{1000, random(5)}}},
		"all written again": {5000, []piece{{0, random(4096)}, {0, random(5000)}}},
		"hole":              {5000, []piece{{0, random(1003)}, {2007, random(2993)}}},
		"hole at the start": {5000, []piece{{1003, random(1000)}, {2003, random(2997)}}},
		"hole at the end":   {9000, []piece{{0, random(1003)}, {1003, random(3200)}}},
	} {
		for mode, headers := range modes {
			t.Run(name+", "+mode, func(t *testing.T) {
				m := newSSES3MultipartTest(t)
				want := m.writePieces("src", file.size, file.pieces...)
				w := m.send(m.s3a.CopyObjectHandler, http.MethodPut, "dst", "", map[string]string{"X-Amz-Copy-Source": "/b/src"}, headers.write)
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				m.requireReads("dst", want, headers.read)

				from := map[string]string{"X-Amz-Copy-Source": "/b/dst"}
				// A source under a customer key is read by the part copies below.
				if headers.source == nil {
					for copied, to := range map[string]struct{ write, read map[string]string }{"same mode": {headers.write, headers.read}, "SSE-S3": {modes["SSE-S3"].write, nil}} {
						// with the checksum of the plaintext
						w = m.send(m.s3a.CopyObjectHandler, http.MethodPut, "again", "", from, headers.source, to.write, map[string]string{"X-Amz-Checksum-Algorithm": "SHA256"})
						require.Equal(t, http.StatusOK, w.Code, copied+w.Body.String())
						sum := sha256.Sum256(want)
						require.Contains(t, w.Body.String(), base64.StdEncoding.EncodeToString(sum[:]), copied)
						m.requireReads("again", want, to.read)
					}
				}

				// A part copy reads the plaintext of its source.
				for sourceRange, part := range map[string][]byte{"": want, "bytes=1001-4100": want[1001:4101]} {
					uploadID := m.initiate("part")
					from := maps.Clone(from)
					if sourceRange != "" {
						from["X-Amz-Copy-Source-Range"] = sourceRange
					}
					w = m.send(m.s3a.CopyObjectPartHandler, http.MethodPut, "part", "partNumber=1&uploadId="+uploadID, from, headers.source)
					require.Equal(t, http.StatusOK, w.Code, w.Body.String())
					var result CopyPartResult
					require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &result))
					m.complete("part", uploadID, CompletedPart{ETag: result.ETag, PartNumber: 1})
					m.requireReads("part", part, nil)
				}
			})
		}
	}
}

// Plain chunks that were written over an encrypted object are read as they are.
func TestEncryptedObjectReadsPlainChunksWrittenOverIt(t *testing.T) {
	for mode, headers := range sseModes(t) {
		t.Run(mode, func(t *testing.T) {
			two := []piece{{0, makeRandomPlaintext(t, 2500)}, {2500, makeRandomPlaintext(t, 2500)}}
			for name, pieces := range map[string][]piece{
				"one chunk":                {{0, makeRandomPlaintext(t, 5000)}},
				"two chunks":               two,
				"two chunks in a manifest": two,
			} {
				t.Run(name, func(t *testing.T) {
					m := newSSES3MultipartTest(t)
					want := m.writePieces("src", 5000, pieces...)
					w := m.send(m.s3a.CopyObjectHandler, http.MethodPut, "dst", "", map[string]string{"X-Amz-Copy-Source": "/b/src"}, headers.write)
					require.Equal(t, http.StatusOK, w.Code, w.Body.String())
					if name == "two chunks in a manifest" {
						m.foldChunks("dst")
					}
					written, appended := makeRandomPlaintext(t, 1000), makeRandomPlaintext(t, 500)
					m.writePieces("dst", 5500, piece{1003, written}, piece{5000, appended})
					copy(want[1003:], written)
					m.requireReads("dst", append(want, appended...), headers.read)
				})
			}
		})
	}
}
