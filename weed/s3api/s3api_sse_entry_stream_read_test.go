package s3api

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

// putAsEntryStream puts /b/key and splits it into chunks at the offsets, which
// have no metadata: all are one stream under the key of the entry.
func (m *sseS3MultipartTest) putAsEntryStream(key string, data []byte, headers map[string]string, typed bool, splits ...int) *filer_pb.Entry {
	m.t.Helper()
	r := mux.SetURLVars(httptest.NewRequest(http.MethodPut, "/b/"+key, bytes.NewReader(data)), map[string]string{"bucket": "b", "object": key})
	for name, value := range headers {
		r.Header.Set(name, value)
	}
	w := httptest.NewRecorder()
	m.s3a.PutObjectHandler(w, r)
	require.Equal(m.t, http.StatusOK, w.Code, w.Body.String())
	m.settleUploads()

	entry := m.entry("/buckets/b/" + key)
	m.filer.mu.Lock()
	defer m.filer.mu.Unlock()
	m.volume.mu.Lock()
	defer m.volume.mu.Unlock()
	require.Len(m.t, entry.Chunks, 1)
	whole := entry.Chunks[0]
	stored := m.volume.stored[whole.GetFileIdString()]
	require.Len(m.t, stored, len(data))
	sseType := filer_pb.SSEType_NONE
	if typed {
		sseType = whole.SseType
	}
	entry.Chunks = nil
	start := 0
	for i, end := range append(splits, len(data)) {
		fid := needle.NewFileId(6, uint64(i+1), 0xff).String()
		m.volume.stored[fid] = stored[start:end]
		m.settled[fid] = true
		entry.Chunks = append(entry.Chunks, &filer_pb.FileChunk{FileId: fid, Offset: int64(start), Size: uint64(end - start), ModifiedTsNs: whole.ModifiedTsNs, SseType: sseType})
		start = end
	}
	return entry
}

// Objects of earlier versions can have the key and the IV on the entry only.
func TestObjectUnderTheKeyOfItsEntryIsRead(t *testing.T) {
	for mode, headers := range sseModes(t) {
		t.Run(mode, func(t *testing.T) {
			for name, file := range map[string]struct {
				typed    bool
				manifest bool
				splits   []int
			}{
				"one chunk":                {typed: true},
				"three chunks":             {typed: true, splits: []int{1003, 2500}},
				"no type":                  {splits: []int{1003, 2500}},
				"three chunks, a manifest": {typed: true, manifest: true, splits: []int{1003, 2500}},
			} {
				t.Run(name, func(t *testing.T) {
					m := newSSES3MultipartTest(t)
					want := makeRandomPlaintext(t, 5000)
					entry := m.putAsEntryStream("obj", want, headers.write, file.typed, file.splits...)
					if file.manifest {
						manifest := foldChunks(t, m.volume, entry.Chunks)
						m.settled[manifest.FileId] = true
						m.filer.mu.Lock()
						entry.Chunks = []*filer_pb.FileChunk{manifest}
						m.filer.mu.Unlock()
					}
					m.requireReads("obj", want, headers.read)
				})
			}
		})
	}
}

// Beside a chunk with a key of its own, an encrypted chunk without one cannot
// be decrypted.
func TestRangeOfAChunkWithoutItsKeyFails(t *testing.T) {
	for mode, headers := range sseModes(t) {
		t.Run(mode, func(t *testing.T) {
			m := newSSES3MultipartTest(t)
			m.writePieces("src", 5000, piece{0, makeRandomPlaintext(t, 2500)}, piece{2500, makeRandomPlaintext(t, 2500)})
			w := m.send(m.s3a.CopyObjectHandler, http.MethodPut, "dst", "", map[string]string{"X-Amz-Copy-Source": "/b/src"}, headers.write)
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			entry := m.entry("/buckets/b/dst")
			m.filer.mu.Lock()
			entry.Chunks[1].SseMetadata = nil
			m.filer.mu.Unlock()

			w = m.send(m.s3a.GetObjectHandler, http.MethodGet, "dst", "", headers.read, map[string]string{"Range": "bytes=3000-3100"})
			require.Equal(t, http.StatusInternalServerError, w.Code)
		})
	}
}
