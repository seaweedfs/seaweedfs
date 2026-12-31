package s3api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

func sha256Base64(data []byte) string {
	sum := sha256.Sum256(data)
	return base64.StdEncoding.EncodeToString(sum[:])
}

func copyWithHeaders(s3a *S3ApiServer, source, destination string, headers map[string]string) *httptest.ResponseRecorder {
	r := objectRequest(http.MethodPut, destination, "", "")
	r.Header.Set("X-Amz-Copy-Source", "/b/"+source)
	for name, value := range headers {
		r.Header.Set(name, value)
	}
	w := httptest.NewRecorder()
	s3a.CopyObjectHandler(w, r)
	return w
}

func requireCopyChecksum(t *testing.T, w *httptest.ResponseRecorder, stored *filer_pb.Entry, header, value string) {
	t.Helper()
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var result CopyObjectResult
	require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &result), w.Body.String())
	want := ChecksumResult{}
	want.SetChecksum(header, value)
	require.Equal(t, want, result.ChecksumResult, "only the requested checksum is answered")
	require.Equal(t, s3_constants.ChecksumTypeFullObject, result.ChecksumType)
	require.Equal(t, header, string(stored.Extended[s3_constants.ExtChecksumAlgorithm]))
	require.Equal(t, value, string(stored.Extended[s3_constants.ExtChecksumValue]))
	require.Equal(t, s3_constants.ChecksumTypeFullObject, string(stored.Extended[s3_constants.ExtChecksumType]))
}

// The checksum a copy asks for covers the plaintext of the whole object, also
// when the source is encrypted, has many parts, or is updated in place.
func TestCopyObjectChecksumAlgorithmOfMultipartSource(t *testing.T) {
	encrypted := map[string]string{s3_constants.AmzServerSideEncryption: s3_constants.SSEAlgorithmAES256}
	for name, tt := range map[string]struct {
		destination string
		headers     map[string]string
	}{
		"decrypted copy": {"copy", nil},
		"encrypted copy": {"copy", encrypted},
		"onto itself":    {"obj", map[string]string{s3_constants.AmzServerSideEncryption: s3_constants.SSEAlgorithmAES256, s3_constants.AmzUserMetaDirective: DirectiveReplace}},
	} {
		t.Run(name, func(t *testing.T) {
			m := newSSES3MultipartTest(t)
			data := m.multipartObject("obj", false, false)
			source := m.entry("/buckets/b/obj")
			m.filer.mu.Lock()
			source.Extended[s3_constants.ExtChecksumAlgorithm] = []byte(s3_constants.AmzChecksumCRC32)
			source.Extended[s3_constants.ExtChecksumValue] = []byte("rfPzYw==-2")
			source.Extended[s3_constants.ExtChecksumType] = []byte(s3_constants.ChecksumTypeComposite)
			var parts []PartBoundaryInfo
			require.NoError(t, json.Unmarshal(source.Extended[s3_constants.SeaweedFSMultipartPartBoundaries], &parts))
			require.Len(t, parts, 2)
			for i := range parts {
				parts[i].Checksum = "rfPzYw=="
			}
			source.Extended[s3_constants.SeaweedFSMultipartPartBoundaries], _ = json.Marshal(parts)
			m.filer.mu.Unlock()

			headers := map[string]string{s3_constants.AmzChecksumAlgorithm: "SHA256"}
			for k, v := range tt.headers {
				headers[k] = v
			}
			w := copyWithHeaders(m.s3a, "obj", tt.destination, headers)
			m.settleUploads()
			stored := m.entry("/buckets/b/" + tt.destination)
			requireCopyChecksum(t, w, stored, s3_constants.AmzChecksumSHA256, sha256Base64(data))
			if IsSSES3EncryptedInternal(stored.Extended) {
				require.True(t, bytes.Equal(data, m.get(tt.destination, "").Body.Bytes()))
			}
			require.NotContains(t, string(stored.Extended[s3_constants.SeaweedFSMultipartPartBoundaries]), "rfPzYw==",
				"a CRC32 of a part must not be answered as its SHA256")
		})
	}
}

// foldChunks puts chunks into one manifest chunk, as a large object has them.
func foldChunks(t *testing.T, volume *fakeVolumeServer, chunks []*filer_pb.FileChunk) *filer_pb.FileChunk {
	t.Helper()
	held := make([]*filer_pb.FileChunk, 0, len(chunks))
	for _, chunk := range chunks {
		held = append(held, proto.Clone(chunk).(*filer_pb.FileChunk))
	}
	filer_pb.BeforeEntrySerialization(held)
	data, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: held})
	require.NoError(t, err)
	fid := needle.NewFileId(5, uint64(0xa00+chunks[0].Offset), 1).String()
	volume.mu.Lock()
	volume.stored[fid] = data
	for i, chunk := range chunks { // a manifest names its chunks by the canonical fid
		volume.stored[held[i].GetFileIdString()] = volume.stored[chunk.GetFileIdString()]
	}
	volume.mu.Unlock()
	return &filer_pb.FileChunk{FileId: fid, Offset: chunks[0].Offset, Size: filer.TotalSize(chunks) - uint64(chunks[0].Offset), IsChunkManifest: true}
}

// The chunks of an encrypted source carry its keys and IVs, also while a
// manifest holds them. The update in place keeps the manifests.
func TestCopyObjectChecksumAlgorithmOfManifestSource(t *testing.T) {
	for _, folded := range []int{1, 2} {
		for _, destination := range []string{"copy", "obj"} {
			t.Run(fmt.Sprintf("%d of 2 chunks to %s", folded, destination), func(t *testing.T) {
				m := newSSES3MultipartTest(t)
				data := m.multipartObject("obj", false, false)
				source := m.entry("/buckets/b/obj")
				require.Len(t, source.Chunks, 2)
				manifest := foldChunks(t, m.volume, source.Chunks[:folded])
				m.filer.mu.Lock()
				source.Chunks = append([]*filer_pb.FileChunk{manifest}, source.Chunks[folded:]...)
				m.filer.mu.Unlock()
				m.settled[manifest.FileId] = true

				w := copyWithHeaders(m.s3a, "obj", destination, map[string]string{
					s3_constants.AmzChecksumAlgorithm:    "SHA256",
					s3_constants.AmzServerSideEncryption: s3_constants.SSEAlgorithmAES256,
					s3_constants.AmzUserMetaDirective:    DirectiveReplace,
				})
				m.settleUploads()
				stored := m.entry("/buckets/b/" + destination)
				requireCopyChecksum(t, w, stored, s3_constants.AmzChecksumSHA256, sha256Base64(data))
				require.Equal(t, destination == "obj", filer.HasChunkManifest(stored.Chunks))
				require.True(t, bytes.Equal(data, m.get(destination, "").Body.Bytes()))
			})
		}
	}
}

func TestReadCopySourceResolvesManifests(t *testing.T) {
	src := newSSEKMSCopySource(t)
	keyPair := GenerateTestSSECKey(1)
	customerKey := &SSECustomerKey{Algorithm: s3_constants.SSEAlgorithmAES256, Key: keyPair.Key, KeyMD5: keyPair.KeyMD5}
	data := randomBytes(t, 350)

	ssec1, iv := src.ssecPart(data[:200], 0, 64, customerKey)
	ssec2, _ := src.ssecPart(data[200:], 200, 64, customerKey)
	kms1, key := src.encryptPart(data[:200], 0, 64)
	kms2, _ := src.encryptPart(data[200:], 200, 64)
	kmsEntry := sseKMSSourceEntry(len(data), append(kms1, kms2...))
	var err error
	kmsEntry.Extended[s3_constants.SeaweedFSSSEKMSKey], err = SerializeSSEKMSMetadata(key)
	require.NoError(t, err)

	for name, source := range map[string]*filer_pb.Entry{
		"SSE-C":   ssecSourceEntry(len(data), append(ssec1, ssec2...), iv, keyPair),
		"SSE-KMS": kmsEntry,
	} {
		t.Run(name, func(t *testing.T) {
			manifest := foldChunks(t, src.volume, source.Chunks)
			source.Chunks = []*filer_pb.FileChunk{manifest}
			r := httptest.NewRequest(http.MethodPut, "/b/dst", nil)
			SetupTestSSECCopyHeaders(r, keyPair)
			var got bytes.Buffer
			require.NoError(t, src.s3a.readCopySource(r, source, &got))
			require.True(t, bytes.Equal(data, got.Bytes()))
			require.Equal(t, []*filer_pb.FileChunk{manifest}, source.Chunks)
		})
	}
}

func TestCopyObjectChecksumAlgorithmOfInlineSource(t *testing.T) {
	for _, versioning := range []string{"", s3_constants.VersioningEnabled, s3_constants.VersioningSuspended} {
		for name, tt := range map[string]struct {
			content string
			size    uint64
			want    string
		}{
			"data":  {"data", 4, "data"},
			"empty": {"", 0, ""},
			"grown": {"data", 6, "data\x00\x00"},
			"holes": {"", 3, "\x00\x00\x00"},
		} {
			t.Run(versioning+" "+name, func(t *testing.T) {
				s3a, filer, _ := routedNotificationServer(t, "")
				s3a.bucketConfigCache.Set("dst", &BucketConfig{Name: "dst", Versioning: versioning, Ownership: s3_constants.OwnershipObjectWriter})
				filer.mu.Lock()
				filer.entries["/buckets/b/k"] = &filer_pb.Entry{Name: "k", Content: []byte(tt.content), Attributes: &filer_pb.FuseAttributes{FileSize: tt.size}}
				filer.mu.Unlock()

				r := mux.SetURLVars(httptest.NewRequest(http.MethodPut, "/dst/k", nil), map[string]string{"bucket": "dst", "object": "k"})
				r.Header.Set("X-Amz-Copy-Source", "/b/k")
				r.Header.Set(s3_constants.AmzChecksumAlgorithm, "sha256")
				w := httptest.NewRecorder()
				s3a.CopyObjectHandler(w, r)

				path := "/buckets/dst/k"
				if id := w.Header().Get("x-amz-version-id"); id != "" {
					path = "/buckets/dst/k" + s3_constants.VersionsFolder + "/" + s3a.getVersionFileName(id)
				}
				filer.mu.Lock()
				defer filer.mu.Unlock()
				require.NotNil(t, filer.entries[path], "%s: %s", path, w.Body)
				requireCopyChecksum(t, w, filer.entries[path], s3_constants.AmzChecksumSHA256, sha256Base64([]byte(tt.want)))
				filer.mu.Unlock()
				w = copyWithHeaders(s3a, "k", "k", map[string]string{s3_constants.AmzChecksumAlgorithm: "SHA256", s3_constants.AmzUserMetaDirective: DirectiveReplace})
				filer.mu.Lock()
				requireCopyChecksum(t, w, filer.entries["/buckets/b/k"], s3_constants.AmzChecksumSHA256, sha256Base64([]byte(tt.want)))
			})
		}
	}
}

// The filer can drop the cached data of a remote object between the two reads
// of a self-copy. What is left has a size, but its data is not zeros.
func TestCopyObjectChecksumAlgorithmOfEvictedRemoteSource(t *testing.T) {
	for _, evicted := range []bool{false, true} {
		t.Run(fmt.Sprintf("evicted=%v", evicted), func(t *testing.T) {
			s3a, filer, _ := routedNotificationServer(t, "")
			fid := needle.NewFileId(5, 0xb00, 1).String()
			filer.volume.mu.Lock()
			filer.volume.stored[fid] = []byte("data")
			filer.volume.mu.Unlock()
			remoteOnly := &filer_pb.Entry{Name: "k", Attributes: &filer_pb.FuseAttributes{FileSize: 4},
				RemoteEntry: &filer_pb.RemoteEntry{RemoteSize: 4, RemoteETag: "r", RemoteMtime: 1}}
			filer.mu.Lock()
			filer.entries["/buckets/b/k"] = remoteOnly
			filer.mu.Unlock()
			oldFill := copyRemoteFill
			t.Cleanup(func() { copyRemoteFill = oldFill })
			copyRemoteFill = func(_ *S3ApiServer, _ context.Context, source *filer_pb.Entry, _, _, _ string) *filer_pb.Entry {
				filled := proto.Clone(source).(*filer_pb.Entry)
				filled.Chunks = []*filer_pb.FileChunk{{FileId: fid, Size: 4}}
				if !evicted {
					filer.mu.Lock()
					filer.entries["/buckets/b/k"] = proto.Clone(filled).(*filer_pb.Entry)
					filer.mu.Unlock()
				}
				return filled
			}

			w := copyWithHeaders(s3a, "k", "k", map[string]string{s3_constants.AmzChecksumAlgorithm: "SHA256", s3_constants.AmzUserMetaDirective: DirectiveReplace})
			filer.mu.Lock()
			defer filer.mu.Unlock()
			if evicted {
				require.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
				require.True(t, proto.Equal(remoteOnly, filer.entries["/buckets/b/k"]))
				return
			}
			requireCopyChecksum(t, w, filer.entries["/buckets/b/k"], s3_constants.AmzChecksumSHA256, sha256Base64([]byte("data")))
		})
	}
}

func TestCopyObjectChecksumAlgorithmOfDirectoryMarker(t *testing.T) {
	s3a, filer, _ := routedNotificationServer(t, "")
	w := httptest.NewRecorder()
	s3a.PutObjectHandler(w, objectRequest(http.MethodPut, "dir/", "", "data"))
	require.Equal(t, http.StatusOK, w.Code, w.Body)

	for _, destination := range []string{"dir/", "copy/", "file"} {
		w := copyWithHeaders(s3a, "dir/", destination, map[string]string{
			s3_constants.AmzChecksumAlgorithm: "SHA256", s3_constants.AmzUserMetaDirective: DirectiveReplace})
		filer.mu.Lock()
		stored := filer.entries["/buckets/b/"+strings.TrimSuffix(destination, "/")]
		filer.mu.Unlock()
		requireCopyChecksum(t, w, stored, s3_constants.AmzChecksumSHA256, sha256Base64([]byte("data")))
	}
}

// The data is read only for a checksum that is not stored yet, and a source
// that cannot be read fails the copy before anything is written.
func TestCopyObjectChecksumAlgorithmReadsSource(t *testing.T) {
	for _, stored := range []bool{true, false} {
		s3a, filer, calls := keepAliveCopyServer(t, 1<<40, "", func() error { return nil })
		if stored {
			filer.entries["/buckets/"+keepAliveSrc+"/"+keepAliveObject].Extended = map[string][]byte{
				s3_constants.ExtChecksumAlgorithm: []byte(s3_constants.AmzChecksumCRC32),
				s3_constants.ExtChecksumValue:     []byte("rfPzYw=="),
				s3_constants.ExtChecksumType:      []byte(s3_constants.ChecksumTypeFullObject),
			}
		}
		filer.volume = startFakeVolumeServer(t) // without the chunk of the source
		r := copyObjectRequest("/" + keepAliveSrc + "/" + keepAliveObject)
		r.Header.Set(s3_constants.AmzChecksumAlgorithm, "CRC32")
		w := httptest.NewRecorder()
		s3a.CopyObjectHandler(w, r)
		copied := filer.entries["/buckets/"+keepAliveDst+"/"+keepAliveObject]
		if stored {
			requireCopyChecksum(t, w, copied, s3_constants.AmzChecksumCRC32, "rfPzYw==")
			continue
		}
		require.Equal(t, http.StatusInternalServerError, w.Code, w.Body)
		require.Nil(t, copied)
		require.Zero(t, calls.Load())
	}
}

// A checksum that takes long to compute keeps the connection of an update in
// place alive, as a copy that moves the data does.
func TestCopyObjectChecksumAlgorithmKeepsSelfCopyAlive(t *testing.T) {
	m := newSSES3MultipartTest(t)
	oldDelay, oldInterval := copyKeepAliveDelay, copyKeepAliveInterval
	t.Cleanup(func() { copyKeepAliveDelay, copyKeepAliveInterval = oldDelay, oldInterval })
	copyKeepAliveDelay, copyKeepAliveInterval = 0, time.Millisecond
	data := m.multipartObject("obj", false, false)
	w := copyWithHeaders(m.s3a, "obj", "obj", map[string]string{s3_constants.AmzChecksumAlgorithm: "SHA256",
		s3_constants.AmzServerSideEncryption: s3_constants.SSEAlgorithmAES256, s3_constants.AmzUserMetaDirective: DirectiveReplace})
	require.Contains(t, keptAliveBody(t, w), "<ChecksumSHA256>"+sha256Base64(data)+"</ChecksumSHA256>")
}

// The object may be replaced by one without the checksum before it is updated.
func TestCopyObjectChecksumAlgorithmKeepsReplacedSelfCopyAlive(t *testing.T) {
	m := newSSES3MultipartTest(t)
	oldDelay, oldInterval := copyKeepAliveDelay, copyKeepAliveInterval
	t.Cleanup(func() { copyKeepAliveDelay, copyKeepAliveInterval = oldDelay, oldInterval })
	copyKeepAliveDelay, copyKeepAliveInterval = 0, time.Millisecond
	m.multipartObject("obj", false, false)
	withChecksum := m.entry("/buckets/b/obj")
	data := m.multipartObject("new", false, false)
	replaced := proto.Clone(m.entry("/buckets/b/new")).(*filer_pb.Entry)
	replaced.Name = "obj"
	withChecksum.Extended[s3_constants.ExtChecksumAlgorithm] = []byte(s3_constants.AmzChecksumSHA256)
	withChecksum.Extended[s3_constants.ExtChecksumValue] = []byte(sha256Base64([]byte("before")))
	withChecksum.Extended[s3_constants.ExtChecksumType] = []byte(s3_constants.ChecksumTypeFullObject)

	lookups, replaceAt := 0, 0
	m.filer.beforeLookup = func(key string) {
		if key != "/buckets/b/obj" {
			return
		}
		if lookups++; lookups == replaceAt {
			m.filer.entries[key] = replaced
		}
	}
	update := func() *httptest.ResponseRecorder {
		m.filer.mu.Lock()
		m.filer.entries["/buckets/b/obj"] = proto.Clone(withChecksum).(*filer_pb.Entry)
		lookups = 0
		m.filer.mu.Unlock()
		return copyWithHeaders(m.s3a, "obj", "obj", map[string]string{s3_constants.AmzChecksumAlgorithm: "SHA256",
			s3_constants.AmzServerSideEncryption: s3_constants.SSEAlgorithmAES256, s3_constants.AmzUserMetaDirective: DirectiveReplace})
	}
	require.Equal(t, http.StatusOK, update().Code)
	replaceAt = lookups // the last one reads what the update is based on
	m.volume.beforeRead = func(string) { time.Sleep(20 * time.Millisecond) }
	require.Contains(t, keptAliveBody(t, update()), "<ChecksumSHA256>"+sha256Base64(data)+"</ChecksumSHA256>")
}

func TestCopyObjectRefusesChecksumAlgorithm(t *testing.T) {
	s3a, filer, _ := routedNotificationServer(t, "")
	filer.mu.Lock()
	filer.entries["/buckets/b/k"] = &filer_pb.Entry{Name: "k", Content: []byte("data"), Attributes: &filer_pb.FuseAttributes{FileSize: 4}}
	filer.mu.Unlock()
	w := copyWithHeaders(s3a, "k", "copy", map[string]string{s3_constants.AmzChecksumAlgorithm: "CRC7"})
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body)

	setFIPS140Enforced(t, true)
	w = copyWithHeaders(s3a, "k", "copy", map[string]string{s3_constants.AmzChecksumAlgorithm: "SHA1"})
	require.Equal(t, http.StatusNotImplemented, w.Code, w.Body)
}
