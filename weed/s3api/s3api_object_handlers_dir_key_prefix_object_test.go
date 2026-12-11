package s3api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// prefixObjectEntry is the object "p" stored on the directory entry that the
// keys under "p/" live in, the way the filer keeps it once p/child is written.
func prefixObjectEntry() *filer_pb.Entry {
	return &filer_pb.Entry{Name: "p", IsDirectory: true, Content: []byte("object p"),
		Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755), FileSize: 8, Mime: "text/plain", Mtime: 1796900000},
		Extended: map[string][]byte{
			s3_constants.SeaweedFSPrefixObject: []byte("true"),
			s3_constants.ExtETagKey:            []byte("5a0c26b4b7c3d1e0c0f0b1f2d1e0a9b8"),
			"X-Amz-Meta-Owner":                 []byte("the object p"),
		}}
}

// promotedFileEntry is a file "p" with its data in chunks, which a write of a
// key under "p/" turned into a directory without marking it.
func promotedFileEntry() *filer_pb.Entry {
	return &filer_pb.Entry{Name: "p", IsDirectory: true,
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,0123456789", Offset: 0, Size: 8}},
		Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755), FileSize: 8}}
}

func putDirKey(s3a *S3ApiServer, object string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPut, "/b/"+object, nil)
	req.ContentLength = 0
	req.Header.Set("Content-Type", "application/x-directory")
	req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": object})
	rr := httptest.NewRecorder()
	s3a.PutObjectHandler(rr, req)
	return rr
}

// A "dir/" marker and the object "dir" are two keys, but once keys are nested
// under "dir/" the filer keeps the object on the directory's own entry. A marker
// PUT replaced that entry and so deleted the object and its data. It is now
// refused, as it is when "dir" is a plain file; markers and bare directories are
// still written over as before, and the write carries the condition that keeps
// an object stored there meanwhile.
func TestPutDirectoryKeyKeepsTheObjectTheEntryHolds(t *testing.T) {
	for _, tt := range []struct {
		name     string
		existing *filer_pb.Entry
		want     s3err.ErrorCode
	}{
		{name: "prefix object", existing: prefixObjectEntry(), want: s3err.ErrExistingObjectIsFile},
		{name: "file promoted to a directory", existing: promotedFileEntry(), want: s3err.ErrExistingObjectIsFile},
		{name: "data kept only remotely", existing: &filer_pb.Entry{Name: "p", IsDirectory: true,
			RemoteEntry: &filer_pb.RemoteEntry{StorageName: "cloud", RemoteSize: 8},
			Attributes:  &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755), FileSize: 8}},
			want: s3err.ErrExistingObjectIsFile},
		{name: "plain file", existing: &filer_pb.Entry{Name: "p", Content: []byte("object p"),
			Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 8}},
			want: s3err.ErrExistingObjectIsFile},
		{name: "marker", existing: &filer_pb.Entry{Name: "p", IsDirectory: true,
			Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755), Mime: "application/x-directory"}},
			want: s3err.ErrNone},
		{name: "bare directory", existing: &filer_pb.Entry{Name: "p", IsDirectory: true,
			Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755)}},
			want: s3err.ErrNone},
		{name: "nothing there", want: s3err.ErrNone},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s3a, filer, _ := newHeaderTestServer(t, "")
			filer.mu.Lock()
			var before string
			if tt.existing != nil {
				filer.entries["/buckets/b/p"] = tt.existing
				before = tt.existing.String()
			}
			filer.mu.Unlock()

			rr := putDirKey(s3a, "p/")

			filer.mu.Lock()
			defer filer.mu.Unlock()
			stored := filer.entries["/buckets/b/p"]
			if tt.want != s3err.ErrNone {
				apiErr := s3err.GetAPIError(tt.want)
				require.Equal(t, apiErr.HTTPStatusCode, rr.Code, rr.Body.String())
				require.Contains(t, rr.Body.String(), "<Code>"+apiErr.Code+"</Code>")
				require.Equal(t, before, stored.String(), "the object the entry holds was changed")
				require.Empty(t, filer.conds, "refused before the create")
				return
			}
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			require.NotNil(t, stored)
			require.True(t, stored.IsDirectory)
			require.Equal(t, "application/x-directory", stored.Attributes.Mime)
			require.Len(t, filer.conds, 1)
			require.True(t, proto.Equal(directoryMarkerCondition(), filer.conds[0]), "condition sent: %v", filer.conds[0])
		})
	}
}

// The entry is checked and then the marker created. An object stored on the
// entry in between fails the create's condition, and the marker is refused
// instead of replacing that object.
func TestPutDirectoryKeyRacingAnObjectWrite(t *testing.T) {
	for _, tt := range []struct {
		name   string
		racing func() *filer_pb.Entry
	}{
		{name: "PUT of the object", racing: prefixObjectEntry},
		{name: "data in chunks", racing: promotedFileEntry},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s3a, filer, _ := newHeaderTestServer(t, "")
			filer.mu.Lock()
			filer.entries["/buckets/b/p"] = &filer_pb.Entry{Name: "p", IsDirectory: true,
				Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755)}}
			landed := false
			filer.beforeCreate = func() {
				if !landed {
					landed = true
					filer.entries["/buckets/b/p"] = tt.racing()
				}
			}
			filer.mu.Unlock()

			rr := putDirKey(s3a, "p/")

			apiErr := s3err.GetAPIError(s3err.ErrExistingObjectIsFile)
			require.Equal(t, apiErr.HTTPStatusCode, rr.Code, rr.Body.String())
			require.Contains(t, rr.Body.String(), "<Code>"+apiErr.Code+"</Code>")
			filer.mu.Lock()
			defer filer.mu.Unlock()
			require.True(t, landed)
			require.Len(t, filer.conds, 1)
			require.Equal(t, tt.racing().String(), filer.entries["/buckets/b/p"].String(), "the object written meanwhile was replaced")
		})
	}
}

// A directory member of an extracted archive is written the way a "dir/" PUT is,
// and so is refused over the object "dir" rather than replacing it; the rest of
// the archive is still extracted.
func TestExtractZipDirectoryMemberKeepsThePrefixObject(t *testing.T) {
	s3a, filerImpl := newExtractTestServer(t)
	filerImpl.entries["/buckets/b/p"] = prefixObjectEntry()

	body := makeZipArchive(t, map[string]string{"p/": "", "p/x.txt": "hello"})
	r := httptest.NewRequest(http.MethodPut, "/b/upload.zip", bytes.NewReader(body))
	r.Header.Set(s3_constants.SeaweedFSExtract, "zip")
	rec := httptest.NewRecorder()
	s3a.extractZipObject(rec, r, "b", "upload.zip", r.Body)

	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var result extractZipResult
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &result))
	require.Equal(t, []string{"p: " + s3err.GetAPIError(s3err.ErrExistingObjectIsFile).Code}, result.Errors)
	require.Len(t, result.Extracted, 1)
	filerImpl.mu.Lock()
	defer filerImpl.mu.Unlock()
	require.Equal(t, prefixObjectEntry().String(), filerImpl.entries["/buckets/b/p"].String(), "the object the entry holds was changed")
	require.Contains(t, filerImpl.entries, "/buckets/b/p/x.txt")
}
