package s3api

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3notification"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// s3fs keeps a directory's mode, owner and times as user metadata on its "dir/"
// marker, the way it does for files. These are the headers its mkdir sends.
var s3fsDirectoryHeaders = map[string]string{
	"Content-Type":     "application/x-directory",
	"X-Amz-Meta-Mode":  "16877", // S_IFDIR | 0755
	"X-Amz-Meta-Uid":   "10001",
	"X-Amz-Meta-Gid":   "10001",
	"X-Amz-Meta-Mtime": "1796959665",
	"Cache-Control":    "no-cache",
}

func putDirectoryMarker(t *testing.T, s3a *S3ApiServer, object string, headers map[string]string) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPut, "/b/"+object, nil)
	req.ContentLength = 0
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": object})
	rr := httptest.NewRecorder()
	s3a.PutObjectHandler(rr, req)
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
}

func headDirectoryMarker(t *testing.T, s3a *S3ApiServer, object string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodHead, "/b/"+object, nil)
	req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": object})
	rr := httptest.NewRecorder()
	s3a.HeadObjectHandler(rr, req)
	return rr
}

// userMetadata returns a user metadata header of a response whatever case its
// name went out in.
func userMetadata(rr *httptest.ResponseRecorder, name string) []string {
	for k, v := range rr.Header() {
		if strings.EqualFold(k, name) {
			return v
		}
	}
	return nil
}

func copyOntoItself(s3a *S3ApiServer, object string, headers map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPut, "/b/"+object, nil)
	req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": object})
	req.Header.Set("X-Amz-Copy-Source", "/b/"+object)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rr := httptest.NewRecorder()
	s3a.CopyObjectHandler(rr, req)
	return rr
}

// A "dir/" PUT used to drop its user metadata and standard headers, so s3fs
// showed every directory as owned by the mount's user with mode 0750.
func TestPutDirectoryMarkerKeepsUserMetadata(t *testing.T) {
	s3a, filer, _ := newHeaderTestServer(t, "")
	putDirectoryMarker(t, s3a, "dir/", s3fsDirectoryHeaders)

	filer.mu.Lock()
	marker := filer.entries["/buckets/b/dir"]
	filer.mu.Unlock()
	require.NotNil(t, marker, "directory marker not created")
	require.True(t, marker.IsDirectory)
	for _, k := range []string{"X-Amz-Meta-Mode", "X-Amz-Meta-Uid", "X-Amz-Meta-Gid", "X-Amz-Meta-Mtime", "Cache-Control"} {
		require.Equal(t, s3fsDirectoryHeaders[k], string(marker.Extended[k]), "stored %s", k)
	}

	rr := headDirectoryMarker(t, s3a, "dir/")
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	require.Equal(t, "application/x-directory", rr.Header().Get("Content-Type"))
	require.Equal(t, []string{"16877"}, userMetadata(rr, "x-amz-meta-mode"))
	require.Equal(t, []string{"10001"}, userMetadata(rr, "x-amz-meta-uid"))
	require.Equal(t, []string{"10001"}, userMetadata(rr, "x-amz-meta-gid"))
	require.Equal(t, "no-cache", rr.Header().Get("Cache-Control"))
}

// s3fs changes a directory's mode, owner and times by copying its "dir/" marker
// onto itself with the REPLACE directive. That copy used to fail with NoSuchKey,
// so chmod, chown and touch on a directory failed with ENOENT.
func TestCopyDirectoryMarkerOntoItselfReplacesMetadata(t *testing.T) {
	s3a, filer, _ := newHeaderTestServer(t, "")
	putDirectoryMarker(t, s3a, "a/dir/", s3fsDirectoryHeaders)
	filer.mu.Lock()
	filer.entries["/buckets/b/a/dir/child"] = &filer_pb.Entry{Name: "child", Content: []byte("child data"),
		Attributes: &filer_pb.FuseAttributes{FileSize: 10}}
	before := cloneProtoEntry(filer.entries["/buckets/b/a/dir"])
	filer.mu.Unlock()

	rr := copyOntoItself(s3a, "a/dir/", map[string]string{
		s3_constants.AmzUserMetaDirective: DirectiveReplace,
		"Content-Type":                    "application/x-directory",
		"X-Amz-Meta-Mode":                 "16832", // chmod 0700
		"X-Amz-Meta-Uid":                  "10002", // chown 10002:10003
		"X-Amz-Meta-Gid":                  "10003",
		"X-Amz-Meta-Mtime":                "1796960000",
	})
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	require.Contains(t, rr.Body.String(), "<CopyObjectResult")

	filer.mu.Lock()
	marker := filer.entries["/buckets/b/a/dir"]
	child := filer.entries["/buckets/b/a/dir/child"]
	filer.mu.Unlock()
	require.NotNil(t, marker)
	require.True(t, marker.IsDirectory, "the marker must stay the directory")
	require.Equal(t, before.Attributes.FileMode, marker.Attributes.FileMode, "the directory keeps its mode")
	require.Equal(t, "application/x-directory", marker.Attributes.Mime)
	require.Equal(t, "16832", string(marker.Extended["X-Amz-Meta-Mode"]))
	require.Equal(t, "10002", string(marker.Extended["X-Amz-Meta-Uid"]))
	require.Equal(t, "10003", string(marker.Extended["X-Amz-Meta-Gid"]))
	require.Equal(t, before.Extended[s3_constants.ExtETagKey], marker.Extended[s3_constants.ExtETagKey])
	require.NotNil(t, child, "the keys under the directory must stay")
	require.Equal(t, []byte("child data"), child.Content)

	head := headDirectoryMarker(t, s3a, "a/dir/")
	require.Equal(t, http.StatusOK, head.Code)
	require.Equal(t, []string{"16832"}, userMetadata(head, "x-amz-meta-mode"))
	require.Equal(t, []string{"10002"}, userMetadata(head, "x-amz-meta-uid"))
	// setEtag writes the header under its literal name "ETag".
	require.Equal(t, []string{head.Header().Get("ETag")}, rr.Header()["ETag"])
}

// A directory nothing marked (made by a mount, or by a write under it) answers
// HEAD "dir/", so a copy onto itself takes the metadata too, as s3fs's chmod of
// such a directory expects.
func TestCopyImplicitDirectoryOntoItselfStoresMetadata(t *testing.T) {
	s3a, filer, _ := newHeaderTestServer(t, "")
	filer.mu.Lock()
	filer.entries["/buckets/b/implicit"] = &filer_pb.Entry{Name: "implicit", IsDirectory: true,
		Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755)}}
	filer.mu.Unlock()

	rr := copyOntoItself(s3a, "implicit/", map[string]string{
		s3_constants.AmzUserMetaDirective: DirectiveReplace,
		"Content-Type":                    "application/x-directory",
		"X-Amz-Meta-Mode":                 "16841", // 0711
	})
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())

	head := headDirectoryMarker(t, s3a, "implicit/")
	require.Equal(t, http.StatusOK, head.Code)
	require.Equal(t, []string{"16841"}, userMetadata(head, "x-amz-meta-mode"))
	require.Equal(t, "application/x-directory", head.Header().Get("Content-Type"))
}

func TestCopyDirectoryMarkerOntoItselfRefusals(t *testing.T) {
	for _, tt := range []struct {
		name    string
		setup   func(entries map[string]*filer_pb.Entry)
		headers map[string]string
		want    s3err.ErrorCode
	}{
		{
			name: "no marker there",
			headers: map[string]string{s3_constants.AmzUserMetaDirective: DirectiveReplace,
				"X-Amz-Meta-Mode": "16832"},
			want: s3err.ErrNoSuchKey,
		},
		{
			name: "a file holds the key without the slash",
			setup: func(entries map[string]*filer_pb.Entry) {
				entries["/buckets/b/dir"] = &filer_pb.Entry{Name: "dir", Content: []byte("data"),
					Attributes: &filer_pb.FuseAttributes{FileSize: 4}}
			},
			headers: map[string]string{s3_constants.AmzUserMetaDirective: DirectiveReplace,
				"X-Amz-Meta-Mode": "16832"},
			want: s3err.ErrNoSuchKey,
		},
		{
			name: "a prefix object's data belongs to the key without the slash",
			setup: func(entries map[string]*filer_pb.Entry) {
				entries["/buckets/b/dir"] = &filer_pb.Entry{Name: "dir", IsDirectory: true, Content: []byte("data"),
					Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755), FileSize: 4},
					Extended:   map[string][]byte{s3_constants.SeaweedFSPrefixObject: []byte("true")}}
			},
			headers: map[string]string{s3_constants.AmzUserMetaDirective: DirectiveReplace,
				"X-Amz-Meta-Mode": "16832"},
			want: s3err.ErrNoSuchKey,
		},
		{
			name: "a file promoted to a directory keeps its chunks for the key without the slash",
			setup: func(entries map[string]*filer_pb.Entry) {
				entries["/buckets/b/dir"] = &filer_pb.Entry{Name: "dir", IsDirectory: true,
					Chunks:     []*filer_pb.FileChunk{{FileId: "3,0123456789", Offset: 0, Size: 4}},
					Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755), FileSize: 4, Mime: "text/plain"},
					Extended:   map[string][]byte{"X-Amz-Meta-Owner": []byte("the object dir")}}
			},
			headers: map[string]string{s3_constants.AmzUserMetaDirective: DirectiveReplace,
				"X-Amz-Meta-Owner": "changed via dir/"},
			want: s3err.ErrNoSuchKey,
		},
		{
			name: "copy that changes nothing",
			setup: func(entries map[string]*filer_pb.Entry) {
				entries["/buckets/b/dir"] = &filer_pb.Entry{Name: "dir", IsDirectory: true,
					Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755), Mime: "application/x-directory"}}
			},
			headers: map[string]string{"X-Amz-Meta-Mode": "16832"},
			want:    s3err.ErrInvalidCopyDest,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s3a, filer, _ := newHeaderTestServer(t, "")
			filer.mu.Lock()
			if tt.setup != nil {
				tt.setup(filer.entries)
			}
			before := map[string]*filer_pb.Entry{}
			for k, v := range filer.entries {
				before[k] = cloneProtoEntry(v)
			}
			filer.mu.Unlock()

			rr := copyOntoItself(s3a, "dir/", tt.headers)

			apiErr := s3err.GetAPIError(tt.want)
			require.Equal(t, apiErr.HTTPStatusCode, rr.Code, rr.Body.String())
			require.Contains(t, rr.Body.String(), "<Code>"+apiErr.Code+"</Code>")
			filer.mu.Lock()
			defer filer.mu.Unlock()
			require.Equal(t, len(before), len(filer.entries))
			for k, v := range before {
				require.Equal(t, v.String(), filer.entries[k].String(), "entry %s changed", k)
			}
		})
	}
}

// casUpdateFiler answers an update the way the filer does: NotFound for a
// missing entry, FailedPrecondition when its IF_ENTRY_EQUAL condition does not
// hold. A test can change the entry right before the first update lands, as a
// writer under another key would, or have the first update commit and still
// answer FailedPrecondition, as a retry after a lost reply sees it.
type casUpdateFiler struct {
	*ambiguousPutFiler
	beforeFirstUpdate func(entries map[string]*filer_pb.Entry)
	beforeEveryUpdate func(entries map[string]*filer_pb.Entry)
	commitFirstUpdate bool
	stamp             int64
	updates           int
}

func (f *casUpdateFiler) UpdateEntry(ctx context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	f.mu.Lock()
	f.updates++
	first := f.updates == 1
	if first && f.beforeFirstUpdate != nil {
		f.beforeFirstUpdate(f.entries)
	}
	if f.beforeEveryUpdate != nil {
		f.beforeEveryUpdate(f.entries)
	}
	current := f.entries[req.Directory+"/"+req.Entry.Name]
	satisfied := putConditionSatisfied(req.Condition, current)
	f.mu.Unlock()
	if current == nil {
		return nil, status.Error(codes.NotFound, "not found")
	}
	if !satisfied {
		return nil, status.Error(codes.FailedPrecondition, "precondition failed")
	}
	resp, err := f.ambiguousPutFiler.UpdateEntry(ctx, req)
	if first && f.commitFirstUpdate {
		return nil, status.Error(codes.FailedPrecondition, "precondition failed")
	}
	if resp != nil {
		resp.LogTsNs = f.stamp
	}
	return resp, err
}

func newCASDirMarkerServer(t *testing.T) (*S3ApiServer, *casUpdateFiler) {
	t.Helper()
	return newCASDirMarkerServerWith(t, &BucketConfig{Name: "b"})
}

func newCASDirMarkerServerWith(t *testing.T, bucket *BucketConfig) (*S3ApiServer, *casUpdateFiler) {
	t.Helper()
	util_http.InitGlobalHttpClient()
	filer := &casUpdateFiler{ambiguousPutFiler: &ambiguousPutFiler{volume: startFakeVolumeServer(t), apply: true, entries: map[string]*filer_pb.Entry{}}}
	s3a := newPutTestServer(t, startFakeFiler(t, filer))
	s3a.iam = &IdentityAccessManagement{}
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("b", bucket)
	return s3a, filer
}

// The marker is read, changed and written back. A write that lands in between
// fails the update's condition, and the copy is made again from what is there.
func TestCopyDirectoryMarkerOntoItselfRetriesOnAConcurrentChange(t *testing.T) {
	s3a, filer := newCASDirMarkerServer(t)
	putDirectoryMarker(t, s3a, "dir/", s3fsDirectoryHeaders)
	filer.beforeFirstUpdate = func(entries map[string]*filer_pb.Entry) {
		entries["/buckets/b/dir"].Extended["X-Amz-Meta-Uid"] = []byte("20000") // another client's chown
	}

	rr := copyOntoItself(s3a, "dir/", map[string]string{
		s3_constants.AmzUserMetaDirective: DirectiveReplace,
		"Content-Type":                    "application/x-directory",
		"X-Amz-Meta-Mode":                 "16832",
		"X-Amz-Meta-Uid":                  "10002",
	})
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())

	filer.mu.Lock()
	defer filer.mu.Unlock()
	require.Equal(t, 2, filer.updates, "the update must be made again after the conflict")
	marker := filer.entries["/buckets/b/dir"]
	require.Equal(t, "16832", string(marker.Extended["X-Amz-Meta-Mode"]))
	require.Equal(t, "10002", string(marker.Extended["X-Amz-Meta-Uid"]))
}

// An object written to "dir" while the copy runs turns the directory into a
// prefix object, whose data belongs to "dir". The copy must not write back the
// directory it read, which would drop that object.
func TestCopyDirectoryMarkerOntoItselfLeavesAPrefixObjectWrittenMeanwhile(t *testing.T) {
	s3a, filer := newCASDirMarkerServer(t)
	putDirectoryMarker(t, s3a, "dir/", s3fsDirectoryHeaders)
	filer.beforeFirstUpdate = func(entries map[string]*filer_pb.Entry) {
		dir := entries["/buckets/b/dir"]
		dir.Content = []byte("object dir")
		dir.Attributes.FileSize = uint64(len(dir.Content))
		dir.Extended[s3_constants.SeaweedFSPrefixObject] = []byte("true")
	}

	rr := copyOntoItself(s3a, "dir/", map[string]string{
		s3_constants.AmzUserMetaDirective: DirectiveReplace,
		"X-Amz-Meta-Mode":                 "16832",
	})
	apiErr := s3err.GetAPIError(s3err.ErrNoSuchKey)
	require.Equal(t, apiErr.HTTPStatusCode, rr.Code, rr.Body.String())

	filer.mu.Lock()
	defer filer.mu.Unlock()
	require.Equal(t, 1, filer.updates, "only the update that lost the race may be sent")
	dir := filer.entries["/buckets/b/dir"]
	require.True(t, dir.IsPrefixObject())
	require.Equal(t, []byte("object dir"), dir.Content)
	require.Equal(t, "16877", string(dir.Extended["X-Amz-Meta-Mode"]))
}

// A marker deleted while the copy runs stays deleted: the update never creates
// the entry.
func TestCopyDirectoryMarkerOntoItselfAfterTheMarkerIsDeleted(t *testing.T) {
	s3a, filer := newCASDirMarkerServer(t)
	putDirectoryMarker(t, s3a, "dir/", s3fsDirectoryHeaders)
	filer.beforeFirstUpdate = func(entries map[string]*filer_pb.Entry) {
		delete(entries, "/buckets/b/dir")
	}

	rr := copyOntoItself(s3a, "dir/", map[string]string{
		s3_constants.AmzUserMetaDirective: DirectiveReplace,
		"X-Amz-Meta-Mode":                 "16832",
	})
	apiErr := s3err.GetAPIError(s3err.ErrNoSuchKey)
	require.Equal(t, apiErr.HTTPStatusCode, rr.Code, rr.Body.String())
	filer.mu.Lock()
	defer filer.mu.Unlock()
	require.Nil(t, filer.entries["/buckets/b/dir"], "the copy brought the deleted marker back")
}

// A copy that only changes the storage class is a change on its first read. A
// retry after a commit whose reply was lost reads the class already changed,
// and must not answer that the copy changes nothing.
func TestCopyDirectoryMarkerOntoItselfStorageClassSurvivesALostReply(t *testing.T) {
	s3a, filer := newCASDirMarkerServer(t)
	putDirectoryMarker(t, s3a, "dir/", s3fsDirectoryHeaders)
	filer.commitFirstUpdate = true

	rr := copyOntoItself(s3a, "dir/", map[string]string{s3_constants.AmzStorageClass: "STANDARD_IA"})
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	filer.mu.Lock()
	defer filer.mu.Unlock()
	require.Equal(t, 2, filer.updates)
	marker := filer.entries["/buckets/b/dir"]
	require.Equal(t, "STANDARD_IA", string(marker.Extended[s3_constants.AmzStorageClass]))
	require.Equal(t, "16877", string(marker.Extended["X-Amz-Meta-Mode"]), "a COPY directive keeps the metadata")
}

// The bucket's default encryption applies when a marker is written. A copy onto
// itself does not rewrite the marker's bytes, so it keeps the stored encryption
// instead of failing: an unencrypted directory stays unencrypted, also when the
// copy asks for encryption itself (s3fs with use_sse does on every copy). A
// marker with bytes is not re-encrypted in place.
func TestCopyDirectoryMarkerOntoItselfUnderBucketDefaultEncryption(t *testing.T) {
	s3a, filer := newCASDirMarkerServerWith(t, &BucketConfig{Name: "b",
		Encryption: &s3_pb.EncryptionConfiguration{SseAlgorithm: "AES256"}})
	filer.mu.Lock()
	filer.entries["/buckets/b/dir"] = &filer_pb.Entry{Name: "dir", IsDirectory: true,
		Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755), Mime: "application/x-directory"}}
	filer.mu.Unlock()

	for _, mode := range []string{"16832", "16841"} {
		headers := map[string]string{
			s3_constants.AmzUserMetaDirective: DirectiveReplace,
			"Content-Type":                    "application/x-directory",
			"X-Amz-Meta-Mode":                 mode,
		}
		if mode == "16841" {
			headers[s3_constants.AmzServerSideEncryption] = "AES256"
		}
		rr := copyOntoItself(s3a, "dir/", headers)
		require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
		filer.mu.Lock()
		marker := filer.entries["/buckets/b/dir"]
		require.Equal(t, mode, string(marker.Extended["X-Amz-Meta-Mode"]))
		for _, h := range directoryMarkerEncryptionHeaders {
			require.NotContains(t, marker.Extended, h, "the marker claims an encryption its bytes do not have")
		}
		filer.mu.Unlock()
	}

	filer.mu.Lock()
	marker := filer.entries["/buckets/b/dir"]
	marker.Content = []byte("plain")
	marker.Attributes.FileSize = uint64(len(marker.Content))
	before := marker.String()
	filer.mu.Unlock()
	rr := copyOntoItself(s3a, "dir/", map[string]string{
		s3_constants.AmzUserMetaDirective:    DirectiveReplace,
		s3_constants.AmzServerSideEncryption: "AES256",
		"X-Amz-Meta-Mode":                    "16832",
	})
	apiErr := s3err.GetAPIError(s3err.ErrNotImplemented)
	require.Equal(t, apiErr.HTTPStatusCode, rr.Code, rr.Body.String())
	filer.mu.Lock()
	defer filer.mu.Unlock()
	require.Equal(t, before, filer.entries["/buckets/b/dir"].String())
}

// The marker is not versioned, so a copy onto itself updates it in place in a
// versioned bucket too. It answered NoSuchKey there, and s3fs could not change a
// directory's mode, owner or times.
func TestCopyDirectoryMarkerOntoItselfInVersionedBucket(t *testing.T) {
	for _, versioning := range []string{s3_constants.VersioningEnabled, s3_constants.VersioningSuspended} {
		t.Run(versioning, func(t *testing.T) {
			s3a, filer := newCASDirMarkerServerWith(t, &BucketConfig{Name: "b", Versioning: versioning})
			filer.mu.Lock()
			filer.entries["/buckets/b/dir"] = &filer_pb.Entry{Name: "dir", IsDirectory: true, Content: []byte("data"),
				Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755), Uid: 1000, Mime: "application/x-directory"},
				Extended:   map[string][]byte{"X-Amz-Meta-Mode": []byte("16877")}}
			filer.mu.Unlock()

			rr := copyOntoItself(s3a, "dir/", map[string]string{
				s3_constants.AmzUserMetaDirective: DirectiveReplace,
				"X-Amz-Meta-Mode":                 "16832",
			})
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			require.Equal(t, "null", rr.Header().Get("x-amz-copy-source-version-id"))
			require.Equal(t, []string{"16832"}, userMetadata(headDirectoryMarker(t, s3a, "dir/"), "x-amz-meta-mode"))
			filer.mu.Lock()
			marker := filer.entries["/buckets/b/dir"]
			require.Len(t, filer.entries, 1, "the copy stored something beside the marker")
			filer.mu.Unlock()
			require.True(t, marker.IsDirectory)
			require.Equal(t, "data", string(marker.Content))
			require.Equal(t, uint32(os.ModeDir|0755), marker.Attributes.FileMode)
			require.EqualValues(t, 1000, marker.Attributes.Uid)

			// Without a change it is refused where the copy of an object is.
			rr = copyOntoItself(s3a, "dir/", nil)
			if versioning == s3_constants.VersioningEnabled {
				require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			} else {
				requireS3Error(t, rr, s3err.ErrInvalidCopyDest)
			}

			requireS3Error(t, copyOntoItself(s3a, "none/", map[string]string{s3_constants.AmzUserMetaDirective: DirectiveReplace}), s3err.ErrNoSuchKey)
		})
	}
}

// A lock on the marker keeps it from a copy onto itself as it does from a PUT,
// whether the lock is on the filer that owns the key or still on the way there.
// Once it has expired, the marker takes the lock of the copy, which here has none.
func TestCopyLockedDirectoryMarkerOntoItself(t *testing.T) {
	marker := func(locked map[string]string) *filer_pb.Entry {
		entry := &filer_pb.Entry{Name: "dir", IsDirectory: true, Extended: map[string][]byte{},
			Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755), Mime: "application/x-directory"}}
		for k, v := range locked {
			entry.Extended[k] = []byte(v)
		}
		return entry
	}
	retention := func(until time.Duration) map[string]string {
		return map[string]string{
			s3_constants.ExtObjectLockModeKey:     s3_constants.RetentionModeCompliance,
			s3_constants.ExtRetentionUntilDateKey: strconv.FormatInt(time.Now().Add(until).Unix(), 10),
		}
	}
	held := map[string]string{s3_constants.ExtLegalHoldKey: s3_constants.LegalHoldOn}
	for name, tc := range map[string]struct {
		onOwner, onOther map[string]string // the locks on the two filers
		refused          bool
	}{
		"legal hold":                       {onOwner: held, onOther: held, refused: true},
		"legal hold, not yet on the owner": {onOther: held, refused: true},
		"retention":                        {onOwner: retention(time.Hour), onOther: retention(time.Hour), refused: true},
		"retention, on the owner only":     {onOwner: retention(time.Hour), refused: true},
		"expired retention":                {onOwner: retention(-time.Hour), onOther: retention(-time.Hour)},
	} {
		t.Run(name, func(t *testing.T) {
			s3a, filer := newCASDirMarkerServerWith(t, &BucketConfig{Name: "b", Versioning: s3_constants.VersioningEnabled,
				ObjectLockConfig: &ObjectLockConfiguration{ObjectLockEnabled: s3_constants.ObjectLockEnabled}})
			filer.mu.Lock()
			lookups := 0
			filer.entries["/buckets/b/dir"] = marker(tc.onOwner)
			filer.beforeLookup = func(key string) {
				// The owner is read for the copy and for the check, then the other filer.
				if key == "/buckets/b/dir" {
					if lookups++; lookups == 3 {
						filer.entries[key] = marker(tc.onOther)
					} else {
						filer.entries[key] = marker(tc.onOwner)
					}
				}
			}
			filer.mu.Unlock()

			rr := copyOntoItself(s3a, "dir/", map[string]string{s3_constants.AmzUserMetaDirective: DirectiveReplace, "X-Amz-Meta-Mode": "16832"})

			filer.mu.Lock()
			defer filer.mu.Unlock()
			if tc.refused {
				requireS3Error(t, rr, s3err.ErrAccessDenied)
				require.Zero(t, filer.updates)
				return
			}
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			stored := filer.entries["/buckets/b/dir"].Extended
			require.Equal(t, "16832", string(stored["X-Amz-Meta-Mode"]))
			require.NotContains(t, stored, s3_constants.ExtObjectLockModeKey)
			require.NotContains(t, stored, s3_constants.ExtRetentionUntilDateKey)
		})
	}
}

// HEAD of "dir/" answers with what the marker stores for readers. A directory
// can also carry keys of a mount, the filer or a remote mount, which are not
// the marker's, a prefix object's metadata belongs to the key without the
// slash, and the directories that hold uploads are not markers.
func TestHeadDirectoryKeyAnswersOnlyWhatTheMarkerStores(t *testing.T) {
	s3a, filer, _ := newHeaderTestServer(t, "")
	filer.mu.Lock()
	filer.entries["/buckets/b/dir"] = &filer_pb.Entry{Name: "dir", IsDirectory: true,
		Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755), Mime: "application/x-directory"},
		Extended: map[string][]byte{
			"X-Amz-Meta-Mode":          []byte("16877"),
			"Cache-Control":            []byte("no-cache"),
			"X-Amz-Tagging-team":       []byte("storage"),
			"xattr-user.note":          []byte("mount"),
			"remote.listing.synced_at": []byte("1796959665"),
			"Seaweed-X-Lock-Required":  []byte("true"),
		}}
	filer.entries["/buckets/b/.uploads/abc"] = &filer_pb.Entry{Name: "abc", IsDirectory: true,
		Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755)},
		Extended:   map[string][]byte{"X-Amz-Meta-Owner": []byte("the upload abc")}}
	filer.entries["/buckets/b/promoted"] = &filer_pb.Entry{Name: "promoted", IsDirectory: true,
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,0123456789", Offset: 0, Size: 4}},
		Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755), FileSize: 4},
		Extended:   map[string][]byte{"X-Amz-Meta-Owner": []byte("the file promoted")}}
	filer.entries["/buckets/b/obj"] = &filer_pb.Entry{Name: "obj", IsDirectory: true, Content: []byte("object obj"),
		Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755), FileSize: 10},
		Extended: map[string][]byte{
			s3_constants.SeaweedFSPrefixObject: []byte("true"),
			"X-Amz-Meta-Owner":                 []byte("the object obj"),
		}}
	filer.mu.Unlock()

	rr := headDirectoryMarker(t, s3a, "dir/")
	require.Equal(t, http.StatusOK, rr.Code)
	require.Equal(t, []string{"16877"}, userMetadata(rr, "x-amz-meta-mode"))
	require.Equal(t, "no-cache", rr.Header().Get("Cache-Control"))
	require.Equal(t, "1", rr.Header().Get(s3_constants.AmzTagCount))
	for _, h := range []string{"xattr-user.note", "remote.listing.synced_at", "Seaweed-X-Lock-Required"} {
		require.Nil(t, userMetadata(rr, h), "HEAD answered the directory's %s", h)
	}

	rr = headDirectoryMarker(t, s3a, ".uploads/abc/")
	require.Nil(t, userMetadata(rr, "x-amz-meta-owner"), "HEAD answered the metadata of a multipart upload")
	rr = headDirectoryMarker(t, s3a, "obj/")
	require.Nil(t, userMetadata(rr, "x-amz-meta-owner"), "HEAD obj/ answered the metadata of the object obj")
	rr = headDirectoryMarker(t, s3a, "promoted/")
	require.Nil(t, userMetadata(rr, "x-amz-meta-owner"), "HEAD promoted/ answered the metadata of the file promoted")
}

// A copy that stores metadata on a directory that had no type gives it the
// marker type, so it is a marker DELETE of "dir/" clears again.
func TestCopyBareDirectoryOntoItselfMakesAMarker(t *testing.T) {
	s3a, filer := newCASDirMarkerServer(t)
	filer.mu.Lock()
	filer.entries["/buckets/b/bare"] = &filer_pb.Entry{Name: "bare", IsDirectory: true,
		Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755)}}
	filer.mu.Unlock()

	rr := copyOntoItself(s3a, "bare/", map[string]string{s3_constants.AmzStorageClass: "STANDARD_IA"})
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	filer.mu.Lock()
	defer filer.mu.Unlock()
	bare := filer.entries["/buckets/b/bare"]
	require.Equal(t, s3_constants.FolderMimeType, bare.Attributes.Mime)
	require.True(t, bare.IsDirectoryKeyObject())
	require.Equal(t, "STANDARD_IA", string(bare.Extended[s3_constants.AmzStorageClass]))
}

// The storage class a copy sets on a marker reads back on HEAD, as an object's
// does.
func TestHeadDirectoryKeyAnswersTheStorageClass(t *testing.T) {
	s3a, _ := newCASDirMarkerServer(t)
	putDirectoryMarker(t, s3a, "dir/", s3fsDirectoryHeaders)
	rr := copyOntoItself(s3a, "dir/", map[string]string{s3_constants.AmzStorageClass: "STANDARD_IA"})
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())

	rr = headDirectoryMarker(t, s3a, "dir/")
	require.Equal(t, "STANDARD_IA", rr.Header().Get(s3_constants.AmzStorageClass))
}

// A REPLACE without a Content-Type gives the marker the type a marker PUT gives
// it. An object's default, binary/octet-stream, makes Hadoop-style clients read
// the directory as an empty file.
func TestCopyDirectoryMarkerOntoItselfReplaceWithoutContentType(t *testing.T) {
	s3a, filer := newCASDirMarkerServer(t)
	putDirectoryMarker(t, s3a, "dir/", s3fsDirectoryHeaders)

	rr := copyOntoItself(s3a, "dir/", map[string]string{
		s3_constants.AmzUserMetaDirective: DirectiveReplace,
		"X-Amz-Meta-Mode":                 "16832",
	})
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	filer.mu.Lock()
	defer filer.mu.Unlock()
	require.Equal(t, s3_constants.FolderMimeType, filer.entries["/buckets/b/dir"].Attributes.Mime)
}

// The keys under .uploads and the .versions folders are the gateway's own; a
// copy onto them keeps the object path and changes nothing there.
func TestCopyReservedDirectoryKeyKeepsTheObjectPath(t *testing.T) {
	s3a, filer := newCASDirMarkerServer(t)
	filer.mu.Lock()
	filer.entries["/buckets/b/.uploads/abc"] = &filer_pb.Entry{Name: "abc", IsDirectory: true,
		Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755)},
		Extended:   map[string][]byte{"X-Amz-Meta-Owner": []byte("the upload abc")}}
	before := filer.entries["/buckets/b/.uploads/abc"].String()
	filer.mu.Unlock()

	copyOntoItself(s3a, ".uploads/abc/", map[string]string{
		s3_constants.AmzUserMetaDirective: DirectiveReplace,
		"X-Amz-Meta-Owner":                "someone else",
	})
	filer.mu.Lock()
	defer filer.mu.Unlock()
	require.Zero(t, filer.updates)
	require.Equal(t, before, filer.entries["/buckets/b/.uploads/abc"].String())
}

// Under steady contention the copy gives up after three reads and answers a
// conflict, leaving the entry as the other writer left it.
func TestCopyDirectoryMarkerOntoItselfGivesUpAfterThreeConflicts(t *testing.T) {
	s3a, filer := newCASDirMarkerServer(t)
	putDirectoryMarker(t, s3a, "dir/", s3fsDirectoryHeaders)
	filer.beforeEveryUpdate = func(entries map[string]*filer_pb.Entry) {
		entries["/buckets/b/dir"].Attributes.Mtime++
	}

	rr := copyOntoItself(s3a, "dir/", map[string]string{
		s3_constants.AmzUserMetaDirective: DirectiveReplace,
		"X-Amz-Meta-Mode":                 "16832",
	})
	apiErr := s3err.GetAPIError(s3err.ErrConditionalRequestConflict)
	require.Equal(t, apiErr.HTTPStatusCode, rr.Code, rr.Body.String())
	filer.mu.Lock()
	defer filer.mu.Unlock()
	require.Equal(t, 3, filer.updates)
	require.Equal(t, "16877", string(filer.entries["/buckets/b/dir"].Extended["X-Amz-Meta-Mode"]))
}

// An SSE-C marker is read with its own key (ValidateCopyEncryption checks the
// copy source's key against the stored one). A marker with no
// bytes of its own keeps its encryption whatever the copy asks for, since there
// is nothing to store another way; one with bytes is not re-encrypted in place,
// and any SSE-C self-copy re-encrypts.
func TestCopySSECDirectoryMarkerOntoItself(t *testing.T) {
	key, wrong := GenerateTestSSECKey(7), GenerateTestSSECKey(8)
	for _, tt := range []struct {
		name           string
		content        []byte
		srcKey, dstKey *TestKeyPair
		want           s3err.ErrorCode
	}{
		{name: "key on both sides", srcKey: key, dstKey: key, want: s3err.ErrNone},
		{name: "key on the source only", srcKey: key, want: s3err.ErrNone},
		{name: "no key", want: s3err.ErrInvalidRequest},
		{name: "another key on the source", srcKey: wrong, dstKey: wrong, want: s3err.ErrAccessDenied},
		{name: "a marker with bytes", content: []byte("sealed"), srcKey: key, dstKey: key, want: s3err.ErrNotImplemented},
		{name: "a marker with bytes, key on the source only", content: []byte("sealed"), srcKey: key, want: s3err.ErrNotImplemented},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s3a, filer := newCASDirMarkerServer(t)
			filer.mu.Lock()
			filer.entries["/buckets/b/dir"] = &filer_pb.Entry{Name: "dir", IsDirectory: true, Content: tt.content,
				Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755), Mime: "application/x-directory",
					FileSize: uint64(len(tt.content))},
				Extended: map[string][]byte{
					s3_constants.AmzServerSideEncryptionCustomerAlgorithm: []byte(s3_constants.SSEAlgorithmAES256),
					s3_constants.AmzServerSideEncryptionCustomerKeyMD5:    []byte(key.KeyMD5),
					"X-Amz-Meta-Mode": []byte("16877"),
				}}
			before := filer.entries["/buckets/b/dir"].String()
			filer.mu.Unlock()

			headers := map[string]string{
				s3_constants.AmzUserMetaDirective: DirectiveReplace,
				"Content-Type":                    "application/x-directory",
				"X-Amz-Meta-Mode":                 "16832",
			}
			if tt.srcKey != nil {
				headers[s3_constants.AmzCopySourceServerSideEncryptionCustomerAlgorithm] = s3_constants.SSEAlgorithmAES256
				headers[s3_constants.AmzCopySourceServerSideEncryptionCustomerKey] = tt.srcKey.KeyB64
				headers[s3_constants.AmzCopySourceServerSideEncryptionCustomerKeyMD5] = tt.srcKey.KeyMD5
			}
			if tt.dstKey != nil {
				headers[s3_constants.AmzServerSideEncryptionCustomerAlgorithm] = s3_constants.SSEAlgorithmAES256
				headers[s3_constants.AmzServerSideEncryptionCustomerKey] = tt.dstKey.KeyB64
				headers[s3_constants.AmzServerSideEncryptionCustomerKeyMD5] = tt.dstKey.KeyMD5
			}
			rr := copyOntoItself(s3a, "dir/", headers)

			filer.mu.Lock()
			defer filer.mu.Unlock()
			marker := filer.entries["/buckets/b/dir"]
			if tt.want != s3err.ErrNone {
				require.Equal(t, s3err.GetAPIError(tt.want).HTTPStatusCode, rr.Code, rr.Body.String())
				require.Equal(t, before, marker.String())
				return
			}
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			require.Equal(t, "16832", string(marker.Extended["X-Amz-Meta-Mode"]))
			require.Equal(t, key.KeyMD5, string(marker.Extended[s3_constants.AmzServerSideEncryptionCustomerKeyMD5]))
			require.Equal(t, key.KeyMD5, rr.Header().Get(s3_constants.AmzServerSideEncryptionCustomerKeyMD5))
			require.Equal(t, s3_constants.SSEAlgorithmAES256, string(marker.Extended[s3_constants.AmzServerSideEncryptionCustomerAlgorithm]))
		})
	}
}

// The copy's notification carries the filer's commit stamp, so the key's events
// are ordered by the filer's clock rather than by the gateway that served each.
func TestCopyDirectoryMarkerOntoItselfEventCarriesTheFilerStamp(t *testing.T) {
	s3a, filer := newCASDirMarkerServer(t)
	publisher := withNotifications(t, s3a, &BucketConfig{})
	putDirectoryMarker(t, s3a, "in/dir/", s3fsDirectoryHeaders)
	filer.stamp = 1796970000123456789

	rr := copyOntoItself(s3a, "in/dir/", map[string]string{
		s3_constants.AmzUserMetaDirective: DirectiveReplace,
		"X-Amz-Meta-Mode":                 "16832",
	})
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	var copies []int64
	for _, m := range publisher.published() {
		if strings.HasSuffix(m.Value.Fields[s3notification.ColumnEventName].GetStringValue(), "ObjectCreated:Copy") {
			copies = append(copies, m.Value.Fields[s3notification.ColumnSequencer].GetInt64Value())
		}
	}
	require.Equal(t, []int64{filer.stamp}, copies)
}

// POST Object stores a "dir/" key where PutObject does: on the directory's own
// entry, not on a file "dir" inside it.
func TestPostObjectStoresADirectoryMarker(t *testing.T) {
	for _, tt := range []struct {
		name       string
		body       []byte
		checksum   string
		contentMd5 string
		refusal    string
	}{
		{name: "empty", body: []byte{}},
		{name: "with bytes", body: []byte("payload"), checksum: "QixqFQ=="},
		{name: "past what a marker holds", body: bytes.Repeat([]byte("x"), maxDirectoryMarkerContentSize+1), refusal: "EntityTooLarge"},
		{name: "another checksum", body: []byte("payload"), checksum: "AAAAAA==", refusal: "BadDigest"},
		{name: "malformed Content-MD5", body: []byte("payload"), contentMd5: "!!!", refusal: "InvalidDigest"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s3a, filer := newPostAclWriterServer(t)
			fields := map[string]string{"success_action_status": "201", "x-amz-meta-mode": "16877"}
			if tt.checksum != "" {
				fields["x-amz-checksum-crc32"] = tt.checksum
			}
			req := newSignedPostRequestWithFile(t, "uploads/dir/", tt.body, fields)
			if tt.contentMd5 != "" {
				req.Header.Set("Content-Md5", tt.contentMd5)
			}
			rr := httptest.NewRecorder()
			s3a.PostPolicyBucketHandler(rr, req)

			filer.mu.Lock()
			defer filer.mu.Unlock()
			bucketDir := "/buckets/" + postAuthzBucket
			require.Nil(t, filer.entries[bucketDir+"/uploads/dir/dir"], "the body must not land below the key")
			marker := filer.entries[bucketDir+"/uploads/dir"]
			if tt.refusal != "" {
				require.Contains(t, rr.Body.String(), "<Code>"+tt.refusal+"</Code>")
				require.Nil(t, marker)
				return
			}
			require.Equal(t, http.StatusCreated, rr.Code, rr.Body.String())
			require.NotNil(t, marker)
			require.True(t, marker.IsDirectory)
			require.Equal(t, string(tt.body), string(marker.Content))
			require.Equal(t, "16877", string(marker.Extended["X-Amz-Meta-Mode"]))
			etag := fmt.Sprintf("%x", md5.Sum(tt.body))
			require.Equal(t, etag, string(marker.Extended[s3_constants.ExtETagKey]))
			require.Contains(t, rr.Body.String(), etag)
			require.Contains(t, rr.Body.String(), "<Key>uploads/dir/</Key>")
			checksumName, checksum := s3_constants.AmzChecksumCRC32, tt.checksum
			if checksum == "" {
				h := getCheckSumWriter(ChecksumAlgorithmCRC64NVMe)
				h.Write(tt.body)
				checksumName, checksum = s3_constants.AmzChecksumCRC64NVME, base64.StdEncoding.EncodeToString(h.Sum(nil))
			}
			require.Equal(t, checksum, rr.Header().Get(checksumName))
			require.Equal(t, s3_constants.ChecksumTypeFullObject, rr.Header().Get(s3_constants.AmzChecksumType))
			require.Equal(t, checksumName, string(marker.Extended[s3_constants.ExtChecksumAlgorithm]))
			require.Equal(t, checksum, string(marker.Extended[s3_constants.ExtChecksumValue]))
		})
	}
}

// The bytes of a marker take the bucket's default encryption, from a PUT and
// from a POST.
func TestDirectoryMarkerTakesTheBucketDefaultEncryption(t *testing.T) {
	aes256 := &s3_pb.EncryptionConfiguration{SseAlgorithm: "AES256"}
	body := []byte("payload")
	check := func(s3a *S3ApiServer, filer *ambiguousPutFiler, bucket string, handler http.HandlerFunc, req *http.Request) {
		rr := httptest.NewRecorder()
		handler(rr, req)
		require.Equal(t, 2, rr.Code/100, "%s: %s", req.Method, rr.Body.String())
		require.Equal(t, "AES256", rr.Header().Get(s3_constants.AmzServerSideEncryption), req.Method)
		h := getCheckSumWriter(ChecksumAlgorithmCRC64NVMe)
		h.Write(body)
		require.Equal(t, base64.StdEncoding.EncodeToString(h.Sum(nil)), rr.Header().Get(s3_constants.AmzChecksumCRC64NVME), "%s answers the checksum of the plain bytes", req.Method)

		filer.mu.Lock()
		marker := filer.entries["/buckets/"+bucket+"/uploads/dir"]
		filer.mu.Unlock()
		require.NotNil(t, marker, req.Method)
		require.NotEqual(t, body, marker.Content, "%s stored the bytes as they came", req.Method)
		plain, code := s3a.decryptDirectoryContent(req, marker, s3a.detectPrimarySSEType(marker))
		require.Equal(t, s3err.ErrNone, code, req.Method)
		require.Equal(t, body, plain, req.Method)
	}

	s3a, filer := newMultipartInitiateSSETestServer(t, aes256)
	put := httptest.NewRequest(http.MethodPut, "/b/uploads/dir/", bytes.NewReader(body))
	check(s3a, filer, "b", s3a.PutObjectHandler, mux.SetURLVars(put, map[string]string{"bucket": "b", "object": "uploads/dir/"}))

	s3a, filer = newPostAclWriterServer(t)
	s3a.bucketConfigCache.Set(postAuthzBucket, &BucketConfig{Name: postAuthzBucket, Encryption: aes256})
	check(s3a, filer, postAuthzBucket, s3a.PostPolicyBucketHandler, newSignedPostRequestWithFile(t, "uploads/dir/", body, nil))
}

// An empty marker takes the bucket's default encryption too, as an empty
// object does.
func TestEmptyDirectoryMarkerTakesTheBucketDefaultEncryption(t *testing.T) {
	aes256 := &s3_pb.EncryptionConfiguration{SseAlgorithm: "AES256"}
	check := func(s3a *S3ApiServer, filer *ambiguousPutFiler, bucket string, handler http.HandlerFunc, req *http.Request) {
		rr := httptest.NewRecorder()
		handler(rr, req)
		require.Equal(t, 2, rr.Code/100, "%s: %s", req.Method, rr.Body.String())
		require.Equal(t, "AES256", rr.Header().Get(s3_constants.AmzServerSideEncryption), req.Method)

		filer.mu.Lock()
		marker := filer.entries["/buckets/"+bucket+"/uploads/dir"]
		filer.mu.Unlock()
		require.NotNil(t, marker, req.Method)
		require.Empty(t, marker.Content, req.Method)
		require.Equal(t, "AES256", string(marker.Extended[s3_constants.AmzServerSideEncryption]), req.Method)
		plain, code := s3a.decryptDirectoryContent(req, marker, s3a.detectPrimarySSEType(marker))
		require.Equal(t, s3err.ErrNone, code, req.Method)
		require.Empty(t, plain, req.Method)
	}

	s3a, filer := newMultipartInitiateSSETestServer(t, aes256)
	put := httptest.NewRequest(http.MethodPut, "/b/uploads/dir/", http.NoBody)
	check(s3a, filer, "b", s3a.PutObjectHandler, mux.SetURLVars(put, map[string]string{"bucket": "b", "object": "uploads/dir/"}))

	s3a, filer = newPostAclWriterServer(t)
	s3a.bucketConfigCache.Set(postAuthzBucket, &BucketConfig{Name: postAuthzBucket, Encryption: aes256})
	check(s3a, filer, postAuthzBucket, s3a.PostPolicyBucketHandler, newSignedPostRequestWithFile(t, "uploads/dir/", []byte{}, nil))
}

// A marker another writer stores while a conditional write waits for the
// object write lock fails the condition, as it does for an object.
func TestDirectoryMarkerChecksItsConditionUnderTheWriteLock(t *testing.T) {
	storeOtherMarker := func(s3a *S3ApiServer, filer *ambiguousPutFiler, bucket string) {
		s3a.newObjectWriteLock = func(string, string) (objectWriteLock, error) {
			filer.mu.Lock()
			filer.entries["/buckets/"+bucket+"/uploads/dir"] = &filer_pb.Entry{
				Name: "dir", IsDirectory: true, Content: []byte("other"),
				Attributes: &filer_pb.FuseAttributes{Mime: "text/plain"},
				Extended:   map[string][]byte{s3_constants.ExtETagKey: []byte("795f3202b17cb6bc3d4b771d8c6c9eaf")},
			}
			filer.mu.Unlock()
			return noopObjectWriteLock{}, nil
		}
	}
	check := func(filer *ambiguousPutFiler, bucket string, handler http.HandlerFunc, req *http.Request) {
		req.Header.Set(s3_constants.IfNoneMatch, "*")
		rr := httptest.NewRecorder()
		handler(rr, req)
		require.Equal(t, http.StatusPreconditionFailed, rr.Code, "%s: %s", req.Method, rr.Body.String())
		filer.mu.Lock()
		defer filer.mu.Unlock()
		require.Equal(t, "other", string(filer.entries["/buckets/"+bucket+"/uploads/dir"].Content), req.Method)
	}

	s3a, filer := newMultipartInitiateSSETestServer(t, nil)
	storeOtherMarker(s3a, filer, "b")
	put := httptest.NewRequest(http.MethodPut, "/b/uploads/dir/", bytes.NewReader([]byte("payload")))
	check(filer, "b", s3a.PutObjectHandler, mux.SetURLVars(put, map[string]string{"bucket": "b", "object": "uploads/dir/"}))

	s3a, filer = newPostAclWriterServer(t)
	storeOtherMarker(s3a, filer, postAuthzBucket)
	check(filer, postAuthzBucket, s3a.PostPolicyBucketHandler, newSignedPostRequestWithFile(t, "uploads/dir/", []byte("payload"), nil))
}

// A GET whose range the marker cannot satisfy answers 416 without the marker's
// stored headers, which would describe a body the error does not have; an
// accepted range answers them.
func TestGetDirectoryMarkerRangeErrorCarriesNoStoredHeaders(t *testing.T) {
	s3a, filer, _ := newHeaderTestServer(t, "")
	filer.mu.Lock()
	filer.entries["/buckets/b/dir"] = &filer_pb.Entry{Name: "dir", IsDirectory: true, Content: []byte("hello"),
		Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755), Mime: "application/x-directory", FileSize: 5},
		Extended:   map[string][]byte{"Content-Encoding": []byte("gzip"), "X-Amz-Meta-Mode": []byte("16877")}}
	filer.mu.Unlock()

	for _, tt := range []struct {
		rng    string
		code   int
		stored bool
	}{
		{"bytes=100-200", http.StatusRequestedRangeNotSatisfiable, false},
		{"bytes=0-1", http.StatusPartialContent, true},
	} {
		req := httptest.NewRequest(http.MethodGet, "/b/dir/", nil)
		req.Header.Set("Range", tt.rng)
		req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": "dir/"})
		rr := httptest.NewRecorder()
		s3a.GetObjectHandler(rr, req)
		require.Equal(t, tt.code, rr.Code, rr.Body.String())
		if tt.stored {
			require.Equal(t, "gzip", rr.Header().Get("Content-Encoding"))
			require.Equal(t, []string{"16877"}, userMetadata(rr, "x-amz-meta-mode"))
			continue
		}
		require.Empty(t, rr.Header().Get("Content-Encoding"), "the range error carries the marker's Content-Encoding")
		require.Nil(t, userMetadata(rr, "x-amz-meta-mode"))
	}
}

// A marker answers the checksum it was stored with on GET and HEAD under
// x-amz-checksum-mode: ENABLED, and not for a range or without the mode.
func TestDirectoryMarkerReadAnswersItsStoredChecksum(t *testing.T) {
	s3a, _, _ := newHeaderTestServer(t, "")
	put := httptest.NewRequest(http.MethodPut, "/b/dir/", strings.NewReader("payload"))
	put.Header.Set(s3_constants.AmzChecksumCRC32, "QixqFQ==")
	put = mux.SetURLVars(put, map[string]string{"bucket": "b", "object": "dir/"})
	rr := httptest.NewRecorder()
	s3a.PutObjectHandler(rr, put)
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())

	for _, tt := range []struct {
		method, mode, rng, want string
	}{
		{http.MethodGet, "ENABLED", "", "QixqFQ=="},
		{http.MethodHead, "ENABLED", "", "QixqFQ=="},
		{http.MethodGet, "", "", ""},
		{http.MethodGet, "ENABLED", "bytes=0-1", ""},
	} {
		req := httptest.NewRequest(tt.method, "/b/dir/", nil)
		if tt.mode != "" {
			req.Header.Set(s3_constants.AmzChecksumMode, tt.mode)
		}
		if tt.rng != "" {
			req.Header.Set("Range", tt.rng)
		}
		req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": "dir/"})
		rr := httptest.NewRecorder()
		if tt.method == http.MethodHead {
			s3a.HeadObjectHandler(rr, req)
		} else {
			s3a.GetObjectHandler(rr, req)
		}
		require.Equal(t, 2, rr.Code/100, "%s %s: %s", tt.method, tt.rng, rr.Body.String())
		require.Equal(t, tt.want, rr.Header().Get(s3_constants.AmzChecksumCRC32), "%s mode=%q range=%q", tt.method, tt.mode, tt.rng)
		if tt.want != "" {
			require.Equal(t, s3_constants.ChecksumTypeFullObject, rr.Header().Get(s3_constants.AmzChecksumType), tt.method)
		}
	}
}
