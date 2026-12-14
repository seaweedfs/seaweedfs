package s3api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const dirKeyTagSet = "<Tagging><TagSet><Tag><Key>k</Key><Value>dirkey</Value></Tag></TagSet></Tagging>"

func taggingInBucketB(s3a *S3ApiServer, method, object, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, "/b/"+object+"?tagging", strings.NewReader(body))
	req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": object})
	rr := httptest.NewRecorder()
	switch method {
	case http.MethodGet:
		s3a.GetObjectTaggingHandler(rr, req)
	case http.MethodPut:
		s3a.PutObjectTaggingHandler(rr, req)
	case http.MethodDelete:
		s3a.DeleteObjectTaggingHandler(rr, req)
	}
	return rr
}

// taggedMarker is the marker "m/" with a tag, kept on the directory m.
func taggedMarker() *filer_pb.Entry {
	return &filer_pb.Entry{Name: "m", IsDirectory: true,
		Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755), Mime: "application/x-directory"},
		Extended:   map[string][]byte{S3TAG_PREFIX + "owner": []byte("m")}}
}

// nestedDirectory is a directory named like its parent, such as m/m, which
// keys under "m/m/" are kept in.
func nestedDirectory(name string) *filer_pb.Entry {
	return &filer_pb.Entry{Name: name, IsDirectory: true,
		Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0700)},
		Extended:   map[string][]byte{S3TAG_PREFIX + "owner": []byte(name + "/" + name)}}
}

func withTag(entry *filer_pb.Entry, owner string) *filer_pb.Entry {
	entry.Extended[S3TAG_PREFIX+"owner"] = []byte(owner)
	return entry
}

// The tagging writes of "m/" split the key with its slash kept: the lookup
// joined the empty name back onto m and found the marker, but the update named
// m inside it. A directory m/m was replaced by the marker's entry, tags and all;
// without one the request failed. The marker's own tags never changed.
func TestTagWritesOfDirectoryKeyTagTheMarker(t *testing.T) {
	for _, nested := range []bool{true, false} {
		t.Run(fmt.Sprintf("m/m exists %v", nested), func(t *testing.T) {
			s3a, filer, _ := newHeaderTestServer(t, "")
			filer.mu.Lock()
			filer.entries["/buckets/b/m"] = taggedMarker()
			if nested {
				filer.entries["/buckets/b/m/m"] = nestedDirectory("m")
			}
			filer.mu.Unlock()
			requireNestedUntouched := func() {
				t.Helper()
				filer.mu.Lock()
				defer filer.mu.Unlock()
				stored, ok := filer.entries["/buckets/b/m/m"]
				require.Equal(t, nested, ok, "m/m created")
				if nested {
					require.Equal(t, nestedDirectory("m").String(), stored.String(), "m/m written")
				}
			}

			rr := taggingInBucketB(s3a, http.MethodPut, "m/", dirKeyTagSet)
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			requireNestedUntouched()
			rr = taggingInBucketB(s3a, http.MethodGet, "m/", "")
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			require.Contains(t, rr.Body.String(), "<Key>k</Key><Value>dirkey</Value>")
			require.NotContains(t, rr.Body.String(), "owner")

			rr = taggingInBucketB(s3a, http.MethodDelete, "m/", "")
			require.Equal(t, http.StatusNoContent, rr.Code, rr.Body.String())
			requireNestedUntouched()
			filer.mu.Lock()
			marker := filer.entries["/buckets/b/m"]
			filer.mu.Unlock()
			require.Empty(t, marker.Extended)
			require.Equal(t, "application/x-directory", marker.Attributes.Mime)
		})
	}
}

// Once keys are nested under "p/", the object p is kept on the directory's own
// entry, and so are its tags; tagging of "p/" read and wrote them. "p/" now reads
// as a directory without tags, the way its HEAD answers. Tags written for it are
// refused, as a "p/" marker written there is, and deleting them removes nothing.
func TestTaggingOfDirectoryKeyLeavesTheObjectItsEntryHolds(t *testing.T) {
	for _, tt := range []struct {
		name  string
		entry func() *filer_pb.Entry
	}{
		{name: "prefix object", entry: func() *filer_pb.Entry { return withTag(prefixObjectEntry(), "p") }},
		{name: "file promoted to a directory", entry: func() *filer_pb.Entry {
			entry := promotedFileEntry()
			entry.Extended = map[string][]byte{}
			return withTag(entry, "p")
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s3a, filer, _ := newHeaderTestServer(t, "")
			filer.mu.Lock()
			filer.entries["/buckets/b/p"] = tt.entry()
			filer.entries["/buckets/b/p/p"] = nestedDirectory("p")
			filer.mu.Unlock()

			rr := taggingInBucketB(s3a, http.MethodGet, "p/", "")
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			require.NotContains(t, rr.Body.String(), "<Tag>")

			rr = taggingInBucketB(s3a, http.MethodPut, "p/", dirKeyTagSet)
			requireS3Error(t, rr, s3err.ErrExistingObjectIsFile)

			rr = taggingInBucketB(s3a, http.MethodDelete, "p/", "")
			require.Equal(t, http.StatusNoContent, rr.Code, rr.Body.String())

			filer.mu.Lock()
			require.Equal(t, tt.entry().String(), filer.entries["/buckets/b/p"].String(), "the object p changed")
			require.Equal(t, nestedDirectory("p").String(), filer.entries["/buckets/b/p/p"].String(), "p/p written")
			filer.mu.Unlock()

			// The object keeps its tags under its own key.
			rr = taggingInBucketB(s3a, http.MethodGet, "p", "")
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			require.Contains(t, rr.Body.String(), "<Key>owner</Key><Value>p</Value>")
			rr = taggingInBucketB(s3a, http.MethodPut, "p", dirKeyTagSet)
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			rr = taggingInBucketB(s3a, http.MethodGet, "p", "")
			require.Contains(t, rr.Body.String(), "<Key>k</Key><Value>dirkey</Value>")
			rr = taggingInBucketB(s3a, http.MethodDelete, "p", "")
			require.Equal(t, http.StatusNoContent, rr.Code, rr.Body.String())
			rr = taggingInBucketB(s3a, http.MethodGet, "p", "")
			require.NotContains(t, rr.Body.String(), "<Tag>")
		})
	}
}

// A file q holds no key "q/": writes of its tags are NoSuchKey, as the read is.
// They used to rewrite q's tags and store the result as q/q.
func TestTagWritesOfDirectoryKeyOfAFileAreNoSuchKey(t *testing.T) {
	for _, method := range []string{http.MethodPut, http.MethodDelete} {
		t.Run(method, func(t *testing.T) {
			s3a, filer, _ := newHeaderTestServer(t, "")
			filer.mu.Lock()
			filer.entries["/buckets/b/q"] = objectQ()
			filer.mu.Unlock()

			rr := taggingInBucketB(s3a, method, "q/", dirKeyTagSet)

			requireS3Error(t, rr, s3err.ErrNoSuchKey)
			filer.mu.Lock()
			defer filer.mu.Unlock()
			require.Equal(t, objectQ().String(), filer.entries["/buckets/b/q"].String())
			require.NotContains(t, filer.entries, "/buckets/b/q/q")
		})
	}
}

// A key without the slash names no object on a bare directory, so GET of it is
// NoSuchKey; its tagging read and wrote the tags of the marker "m/" instead.
func TestTaggingOfAKeyOverABareDirectoryIsNoSuchKey(t *testing.T) {
	for _, method := range []string{http.MethodGet, http.MethodPut, http.MethodDelete} {
		t.Run(method, func(t *testing.T) {
			s3a, filer, _ := newHeaderTestServer(t, "")
			filer.mu.Lock()
			filer.entries["/buckets/b/m"] = taggedMarker()
			filer.mu.Unlock()

			rr := taggingInBucketB(s3a, method, "m", dirKeyTagSet)

			requireS3Error(t, rr, s3err.ErrNoSuchKey)
			filer.mu.Lock()
			defer filer.mu.Unlock()
			require.Equal(t, taggedMarker().String(), filer.entries["/buckets/b/m"].String())
		})
	}
}

// The marker is read and then written back with its new tags. An object stored
// on the entry in between fails the update's condition: PUT is refused instead of
// putting the marker back over the object, and DELETE finds no tags of "m/" left.
func TestTagWritesOfDirectoryKeyRacingAnObjectWrite(t *testing.T) {
	racing := func() *filer_pb.Entry {
		entry := prefixObjectEntry()
		entry.Name = "m"
		return entry
	}
	for _, tt := range []struct {
		method string
		want   s3err.ErrorCode
	}{
		{method: http.MethodPut, want: s3err.ErrExistingObjectIsFile},
		{method: http.MethodDelete, want: s3err.ErrNone},
	} {
		t.Run(tt.method, func(t *testing.T) {
			s3a, filer, _ := newHeaderTestServer(t, "")
			filer.mu.Lock()
			filer.entries["/buckets/b/m"] = taggedMarker()
			landed := false
			filer.beforeUpdate = func() {
				if !landed {
					landed = true
					filer.entries["/buckets/b/m"] = racing()
				}
			}
			filer.mu.Unlock()

			rr := taggingInBucketB(s3a, tt.method, "m/", dirKeyTagSet)

			if tt.want != s3err.ErrNone {
				requireS3Error(t, rr, tt.want)
			} else {
				require.Equal(t, http.StatusNoContent, rr.Code, rr.Body.String())
			}
			filer.mu.Lock()
			defer filer.mu.Unlock()
			require.True(t, landed)
			require.Equal(t, racing().String(), filer.entries["/buckets/b/m"].String(), "the object written meanwhile was replaced")
		})
	}
}

// A transactional store fails an update whose entry another write changed while
// it ran, with the FailedPrecondition a failed condition gets too. The marker is
// read again and, still a marker, gets its tags: PUT is not refused and DELETE
// does not answer 204 with the tags left in place.
func TestTagWritesOfDirectoryKeyRereadAChangedMarker(t *testing.T) {
	for _, method := range []string{http.MethodPut, http.MethodDelete} {
		t.Run(method, func(t *testing.T) {
			s3a, filer, _ := newHeaderTestServer(t, "")
			filer.mu.Lock()
			filer.entries["/buckets/b/m"] = taggedMarker()
			updates := 0
			filer.beforeUpdate = func() {
				updates++
				filer.updateErr, filer.updateFailKey = nil, ""
				if updates == 1 {
					filer.entries["/buckets/b/m"].Extended["X-Amz-Meta-Other"] = []byte("written meanwhile")
					filer.updateErr = status.Error(codes.FailedPrecondition, "entry changed during update: /buckets/b/m")
					filer.updateFailKey = "/buckets/b/m"
				}
			}
			filer.mu.Unlock()

			rr := taggingInBucketB(s3a, method, "m/", dirKeyTagSet)

			if method == http.MethodPut {
				require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			} else {
				require.Equal(t, http.StatusNoContent, rr.Code, rr.Body.String())
			}
			filer.mu.Lock()
			defer filer.mu.Unlock()
			require.Equal(t, 2, updates)
			marker := filer.entries["/buckets/b/m"]
			require.Equal(t, "written meanwhile", string(marker.Extended["X-Amz-Meta-Other"]))
			require.NotContains(t, marker.Extended, S3TAG_PREFIX+"owner")
			if method == http.MethodPut {
				require.Equal(t, "dirkey", string(marker.Extended[S3TAG_PREFIX+"k"]))
			}
		})
	}
}
