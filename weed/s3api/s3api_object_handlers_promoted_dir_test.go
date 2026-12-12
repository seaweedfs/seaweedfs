package s3api

import (
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/require"
)

// A file promoted to a directory by a write of a key under it, before promotions
// were marked: promotedFileEntry, its data in chunks and no prefix-object mark.
// Since #10912 a promotion is marked; these tests hold the two alike.

const promotedFid = "3,0123456789"

// markedPromotion is the same object as promotedFileEntry, promoted since.
func markedPromotion() *filer_pb.Entry {
	entry := promotedFileEntry()
	entry.MarkPrefixObject()
	return entry
}

var promotions = []struct {
	name  string
	entry func() *filer_pb.Entry
}{
	{name: "unmarked", entry: promotedFileEntry},
	{name: "marked", entry: markedPromotion},
}

type promotedListPage struct {
	Contents []struct {
		Key  string `xml:"Key"`
		Size int64  `xml:"Size"`
	} `xml:"Contents"`
	CommonPrefixes []struct {
		Prefix string `xml:"Prefix"`
	} `xml:"CommonPrefixes"`
}

func (p promotedListPage) keys() (keys []string) {
	for _, c := range p.Contents {
		keys = append(keys, c.Key)
	}
	return keys
}

func (p promotedListPage) prefixes() (prefixes []string) {
	for _, c := range p.CommonPrefixes {
		prefixes = append(prefixes, c.Prefix)
	}
	return prefixes
}

// The object p lists under the key it was written with. Unmarked, it listed as
// "p/", a key it never had, with the object's size.
func TestListObjectsListsAPromotedFileUnderItsKey(t *testing.T) {
	for _, promotion := range promotions {
		for _, fromStore := range []bool{false, true} {
			t.Run(promotion.name+map[bool]string{false: " directory walk", true: " store read"}[fromStore], func(t *testing.T) {
				s3a := metadataTestServer(t, map[string][]*filer_pb.Entry{
					"/buckets/test":   {promotion.entry(), {Name: "q", Content: []byte("q"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 1}}},
					"/buckets/test/p": {{Name: "x", Content: []byte("x"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 1}}},
				})

				body, _ := listV2(t, s3a, nil, fromStore, url.Values{})
				var page promotedListPage
				require.NoError(t, xml.Unmarshal([]byte(body), &page))
				require.Equal(t, []string{"p", "p/x", "q"}, page.keys(), body)
				require.Equal(t, int64(8), page.Contents[0].Size)

				if !fromStore {
					body, _ = listV2(t, s3a, nil, false, url.Values{"delimiter": {"/"}})
					page = promotedListPage{}
					require.NoError(t, xml.Unmarshal([]byte(body), &page))
					require.Equal(t, []string{"p", "q"}, page.keys(), body)
					require.Equal(t, []string{"p/"}, page.prefixes(), body)
				}
			})
		}
	}
}

// ListObjectVersions lists the object p as the key p, as ListObjectsV2 does.
func TestListObjectVersionsListsAPromotedFileUnderItsKey(t *testing.T) {
	for _, promotion := range promotions {
		t.Run(promotion.name, func(t *testing.T) {
			s3a := metadataTestServer(t, map[string][]*filer_pb.Entry{
				"/buckets/test":   {promotion.entry()},
				"/buckets/test/p": {{Name: "x", Content: []byte("x"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 1}}},
			})
			s3a.bucketConfigCache.Set("test", &BucketConfig{Name: "test", Versioning: s3_constants.VersioningEnabled})

			result, err := s3a.listObjectVersions("test", "", "", "", "", 1000)
			require.NoError(t, err)
			var keys []string
			for _, e := range result.Entries {
				if e.Version != nil {
					keys = append(keys, e.Version.Key)
				}
			}
			require.Equal(t, []string{"p", "p/x"}, keys)
		})
	}
}

func promotedRequest(s3a *S3ApiServer, method, target string, header map[string]string, serve func(*S3ApiServer, http.ResponseWriter, *http.Request)) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, target, nil)
	for k, v := range header {
		req.Header.Set(k, v)
	}
	req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": strings.TrimPrefix(req.URL.Path, "/b/")})
	rr := httptest.NewRecorder()
	serve(s3a, rr, req)
	return rr
}

// In a versioned bucket, "p/" resolved to the object p a promotion left unmarked,
// so its ACL and tags were those of p and were written there. "p/" now names no
// key there, as with a promotion marked since.
func TestVersionedRequestsOfDirectoryKeyLeaveAPromotedFile(t *testing.T) {
	for _, promotion := range promotions {
		for _, versioning := range []string{s3_constants.VersioningSuspended, s3_constants.VersioningEnabled} {
			t.Run(promotion.name+" "+versioning, func(t *testing.T) {
				s3a, filer, _ := newHeaderTestServer(t, versioning)
				filer.mu.Lock()
				filer.entries["/buckets/b/p"] = promotion.entry()
				filer.entries["/buckets/b/p/x"] = &filer_pb.Entry{Name: "x", Content: []byte("x"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 1}}
				filer.mu.Unlock()
				rr := promotedRequest(s3a, http.MethodPut, "/b/p?acl", map[string]string{s3_constants.AmzCannedAcl: "public-read"}, (*S3ApiServer).PutObjectAclHandler)
				require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
				filer.mu.Lock()
				objectP := filer.entries["/buckets/b/p"].String()
				filer.mu.Unlock()

				requireS3Error(t, promotedRequest(s3a, http.MethodGet, "/b/p/?acl", nil, (*S3ApiServer).GetObjectAclHandler), s3err.ErrNoSuchKey)
				requireS3Error(t, promotedRequest(s3a, http.MethodPut, "/b/p/?acl", map[string]string{s3_constants.AmzCannedAcl: "private"}, (*S3ApiServer).PutObjectAclHandler), s3err.ErrNoSuchKey)
				requireS3Error(t, promotedRequest(s3a, http.MethodGet, "/b/p/?tagging", nil, (*S3ApiServer).GetObjectTaggingHandler), s3err.ErrNoSuchKey)
				if versioning == s3_constants.VersioningEnabled {
					s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: versioning,
						ObjectLockConfig: &ObjectLockConfiguration{ObjectLockEnabled: s3_constants.ObjectLockEnabled}})
					retention := `<Retention xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Mode>GOVERNANCE</Mode><RetainUntilDate>` +
						time.Now().Add(time.Hour).UTC().Format(time.RFC3339) + `</RetainUntilDate></Retention>`
					req := httptest.NewRequest(http.MethodPut, "/b/p/?retention", strings.NewReader(retention))
					req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": "p/"})
					rr := httptest.NewRecorder()
					s3a.PutObjectRetentionHandler(rr, req)
					requireS3Error(t, rr, s3err.ErrNoSuchKey)
				}

				filer.mu.Lock()
				require.Equal(t, objectP, filer.entries["/buckets/b/p"].String(), "the object p changed")
				filer.mu.Unlock()
				rr = promotedRequest(s3a, http.MethodGet, "/b/p?acl", nil, (*S3ApiServer).GetObjectAclHandler)
				require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
				require.Contains(t, rr.Body.String(), "http://acs.amazonaws.com/groups/global/AllUsers")
			})
		}
	}
}

// A copy reads the object p off its directory. Unmarked, the source was the
// directory itself, which a copy answers NoSuchKey for.
func TestCopyFromAPromotedFileCopiesTheObject(t *testing.T) {
	for _, promotion := range promotions {
		t.Run(promotion.name, func(t *testing.T) {
			s3a, filer, volume := newHeaderTestServer(t, "")
			volume.mu.Lock()
			volume.stored[promotedFid] = []byte("object p")
			volume.mu.Unlock()
			filer.mu.Lock()
			filer.entries["/buckets/b/p"] = promotion.entry()
			filer.entries["/buckets/b/p/x"] = &filer_pb.Entry{Name: "x", Content: []byte("x"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 1}}
			filer.mu.Unlock()

			rr := copyInBucketB(s3a, "p", "r")

			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			filer.mu.Lock()
			defer filer.mu.Unlock()
			copied := filer.entries["/buckets/b/r"]
			require.NotNil(t, copied)
			require.False(t, copied.IsDirectory)
			require.Equal(t, uint64(8), copied.GetAttributes().GetFileSize())
			require.Equal(t, uint32(0), copied.GetAttributes().GetFileMode()&uint32(os.ModeDir))
		})
	}
}
