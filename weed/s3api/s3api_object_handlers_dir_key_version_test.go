package s3api

import (
	"context"
	"crypto/md5"
	"encoding/xml"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/chunk_cache"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// dirKeyFiler stores chunks on a volume that serves them, under file ids in the form
// the master gives them out, which entries keep.
type dirKeyFiler struct {
	*ambiguousPutFiler
	chunks string // address of the volume
}

func (f dirKeyFiler) AssignVolume(ctx context.Context, req *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	resp, err := f.ambiguousPutFiler.AssignVolume(ctx, req)
	if err == nil {
		fid, _ := needle.ParseFileIdFromString(resp.FileId)
		resp.FileId, resp.Location.Url, resp.Location.PublicUrl = fid.String(), f.chunks, f.chunks
	}
	return resp, err
}

func (f dirKeyFiler) LookupVolume(ctx context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	resp, err := f.ambiguousPutFiler.LookupVolume(ctx, req)
	for _, locations := range resp.GetLocationsMap() {
		for _, location := range locations.Locations {
			location.Url, location.PublicUrl = f.chunks, f.chunks
		}
	}
	return resp, err
}

// newVersionedDirKeyServer serves the versioning-enabled bucket b, whose writes go
// to the filer that owns the key.
func newVersionedDirKeyServer(t *testing.T) (*S3ApiServer, *ambiguousPutFiler) {
	t.Helper()
	util_http.InitGlobalHttpClient()
	f := &ambiguousPutFiler{volume: startFakeVolumeServer(t), apply: true, entries: map[string]*filer_pb.Entry{}}
	s3a := newPutTestServer(t, startFakeFiler(t, dirKeyFiler{f, startPlainVolume(t).addr}))
	s3a.iam = &IdentityAccessManagement{}
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningEnabled})
	s3a.readerCache = filer.NewReaderCache(8, (*chunk_cache.TieredChunkCache)(nil), s3a.filerClient.GetLookupFileIdFunction(), s3a.filerClient)
	routeToOwner(s3a)
	return s3a, f
}

// largeBody is past what a marker holds, and does not compress.
func largeBody(size int) string {
	body := make([]byte, size)
	rand.NewChaCha8([32]byte{byte(size)}).Read(body)
	return string(body)
}

// dirKeyRequest runs one request on the bucket b, on the key object unless empty.
func dirKeyRequest(t *testing.T, handler http.HandlerFunc, method, object, query, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, "/b/"+object+"?"+query, strings.NewReader(body))
	req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": object})
	rr := httptest.NewRecorder()
	handler(rr, req)
	return rr
}

func putDirKeyBody(t *testing.T, s3a *S3ApiServer, object, body string) (versionId string) {
	t.Helper()
	rr := dirKeyRequest(t, s3a.PutObjectHandler, http.MethodPut, object, "", body)
	require.Equal(t, http.StatusOK, rr.Code, "PUT %s: %s", object, rr.Body.String())
	return rr.Header().Get("x-amz-version-id")
}

// requireDirKeyReads checks that GET and HEAD of the key answer with body.
func requireDirKeyReads(t *testing.T, s3a *S3ApiServer, object, query, body, versionId string) {
	t.Helper()
	get := dirKeyRequest(t, s3a.GetObjectHandler, http.MethodGet, object, query, "")
	require.Equal(t, http.StatusOK, get.Code, "GET %s?%s: %s", object, query, get.Body.String())
	require.Equal(t, len(body), get.Body.Len(), "GET %s?%s: size of the body", object, query)
	require.Equal(t, body, get.Body.String(), "GET %s?%s", object, query)
	head := dirKeyRequest(t, s3a.HeadObjectHandler, http.MethodHead, object, query, "")
	require.Equal(t, http.StatusOK, head.Code, "HEAD %s?%s", object, query)
	for name, rr := range map[string]*httptest.ResponseRecorder{"GET": get, "HEAD": head} {
		require.Equal(t, strconv.Itoa(len(body)), rr.Header().Get("Content-Length"), "%s %s?%s: Content-Length", name, object, query)
		require.Equal(t, versionId, rr.Header().Get("x-amz-version-id"), "%s %s?%s: version", name, object, query)
	}
}

// listedSizes lists the bucket and returns the sizes of its keys.
func listedSizes(t *testing.T, s3a *S3ApiServer, query string) map[string]int64 {
	t.Helper()
	rr := dirKeyRequest(t, s3a.ListObjectsV2Handler, http.MethodGet, "", "list-type=2&"+query, "")
	require.Equal(t, http.StatusOK, rr.Code, "list %s: %s", query, rr.Body.String())
	var result struct {
		Contents []struct {
			Key  string
			Size int64
		}
	}
	require.NoError(t, xml.Unmarshal(rr.Body.Bytes(), &result))
	sizes := map[string]int64{}
	for _, c := range result.Contents {
		sizes[c.Key] = c.Size
	}
	return sizes
}

// A versioning-enabled bucket stores a "dir/" body past what a marker holds as a
// version, in the folder "dir/.versions". The PUT answered 200, but GET and HEAD
// answered with the directory: no data, also when they named the version.
func TestDirectoryKeyStoredAsAVersionReadsBack(t *testing.T) {
	large := largeBody(2200)
	s3a, _ := newVersionedDirKeyServer(t)
	versionId := putDirKeyBody(t, s3a, "dir/", large)
	require.NotEmpty(t, versionId)

	requireDirKeyReads(t, s3a, "dir/", "", large, versionId)
	requireDirKeyReads(t, s3a, "dir/", "versionId="+versionId, large, versionId)
	require.Equal(t, map[string]int64{"dir/": int64(len(large))}, listedSizes(t, s3a, ""))
}

// The key holds what the last PUT sent, on whichever side of the marker's limit
// each of them was.
func TestDirectoryKeyHoldsTheLastBodyWritten(t *testing.T) {
	large, larger, small := largeBody(2200), largeBody(3600), "small"
	s3a, _ := newVersionedDirKeyServer(t)

	first := putDirKeyBody(t, s3a, "dir/", large)
	require.Empty(t, putDirKeyBody(t, s3a, "dir/", small))
	requireDirKeyReads(t, s3a, "dir/", "", small, "")
	requireDirKeyReads(t, s3a, "dir/", "versionId="+first, large, first)
	require.Equal(t, map[string]int64{"dir/": int64(len(small))}, listedSizes(t, s3a, ""))

	second := putDirKeyBody(t, s3a, "dir/", larger)
	requireDirKeyReads(t, s3a, "dir/", "", larger, second)
	requireDirKeyReads(t, s3a, "dir/", "versionId="+first, large, first)
	require.Equal(t, map[string]int64{"dir/": int64(len(larger))}, listedSizes(t, s3a, ""))
}

// listedPages lists the bucket maxKeys at a time and returns "<key> <size>" for
// every key and the prefixes, in the order they came.
func listedPages(t *testing.T, s3a *S3ApiServer, query string, maxKeys int) (items []string) {
	t.Helper()
	token := ""
	for range 100 {
		page := query + "&max-keys=" + strconv.Itoa(maxKeys)
		if token != "" {
			page += "&continuation-token=" + url.QueryEscape(token)
		}
		rr := dirKeyRequest(t, s3a.ListObjectsV2Handler, http.MethodGet, "", "list-type=2&"+page, "")
		require.Equal(t, http.StatusOK, rr.Code, "list %s: %s", page, rr.Body.String())
		var result struct {
			IsTruncated           bool
			NextContinuationToken string
			Contents              []struct {
				Key  string
				Size int64
			}
			CommonPrefixes []struct{ Prefix string }
		}
		require.NoError(t, xml.Unmarshal(rr.Body.Bytes(), &result))
		require.LessOrEqual(t, len(result.Contents)+len(result.CommonPrefixes), maxKeys, page)
		for _, c := range result.Contents {
			items = append(items, c.Key+" "+strconv.FormatInt(c.Size, 10))
		}
		for _, p := range result.CommonPrefixes {
			items = append(items, p.Prefix)
		}
		if !result.IsTruncated {
			return items
		}
		token = result.NextContinuationToken
		require.NotEmpty(t, token, page)
	}
	t.Fatalf("%s with %d keys a page does not end", query, maxKeys)
	return nil
}

// A filer from before transactions cannot clear the pointer in one.
func TestDirectoryKeyHoldsTheLastBodyWrittenOnAnOlderFiler(t *testing.T) {
	s3a, f := newVersionedDirKeyServer(t)
	version := putDirKeyBody(t, s3a, "dir/", largeBody(2200))
	f.mu.Lock()
	f.txnErr, f.txnNoApply = status.Error(codes.Unimplemented, "no transactions"), true
	f.mu.Unlock()

	putDirKeyBody(t, s3a, "dir/", "small")
	requireDirKeyReads(t, s3a, "dir/", "", "small", "")
	requireDirKeyReads(t, s3a, "dir/", "versionId="+version, largeBody(2200), version)
}

// orderedByKind puts the prefixes, which end on the delimiter and have no size,
// behind the keys: a page gives them apart, so their place is not told.
func orderedByKind(items []string) []string {
	keys, prefixes := []string{}, []string{}
	for _, item := range items {
		if strings.HasSuffix(item, "/") {
			prefixes = append(prefixes, item)
		} else {
			keys = append(keys, item)
		}
	}
	return append(keys, prefixes...)
}

// The key sorts before everything in its directory, but the folder with its
// versions does not: "dir/!a" is met first, and a page can end between the two. A
// page that listed the key from an older marker by then showed the size of that.
func TestDirectoryKeyStoredAsAVersionIsListedInOrder(t *testing.T) {
	large := largeBody(2200)
	for _, tc := range []struct {
		name    string
		markers bool
	}{{"the only version", false}, {"after a marker", true}} {
		t.Run(tc.name, func(t *testing.T) {
			s3a, _ := newVersionedDirKeyServer(t)
			for _, key := range []string{"a", "dir/!a", "dir/#b", "dir/z", "dir/sub/!c", "dir/sub/d", "e", "last/", "m/"} {
				putDirKeyBody(t, s3a, key, "1234567")
			}
			for _, key := range []string{"dir/", "dir/sub/", "last/"} {
				if tc.markers {
					putDirKeyBody(t, s3a, key, "small")
				}
				putDirKeyBody(t, s3a, key, large)
			}
			size := strconv.Itoa(len(large))
			want := []string{"a 7", "dir/ " + size, "dir/!a 7", "dir/#b 7", "dir/sub/ " + size, "dir/sub/!c 7", "dir/sub/d 7", "dir/z 7", "e 7", "last/ " + size, "m/ 7"}
			for _, maxKeys := range []int{1000, 10, 5, 4, 3, 2, 1} {
				t.Run(strconv.Itoa(maxKeys)+" keys a page", func(t *testing.T) {
					require.Equal(t, want, listedPages(t, s3a, "", maxKeys))
					require.Equal(t, want[1:8], listedPages(t, s3a, "prefix=dir/", maxKeys))
					require.Equal(t, []string{"dir/ " + size, "dir/!a 7", "dir/#b 7", "dir/z 7", "dir/sub/"}, orderedByKind(listedPages(t, s3a, "prefix=dir/&delimiter=/", maxKeys)))
					require.Equal(t, []string{"a 7", "e 7", "dir/", "last/", "m/"}, orderedByKind(listedPages(t, s3a, "delimiter=/", maxKeys)))
					require.Equal(t, want[2:8], listedPages(t, s3a, "prefix=dir/&start-after=dir/", maxKeys))
					require.Equal(t, want[4:], listedPages(t, s3a, "start-after=dir/%23b", maxKeys))
					require.Equal(t, want[4:8], listedPages(t, s3a, "prefix=dir/&start-after=dir/%23b", maxKeys))
				})
			}
		})
	}
}

// listedVersions lists the versions of the bucket as "<key> <version> <size>", with
// a "*" on the latest one.
func listedVersions(t *testing.T, s3a *S3ApiServer) (items []string) {
	t.Helper()
	items, _ = listedVersionsPage(t, s3a, "")
	return items
}

// listedVersionsPage lists one page of versions and returns the query of the next
// one, empty after the last.
func listedVersionsPage(t *testing.T, s3a *S3ApiServer, query string) (items []string, next string) {
	t.Helper()
	rr := dirKeyRequest(t, s3a.ListObjectVersionsHandler, http.MethodGet, "", "versions&"+query, "")
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	var result struct {
		IsTruncated                        bool
		NextKeyMarker, NextVersionIdMarker string
		Version                            []struct {
			Key, VersionId string
			Size           int64
			IsLatest       bool
		}
	}
	require.NoError(t, xml.Unmarshal(rr.Body.Bytes(), &result))
	for _, v := range result.Version {
		item := v.Key + " " + v.VersionId + " " + strconv.FormatInt(v.Size, 10)
		if v.IsLatest {
			item += " *"
		}
		items = append(items, item)
	}
	if result.IsTruncated {
		next = "key-marker=" + url.QueryEscape(result.NextKeyMarker) + "&version-id-marker=" + url.QueryEscape(result.NextVersionIdMarker)
	}
	return items, next
}

// The marker is the null version of its key. ListObjectVersions called it the
// latest whatever else the key had, beside the version that was.
func TestDirectoryKeyHasOneLatestVersion(t *testing.T) {
	large, small := largeBody(2200), "small"
	size := strconv.Itoa(len(large))
	s3a, _ := newVersionedDirKeyServer(t)

	putDirKeyBody(t, s3a, "dir/", small)
	putDirKeyBody(t, s3a, "dir/!child/", small)
	require.ElementsMatch(t, []string{"dir/ null 5 *", "dir/!child/ null 5 *"}, listedVersions(t, s3a))

	version := putDirKeyBody(t, s3a, "dir/", large)
	require.ElementsMatch(t, []string{"dir/ " + version + " " + size + " *", "dir/ null 5", "dir/!child/ null 5 *"}, listedVersions(t, s3a))

	putDirKeyBody(t, s3a, "dir/", small)
	require.ElementsMatch(t, []string{"dir/ " + version + " " + size, "dir/ null 5 *", "dir/!child/ null 5 *"}, listedVersions(t, s3a))
}

// A copy reads what the key holds, as GET does.
func TestCopyFromDirectoryKeyStoredAsAVersion(t *testing.T) {
	large, small := largeBody(2200), "small"
	s3a, _ := newVersionedDirKeyServer(t)
	putDirKeyBody(t, s3a, "dir/", small)
	putDirKeyBody(t, s3a, "dir/", large)

	rr := copyInBucketB(s3a, "dir/", "copy")
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	requireDirKeyReads(t, s3a, "copy", "", large, rr.Header().Get("x-amz-version-id"))

	rr = copyInBucketB(s3a, "dir/?versionId=null", "copy")
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	requireDirKeyReads(t, s3a, "copy", "", small, rr.Header().Get("x-amz-version-id"))
}

// A copy of the key onto itself is refused while it holds a version, whose body no
// marker holds. One of the null version makes the marker current, as a PUT does, on
// conditions that the version it replaces meets.
func TestCopyOfADirectoryKeyStoredAsAVersionOntoItself(t *testing.T) {
	large, small := largeBody(2200), "small"
	etag := func(body string) string { return fmt.Sprintf(`"%x"`, md5.Sum([]byte(body))) }
	for _, versioning := range []string{s3_constants.VersioningEnabled, s3_constants.VersioningSuspended} {
		t.Run(versioning, func(t *testing.T) {
			s3a, _ := newVersionedDirKeyServer(t)
			putDirKeyBody(t, s3a, "dir/", small)
			version := putDirKeyBody(t, s3a, "dir/", large)
			s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: versioning})
			replace := map[string]string{s3_constants.AmzUserMetaDirective: DirectiveReplace, "X-Amz-Meta-Color": "red"}

			requireS3Error(t, copyOntoItself(s3a, "dir/", replace), s3err.ErrNotImplemented)
			null := map[string]string{"X-Amz-Copy-Source": "/b/dir/?versionId=null", "If-Match": etag(small)}
			requireS3Error(t, copyOntoItself(s3a, "dir/", null), s3err.ErrPreconditionFailed)
			requireDirKeyReads(t, s3a, "dir/", "", large, version)

			null["If-Match"] = etag(large)
			rr := copyOntoItself(s3a, "dir/", null)
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			require.Equal(t, "null", rr.Header().Get("x-amz-copy-source-version-id"))
			requireDirKeyReads(t, s3a, "dir/", "", small, "")
			require.ElementsMatch(t, []string{"dir/ null 5 *", "dir/ " + version + " 2200"}, listedVersions(t, s3a))

			rr = copyOntoItself(s3a, "dir/", replace)
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			require.Equal(t, []string{"red"}, userMetadata(headDirectoryMarker(t, s3a, "dir/"), "x-amz-meta-color"))
			requireDirKeyReads(t, s3a, "dir/", "", small, "")
		})
	}
}

// lockDirKeyBucket turns on object lock in the bucket, with a default retention.
func lockDirKeyBucket(s3a *S3ApiServer) {
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningEnabled, ObjectLockConfig: &ObjectLockConfiguration{
		ObjectLockEnabled: s3_constants.ObjectLockEnabled,
		Rule:              &ObjectLockRule{DefaultRetention: &DefaultRetention{Mode: s3_constants.RetentionModeCompliance, Days: 1, DaysSet: true}},
	}})
}

// markerOverAVersion are the two writes of a marker with a retention that replace the
// version a key holds.
var markerOverAVersion = map[string]func(t *testing.T, s3a *S3ApiServer) *httptest.ResponseRecorder{
	"PUT": func(t *testing.T, s3a *S3ApiServer) *httptest.ResponseRecorder {
		return dirKeyRequest(t, s3a.PutObjectHandler, http.MethodPut, "dir/", "", "small")
	},
	"copy of the null version": func(t *testing.T, s3a *S3ApiServer) *httptest.ResponseRecorder {
		return copyOntoItself(s3a, "dir/", map[string]string{"X-Amz-Copy-Source": "/b/dir/?versionId=null",
			"X-Amz-Object-Lock-Mode": s3_constants.RetentionModeCompliance, "X-Amz-Object-Lock-Retain-Until-Date": time.Now().Add(time.Hour).UTC().Format(time.RFC3339)})
	},
}

// A marker was stored first and made current next. When the second step failed, its
// retention refused the retry, so the key kept the version.
func TestRetryOfALockedMarkerOverAVersion(t *testing.T) {
	for name, write := range markerOverAVersion {
		t.Run(name, func(t *testing.T) {
			s3a, f := newVersionedDirKeyServer(t)
			putDirKeyBody(t, s3a, "dir/", "small")
			version := putDirKeyBody(t, s3a, "dir/", largeBody(2200))
			lockDirKeyBucket(s3a)
			f.mu.Lock()
			f.txnErr, f.txnNoApply = status.Error(codes.Unknown, "store error"), true
			f.mu.Unlock()
			requireS3Error(t, write(t, s3a), s3err.ErrInternalError)
			requireDirKeyReads(t, s3a, "dir/", "", largeBody(2200), version)

			f.mu.Lock()
			f.txnErr, f.txnNoApply = nil, false
			f.mu.Unlock()
			rr := write(t, s3a)
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			requireDirKeyReads(t, s3a, "dir/", "", "small", "")
			requireS3Error(t, write(t, s3a), s3err.ErrAccessDenied)
		})
	}
}

// The filer applies the steps of the transaction in order and does not undo the first
// when a later one fails.
func TestLockedMarkerOverAVersionStoredWithoutThePointer(t *testing.T) {
	for name, write := range markerOverAVersion {
		t.Run(name, func(t *testing.T) {
			s3a, f := newVersionedDirKeyServer(t)
			putDirKeyBody(t, s3a, "dir/", "small")
			putDirKeyBody(t, s3a, "dir/", largeBody(2200))
			lockDirKeyBucket(s3a)
			f.mu.Lock()
			f.txnCheck = func(req *filer_pb.ObjectTransactionRequest) {
				f.txnResp = nil
				if req.Mutations[0].Type == filer_pb.ObjectMutation_PUT {
					failed := int32(1)
					f.entries["/buckets/b/dir"] = proto.Clone(req.Mutations[0].Entry).(*filer_pb.Entry)
					f.txnResp = &filer_pb.ObjectTransactionResponse{Error: "mutation 1: store error", FailedMutation: &failed}
				}
			}
			f.mu.Unlock()
			rr := write(t, s3a)
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			requireDirKeyReads(t, s3a, "dir/", "", "small", "")
		})
	}
}

// The PUT finds its own marker, locked, when the answer to the transaction was lost,
// whether the filer finished the transaction or stopped after the marker.
func TestPutOfALockedMarkerOverAVersionAfterALostAnswer(t *testing.T) {
	for name, stopped := range map[string]bool{"finished": false, "stopped after the marker": true} {
		t.Run(name, func(t *testing.T) {
			s3a, f := newVersionedDirKeyServer(t)
			putDirKeyBody(t, s3a, "dir/", largeBody(2200))
			lockDirKeyBucket(s3a)
			f.mu.Lock()
			txns := 0
			f.txnCheck = func(req *filer_pb.ObjectTransactionRequest) {
				f.txnErr, f.txnNoApply = nil, false
				if txns++; txns == 1 {
					f.txnErr, f.txnNoApply = status.Error(codes.Unavailable, "connection reset"), stopped
					if stopped {
						f.entries["/buckets/b/dir"] = proto.Clone(req.Mutations[0].Entry).(*filer_pb.Entry)
					}
				}
			}
			f.mu.Unlock()
			putDirKeyBody(t, s3a, "dir/", "small")
			requireDirKeyReads(t, s3a, "dir/", "", "small", "")
		})
	}
}

// The PUT of a version does not wait for a marker that replaces the one before it.
// The version that was stored first is replaced too, and the later one stays.
func TestMarkerOverAVersionAndAVersionStoredMeanwhile(t *testing.T) {
	for name, write := range markerOverAVersion {
		for _, first := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, version first %v", name, first), func(t *testing.T) {
				s3a, f := newVersionedDirKeyServer(t)
				putDirKeyBody(t, s3a, "dir/", "small")
				putDirKeyBody(t, s3a, "dir/", largeBody(2200))
				lockDirKeyBucket(s3a)
				var version string
				putVersion := func() { version = putDirKeyBody(t, s3a, "dir/", largeBody(3600)) }
				once := false
				land := func(req *filer_pb.ObjectTransactionRequest) bool {
					if once || !req.Mutations[0].GetEntry().GetIsDirectory() {
						return false
					}
					once = true
					return true
				}
				f.mu.Lock()
				if first {
					f.txnCheck = func(req *filer_pb.ObjectTransactionRequest) {
						if land(req) {
							f.mu.Unlock()
							defer f.mu.Lock()
							putVersion()
						}
					}
				} else {
					f.afterTxn = func(req *filer_pb.ObjectTransactionRequest) {
						if land(req) {
							putVersion()
						}
					}
				}
				f.mu.Unlock()
				rr := write(t, s3a)
				require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
				require.True(t, once)
				if first {
					requireDirKeyReads(t, s3a, "dir/", "", "small", "")
				} else {
					requireDirKeyReads(t, s3a, "dir/", "", largeBody(3600), version)
				}
			})
		}
	}
}

// The marker of a key without a version is stored first, and replaces a version that
// was stored after the PUT looked for one.
func TestPutOfAMarkerReplacesAVersionStoredAfterTheRead(t *testing.T) {
	s3a, f := newVersionedDirKeyServer(t)
	putDirKeyBody(t, s3a, "dir/", "old")
	once := false
	f.mu.Lock()
	f.beforeCreate = func() {
		if once {
			return
		}
		once = true
		f.mu.Unlock()
		defer f.mu.Lock()
		putDirKeyBody(t, s3a, "dir/", largeBody(2200))
	}
	f.mu.Unlock()
	putDirKeyBody(t, s3a, "dir/", "small")
	require.True(t, once)
	requireDirKeyReads(t, s3a, "dir/", "", "small", "")
}

// A marker was stored, its answer was lost, and a version was stored next. It is newer
// than the marker, and stays what the key holds, also when a filer that has no record
// of the transaction is sent it again.
func TestPutOfALockedMarkerLeavesAVersionStoredAfterALostAnswer(t *testing.T) {
	for name, code := range map[string]codes.Code{"not sent again": codes.DeadlineExceeded, "sent again": codes.Unavailable} {
		t.Run(name, func(t *testing.T) {
			s3a, f := newVersionedDirKeyServer(t)
			putDirKeyBody(t, s3a, "dir/", largeBody(2200))
			lockDirKeyBucket(s3a)
			var version string
			once := false
			f.mu.Lock()
			f.txnCheck = func(req *filer_pb.ObjectTransactionRequest) {
				f.txnErr = nil
				if !once && req.Mutations[0].GetEntry().GetIsDirectory() {
					f.txnErr = status.Error(code, "no answer")
				}
			}
			f.afterTxn = func(req *filer_pb.ObjectTransactionRequest) {
				if !once && req.Mutations[0].GetEntry().GetIsDirectory() {
					once = true
					version = putDirKeyBody(t, s3a, "dir/", largeBody(3600))
				}
			}
			f.mu.Unlock()
			putDirKeyBody(t, s3a, "dir/", "small")
			require.True(t, once)
			requireDirKeyReads(t, s3a, "dir/", "", largeBody(3600), version)
			null := dirKeyRequest(t, s3a.GetObjectHandler, http.MethodGet, "dir/", "versionId=null", "")
			require.Equal(t, "small", null.Body.String())
		})
	}
}

// A mount changes the time of a directory when it adds a child. The PUT still knows its
// own marker, whether the filer finished the transaction or stopped after the marker.
func TestPutOfALockedMarkerInADirectoryChangedAfterALostAnswer(t *testing.T) {
	for name, stopped := range map[string]bool{"finished": false, "stopped after the marker": true} {
		t.Run(name, func(t *testing.T) {
			s3a, f := newVersionedDirKeyServer(t)
			putDirKeyBody(t, s3a, "dir/", largeBody(2200))
			lockDirKeyBucket(s3a)
			once := false
			f.mu.Lock()
			f.txnCheck = func(req *filer_pb.ObjectTransactionRequest) {
				f.txnErr, f.txnNoApply = nil, false
				if once || !req.Mutations[0].GetEntry().GetIsDirectory() {
					return
				}
				f.txnErr, f.txnNoApply = status.Error(codes.DeadlineExceeded, "no answer"), stopped
				if stopped {
					f.entries["/buckets/b/dir"] = proto.Clone(req.Mutations[0].Entry).(*filer_pb.Entry)
				}
			}
			f.afterTxn = func(req *filer_pb.ObjectTransactionRequest) {
				if !once && req.Mutations[0].GetEntry().GetIsDirectory() {
					once = true
					f.mu.Lock()
					f.entries["/buckets/b/dir"].Attributes.Mtime += 5
					f.mu.Unlock()
				}
			}
			f.mu.Unlock()
			putDirKeyBody(t, s3a, "dir/", "small")
			require.True(t, once)
			requireDirKeyReads(t, s3a, "dir/", "", "small", "")
		})
	}
}

// The first attempt stored nothing, a version was stored next, and the attempt that
// went over it stopped after its marker. Both answers were lost.
func TestPutOfALockedMarkerAfterTwoLostAnswers(t *testing.T) {
	s3a, f := newVersionedDirKeyServer(t)
	putDirKeyBody(t, s3a, "dir/", largeBody(2200))
	lockDirKeyBucket(s3a)
	attempts := 0
	f.mu.Lock()
	f.txnCheck = func(req *filer_pb.ObjectTransactionRequest) {
		f.txnErr, f.txnNoApply = nil, false
		if !req.Mutations[0].GetEntry().GetIsDirectory() {
			return
		}
		switch attempts++; attempts {
		case 1:
			f.mu.Unlock()
			putDirKeyBody(t, s3a, "dir/", largeBody(3600))
			f.mu.Lock()
		case 2:
			f.entries["/buckets/b/dir"] = proto.Clone(req.Mutations[0].Entry).(*filer_pb.Entry)
		default:
			return
		}
		f.txnErr, f.txnNoApply = status.Error(codes.DeadlineExceeded, "no answer"), true
		req.Condition = nil // no answer either way
	}
	f.mu.Unlock()
	putDirKeyBody(t, s3a, "dir/", "small")
	require.Equal(t, 2, attempts)
	requireDirKeyReads(t, s3a, "dir/", "", "small", "")
}

// The PUT of a version does not wait for a copy of the key onto itself. One that is
// stored while the copy runs stays what the key holds.
func TestCopyOfADirectoryKeyOntoItselfLeavesAVersionStoredMeanwhile(t *testing.T) {
	s3a, f := newVersionedDirKeyServer(t)
	putDirKeyBody(t, s3a, "dir/", "small")
	stored := func() map[string]*filer_pb.Entry {
		entries := map[string]*filer_pb.Entry{}
		for key, entry := range f.entries {
			entries[key] = proto.Clone(entry).(*filer_pb.Entry)
		}
		return entries
	}
	f.mu.Lock()
	before := stored()
	f.mu.Unlock()
	version := putDirKeyBody(t, s3a, "dir/", largeBody(3600))
	f.mu.Lock()
	after := stored()
	f.entries = before
	f.beforeUpdate = func() {
		for key, entry := range after {
			if strings.HasPrefix(key, "/buckets/b/dir/.versions") {
				f.entries[key] = entry
			}
		}
	}
	f.mu.Unlock()

	rr := copyOntoItself(s3a, "dir/", map[string]string{s3_constants.AmzUserMetaDirective: DirectiveReplace, "X-Amz-Meta-Color": "red"})
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	requireDirKeyReads(t, s3a, "dir/", "", largeBody(3600), version)
	null := dirKeyRequest(t, s3a.HeadObjectHandler, http.MethodHead, "dir/", "versionId=null", "")
	require.Equal(t, []string{"red"}, userMetadata(null, "x-amz-meta-color"))
}

// A key whose only body is a version has no null version to copy. The copy wrote an
// empty marker for it and made that current, in place of the version.
func TestCopyOfAMissingNullVersionOfADirectoryKeyOntoItself(t *testing.T) {
	s3a, _ := newVersionedDirKeyServer(t)
	version := putDirKeyBody(t, s3a, "dir/", largeBody(2200))

	requireS3Error(t, copyOntoItself(s3a, "dir/", map[string]string{
		"X-Amz-Copy-Source":               "/b/dir/?versionId=null",
		s3_constants.AmzUserMetaDirective: DirectiveReplace,
	}), s3err.ErrNoSuchVersion)
	requireDirKeyReads(t, s3a, "dir/", "", largeBody(2200), version)
	require.Equal(t, []string{"dir/ " + version + " 2200 *"}, listedVersions(t, s3a))

	for _, versioning := range []string{s3_constants.VersioningEnabled, s3_constants.VersioningSuspended} {
		s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: versioning})
		for source, code := range map[string]s3err.ErrorCode{
			"/b/missing/?versionId=null": s3err.ErrNoSuchVersion,
			"/b/missing/":                s3err.ErrNoSuchKey,
		} {
			t.Run(versioning+" "+source, func(t *testing.T) {
				requireS3Error(t, copyOntoItself(s3a, "missing/", map[string]string{
					"X-Amz-Copy-Source":               source,
					s3_constants.AmzUserMetaDirective: DirectiveReplace,
				}), code)
			})
		}
	}
}

// A marker written by an older build has no version id and left the pointer of the
// key's versions as it was, so only the times tell which was written last. That of
// the directory is no help once the marker has an id: a mount sets it when it adds
// a file there.
func TestDirectoryKeyWithAMarkerAndAPointer(t *testing.T) {
	large, small := largeBody(2200), "small"
	for _, tc := range []struct {
		name  string
		older bool  // the marker is from an older build
		after int64 // seconds from the version to the time of the directory
		body  string
	}{
		{"older marker, written after the version", true, 10, small},
		{"older marker, written before the version", true, -10, large},
		{"older marker of the same second", true, 0, small},
		{"marker with an id, directory changed since", false, 10, large},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3a, f := newVersionedDirKeyServer(t)
			putDirKeyBody(t, s3a, "dir/", small)
			version := putDirKeyBody(t, s3a, "dir/", large)
			f.mu.Lock()
			marker, pointer := f.entries["/buckets/b/dir"], f.entries["/buckets/b/dir/.versions"]
			mtime, err := strconv.ParseInt(string(pointer.Extended[s3_constants.ExtLatestVersionMtimeKey]), 10, 64)
			require.NoError(t, err)
			marker.Attributes.Mtime = mtime + tc.after
			if tc.older {
				delete(marker.Extended, s3_constants.ExtVersionIdKey)
			}
			f.mu.Unlock()
			latest := []string{"dir/ null 5", "dir/ " + version + " 2200 *"}
			if tc.body == small {
				latest, version = []string{"dir/ null 5 *", "dir/ " + version + " 2200"}, ""
			}

			requireDirKeyReads(t, s3a, "dir/", "", tc.body, version)
			require.Equal(t, map[string]int64{"dir/": int64(len(tc.body))}, listedSizes(t, s3a, ""))
			require.ElementsMatch(t, latest, listedVersions(t, s3a))

			f.beforeUpdate = func() {
				require.False(t, directoryKeyHoldsVersion(f.entries["/buckets/b/dir"], f.entries["/buckets/b/dir/.versions"]),
					"an update that fails here leaves the version current")
			}

			// The conditions of a copy onto itself are those of the same body.
			rr := copyOntoItself(s3a, "dir/", map[string]string{"If-Match": fmt.Sprintf(`"%x"`, md5.Sum([]byte(tc.body))), s3_constants.AmzUserMetaDirective: DirectiveReplace})
			if tc.body == small {
				require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			} else {
				requireS3Error(t, rr, s3err.ErrNotImplemented)
			}
			requireDirKeyReads(t, s3a, "dir/", "", tc.body, version)
			require.ElementsMatch(t, latest, listedVersions(t, s3a))

			if tc.body != small {
				return
			}
			// A version written after the copy is what the key holds, whatever the
			// time of the directory.
			f.mu.Lock()
			f.entries["/buckets/b/dir"].Attributes.Mtime = time.Now().Unix() + 10
			f.mu.Unlock()
			version = putDirKeyBody(t, s3a, "dir/", largeBody(3600))
			requireDirKeyReads(t, s3a, "dir/", "", largeBody(3600), version)
		})
	}
}

// The directory's entry can hold the object "dir", which a delete of "dir/" leaves.
// The versions of "dir/" stayed with it, and the key would still read.
func TestDeleteOfADirectoryKeyBesideTheObjectOfThatName(t *testing.T) {
	s3a, f := newVersionedDirKeyServer(t)
	f.mu.Lock()
	f.entries["/buckets/b/dir"] = &filer_pb.Entry{Name: "dir", IsDirectory: true, Content: []byte("object dir"),
		Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755), FileSize: 10, Mime: "text/plain"},
		Extended:   map[string][]byte{s3_constants.SeaweedFSPrefixObject: []byte("true")}}
	f.mu.Unlock()
	version := putDirKeyBody(t, s3a, "dir/", largeBody(2200))
	requireDirKeyReads(t, s3a, "dir/", "", largeBody(2200), version)

	rr := dirKeyRequest(t, s3a.DeleteObjectHandler, http.MethodDelete, "dir/", "", "")
	require.Equal(t, http.StatusNoContent, rr.Code, rr.Body.String())
	requireDirKeyReads(t, s3a, "dir/", "", "", "")
	requireDirKeyReads(t, s3a, "dir", "", "object dir", "null")
	require.Equal(t, map[string]int64{"dir": 10}, listedSizes(t, s3a, ""))
}

// The null version sorts behind the others, so a page can end between them. The
// next page took the key for one it had listed, and left the null version out.
func TestDirectoryKeyVersionsAreListedAcrossPages(t *testing.T) {
	s3a, _ := newVersionedDirKeyServer(t)
	putDirKeyBody(t, s3a, "dir/", "small")
	putDirKeyBody(t, s3a, "dir/", largeBody(2200))
	putDirKeyBody(t, s3a, "dir/", largeBody(3600))
	putDirKeyBody(t, s3a, "e/", "small")
	want := listedVersions(t, s3a)
	require.Len(t, want, 4)

	for maxKeys := 1; maxKeys <= len(want); maxKeys++ {
		var got []string
		for next, pages := "", 0; next != "" || pages == 0; pages++ {
			require.Less(t, pages, 10)
			var items []string
			items, next = listedVersionsPage(t, s3a, "max-keys="+strconv.Itoa(maxKeys)+"&"+next)
			got = append(got, items...)
		}
		require.Equal(t, want, got, "%d a page", maxKeys)
	}
}

// Suspending the versioning leaves the version current, not the older marker.
func TestCopyFromDirectoryKeyStoredAsAVersionInASuspendedBucket(t *testing.T) {
	large := largeBody(2200)
	s3a, _ := newVersionedDirKeyServer(t)
	putDirKeyBody(t, s3a, "dir/", "small")
	version := putDirKeyBody(t, s3a, "dir/", large)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningSuspended})
	requireDirKeyReads(t, s3a, "dir/", "", large, version)

	rr := copyInBucketB(s3a, "dir/", "copy")
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	require.Equal(t, version, rr.Header().Get("x-amz-copy-source-version-id"))
	requireDirKeyReads(t, s3a, "copy", "", large, "null")
}

// The pointer can be lost, or reach a filer after the versions do.
func TestDirectoryKeyStoredAsAVersionWithoutAPointer(t *testing.T) {
	large := largeBody(2200)
	for _, read := range []string{"get", "list"} {
		t.Run(read, func(t *testing.T) {
			s3a, f := newVersionedDirKeyServer(t)
			version := putDirKeyBody(t, s3a, "dir/", large)
			f.mu.Lock()
			f.entries["/buckets/b/dir/.versions"].Extended = map[string][]byte{"other": []byte("x")}
			f.mu.Unlock()
			if read == "get" {
				requireDirKeyReads(t, s3a, "dir/", "", large, version)
			} else {
				require.Equal(t, map[string]int64{"dir/": int64(len(large))}, listedSizes(t, s3a, ""))
			}
		})
	}
	t.Run("no version left", func(t *testing.T) {
		s3a, f := newVersionedDirKeyServer(t)
		f.mu.Lock()
		for _, dir := range []string{"dir", "dir/.versions"} {
			f.entries["/buckets/b/"+dir] = &filer_pb.Entry{Name: dir[strings.LastIndex(dir, "/")+1:], IsDirectory: true,
				Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755)}, Extended: map[string][]byte{"other": []byte("x")}}
		}
		f.mu.Unlock()
		putDirKeyBody(t, s3a, "a", "1234567")
		requireDirKeyReads(t, s3a, "dir/", "", "", "")
		require.Equal(t, map[string]int64{"a": 7}, listedSizes(t, s3a, ""))
	})
}

// A bucket that never had versioning has no histories: a folder "dir/.versions" there
// holds keys, and does not make "dir/" one.
func TestDirectoryKeyIsNotListedForAFolderNamedLikeVersions(t *testing.T) {
	s3a, f := newVersionedDirKeyServer(t)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b"})
	f.mu.Lock()
	for _, file := range []string{"dir/.versions/v_1", "dir/a"} {
		dir, name := util.FullPath("/buckets/b/" + file).DirAndName()
		f.ensureParents(dir)
		f.entries[dir+"/"+name] = &filer_pb.Entry{Name: name, Content: []byte("1234567"), Attributes: &filer_pb.FuseAttributes{FileSize: 7}}
	}
	f.mu.Unlock()
	require.Equal(t, map[string]int64{"dir/.versions/v_1": 7, "dir/a": 7}, listedSizes(t, s3a, ""))
	require.Equal(t, []string{"dir/.versions/v_1 7", "dir/a 7"}, listedPages(t, s3a, "prefix=dir/", 1))
}

// A listing that cannot tell whether the bucket has versions lists the key all the same.
func TestDirectoryKeyStoredAsAVersionIsListedWithoutTheBucketConfig(t *testing.T) {
	large := largeBody(2200)
	s3a, f := newVersionedDirKeyServer(t)
	putDirKeyBody(t, s3a, "dir/", large)
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	f.mu.Lock()
	f.lookupErr, f.lookupFailKey = status.Error(codes.Unknown, "store error"), "/buckets/b"
	f.mu.Unlock()
	_, err := s3a.getVersioningState("b")
	require.Error(t, err)
	require.Equal(t, map[string]int64{"dir/": int64(len(large))}, listedSizes(t, s3a, ""))
}

// A lookup that fails does not tell that there is no older version to demote.
func TestSuspendedPointerUpdateReportsAFailedLookup(t *testing.T) {
	s3a, f := newVersionedDirKeyServer(t)
	putDirKeyBody(t, s3a, "dir/", largeBody(2200))
	for _, failing := range []int{1, 2} {
		f.mu.Lock()
		lookups := 0
		f.lookupErr, f.lookupFailKey = status.Error(codes.Internal, "store error"), ""
		f.beforeLookup = func(key string) {
			f.lookupFailKey = ""
			if key == "/buckets/b/dir/.versions" {
				if lookups++; lookups == failing {
					f.lookupFailKey = key
				}
			}
		}
		f.mu.Unlock()
		require.Error(t, s3a.updateIsLatestFlagsForSuspendedVersioning("b", "dir/"), "lookup %d", failing)
	}
	f.mu.Lock()
	f.lookupErr, f.beforeLookup = nil, nil
	f.mu.Unlock()
	require.NoError(t, s3a.updateIsLatestFlagsForSuspendedVersioning("b", "missing/"))
}
