package s3api

import (
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestValidateDeleteObjectIdentifier(t *testing.T) {
	tests := []struct {
		name       string
		identifier ObjectIdentifier
		want       s3err.ErrorCode
	}{
		{"clean key", ObjectIdentifier{Key: "dir/key"}, s3err.ErrNone},
		{"clean version", ObjectIdentifier{Key: "dir/key", VersionId: "opaque-version"}, s3err.ErrNone},
		{"key traversal", ObjectIdentifier{Key: "../victim/key"}, s3err.ErrInvalidRequest},
		{"encoded traversal already decoded", ObjectIdentifier{Key: "dir/../../victim/key"}, s3err.ErrInvalidRequest},
		{"backslash traversal", ObjectIdentifier{Key: `..\victim\key`}, s3err.ErrInvalidRequest},
		{"version traversal", ObjectIdentifier{Key: "key", VersionId: "v1/../../../victim"}, s3err.ErrInvalidRequest},
		{"version backslash", ObjectIdentifier{Key: "key", VersionId: `v1\..\victim`}, s3err.ErrInvalidRequest},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, validateDeleteObjectIdentifier(tt.identifier))
		})
	}
}

func TestGetSpecificObjectVersionRejectsUnsafeVersionID(t *testing.T) {
	s3a := &S3ApiServer{option: &S3ApiServerOption{BucketsPath: "/buckets"}}

	_, err := s3a.getSpecificObjectVersion("bucket", "key", "v1/../../../victim")

	require.Error(t, err)
	assert.True(t, errors.Is(err, errInvalidVersionID))
}

func TestDeleteUnversionedObjectWithClient_MetadataOnlySkipsChunkDelete(t *testing.T) {
	// metadataOnly=true must reach the filer as IsDeleteData=false so the
	// volume server reclaims chunks via TTL instead of the filer enqueueing
	// per-chunk DeleteFile RPCs.
	s3a := &S3ApiServer{option: &S3ApiServerOption{BucketsPath: "/buckets"}}
	client := &deleteObjectEntryTestClient{}

	err := s3a.deleteUnversionedObjectWithClient(context.Background(), client, "b", "k", true)
	require.NoError(t, err)
	require.NotNil(t, client.deleteReq)
	assert.Equal(t, "/buckets/b", client.deleteReq.Directory)
	assert.Equal(t, "k", client.deleteReq.Name)
	assert.False(t, client.deleteReq.IsDeleteData, "metadataOnly must clear IsDeleteData")
}

func TestDeleteUnversionedObjectWithClient_FullDeletePreservesIsDeleteData(t *testing.T) {
	// Default behavior (metadataOnly=false): filer should still enqueue
	// chunk deletions as before.
	s3a := &S3ApiServer{option: &S3ApiServerOption{BucketsPath: "/buckets"}}
	client := &deleteObjectEntryTestClient{}

	err := s3a.deleteUnversionedObjectWithClient(context.Background(), client, "b", "k", false)
	require.NoError(t, err)
	require.NotNil(t, client.deleteReq)
	assert.True(t, client.deleteReq.IsDeleteData, "default delete must keep IsDeleteData true")
}

func TestDeleteUnversionedObjectWithClient_FullPathFromBucketsRoot(t *testing.T) {
	// Sanity: BucketsPath joins to <bucketsPath>/<bucket>/<object> in the
	// DeleteEntryRequest so the filer can locate the entry. Object keys
	// with multiple path segments should split into Directory + Name
	// correctly.
	s3a := &S3ApiServer{option: &S3ApiServerOption{BucketsPath: "/buckets"}}
	client := &deleteObjectEntryTestClient{}

	err := s3a.deleteUnversionedObjectWithClient(context.Background(), client, "mybucket", "a/b/c.txt", false)
	require.NoError(t, err)
	require.NotNil(t, client.deleteReq)
	assert.Equal(t, "/buckets/mybucket/a/b", client.deleteReq.Directory)
	assert.Equal(t, "c.txt", client.deleteReq.Name)
}

func TestDeleteUnversionedObjectWithClientRejectsTraversal(t *testing.T) {
	s3a := &S3ApiServer{option: &S3ApiServerOption{BucketsPath: "/buckets"}}
	client := &deleteObjectEntryTestClient{}

	err := s3a.deleteUnversionedObjectWithClient(context.Background(), client, "source-bucket", "../victim-bucket/secret", false)

	require.Error(t, err)
	assert.Nil(t, client.deleteReq, "invalid path must be rejected before a filer delete RPC")
}

func TestDeleteUnversionedObjectWithClient_PropagatesEntryAttributesIrrelevant(t *testing.T) {
	// The metadataOnly decision is the caller's responsibility (the
	// lifecycle handler). This function is dumb plumbing — it must not
	// inspect the entry itself, only translate the bool to IsDeleteData.
	s3a := &S3ApiServer{option: &S3ApiServerOption{BucketsPath: "/buckets"}}
	client := &deleteObjectEntryTestClient{
		// A response with no error is fine; attributes on a delete are unused.
		deleteResp: &filer_pb.DeleteEntryResponse{},
	}

	require.NoError(t, s3a.deleteUnversionedObjectWithClient(context.Background(), client, "b", "k", true))
	require.NotNil(t, client.deleteReq)
	assert.False(t, client.deleteReq.IsDeleteData)
}

// The gateway's own filer is not the object's write owner and has not seen the
// owner's writes yet. The delete marker must still commit on the owner, where
// the latest-pointer recompute scans .versions, so the marker becomes current.
func TestVersionedDeleteMarkerCommitsOnOwner(t *testing.T) {
	util_http.InitGlobalHttpClient()
	volume := startFakeVolumeServer(t)
	owner := &ambiguousPutFiler{volume: volume, apply: true, entries: map[string]*filer_pb.Entry{}}
	replica := &ambiguousPutFiler{volume: volume, apply: true, entries: map[string]*filer_pb.Entry{}}
	ownerAddr := startFakeFiler(t, owner)
	replicaAddr := startFakeFiler(t, replica)
	s3a := newPutTestServer(t, replicaAddr)
	s3a.iam = &IdentityAccessManagement{}
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("bucket", &BucketConfig{Name: "bucket", Versioning: s3_constants.VersioningEnabled})
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, ownerAddr)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{ownerAddr}, 1)

	put := httptest.NewRequest(http.MethodPut, "/bucket/key", strings.NewReader("data"))
	put = mux.SetURLVars(put, map[string]string{"bucket": "bucket", "object": "key"})
	putResult := httptest.NewRecorder()
	s3a.PutObjectHandler(putResult, put)
	require.Equal(t, http.StatusOK, putResult.Code, putResult.Body.String())
	dataVersionId := putResult.Header().Get("x-amz-version-id")
	require.NotEmpty(t, dataVersionId)

	var deleteTxns []*filer_pb.ObjectTransactionRequest
	owner.mu.Lock()
	owner.txnCheck = func(req *filer_pb.ObjectTransactionRequest) { deleteTxns = append(deleteTxns, req) }
	owner.mu.Unlock()

	del := httptest.NewRequest(http.MethodDelete, "/bucket/key", nil)
	del = mux.SetURLVars(del, map[string]string{"bucket": "bucket", "object": "key"})
	delResult := httptest.NewRecorder()
	s3a.DeleteObjectHandler(delResult, del)
	require.Equal(t, http.StatusNoContent, delResult.Code, delResult.Body.String())
	markerId := delResult.Header().Get("x-amz-version-id")
	require.NotEmpty(t, markerId)
	require.NotEqual(t, dataVersionId, markerId)

	markerKey := "/buckets/bucket/key.versions/v_" + markerId
	owner.mu.Lock()
	require.Len(t, deleteTxns, 1, "the marker and the pointer flip must share one transaction")
	mutations := deleteTxns[0].Mutations
	require.Len(t, mutations, 2)
	require.Equal(t, filer_pb.ObjectMutation_PUT, mutations[0].Type)
	require.Equal(t, "/buckets/bucket/key.versions", mutations[0].Directory)
	require.Equal(t, "v_"+markerId, mutations[0].Entry.GetName())
	require.Equal(t, filer_pb.ObjectMutation_RECOMPUTE_LATEST, mutations[1].Type)
	require.NotNil(t, owner.entries[markerKey], "the marker must commit on the owner")
	pointer := owner.entries["/buckets/bucket/key.versions"]
	require.NotNil(t, pointer)
	require.Equal(t, markerId, string(pointer.Extended[s3_constants.ExtLatestVersionIdKey]))
	require.Equal(t, "true", string(pointer.Extended[s3_constants.ExtLatestVersionIsDeleteMarker]))
	owner.mu.Unlock()
	replica.mu.Lock()
	require.Nil(t, replica.entries[markerKey], "the replica must still be behind")
	replica.mu.Unlock()
}

// Two If-Match deletes can both pass the check made before the object write
// lock. The one that takes the lock second must see the first one's delete and
// fail its precondition instead of reporting a second successful delete.
func TestVersionedConditionalDeleteRechecksUnderLock(t *testing.T) {
	for _, state := range []string{s3_constants.VersioningEnabled, s3_constants.VersioningSuspended} {
		for _, raced := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/raced=%v", state, raced), func(t *testing.T) {
				filerImpl, s3a := newVersionedPutFiler(t)
				s3a.iam = &IdentityAccessManagement{}
				filerImpl.mu.Lock()
				filerImpl.entries["/buckets/b"].Extended[s3_constants.ExtVersioningKey] = []byte(state)
				filerImpl.mu.Unlock()
				filerAddr := s3a.option.Filers[0]
				s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, filerAddr)
				s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{filerAddr}, 1)

				locked := false
				s3a.newObjectWriteLock = func(bucket, object string) (objectWriteLock, error) {
					if raced && !locked {
						other := httptest.NewRequest(http.MethodDelete, "/b/k", nil)
						if _, code := s3a.deleteVersionedObject(other, bucket, object, "", state, nil); code != s3err.ErrNone {
							t.Fatalf("competing delete: %v", code)
						}
					}
					locked = true
					return noopObjectWriteLock{}, nil
				}

				r := httptest.NewRequest(http.MethodDelete, "/b/k", nil)
				r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "k"})
				r.Header.Set(s3_constants.IfMatch, `"abc123"`)
				w := httptest.NewRecorder()
				s3a.DeleteObjectHandler(w, r)

				require.True(t, locked, "the conditional delete must take the object write lock")
				want := http.StatusNoContent
				if raced {
					want = http.StatusPreconditionFailed
				}
				require.Equal(t, want, w.Code, w.Body.String())
				markers := 0
				filerImpl.mu.Lock()
				for key, entry := range filerImpl.entries {
					if strings.HasPrefix(key, "/buckets/b/k.versions/") && string(entry.Extended[s3_constants.ExtDeleteMarkerKey]) == "true" {
						markers++
					}
				}
				filerImpl.mu.Unlock()
				require.Equal(t, 1, markers, "exactly one delete may leave a marker")
			})
		}
	}
}

// A routed PUT does not take the object write lock, so it can commit between
// the If-Match check under that lock and the delete. The transaction that
// applies the delete must re-check If-Match against what the PUT made current.
func TestVersionedConditionalDeleteRechecksInDeleteTransaction(t *testing.T) {
	for _, state := range []string{s3_constants.VersioningEnabled, s3_constants.VersioningSuspended} {
		for _, tc := range []struct {
			name, ifMatch, putETag string
			batch                  bool
			want                   int
		}{
			{"overwritten", `"abc123"`, "def456", false, http.StatusPreconditionFailed},
			{"overwritten in a batch", `"abc123"`, "def456", true, http.StatusPreconditionFailed},
			{"same content", `"abc123"`, "abc123", false, http.StatusNoContent},
			{"any version", "*", "def456", false, http.StatusNoContent},
		} {
			t.Run(state+"/"+tc.name, func(t *testing.T) {
				filerImpl, s3a := newVersionedPutFiler(t)
				s3a.iam = &IdentityAccessManagement{}
				filerAddr := s3a.option.Filers[0]
				s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, filerAddr)
				s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{filerAddr}, 1)
				s3a.newObjectWriteLock = func(bucket, object string) (objectWriteLock, error) {
					return noopObjectWriteLock{}, nil
				}

				putId := generateVersionId(true)
				putName := "v_" + putId
				suspended := state == s3_constants.VersioningSuspended
				nullObject := func(etag string) *filer_pb.Entry {
					return &filer_pb.Entry{
						Name:       "k",
						Attributes: &filer_pb.FuseAttributes{FileSize: 1, Mtime: time.Now().Unix()},
						Extended: map[string][]byte{
							s3_constants.ExtETagKey:      []byte(etag),
							s3_constants.ExtVersionIdKey: []byte("null"),
						},
					}
				}
				raced := false
				filerImpl.mu.Lock()
				pointer := filerImpl.entries["/buckets/b/k.versions"]
				if suspended {
					filerImpl.entries["/buckets/b"].Extended[s3_constants.ExtVersioningKey] = []byte(state)
					filerImpl.entries["/buckets/b/k"] = nullObject("abc123")
					pointer.Extended = map[string][]byte{s3_constants.ExtNullVersionIsLatestKey: []byte("true")}
				}
				filerImpl.txnCheck = func(*filer_pb.ObjectTransactionRequest) {
					if raced {
						return
					}
					raced = true
					if suspended {
						filerImpl.entries["/buckets/b/k"] = nullObject(tc.putETag)
						return
					}
					filerImpl.entries["/buckets/b/k.versions/"+putName] = &filer_pb.Entry{
						Name:       putName,
						Attributes: &filer_pb.FuseAttributes{FileSize: 1},
						Extended: map[string][]byte{
							s3_constants.ExtETagKey:      []byte(tc.putETag),
							s3_constants.ExtVersionIdKey: []byte(putId),
						},
					}
					pointer.Extended[s3_constants.ExtLatestVersionIdKey] = []byte(putId)
					pointer.Extended[s3_constants.ExtLatestVersionFileNameKey] = []byte(putName)
				}
				filerImpl.mu.Unlock()

				code := http.StatusNoContent
				if tc.batch {
					body := `<Delete><Object><Key>k</Key><ETag>` + tc.ifMatch + `</ETag></Object></Delete>`
					r := httptest.NewRequest(http.MethodPost, "/b?delete", strings.NewReader(body))
					sum := md5.Sum([]byte(body))
					r.Header.Set("Content-Md5", base64.StdEncoding.EncodeToString(sum[:]))
					w := httptest.NewRecorder()
					s3a.DeleteMultipleObjectsHandler(w, mux.SetURLVars(r, map[string]string{"bucket": "b"}))
					require.Equal(t, http.StatusOK, w.Code, w.Body.String())
					var result DeleteObjectsResponse
					require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &result))
					if len(result.Errors) > 0 {
						require.Equal(t, "PreconditionFailed", result.Errors[0].Code)
						code = http.StatusPreconditionFailed
					}
				} else {
					r := httptest.NewRequest(http.MethodDelete, "/b/k", nil)
					r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "k"})
					r.Header.Set(s3_constants.IfMatch, tc.ifMatch)
					w := httptest.NewRecorder()
					s3a.DeleteObjectHandler(w, r)
					code = w.Code
				}

				require.True(t, raced, "the PUT must land after the check under the lock")
				require.Equal(t, tc.want, code)
				filerImpl.mu.Lock()
				defer filerImpl.mu.Unlock()
				pointer = filerImpl.entries["/buckets/b/k.versions"]
				latest := string(pointer.Extended[s3_constants.ExtLatestVersionFileNameKey])
				switch {
				case tc.want == http.StatusPreconditionFailed && suspended:
					require.Equal(t, tc.putETag, string(filerImpl.entries["/buckets/b/k"].Extended[s3_constants.ExtETagKey]), "the PUT's null version must survive")
					require.Nil(t, filerImpl.entries["/buckets/b/k.versions/v_null"], "no marker may hide it")
				case tc.want == http.StatusPreconditionFailed:
					require.Equal(t, putName, latest, "the PUT's version must stay current")
				case suspended:
					require.Nil(t, filerImpl.entries["/buckets/b/k"], "the null version must be deleted")
					require.Equal(t, "v_null", latest)
					require.Equal(t, "true", string(pointer.Extended[s3_constants.ExtLatestVersionIsDeleteMarker]))
					require.NotContains(t, pointer.Extended, s3_constants.ExtNullVersionIsLatestKey)
					require.Equal(t, "true", string(filerImpl.entries["/buckets/b/k.versions/v_null"].Extended[s3_constants.ExtDeleteMarkerKey]))
				default:
					require.NotEqual(t, putName, latest, "the marker must be current")
					require.Equal(t, "true", string(filerImpl.entries["/buckets/b/k.versions/"+latest].Extended[s3_constants.ExtDeleteMarkerKey]))
				}
			})
		}
	}
}

// A routed suspended PUT over a non-null latest version must make its null
// version current in the transaction that stores it: a conditional delete that
// commits right after it, matching the displaced version's ETag through the
// stale pointer, would otherwise remove the data the PUT reported written.
func TestSuspendedPutRetiresPointerBeforeConditionalDelete(t *testing.T) {
	filerImpl, s3a := newVersionedPutFiler(t)
	s3a.iam = &IdentityAccessManagement{}
	filerAddr := s3a.option.Filers[0]
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, filerAddr)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{filerAddr}, 1)
	s3a.newObjectWriteLock = func(bucket, object string) (objectWriteLock, error) {
		return noopObjectWriteLock{}, nil
	}
	filerImpl.mu.Lock()
	filerImpl.entries["/buckets/b"].Extended[s3_constants.ExtVersioningKey] = []byte(s3_constants.VersioningSuspended)
	displaced := string(filerImpl.entries["/buckets/b/k.versions"].Extended[s3_constants.ExtLatestVersionFileNameKey])
	filerImpl.mu.Unlock()

	deleteCode := 0
	filerImpl.afterTxn = func(req *filer_pb.ObjectTransactionRequest) {
		if deleteCode != 0 || len(req.Mutations) == 0 || req.Mutations[0].Type != filer_pb.ObjectMutation_PUT || req.Mutations[0].Entry.GetName() != "k" {
			return
		}
		r := httptest.NewRequest(http.MethodDelete, "/b/k", nil)
		r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "k"})
		r.Header.Set(s3_constants.IfMatch, `"abc123"`)
		w := httptest.NewRecorder()
		s3a.DeleteObjectHandler(w, r)
		deleteCode = w.Code
	}

	r := httptest.NewRequest(http.MethodPut, "/b/k", strings.NewReader("new"))
	etag, code, _ := s3a.putSuspendedVersioningObject(r, "b", "k", r.Body, "")
	require.Equal(t, s3err.ErrNone, code)
	require.Equal(t, http.StatusPreconditionFailed, deleteCode, "the delete must see the PUT's null version")

	filerImpl.mu.Lock()
	defer filerImpl.mu.Unlock()
	null := filerImpl.entries["/buckets/b/k"]
	require.NotNil(t, null, "the PUT's null version must survive")
	require.Equal(t, strings.Trim(etag, `"`), strings.Trim(string(null.Extended[s3_constants.ExtETagKey]), `"`))
	require.Nil(t, filerImpl.entries["/buckets/b/k.versions/v_null"])
	pointer := filerImpl.entries["/buckets/b/k.versions"].Extended
	require.Equal(t, "true", string(pointer[s3_constants.ExtNullVersionIsLatestKey]))
	require.NotContains(t, pointer, s3_constants.ExtLatestVersionFileNameKey)
	require.NotEmpty(t, filerImpl.entries["/buckets/b/k.versions/"+displaced].Extended[s3_constants.ExtNoncurrentSinceNsKey])
}

// A conditional delete of a specific version carries If-Match, ETag lists
// included, into the owner's transaction.
func TestVersionIdConditionalDeleteGuardsOnOwner(t *testing.T) {
	for _, tc := range []struct {
		ifMatch string
		etags   []string
	}{{`"abc123"`, []string{`"abc123"`}}, {`"other", "abc123"`, []string{`"other"`, `"abc123"`}}} {
		t.Run(tc.ifMatch, func(t *testing.T) {
			filerImpl, s3a := newVersionedPutFiler(t)
			s3a.iam = &IdentityAccessManagement{}
			filerAddr := s3a.option.Filers[0]
			s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, filerAddr)
			s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{filerAddr}, 1)
			s3a.newObjectWriteLock = func(bucket, object string) (objectWriteLock, error) {
				return nil, errors.New("a conditional version delete must not take the gateway lock")
			}
			versionId := latestVersionId(filerImpl)
			versionKey := "/buckets/b/k.versions/v_" + versionId

			var txns []*filer_pb.ObjectTransactionRequest
			filerImpl.mu.Lock()
			filerImpl.txnCheck = func(req *filer_pb.ObjectTransactionRequest) { txns = append(txns, req) }
			filerImpl.mu.Unlock()

			r := httptest.NewRequest(http.MethodDelete, "/b/k?versionId="+versionId, nil)
			r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "k"})
			r.Header.Set(s3_constants.IfMatch, tc.ifMatch)
			w := httptest.NewRecorder()
			s3a.DeleteObjectHandler(w, r)

			require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
			filerImpl.mu.Lock()
			defer filerImpl.mu.Unlock()
			require.Nil(t, filerImpl.entries[versionKey], "the version must be deleted")
			require.Len(t, txns, 1)
			guard := txns[0].Mutations[0]
			require.Equal(t, versionKey, guard.ConditionKey)
			require.Len(t, guard.GetCondition().GetClauses(), 1)
			require.Equal(t, filer_pb.WriteCondition_IF_ETAG_MATCH, guard.GetCondition().GetClauses()[0].Kind)
			require.Equal(t, tc.etags, guard.GetCondition().GetClauses()[0].Etags)
		})
	}
}

func batchDelete(t *testing.T, s3a *S3ApiServer, key, versionId string) DeleteObjectsResponse {
	t.Helper()
	return batchDeleteObjects(t, s3a, ObjectIdentifier{Key: key, VersionId: versionId})
}

func batchDeleteObjects(t *testing.T, s3a *S3ApiServer, objects ...ObjectIdentifier) DeleteObjectsResponse {
	t.Helper()
	body, err := xml.Marshal(DeleteObjectsRequest{Objects: objects})
	require.NoError(t, err)
	r := httptest.NewRequest(http.MethodPost, "/b?delete", strings.NewReader(string(body)))
	w := httptest.NewRecorder()
	s3a.DeleteMultipleObjectsHandler(w, mux.SetURLVars(r, map[string]string{"bucket": "b"}))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var response DeleteObjectsResponse
	require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &response), w.Body.String())
	return response
}

func batchDeleteServer(t *testing.T, keys ...string) (*S3ApiServer, *ambiguousPutFiler) {
	t.Helper()
	f := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{
		"/buckets/b": {Name: "b", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
	}}
	for _, key := range keys {
		f.entries["/buckets/b/"+key] = &filer_pb.Entry{Name: path.Base(key), IsDirectory: strings.HasSuffix(key, "dir"), Attributes: &filer_pb.FuseAttributes{Mtime: 784111777, Md5: []byte("0123456789abcdef")}}
	}
	s3a := newPutTestServer(t, startFakeFiler(t, f))
	s3a.iam = &IdentityAccessManagement{}
	return s3a, f
}

// A delete does not wait for the one before it, and the answer names the keys in the order of the request.
func TestBatchDeleteDeletesKeysSideBySide(t *testing.T) {
	keys := []string{"d", "a", "c", "b"}
	s3a, f := batchDeleteServer(t, keys...)
	var arrived atomic.Int32
	all := make(chan struct{})
	f.afterTxn = func(*filer_pb.ObjectTransactionRequest) {
		if int(arrived.Add(1)) == len(keys) {
			close(all)
		}
		select {
		case <-all:
		case <-time.After(2 * time.Second):
			t.Error("a key waited for the delete of another one")
		}
	}
	var objects []ObjectIdentifier
	for _, key := range keys {
		objects = append(objects, ObjectIdentifier{Key: key})
	}
	response := batchDeleteObjects(t, s3a, objects...)
	require.Empty(t, response.Errors)
	require.Equal(t, objects, response.DeletedObjects)
	require.Len(t, f.entries, 1)
}

// A key named twice is deleted once, and a directory marker goes after the keys in its directory,
// which is then empty and removed with it.
func TestBatchDeleteKeepsDependentKeysInOrder(t *testing.T) {
	const etag = `"30313233343536373839616263646566"`
	s3a, f := batchDeleteServer(t, "k", "dir", "dir/a")
	response := batchDeleteObjects(t, s3a, ObjectIdentifier{Key: "dir/"}, ObjectIdentifier{Key: "k", ETag: etag}, ObjectIdentifier{Key: "k", ETag: etag}, ObjectIdentifier{Key: "dir/a"})
	require.Equal(t, []ObjectIdentifier{{Key: "dir/"}, {Key: "k"}, {Key: "dir/a"}}, response.DeletedObjects)
	require.Len(t, response.Errors, 1)
	require.Equal(t, "NoSuchKey", response.Errors[0].Code)
	require.Len(t, f.entries, 1, "only the bucket is left")
}

// A marker in the directory of another goes first, so both directories are empty when removed.
func TestBatchDeleteRemovesNestedMarkersDeepestFirst(t *testing.T) {
	s3a, f := batchDeleteServer(t, "dir", "dir/subdir")
	var mu sync.Mutex
	childDone, parentFirst := false, false
	s3a.newObjectWriteLock = func(_, object string) (objectWriteLock, error) {
		mu.Lock()
		defer mu.Unlock()
		if object == "dir/" {
			parentFirst = !childDone
			return noopObjectWriteLock{}, nil
		}
		return releaseObjectWriteLock(func() {
			mu.Lock()
			childDone = true
			mu.Unlock()
		}), nil
	}
	response := batchDeleteObjects(t, s3a, ObjectIdentifier{Key: "dir/"}, ObjectIdentifier{Key: "dir/subdir/"})
	require.False(t, parentFirst, "dir/ was deleted before dir/subdir/")
	require.Empty(t, response.Errors)
	require.Equal(t, []ObjectIdentifier{{Key: "dir/"}, {Key: "dir/subdir/"}}, response.DeletedObjects)
	require.Len(t, f.entries, 1, "only the bucket is left")
}

// Like DeleteObject, the keys go to their write owner without the write lock, whose three round
// trips are more than the delete itself takes.
func TestBatchDeleteStaysOffTheWriteLock(t *testing.T) {
	for _, versioning := range []string{"", s3_constants.VersioningEnabled} {
		s3a, f := batchDeleteServer(t, "a", "b")
		owner := s3a.filerClient.GetCurrentFiler()
		s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, owner)
		s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{owner}, 1)
		s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: versioning})
		s3a.newObjectWriteLock = func(_, object string) (objectWriteLock, error) {
			t.Errorf("versioning %q: took the write lock of %s", versioning, object)
			return nil, nil
		}
		response := batchDeleteObjects(t, s3a, ObjectIdentifier{Key: "a"}, ObjectIdentifier{Key: "b"})
		require.Empty(t, response.Errors)
		require.Len(t, response.DeletedObjects, 2)
		require.Equal(t, versioning != "", response.DeletedObjects[0].DeleteMarker)
		require.Equal(t, versioning != "", f.entries["/buckets/b/a"] != nil)
	}
}

// A bucket that never had versioning holds the current object only, which a
// version id other than "null" does not name.
func TestBatchDeleteByVersionIdWithoutVersioning(t *testing.T) {
	for _, tc := range []struct {
		name, versionId string
		wantDeleted     bool
	}{
		{"a version id", "67127da8ee8502364d1a8a3dc0e500e4", false},
		{"the null version", "null", true},
		{"no version id", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
			f.put("/buckets/b", &filer_pb.Entry{Name: "k", Attributes: &filer_pb.FuseAttributes{Mtime: 784111777}})
			s3a := newPutTestServer(t, startFakeFiler(t, f))
			s3a.iam = &IdentityAccessManagement{}

			response := batchDelete(t, s3a, "k", tc.versionId)
			if tc.wantDeleted {
				require.Empty(t, response.Errors)
				require.Len(t, response.DeletedObjects, 1)
				require.Nil(t, f.entries["/buckets/b"]["k"])
				return
			}
			require.NotNil(t, f.entries["/buckets/b"]["k"], "the current object was deleted")
			require.Empty(t, response.DeletedObjects)
			require.Len(t, response.Errors, 1)
			require.Equal(t, "InvalidArgument", response.Errors[0].Code)
			require.Equal(t, "k", response.Errors[0].Key)
			require.Equal(t, tc.versionId, response.Errors[0].VersionId)
		})
	}
}

// The answer names a delete marker that was removed twice, as the version it was
// and as the marker. One that was created is named as the marker only.
func TestBatchDeleteNamesTheDeleteMarker(t *testing.T) {
	const object, marker = "67127da8ee8502364d1a8a3dc0e500e4", "67127da000000000000000000000000a"
	f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
	f.put("/buckets/b", &filer_pb.Entry{Name: "k.versions", IsDirectory: true, Extended: map[string][]byte{
		s3_constants.ExtLatestVersionIdKey:       []byte(marker),
		s3_constants.ExtLatestVersionFileNameKey: []byte("v_" + marker),
	}})
	for id, isMarker := range map[string]string{object: "false", marker: "true"} {
		f.put("/buckets/b/k.versions", &filer_pb.Entry{Name: "v_" + id, Attributes: &filer_pb.FuseAttributes{Mtime: 784111777}, Extended: map[string][]byte{
			s3_constants.ExtVersionIdKey:    []byte(id),
			s3_constants.ExtDeleteMarkerKey: []byte(isMarker),
		}})
	}
	s3a := newPutTestServer(t, startFakeFiler(t, f))
	s3a.iam = &IdentityAccessManagement{}
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningEnabled})

	removed := batchDelete(t, s3a, "k", marker)
	require.Empty(t, removed.Errors)
	require.Equal(t, []ObjectIdentifier{{Key: "k", VersionId: marker, DeleteMarker: true, DeleteMarkerVersionId: marker}}, removed.DeletedObjects)
	require.Nil(t, f.entries["/buckets/b/k.versions"]["v_"+marker])

	created := batchDelete(t, s3a, "k", "")
	require.Empty(t, created.Errors)
	require.Len(t, created.DeletedObjects, 1)
	require.True(t, created.DeletedObjects[0].DeleteMarker)
	require.NotEmpty(t, created.DeletedObjects[0].DeleteMarkerVersionId)
	require.Empty(t, created.DeletedObjects[0].VersionId)

	version := batchDelete(t, s3a, "k", object)
	require.Empty(t, version.Errors)
	require.Equal(t, []ObjectIdentifier{{Key: "k", VersionId: object}}, version.DeletedObjects)
}

// A suspended PUT leaves the null object current and no latest pointer. Deleting
// it by id has to leave the newest version in .versions as the latest, in a
// listing before anything reads the key.
func TestDeletingTheNullVersionMakesTheNextOneLatest(t *testing.T) {
	const older, newer = "67127da8ee8502364d1a8a3dc0e500e4", "67127da000000000000000000000000a"
	for _, tc := range []struct{ routed, batch, history bool }{
		{routed: true, history: true}, {routed: true, batch: true, history: true}, {routed: true},
		{history: true}, {batch: true, history: true}, {},
	} {
		t.Run(fmt.Sprintf("routed=%v/batch=%v/history=%v", tc.routed, tc.batch, tc.history), func(t *testing.T) {
			f := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{
				"/buckets/b/k": {Name: "k", Attributes: &filer_pb.FuseAttributes{Mtime: 784111777},
					Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")}},
			}}
			if tc.history {
				f.entries["/buckets/b/k.versions"] = &filer_pb.Entry{Name: "k.versions", IsDirectory: true,
					Attributes: &filer_pb.FuseAttributes{FileMode: uint32(0755) | 1<<31},
					Extended:   map[string][]byte{s3_constants.ExtNullVersionIsLatestKey: []byte("true")}}
				for _, id := range []string{older, newer} {
					f.entries["/buckets/b/k.versions/v_"+id] = &filer_pb.Entry{Name: "v_" + id, Attributes: &filer_pb.FuseAttributes{Mtime: 784111000},
						Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(id), s3_constants.ExtNoncurrentSinceNsKey: []byte("5")}}
				}
			}
			addr := startFakeFiler(t, f)
			s3a := newPutTestServer(t, addr)
			s3a.iam = &IdentityAccessManagement{}
			s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningSuspended})
			if tc.routed {
				s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addr)
				s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addr}, 1)
			}

			if tc.batch {
				require.Empty(t, batchDelete(t, s3a, "k", "null").Errors)
			} else {
				r := httptest.NewRequest(http.MethodDelete, "/b/k?versionId=null", nil)
				w := httptest.NewRecorder()
				s3a.DeleteObjectHandler(w, mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "k"}))
				require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
			}

			listing, err := s3a.listObjectVersions("b", "", "", "", "", 1000)
			require.NoError(t, err)
			latest := map[string]bool{}
			for _, entry := range listing.Entries {
				require.NotNil(t, entry.Version)
				latest[entry.Version.VersionId] = entry.Version.IsLatest
			}

			f.mu.Lock()
			defer f.mu.Unlock()
			require.Nil(t, f.entries["/buckets/b/k"])
			if !tc.history {
				require.Empty(t, latest)
				require.Nil(t, f.entries["/buckets/b/k.versions"])
				return
			}
			assert.Equal(t, map[string]bool{newer: true, older: false}, latest)
			pointer := f.entries["/buckets/b/k.versions"].Extended
			assert.Equal(t, "v_"+newer, string(pointer[s3_constants.ExtLatestVersionFileNameKey]))
			assert.NotContains(t, pointer, s3_constants.ExtNullVersionIsLatestKey)
			assert.NotContains(t, f.entries["/buckets/b/k.versions/v_"+newer].Extended, s3_constants.ExtNoncurrentSinceNsKey)
		})
	}
}

// Deleting the latest version by id makes the older version current again, so
// its NoncurrentSinceNs from the first overwrite must go: a later demotion that
// misses the re-stamp would otherwise expire it from that old time.
func TestDeleteLatestVersionClearsPromotedNoncurrentStamp(t *testing.T) {
	util_http.InitGlobalHttpClient()
	volume := startFakeVolumeServer(t)
	owner := &ambiguousPutFiler{volume: volume, apply: true, entries: map[string]*filer_pb.Entry{}}
	ownerAddr := startFakeFiler(t, owner)
	s3a := newPutTestServer(t, ownerAddr)
	s3a.iam = &IdentityAccessManagement{}
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("bucket", &BucketConfig{Name: "bucket", Versioning: s3_constants.VersioningEnabled})
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, ownerAddr)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{ownerAddr}, 1)

	put := func(body string) string {
		r := httptest.NewRequest(http.MethodPut, "/bucket/key", strings.NewReader(body))
		r = mux.SetURLVars(r, map[string]string{"bucket": "bucket", "object": "key"})
		w := httptest.NewRecorder()
		s3a.PutObjectHandler(w, r)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		return w.Header().Get("x-amz-version-id")
	}
	first := put("one")
	second := put("two")
	firstKey := "/buckets/bucket/key.versions/v_" + first

	owner.mu.Lock()
	require.NotEmpty(t, owner.entries[firstKey].Extended[s3_constants.ExtNoncurrentSinceNsKey], "first version not stamped when overwritten")
	owner.mu.Unlock()

	del := httptest.NewRequest(http.MethodDelete, "/bucket/key?versionId="+second, nil)
	del = mux.SetURLVars(del, map[string]string{"bucket": "bucket", "object": "key"})
	delResult := httptest.NewRecorder()
	s3a.DeleteObjectHandler(delResult, del)
	require.Equal(t, http.StatusNoContent, delResult.Code, delResult.Body.String())

	owner.mu.Lock()
	defer owner.mu.Unlock()
	pointer := owner.entries["/buckets/bucket/key.versions"]
	require.NotNil(t, pointer)
	require.Equal(t, "v_"+first, string(pointer.Extended[s3_constants.ExtLatestVersionFileNameKey]))
	_, stale := owner.entries[firstKey].Extended[s3_constants.ExtNoncurrentSinceNsKey]
	require.False(t, stale, "promoted version kept its NoncurrentSinceNs")
}

// The same promotion off the ring, where the gateway re-points the pointer.
func TestUpdateLatestVersionAfterDeletionClearsPromotedNoncurrentStamp(t *testing.T) {
	filer := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{
		"/buckets/bucket/key.versions": {
			Name:        "key.versions",
			IsDirectory: true,
			Attributes:  &filer_pb.FuseAttributes{FileMode: uint32(0755) | 1<<31},
			Extended: map[string][]byte{
				s3_constants.ExtLatestVersionIdKey:       []byte("200"),
				s3_constants.ExtLatestVersionFileNameKey: []byte("v_200"),
			},
		},
		"/buckets/bucket/key.versions/v_100": {
			Name:       "v_100",
			Attributes: &filer_pb.FuseAttributes{},
			Extended: map[string][]byte{
				s3_constants.ExtVersionIdKey:         []byte("100"),
				s3_constants.ExtNoncurrentSinceNsKey: []byte("5"),
			},
		},
	}}
	s3a := newPutTestServer(t, startFakeFiler(t, filer))

	require.NoError(t, s3a.updateLatestVersionAfterDeletion(context.Background(), "bucket", "key"))

	filer.mu.Lock()
	defer filer.mu.Unlock()
	require.Equal(t, "v_100", string(filer.entries["/buckets/bucket/key.versions"].Extended[s3_constants.ExtLatestVersionFileNameKey]))
	_, stale := filer.entries["/buckets/bucket/key.versions/v_100"].Extended[s3_constants.ExtNoncurrentSinceNsKey]
	require.False(t, stale, "promoted version kept its NoncurrentSinceNs")
}

// Off the ring, deleting the latest version re-points the pointer before the
// blob goes, and that path must clear the promoted version's stamp as well.
func TestDeleteLatestVersionOffRingClearsPromotedNoncurrentStamp(t *testing.T) {
	versionEntry := func(id string, ext map[string][]byte) *filer_pb.Entry {
		ext[s3_constants.ExtVersionIdKey] = []byte(id)
		return &filer_pb.Entry{Name: "v_" + id, Attributes: &filer_pb.FuseAttributes{}, Extended: ext}
	}
	filer := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{
		"/buckets/bucket/key.versions": {
			Name:        "key.versions",
			IsDirectory: true,
			Attributes:  &filer_pb.FuseAttributes{FileMode: uint32(0755) | 1<<31},
			Extended: map[string][]byte{
				s3_constants.ExtLatestVersionIdKey:       []byte("200"),
				s3_constants.ExtLatestVersionFileNameKey: []byte("v_200"),
			},
		},
		"/buckets/bucket/key.versions/v_100": versionEntry("100", map[string][]byte{s3_constants.ExtNoncurrentSinceNsKey: []byte("5")}),
		"/buckets/bucket/key.versions/v_200": versionEntry("200", map[string][]byte{}),
	}}
	s3a := newPutTestServer(t, startFakeFiler(t, filer))

	require.NoError(t, s3a.deleteVersionFile(context.Background(), "bucket", "key", "200", false))

	filer.mu.Lock()
	defer filer.mu.Unlock()
	require.Nil(t, filer.entries["/buckets/bucket/key.versions/v_200"])
	require.Equal(t, "v_100", string(filer.entries["/buckets/bucket/key.versions"].Extended[s3_constants.ExtLatestVersionFileNameKey]))
	_, stale := filer.entries["/buckets/bucket/key.versions/v_100"].Extended[s3_constants.ExtNoncurrentSinceNsKey]
	require.False(t, stale, "promoted version kept its NoncurrentSinceNs")
}

// Where the gateway repoints, for DeleteObjects or off the ring, the null version
// is the next one too if it was written after the versions that stay.
func TestDeleteLatestVersionMakesANewerNullVersionCurrent(t *testing.T) {
	version := func(id string, mtime int64, key, value string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "v_" + id, Attributes: &filer_pb.FuseAttributes{Mtime: mtime},
			Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(id), key: []byte(value)}}
	}
	marker := func(mtime int64) *filer_pb.Entry {
		return version("null", mtime, s3_constants.ExtDeleteMarkerKey, "true")
	}
	object := func(mtime int64) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "key", Attributes: &filer_pb.FuseAttributes{Mtime: mtime}}
	}
	for _, tc := range []struct {
		name           string
		object, marker *filer_pb.Entry
		want           string // "null" for the object
	}{
		{"null version written in between", object(150), nil, "null"},
		{"older null version", object(50), nil, "v_100"},
		{"directory of other keys", &filer_pb.Entry{Name: "key", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: 150, FileMode: uint32(0755) | 1<<31}}, nil, "v_100"},
		{"no null version", nil, nil, "v_100"},
		{"null delete marker written in between", nil, marker(150), "v_null"},
		{"older null delete marker", nil, marker(50), "v_100"},
		{"null delete marker of the same second", nil, marker(100), "v_100"},
		{"null delete marker the null version replaced", object(150), marker(150), "null"},
	} {
		for _, step := range []string{"before the delete", "after the delete"} {
			t.Run(tc.name+", repointed "+step, func(t *testing.T) {
				filer := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{
					"/buckets/bucket/key.versions": {
						Name:        "key.versions",
						IsDirectory: true,
						Attributes:  &filer_pb.FuseAttributes{FileMode: uint32(0755) | 1<<31},
						Extended: map[string][]byte{
							s3_constants.ExtLatestVersionIdKey:       []byte("200"),
							s3_constants.ExtLatestVersionFileNameKey: []byte("v_200"),
						},
					},
					"/buckets/bucket/key.versions/v_100": version("100", 100, s3_constants.ExtNoncurrentSinceNsKey, "5"),
				}}
				if tc.object != nil {
					filer.entries["/buckets/bucket/key"] = tc.object
				}
				if tc.marker != nil {
					filer.entries["/buckets/bucket/key.versions/v_null"] = tc.marker
				}
				s3a := newPutTestServer(t, startFakeFiler(t, filer))

				if step == "before the delete" {
					filer.entries["/buckets/bucket/key.versions/v_200"] = version("200", 200, s3_constants.ExtETagKey, "x")
					require.NoError(t, s3a.deleteVersionFile(context.Background(), "bucket", "key", "200", false))
				} else {
					require.NoError(t, s3a.updateLatestVersionAfterDeletion(context.Background(), "bucket", "key"))
				}

				filer.mu.Lock()
				defer filer.mu.Unlock()
				require.NotContains(t, filer.entries, "/buckets/bucket/key.versions/v_200")
				pointer := filer.entries["/buckets/bucket/key.versions"].Extended
				_, noncurrent := filer.entries["/buckets/bucket/key.versions/v_100"].Extended[s3_constants.ExtNoncurrentSinceNsKey]
				require.Equal(t, tc.want != "v_100", noncurrent, "the older version stays noncurrent unless it is the latest")
				if tc.want == "null" {
					require.Equal(t, map[string][]byte{s3_constants.ExtNullVersionIsLatestKey: []byte("true")}, pointer)
					return
				}
				require.Equal(t, tc.want, string(pointer[s3_constants.ExtLatestVersionFileNameKey]))
				require.Equal(t, tc.want, "v_"+string(pointer[s3_constants.ExtLatestVersionIdKey]))
				require.Equal(t, tc.want == "v_null", string(pointer[s3_constants.ExtLatestVersionIsDeleteMarker]) == "true")
				require.NotContains(t, pointer, s3_constants.ExtNullVersionIsLatestKey)
			})
		}
	}
}

// A rescan takes the null delete marker by its time, in whatever order the store
// lists the versions: Elasticsearch does by a hash.
func TestScanLatestVersionPlacesTheNullDeleteMarkerByTime(t *testing.T) {
	version := func(id string, mtime int64) *filer_pb.Entry {
		entry := &filer_pb.Entry{Name: "v_" + id, Attributes: &filer_pb.FuseAttributes{Mtime: mtime}, Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(id)}}
		if id == "null" {
			entry.Extended[s3_constants.ExtDeleteMarkerKey] = []byte("true")
		}
		return entry
	}
	for _, tc := range []struct {
		name   string
		newest int64
		null   int64
		want   string
	}{
		{"newer", 200, 250, "null"},
		{"of the same second", 200, 200, "200"},
		{"between two versions", 200, 150, "200"},
		{"older", 200, 50, "200"},
		// A slow copy has the time of its start, and the id of its end.
		{"newer than a copy that started before the other versions", 20, 30, "null"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			old, mid, newest, null := version("050", 50), version("100", 100), version("200", tc.newest), version("null", tc.null)
			for _, entries := range [][]*filer_pb.Entry{
				{old, mid, newest, null},
				{old, newest, null, mid},
				{mid, null, old, newest},
				{newest, null, mid, old},
				{null, newest, mid, old},
				{null, old, mid, newest},
			} {
				for _, pageSize := range []int{4, 3, 2, 1} {
					_, latest, _, _, err := scanLatestVersionEntry(func(_, _, startFrom string, _ bool, _ uint32) ([]*filer_pb.Entry, bool, error) {
						from := 1 + slices.IndexFunc(entries, func(entry *filer_pb.Entry) bool { return entry.Name == startFrom })
						to := min(from+pageSize, len(entries))
						return entries[from:to], to == len(entries), nil
					}, "/buckets/bucket/key.versions")
					require.NoError(t, err)
					require.Equal(t, tc.want, latest, "%d entries a page of %v", pageSize, entries)
				}
			}
		})
	}
}

// Both repoints take it by its time too.
func TestDeleteLatestVersionMindsTheNullDeleteMarkerInAnyListOrder(t *testing.T) {
	version := func(id string, mtime int64) *filer_pb.Entry {
		entry := &filer_pb.Entry{Name: "v_" + id, Attributes: &filer_pb.FuseAttributes{Mtime: mtime}, Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(id)}}
		if id == "null" {
			entry.Extended[s3_constants.ExtDeleteMarkerKey] = []byte("true")
		}
		return entry
	}
	for _, step := range []string{"before the delete", "after the delete"} {
		t.Run("repointed "+step, func(t *testing.T) {
			for range 20 {
				filer := &ambiguousPutFiler{apply: true, listsShuffled: true, entries: map[string]*filer_pb.Entry{
					"/buckets/bucket/key.versions": {
						Name:        "key.versions",
						IsDirectory: true,
						Attributes:  &filer_pb.FuseAttributes{FileMode: uint32(0755) | 1<<31},
						Extended: map[string][]byte{
							s3_constants.ExtLatestVersionIdKey:       []byte("300"),
							s3_constants.ExtLatestVersionFileNameKey: []byte("v_300"),
						},
					},
					"/buckets/bucket/key.versions/v_100":  version("100", 100),
					"/buckets/bucket/key.versions/v_200":  version("200", 20),
					"/buckets/bucket/key.versions/v_null": version("null", 30),
				}}
				s3a := newPutTestServer(t, startFakeFiler(t, filer))
				if step == "before the delete" {
					filer.entries["/buckets/bucket/key.versions/v_300"] = version("300", 300)
					require.NoError(t, s3a.deleteVersionFile(context.Background(), "bucket", "key", "300", false))
				} else {
					require.NoError(t, s3a.updateLatestVersionAfterDeletion(context.Background(), "bucket", "key"))
				}
				filer.mu.Lock()
				latest := string(filer.entries["/buckets/bucket/key.versions"].Extended[s3_constants.ExtLatestVersionFileNameKey])
				filer.mu.Unlock()
				require.Equal(t, "v_null", latest)
			}
		})
	}
}

// A tagging write that lands between the clear's read and its write must not be
// rolled back by it.
func TestClearVersionNoncurrentKeepsConcurrentUpdate(t *testing.T) {
	const key = "/buckets/bucket/key.versions/v_100"
	filer := &ambiguousPutFiler{entries: map[string]*filer_pb.Entry{
		key: {
			Name:       "v_100",
			Attributes: &filer_pb.FuseAttributes{},
			Extended: map[string][]byte{
				s3_constants.ExtVersionIdKey:         []byte("100"),
				s3_constants.ExtNoncurrentSinceNsKey: []byte("5"),
			},
		},
	}}
	updates := 0
	filer.txnCheck = func(*filer_pb.ObjectTransactionRequest) {
		if updates == 0 {
			filer.entries[key].Extended[s3_constants.AmzObjectTagging+"-k"] = []byte("v")
		}
		updates++
	}
	s3a := newPutTestServer(t, startFakeFiler(t, filer))

	s3a.clearVersionNoncurrent("/buckets/bucket/key.versions", "v_100")

	filer.mu.Lock()
	defer filer.mu.Unlock()
	require.Equal(t, 2, updates)
	stored := filer.entries[key]
	require.Equal(t, "v", string(stored.Extended[s3_constants.AmzObjectTagging+"-k"]), "concurrent tag write lost")
	_, stale := stored.Extended[s3_constants.ExtNoncurrentSinceNsKey]
	require.False(t, stale, "NoncurrentSinceNs not cleared after the retry")
}

// suspendedDeleteServer is a gateway whose key b/k is owned by a filer with a
// store of its own. The bucket is suspended, the key's null object is current
// and a version is older.
func suspendedDeleteServer(t *testing.T) (s3a *S3ApiServer, atOwner, atDefault *ambiguousPutFiler) {
	t.Helper()
	earlier := generateVersionId(true)
	stored := func() *ambiguousPutFiler {
		return &ambiguousPutFiler{volume: startFakeVolumeServer(t), apply: true, entries: map[string]*filer_pb.Entry{
			"/buckets/b": {Name: "b", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
			"/buckets/b/k": {Name: "k", Attributes: &filer_pb.FuseAttributes{FileSize: 1},
				Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")}},
			"/buckets/b/k.versions": {Name: "k.versions", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
				s3_constants.ExtNullVersionIsLatestKey: []byte("true"),
			}},
			"/buckets/b/k.versions/v_" + earlier: {Name: "v_" + earlier, Attributes: &filer_pb.FuseAttributes{FileSize: 1},
				Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(earlier)}},
		}}
	}
	atOwner, atDefault = stored(), stored()
	owner := startFakeFiler(t, atOwner)
	s3a = newPutTestServer(t, startFakeFiler(t, atDefault))
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningSuspended})
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, owner)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{owner}, 1)
	return s3a, atOwner, atDefault
}

// A delete in a suspended bucket commits on the key's write owner, where reads
// look: with the marker on another filer, a read after the delete would answer
// with the version before it.
func TestSuspendedDeleteCommitsOnTheWriteOwner(t *testing.T) {
	s3a, atOwner, atDefault := suspendedDeleteServer(t)
	r := httptest.NewRequest(http.MethodDelete, "/b/k", nil)
	result, code := s3a.deleteVersionedObject(r, "b", "k", "", s3_constants.VersioningSuspended, nil)
	if code != s3err.ErrNone || !result.deleteMarker || result.versionId != "null" {
		t.Fatalf("delete = %+v, %v, want the null delete marker", result, code)
	}
	latest, err := s3a.getLatestObjectVersion("b", "k")
	if err != nil {
		t.Fatal(err)
	}
	if string(latest.Extended[s3_constants.ExtDeleteMarkerKey]) != "true" {
		t.Errorf("a read after the delete finds %s", latest.Name)
	}
	if atOwner.txnCount != 1 {
		t.Errorf("the delete took %d transactions, want 1", atOwner.txnCount)
	}
	if atDefault.entries["/buckets/b/k.versions/v_null"] != nil {
		t.Error("the marker is on the default filer")
	}
}

// A delete whose answer is lost may have committed. Sent to the owner again, it
// would delete what another request has written since.
func TestSuspendedDeleteIsNotRepeatedOnTheWriteOwner(t *testing.T) {
	s3a, atOwner, atDefault := suspendedDeleteServer(t)
	later := &filer_pb.Entry{Name: "k", Attributes: &filer_pb.FuseAttributes{FileSize: 2}}
	atOwner.supersede, atOwner.txnErr = later, errors.New("the answer is lost")

	r := httptest.NewRequest(http.MethodDelete, "/b/k", nil)
	result, code := s3a.deleteVersionedObject(r, "b", "k", "", s3_constants.VersioningSuspended, nil)
	if code != s3err.ErrNone || !result.deleteMarker || result.versionId != "null" {
		t.Fatalf("delete = %+v, %v, want the null delete marker", result, code)
	}
	// Any filer hands a transaction to the owner.
	if sent := atOwner.txnCount + atDefault.txnCount; sent != 1 {
		t.Errorf("the delete was sent %d times", sent)
	}
	if atOwner.entries["/buckets/b/k"] != later {
		t.Error("the delete took the object written after it")
	}
	if atDefault.entries["/buckets/b/k.versions/v_null"] == nil {
		t.Error("no delete marker on the default filer")
	}
}

// A delete that removed the null version but could not write the marker fails,
// for the client to send it again: the steps on the default filer would delete a null
// version that a PUT has written there since.
func TestSuspendedDeleteFailsOnceTheNullVersionIsGone(t *testing.T) {
	s3a, atOwner, atDefault := suspendedDeleteServer(t)
	failed := int32(1)
	atOwner.txnResp = &filer_pb.ObjectTransactionResponse{Error: "mutation 1: store unavailable", FailedMutation: &failed}

	r := httptest.NewRequest(http.MethodDelete, "/b/k", nil)
	if _, code := s3a.deleteVersionedObject(r, "b", "k", "", s3_constants.VersioningSuspended, nil); code != s3err.ErrInternalError {
		t.Errorf("delete = %v, want InternalError", code)
	}
	if atDefault.entries["/buckets/b/k"] == nil {
		t.Error("the null version on the default filer is gone")
	}
}
