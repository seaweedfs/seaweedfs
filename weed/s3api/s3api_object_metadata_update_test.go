package s3api

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// objectWithData is the object o as a PUT stores it: its data in a chunk, its
// ETag and its owner in the extended attributes, and a tag.
func objectWithData(fid, etag, owner string) *filer_pb.Entry {
	return &filer_pb.Entry{Name: "o",
		Chunks:     []*filer_pb.FileChunk{{FileId: fid, Offset: 0, Size: 8}},
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 8, Mime: "text/plain"},
		Extended: map[string][]byte{
			s3_constants.ExtETagKey:     []byte(etag),
			s3_constants.ExtAmzOwnerKey: []byte(owner),
			S3TAG_PREFIX + "written":    []byte(etag),
		}}
}

func chunkFids(entry *filer_pb.Entry) (fids []string) {
	for _, chunk := range entry.GetChunks() {
		fids = append(fids, chunk.GetFileIdString())
	}
	return fids
}

func noEntryCheck(*filer_pb.Entry) error { return nil }

func noGovernanceBypass(*filer_pb.Entry) bool { return false }

func sendInBucketB(s3a *S3ApiServer, identity *Identity, method, target, body string, header map[string]string, serve func(*S3ApiServer, http.ResponseWriter, *http.Request)) *httptest.ResponseRecorder {
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, target, reader)
	for k, v := range header {
		req.Header.Set(k, v)
	}
	req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": strings.TrimPrefix(req.URL.Path, "/b/")})
	if identity != nil {
		req = req.WithContext(s3_constants.SetIdentityInContext(req.Context(), identity))
	}
	rr := httptest.NewRecorder()
	serve(s3a, rr, req)
	return rr
}

var retainUntil = time.Now().Add(24 * time.Hour).UTC().Truncate(time.Second)

// metadataUpdates are the S3 calls that change an object's entry in place, each
// with the policy action it is checked for and what it leaves on the entry. The
// retention and the legal hold need a bucket with object lock.
var metadataUpdates = []struct {
	name   string
	action string
	lock   bool
	ok     int
	send   func(s3a *S3ApiServer, identity *Identity, key string) *httptest.ResponseRecorder
	check  func(t *testing.T, entry *filer_pb.Entry)
}{
	{name: "PutObjectTagging", action: "s3:PutObjectTagging", ok: http.StatusOK,
		send: func(s3a *S3ApiServer, identity *Identity, key string) *httptest.ResponseRecorder {
			return sendInBucketB(s3a, identity, http.MethodPut, "/b/"+key+"?tagging", dirKeyTagSet, nil, (*S3ApiServer).PutObjectTaggingHandler)
		}, check: func(t *testing.T, entry *filer_pb.Entry) {
			require.Equal(t, "dirkey", string(entry.Extended[S3TAG_PREFIX+"k"]))
			require.NotContains(t, entry.Extended, S3TAG_PREFIX+"written")
		}},
	{name: "DeleteObjectTagging", action: "s3:DeleteObjectTagging", ok: http.StatusNoContent,
		send: func(s3a *S3ApiServer, identity *Identity, key string) *httptest.ResponseRecorder {
			return sendInBucketB(s3a, identity, http.MethodDelete, "/b/"+key+"?tagging", "", nil, (*S3ApiServer).DeleteObjectTaggingHandler)
		}, check: func(t *testing.T, entry *filer_pb.Entry) {
			require.NotContains(t, entry.Extended, S3TAG_PREFIX+"written")
		}},
	{name: "PutObjectAcl", action: "s3:PutObjectAcl", ok: http.StatusOK,
		send: func(s3a *S3ApiServer, identity *Identity, key string) *httptest.ResponseRecorder {
			return sendInBucketB(s3a, identity, http.MethodPut, "/b/"+key+"?acl", "", map[string]string{s3_constants.AmzCannedAcl: "private"}, (*S3ApiServer).PutObjectAclHandler)
		}, check: func(t *testing.T, entry *filer_pb.Entry) {
			require.NotEmpty(t, entry.Extended[s3_constants.ExtAmzAclKey])
		}},
	{name: "PutObjectRetention", action: "s3:PutObjectRetention", lock: true, ok: http.StatusOK,
		send: func(s3a *S3ApiServer, identity *Identity, key string) *httptest.ResponseRecorder {
			body := `<Retention xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Mode>GOVERNANCE</Mode><RetainUntilDate>` +
				retainUntil.Format(time.RFC3339) + `</RetainUntilDate></Retention>`
			return sendInBucketB(s3a, identity, http.MethodPut, "/b/"+key+"?retention", body, nil, (*S3ApiServer).PutObjectRetentionHandler)
		}, check: func(t *testing.T, entry *filer_pb.Entry) {
			require.Equal(t, s3_constants.RetentionModeGovernance, string(entry.Extended[s3_constants.ExtObjectLockModeKey]))
			require.Equal(t, strconv.FormatInt(retainUntil.Unix(), 10), string(entry.Extended[s3_constants.ExtRetentionUntilDateKey]))
			require.NotZero(t, entry.WormEnforcedAtTsNs, "the filer's own WORM rules count from it")
		}},
	{name: "PutObjectLegalHold", action: "s3:PutObjectLegalHold", lock: true, ok: http.StatusOK,
		send: func(s3a *S3ApiServer, identity *Identity, key string) *httptest.ResponseRecorder {
			body := `<LegalHold xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>ON</Status></LegalHold>`
			return sendInBucketB(s3a, identity, http.MethodPut, "/b/"+key+"?legal-hold", body, nil, (*S3ApiServer).PutObjectLegalHoldHandler)
		}, check: func(t *testing.T, entry *filer_pb.Entry) {
			require.Equal(t, s3_constants.LegalHoldOn, string(entry.Extended[s3_constants.ExtLegalHoldKey]))
		}},
}

var metadataUpdateBuckets = []struct {
	name   string
	config *BucketConfig
}{
	{name: "unversioned", config: &BucketConfig{Name: "b"}},
	{name: "suspended", config: &BucketConfig{Name: "b", Versioning: s3_constants.VersioningSuspended}},
	{name: "object lock", config: &BucketConfig{Name: "b", Versioning: s3_constants.VersioningEnabled,
		ObjectLockConfig: &ObjectLockConfiguration{ObjectLockEnabled: s3_constants.ObjectLockEnabled}}},
}

func newMetadataUpdateServer(t *testing.T, config *BucketConfig) (*S3ApiServer, *ambiguousPutFiler) {
	s3a, filer, _ := newHeaderTestServer(t, "")
	s3a.bucketConfigCache.Set("b", config)
	return s3a, filer
}

// forEachMetadataUpdate runs test for every call in every bucket that supports it.
func forEachMetadataUpdate(t *testing.T, buckets []string, test func(t *testing.T, s3a *S3ApiServer, filer *ambiguousPutFiler, op int)) {
	for _, bucket := range metadataUpdateBuckets {
		if !strings.Contains(strings.Join(buckets, ","), bucket.name) {
			continue
		}
		for i, op := range metadataUpdates {
			if op.lock && bucket.config.ObjectLockConfig == nil {
				continue
			}
			t.Run(bucket.name+"/"+op.name, func(t *testing.T) {
				s3a, filer := newMetadataUpdateServer(t, bucket.config)
				test(t, s3a, filer, i)
			})
		}
	}
}

// An update reads the entry, changes it and writes it back whole. A PUT of the
// object in between replaced the entry, and the write-back put the old one back:
// the old chunks, which the PUT had queued for deletion, without the new ones,
// which the filer then deleted. The write-back now fails its condition, and the
// update is made again on the object the PUT stored.
func TestObjectMetadataUpdatesKeepAnObjectWrittenMeanwhile(t *testing.T) {
	forEachMetadataUpdate(t, []string{"unversioned", "suspended", "object lock"}, func(t *testing.T, s3a *S3ApiServer, filer *ambiguousPutFiler, i int) {
		op := metadataUpdates[i]
		filer.mu.Lock()
		filer.entries["/buckets/b/o"] = objectWithData("3,0100000001", "e1", "owner")
		updates := 0
		filer.beforeUpdate = func() {
			if updates == 0 {
				filer.entries["/buckets/b/o"] = objectWithData("3,0200000002", "e2", "owner")
			}
			updates++
		}
		filer.mu.Unlock()

		rr := op.send(s3a, nil, "o")

		require.Equal(t, op.ok, rr.Code, rr.Body.String())
		filer.mu.Lock()
		defer filer.mu.Unlock()
		require.Equal(t, 2, updates)
		stored := filer.entries["/buckets/b/o"]
		require.Equal(t, []string{"3,0200000002"}, chunkFids(stored), "the object written meanwhile lost its data")
		require.Equal(t, "e2", string(stored.Extended[s3_constants.ExtETagKey]))
		op.check(t, stored)
	})
}

// An object written again on every attempt gets OperationAborted, and
// keeps what the last write stored.
func TestObjectMetadataUpdateOfAnObjectKeptBeingWritten(t *testing.T) {
	forEachMetadataUpdate(t, []string{"object lock"}, func(t *testing.T, s3a *S3ApiServer, filer *ambiguousPutFiler, i int) {
		filer.mu.Lock()
		filer.entries["/buckets/b/o"] = objectWithData("3,0100000001", "e1", "owner")
		updates := 0
		filer.beforeUpdate = func() {
			updates++
			filer.entries["/buckets/b/o"] = objectWithData(fmt.Sprintf("3,0%d00000000", updates+1), fmt.Sprintf("e%d", updates+1), "owner")
		}
		filer.mu.Unlock()

		rr := metadataUpdates[i].send(s3a, nil, "o")

		requireS3Error(t, rr, s3err.ErrOperationAborted)
		filer.mu.Lock()
		defer filer.mu.Unlock()
		require.Equal(t, objectUpdateAttempts, updates)
		last := objectWithData(fmt.Sprintf("3,0%d00000000", updates+1), fmt.Sprintf("e%d", updates+1), "owner")
		require.Equal(t, last.String(), filer.entries["/buckets/b/o"].String())
	})
}

// A bucket policy that refuses the call on objects tagged secret is checked again
// on the object written meanwhile, which is.
func TestObjectMetadataUpdatesCheckThePolicyOnTheObjectWritten(t *testing.T) {
	classified := func(fid, classification string) *filer_pb.Entry {
		entry := objectWithData(fid, "e-"+classification, "owner")
		entry.Extended[S3TAG_PREFIX+"classification"] = []byte(classification)
		return entry
	}
	identity := &Identity{Name: "writer", PrincipalArn: "arn:aws:iam::123456789012:user/writer"}
	forEachMetadataUpdate(t, []string{"unversioned", "object lock"}, func(t *testing.T, s3a *S3ApiServer, filer *ambiguousPutFiler, i int) {
		op := metadataUpdates[i]
		s3a.policyEngine = NewBucketPolicyEngine()
		require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", `{
			"Version": "2012-10-17",
			"Statement": [
				{"Effect": "Allow", "Principal": "*", "Action": "s3:*", "Resource": ["arn:aws:s3:::b", "arn:aws:s3:::b/*"]},
				{"Effect": "Deny", "Principal": "*", "Action": "`+op.action+`", "Resource": "arn:aws:s3:::b/*",
				 "Condition": {"StringEquals": {"s3:ExistingObjectTag/classification": ["secret"]}}}
			]
		}`))
		filer.mu.Lock()
		filer.entries["/buckets/b/o"] = classified("3,0100000001", "public")
		filer.beforeUpdate = func() {
			filer.entries["/buckets/b/o"] = classified("3,0200000002", "secret")
		}
		filer.mu.Unlock()

		rr := op.send(s3a, identity, "o")

		requireS3Error(t, rr, s3err.ErrAccessDenied)
		filer.mu.Lock()
		defer filer.mu.Unlock()
		require.Equal(t, classified("3,0200000002", "secret").String(), filer.entries["/buckets/b/o"].String())
	})
}

// An object deleted between the read and the write-back is not written back,
// nor is a delete marker found in its place.
func TestObjectMetadataUpdateOfAnObjectDeletedMeanwhile(t *testing.T) {
	for _, deleteMarker := range []bool{false, true} {
		t.Run(fmt.Sprintf("delete marker %v", deleteMarker), func(t *testing.T) {
			forEachMetadataUpdate(t, []string{"object lock"}, func(t *testing.T, s3a *S3ApiServer, filer *ambiguousPutFiler, i int) {
				filer.mu.Lock()
				filer.entries["/buckets/b/o"] = objectWithData("3,0100000001", "e1", "owner")
				marker := &filer_pb.Entry{Name: "o", Attributes: &filer_pb.FuseAttributes{},
					Extended: map[string][]byte{s3_constants.ExtDeleteMarkerKey: []byte("true")}}
				filer.beforeUpdate = func() {
					if deleteMarker {
						filer.entries["/buckets/b/o"] = marker
					} else {
						delete(filer.entries, "/buckets/b/o")
					}
				}
				filer.mu.Unlock()

				rr := metadataUpdates[i].send(s3a, nil, "o")

				requireS3Error(t, rr, s3err.ErrNoSuchKey)
				filer.mu.Lock()
				defer filer.mu.Unlock()
				if deleteMarker {
					require.Equal(t, marker.String(), filer.entries["/buckets/b/o"].String())
				} else {
					require.NotContains(t, filer.entries, "/buckets/b/o")
				}
			})
		})
	}
}

// Small objects keep their data inline, without chunks, with or without the
// ETag a gateway PUT stores (a mount or a filer upload stores none).
func TestObjectMetadataUpdateKeepsInlineDataWrittenMeanwhile(t *testing.T) {
	for _, withETag := range []bool{true, false} {
		t.Run(fmt.Sprintf("etag stored %v", withETag), func(t *testing.T) {
			inline := func(content string) *filer_pb.Entry {
				entry := objectWithData("", "e-"+content, "owner")
				entry.Chunks, entry.Content = nil, []byte(content)
				if !withETag {
					delete(entry.Extended, s3_constants.ExtETagKey)
				}
				return entry
			}
			s3a, filer, _ := newHeaderTestServer(t, "")
			filer.mu.Lock()
			filer.entries["/buckets/b/o"] = inline("v1")
			updates := 0
			filer.beforeUpdate = func() {
				if updates == 0 {
					filer.entries["/buckets/b/o"] = inline("v2")
				}
				updates++
			}
			filer.mu.Unlock()

			rr := taggingInBucketB(s3a, http.MethodPut, "o", dirKeyTagSet)

			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			filer.mu.Lock()
			defer filer.mu.Unlock()
			require.Equal(t, 2, updates)
			stored := filer.entries["/buckets/b/o"]
			require.Equal(t, "v2", string(stored.Content), "the object written meanwhile was replaced by the old one")
			require.Equal(t, "dirkey", string(stored.Extended[S3TAG_PREFIX+"k"]))
		})
	}
}

// The same bytes written again keep their ETag but get new chunks; the old
// ones are deleted, so the write-back must not point the key back at them.
func TestObjectMetadataUpdateKeepsTheSameBytesWrittenAgain(t *testing.T) {
	s3a, filer, _ := newHeaderTestServer(t, "")
	filer.mu.Lock()
	filer.entries["/buckets/b/o"] = objectWithData("3,0100000001", "e1", "owner")
	updates := 0
	filer.beforeUpdate = func() {
		if updates == 0 {
			filer.entries["/buckets/b/o"] = objectWithData("3,0200000002", "e1", "owner")
		}
		updates++
	}
	filer.mu.Unlock()

	rr := taggingInBucketB(s3a, http.MethodPut, "o", dirKeyTagSet)

	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	filer.mu.Lock()
	defer filer.mu.Unlock()
	require.Equal(t, 2, updates)
	stored := filer.entries["/buckets/b/o"]
	require.Equal(t, []string{"3,0200000002"}, chunkFids(stored), "the key points at the chunks the write replaced")
	require.Equal(t, "dirkey", string(stored.Extended[S3TAG_PREFIX+"k"]))
}

// complianceLocked is the object o with a COMPLIANCE retention set until a day
// and an hour from now.
func complianceLocked() *filer_pb.Entry {
	locked := objectWithData("3,0100000001", "e1", "owner")
	locked.Extended[s3_constants.ExtObjectLockModeKey] = []byte(s3_constants.RetentionModeCompliance)
	locked.Extended[s3_constants.ExtRetentionUntilDateKey] = []byte(strconv.FormatInt(retainUntil.Add(time.Hour).Unix(), 10))
	return locked
}

// A retention set while the tags are being written stays: the tags are written
// onto the entry that has it, instead of the entry read before it.
func TestObjectMetadataUpdateKeepsAConcurrentRetention(t *testing.T) {
	s3a, filer, _ := newHeaderTestServer(t, "")
	filer.mu.Lock()
	filer.entries["/buckets/b/o"] = objectWithData("3,0100000001", "e1", "owner")
	updates := 0
	filer.beforeUpdate = func() {
		if updates == 0 {
			filer.entries["/buckets/b/o"] = complianceLocked()
		}
		updates++
	}
	filer.mu.Unlock()

	rr := taggingInBucketB(s3a, http.MethodPut, "o", dirKeyTagSet)

	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	filer.mu.Lock()
	defer filer.mu.Unlock()
	require.Equal(t, 2, updates)
	stored := filer.entries["/buckets/b/o"]
	require.Equal(t, s3_constants.RetentionModeCompliance, string(stored.Extended[s3_constants.ExtObjectLockModeKey]), "the retention was dropped")
	require.Equal(t, string(complianceLocked().Extended[s3_constants.ExtRetentionUntilDateKey]), string(stored.Extended[s3_constants.ExtRetentionUntilDateKey]))
	require.Equal(t, "dirkey", string(stored.Extended[S3TAG_PREFIX+"k"]))
}

// A COMPLIANCE retention set while a GOVERNANCE one is being written is checked
// on the new read: it cannot be changed, so the request is refused.
func TestPutObjectRetentionChecksARetentionSetMeanwhile(t *testing.T) {
	s3a, filer := newMetadataUpdateServer(t, metadataUpdateBuckets[2].config)
	filer.mu.Lock()
	filer.entries["/buckets/b/o"] = objectWithData("3,0100000001", "e1", "owner")
	filer.beforeUpdate = func() {
		filer.entries["/buckets/b/o"] = complianceLocked()
	}
	filer.mu.Unlock()

	rr := metadataUpdates[3].send(s3a, nil, "o")

	requireS3Error(t, rr, s3err.ErrAccessDenied)
	filer.mu.Lock()
	defer filer.mu.Unlock()
	require.Equal(t, complianceLocked().String(), filer.entries["/buckets/b/o"].String())
}

// The ACL's grants were checked against the owner read; an object another owner
// wrote meanwhile does not get them.
func TestPutObjectAclOfAnObjectWrittenByAnotherOwnerMeanwhile(t *testing.T) {
	s3a, filer, _ := newHeaderTestServer(t, "")
	filer.mu.Lock()
	filer.entries["/buckets/b/o"] = objectWithData("3,0100000001", "e1", "owner")
	filer.beforeUpdate = func() {
		filer.entries["/buckets/b/o"] = objectWithData("3,0200000002", "e2", "another-owner")
	}
	filer.mu.Unlock()

	rr := metadataUpdates[2].send(s3a, nil, "o")

	requireS3Error(t, rr, s3err.ErrOperationAborted)
	filer.mu.Lock()
	defer filer.mu.Unlock()
	stored := filer.entries["/buckets/b/o"]
	require.Equal(t, "another-owner", string(stored.Extended[s3_constants.ExtAmzOwnerKey]))
	require.Empty(t, stored.Extended[s3_constants.ExtAmzAclKey])
}

// A refusal the filer names, such as a lock's, is not the entry written again:
// it is answered at once rather than read again.
func TestObjectMetadataUpdateDoesNotRetryANamedRefusal(t *testing.T) {
	refused, err := status.New(codes.FailedPrecondition, "lock not held").WithDetails(
		&errdetails.ErrorInfo{Reason: filer_pb.FilerError_LOCK_NOT_HELD.String(), Domain: "seaweedfs"})
	require.NoError(t, err)
	s3a, filer, _ := newHeaderTestServer(t, "")
	filer.mu.Lock()
	filer.entries["/buckets/b/o"] = objectWithData("3,0100000001", "e1", "owner")
	filer.updateErr, filer.updateFailKey = refused.Err(), "/buckets/b/o"
	updates := 0
	filer.beforeUpdate = func() { updates++ }
	filer.mu.Unlock()

	rr := taggingInBucketB(s3a, http.MethodPut, "o", dirKeyTagSet)

	requireS3Error(t, rr, s3err.ErrInternalError)
	filer.mu.Lock()
	defer filer.mu.Unlock()
	require.Equal(t, 1, updates)
}

// Two updates of a version's metadata, both answered with success, are both
// there afterwards: a legal hold or a retention is not undone by tags written at
// the same time.
func TestMetadataUpdatesOfAVersionKeepEachOther(t *testing.T) {
	for _, op := range metadataUpdates {
		for _, tc := range []struct {
			name, key string
			noOwner   bool
		}{{name: "o", key: "o"}, {name: "dir/", key: "dir/"}, {name: "o without an owner", key: "o", noOwner: true}} {
			t.Run(op.name+" "+tc.name, func(t *testing.T) {
				key := tc.key
				s3a, filer := newMetadataUpdateServer(t, metadataUpdateBuckets[2].config)
				if !tc.noOwner {
					owner := startFakeFiler(t, filer)
					s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, owner)
					s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{owner}, 1)
				}
				versions := "/buckets/b/" + key + ".versions"
				path := versions + "/v_v1"
				version := objectWithData("3,0100000001", "e1", "owner")
				version.Name = "v_v1"
				version.Extended[s3_constants.ExtVersionIdKey] = []byte("v1")
				const other = "X-Amz-Meta-Written-Meanwhile"
				var routes []string
				filer.mu.Lock()
				filer.entries[versions] = &filer_pb.Entry{Name: util.FullPath(versions).Name(), IsDirectory: true, Extended: map[string][]byte{
					s3_constants.ExtLatestVersionIdKey: []byte("v1"), s3_constants.ExtLatestVersionFileNameKey: []byte("v_v1"),
				}}
				filer.entries[path] = version
				filer.txnCheck = func(req *filer_pb.ObjectTransactionRequest) {
					filer.entries[path].Extended[other] = []byte("yes")
					routes = append(routes, req.RouteKey)
				}
				filer.mu.Unlock()

				rr := op.send(s3a, nil, key)

				require.Equal(t, op.ok, rr.Code, rr.Body.String())
				filer.mu.Lock()
				defer filer.mu.Unlock()
				stored := filer.entries[path]
				op.check(t, stored)
				require.Equal(t, "yes", string(stored.Extended[other]), "the update made meanwhile is undone")
				require.Equal(t, []string{"3,0100000001"}, chunkFids(stored))
				require.Equal(t, 2, filer.txnCount)
				require.Empty(t, filer.updateConds, "UpdateEntry goes to the filer of the version file's own path")
				route := s3a.objectRouteKey("b", key)
				require.Equal(t, []string{route, route}, routes, "the key the owner comes from")
			})
		}
	}
}

// A filer without transactions takes the update of a version as an UpdateEntry,
// under the same condition.
func TestMetadataUpdateOfAVersionOnAFilerWithoutTransactions(t *testing.T) {
	const path = "/buckets/b/o.versions/v_v1"
	version := objectWithData("3,0100000001", "e1", "owner")
	version.Name = "v_v1"
	version.Extended[s3_constants.ExtVersionIdKey] = []byte("v1")
	filer := &ambiguousPutFiler{entries: map[string]*filer_pb.Entry{path: version}}
	updates := 0
	filer.beforeUpdate = func() {
		if updates++; updates == 1 {
			filer.entries[path].Extended[s3_constants.ExtLegalHoldKey] = []byte(s3_constants.LegalHoldOn)
		}
	}
	s3a := newPutTestServer(t, startFakeFiler(t, &filerWithoutTransactions{filer}))

	_, _, err := s3a.updateObjectEntry("", "/buckets/b/o.versions", "v_v1", true, func(entry *filer_pb.Entry) (bool, error) {
		entry.Extended[S3TAG_PREFIX+"k"] = []byte("v")
		return true, nil
	})

	require.NoError(t, err)
	filer.mu.Lock()
	defer filer.mu.Unlock()
	require.Equal(t, 2, updates)
	require.Equal(t, "v", string(filer.entries[path].Extended[S3TAG_PREFIX+"k"]))
	require.Equal(t, s3_constants.LegalHoldOn, string(filer.entries[path].Extended[s3_constants.ExtLegalHoldKey]))
}

// A new version makes the one before it noncurrent. The stamp for that leaves a
// retention set on it at the same time, as well as its other metadata.
func TestNoncurrentStampKeepsARetentionSetMeanwhile(t *testing.T) {
	const versions = "/buckets/b/o.versions"
	retention := strconv.FormatInt(retainUntil.Unix(), 10)
	previous := objectWithData("3,0100000001", "e1", "owner")
	previous.Name = "v_v1"
	previous.Extended[s3_constants.ExtVersionIdKey] = []byte("v1")
	filer := &ambiguousPutFiler{entries: map[string]*filer_pb.Entry{
		versions: {Name: "o.versions", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
			s3_constants.ExtLatestVersionIdKey: []byte("v1"), s3_constants.ExtLatestVersionFileNameKey: []byte("v_v1"),
		}},
		versions + "/v_v1": previous,
	}}
	setMeanwhile := func() {
		filer.entries[versions+"/v_v1"].Extended[s3_constants.ExtRetentionUntilDateKey] = []byte(retention)
	}
	filer.beforeUpdate = setMeanwhile
	var routes []string
	filer.txnCheck = func(req *filer_pb.ObjectTransactionRequest) {
		setMeanwhile()
		routes = append(routes, req.RouteKey)
	}
	s3a := newPutTestServer(t, startFakeFiler(t, filer))

	s3a.markVersionNoncurrent("/buckets/b", "o.versions", "v_v1", 7)
	s3a.markVersionNoncurrent("/buckets/b", "o.versions", "v_gone", 7)

	filer.mu.Lock()
	defer filer.mu.Unlock()
	stored := filer.entries[versions+"/v_v1"]
	require.Equal(t, retention, string(stored.Extended[s3_constants.ExtRetentionUntilDateKey]), "the retention is undone")
	require.Equal(t, "7", string(stored.Extended[s3_constants.ExtNoncurrentSinceNsKey]))
	require.Equal(t, "owner", string(stored.Extended[s3_constants.ExtAmzOwnerKey]))
	require.Equal(t, []string{"3,0100000001"}, chunkFids(stored))
	require.NotContains(t, filer.entries, versions+"/v_gone")
	route := s3a.objectRouteKey("b", "o")
	require.Equal(t, []string{route, route, ""}, routes, "a version the owner does not have is looked for on the current filer")
}

// A version just stored on the current filer may not be on the owner of the
// object yet. It gets its noncurrent stamp all the same.
func TestNoncurrentStampOfAVersionTheOwnerDoesNotHaveYet(t *testing.T) {
	const path = "/buckets/b/o.versions/v_v1"
	version := objectWithData("3,0100000001", "e1", "owner")
	version.Name = "v_v1"
	filer := &ambiguousPutFiler{entries: map[string]*filer_pb.Entry{path: version}}
	filer.txnCheck = func(req *filer_pb.ObjectTransactionRequest) {
		filer.txnResp = nil
		if req.RouteKey == "" {
			return
		}
		// The owner answers: without the condition it has nothing to patch.
		filer.txnResp = &filer_pb.ObjectTransactionResponse{}
		if req.Condition != nil {
			filer.txnResp.ErrorCode = filer_pb.FilerError_PRECONDITION_FAILED
		}
	}
	s3a := newPutTestServer(t, startFakeFiler(t, filer))

	s3a.markVersionNoncurrent("/buckets/b", "o.versions", "v_v1", 7)

	filer.mu.Lock()
	defer filer.mu.Unlock()
	stored := filer.entries[path]
	require.Equal(t, "7", string(stored.Extended[s3_constants.ExtNoncurrentSinceNsKey]))
	require.Equal(t, []string{"3,0100000001"}, chunkFids(stored))
}

// Deleting a null version that other keys are nested under leaves its path to
// a bare directory. An update that meets it on a new read answers NoSuchKey, as
// the first read would have, rather than writing to the directory.
func TestObjectMetadataUpdateOfANullVersionDeletedMeanwhile(t *testing.T) {
	prefixObject := func() *filer_pb.Entry {
		entry := prefixObjectEntry()
		entry.Name = "o"
		entry.Extended[s3_constants.ExtAmzOwnerKey] = []byte("owner")
		entry.Extended[S3TAG_PREFIX+"written"] = []byte("p")
		return entry
	}
	bare := &filer_pb.Entry{Name: "o", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755)}}
	forEachMetadataUpdate(t, []string{"object lock"}, func(t *testing.T, s3a *S3ApiServer, filer *ambiguousPutFiler, i int) {
		filer.mu.Lock()
		filer.entries["/buckets/b/o"] = prefixObject()
		filer.beforeUpdate = func() {
			filer.entries["/buckets/b/o"] = proto.Clone(bare).(*filer_pb.Entry)
		}
		filer.mu.Unlock()

		rr := metadataUpdates[i].send(s3a, nil, "o")

		requireS3Error(t, rr, s3err.ErrNoSuchKey)
		filer.mu.Lock()
		defer filer.mu.Unlock()
		require.Equal(t, bare.String(), filer.entries["/buckets/b/o"].String())
	})
}

// A key whose directory is only named like a .versions directory, such as
// "r.versions/o", is an ordinary object: its update keeps the condition.
func TestObjectMetadataUpdateOfAKeyInADirectoryNamedLikeVersions(t *testing.T) {
	for _, versioning := range []string{"", s3_constants.VersioningSuspended} {
		t.Run("versioning="+versioning, func(t *testing.T) {
			s3a, filer, _ := newHeaderTestServer(t, versioning)
			filer.mu.Lock()
			filer.entries["/buckets/b/r.versions/o"] = objectWithData("3,0100000001", "e1", "owner")
			updates := 0
			filer.beforeUpdate = func() {
				if updates == 0 {
					filer.entries["/buckets/b/r.versions/o"] = objectWithData("3,0200000002", "e2", "owner")
				}
				updates++
			}
			filer.mu.Unlock()

			req := httptest.NewRequest(http.MethodPut, "/b/r.versions/o?tagging", strings.NewReader(dirKeyTagSet))
			req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": "r.versions/o"})
			rr := httptest.NewRecorder()
			s3a.PutObjectTaggingHandler(rr, req)

			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			filer.mu.Lock()
			defer filer.mu.Unlock()
			require.Equal(t, 2, updates)
			require.NotNil(t, filer.updateConds[0], "the update was sent without its condition")
			require.Equal(t, []string{"3,0200000002"}, chunkFids(filer.entries["/buckets/b/r.versions/o"]))
		})
	}
}

// "r.versions/o" is an object whose parent only looks like a version history:
// its update is conditioned and rechecks its null version like any other key's.
func TestObjectMetadataUpdateOfAKeyUnderADotVersionsDirectory(t *testing.T) {
	const key, path = "r.versions/o", "/buckets/b/r.versions/o"
	t.Run("written meanwhile", func(t *testing.T) {
		forEachMetadataUpdate(t, []string{"unversioned", "suspended", "object lock"}, func(t *testing.T, s3a *S3ApiServer, filer *ambiguousPutFiler, i int) {
			filer.mu.Lock()
			filer.entries[path] = objectWithData("3,0100000001", "e1", "owner")
			updates := 0
			filer.beforeUpdate = func() {
				if updates == 0 {
					filer.entries[path] = objectWithData("3,0200000002", "e2", "owner")
				}
				updates++
			}
			filer.mu.Unlock()

			rr := metadataUpdates[i].send(s3a, nil, key)

			require.Equal(t, metadataUpdates[i].ok, rr.Code, rr.Body.String())
			filer.mu.Lock()
			defer filer.mu.Unlock()
			require.Equal(t, 2, updates)
			require.Equal(t, []string{"3,0200000002"}, chunkFids(filer.entries[path]), "the object written meanwhile lost its data")
			metadataUpdates[i].check(t, filer.entries[path])
		})
	})
	t.Run("null version deleted meanwhile", func(t *testing.T) {
		bare := &filer_pb.Entry{Name: "o", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755)}}
		forEachMetadataUpdate(t, []string{"object lock"}, func(t *testing.T, s3a *S3ApiServer, filer *ambiguousPutFiler, i int) {
			filer.mu.Lock()
			filer.entries[path] = objectWithData("3,0100000001", "e1", "owner")
			filer.beforeUpdate = func() {
				filer.entries[path] = proto.Clone(bare).(*filer_pb.Entry)
			}
			filer.mu.Unlock()

			rr := metadataUpdates[i].send(s3a, nil, key)

			requireS3Error(t, rr, s3err.ErrNoSuchKey)
			filer.mu.Lock()
			defer filer.mu.Unlock()
			require.Equal(t, bare.String(), filer.entries[path].String())
		})
	})
}

// A version file written before the version-id attribute existed gets its id from
// the latest-version pointer when a request resolves it, not from its own entry.
// The metadata updates write back the entry they read again from the filer, and
// still report the version the request resolved, in the response and the event.
func TestMetadataUpdatesOfAVersionWithoutItsIdReportTheVersion(t *testing.T) {
	s3a, filerImpl, publisher := routedNotificationServer(t, s3_constants.VersioningEnabled)
	config, _ := s3a.bucketConfigCache.Get("b")
	config.ObjectLockConfig = &ObjectLockConfiguration{ObjectLockEnabled: s3_constants.ObjectLockEnabled}
	putObjectThroughHandler(t, s3a, "meta/v", "versioned")
	var versionId string
	filerImpl.mu.Lock()
	for key, entry := range filerImpl.entries {
		if strings.HasPrefix(key, "/buckets/b/meta/v"+s3_constants.VersionsFolder+"/") {
			versionId = string(entry.Extended[s3_constants.ExtVersionIdKey])
			delete(entry.Extended, s3_constants.ExtVersionIdKey)
		}
	}
	filerImpl.mu.Unlock()
	require.NotEmpty(t, versionId)

	tagging := `<Tagging><TagSet><Tag><Key>color</Key><Value>red</Value></Tag></TagSet></Tagging>`
	w := httptest.NewRecorder()
	s3a.PutObjectTaggingHandler(w, objectRequest(http.MethodPut, "meta/v", "tagging", tagging))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, versionId, w.Header().Get("x-amz-version-id"))
	require.Equal(t, versionId, publishedRecords(t, publisher)["changes"].VersionID)

	w = httptest.NewRecorder()
	s3a.DeleteObjectTaggingHandler(w, objectRequest(http.MethodDelete, "meta/v", "tagging", ""))
	require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
	require.Equal(t, versionId, w.Header().Get("x-amz-version-id"))
	require.Equal(t, versionId, publishedRecords(t, publisher)["changes"].VersionID)

	r := objectRequest(http.MethodPut, "meta/v", "acl", "")
	r.Body = http.NoBody
	r.Header.Set(s3_constants.AmzCannedAcl, "authenticated-read")
	w = httptest.NewRecorder()
	s3a.PutObjectAclHandler(w, r)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	record := publishedRecords(t, publisher)["changes"]
	require.Equal(t, "ObjectAcl:Put", record.Name)
	require.Equal(t, versionId, record.VersionID)

	until := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
	w = httptest.NewRecorder()
	s3a.PutObjectRetentionHandler(w, objectRequest(http.MethodPut, "meta/v", "retention", `<Retention><Mode>GOVERNANCE</Mode><RetainUntilDate>`+until+`</RetainUntilDate></Retention>`))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	record = publishedRecords(t, publisher)["changes"]
	require.Equal(t, "ObjectRetention:Put", record.Name)
	require.Equal(t, versionId, record.VersionID)
}
