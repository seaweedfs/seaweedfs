package s3api

import (
	"bytes"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// heldBody runs release once, before the first byte of the body is read.
type heldBody struct {
	io.Reader
	once    sync.Once
	release func()
}

func (b *heldBody) Read(p []byte) (int, error) {
	b.once.Do(b.release)
	return b.Reader.Read(p)
}

// The moments at which a test changes the stored object while a write is under way.
const (
	duringBody  = "during the body"
	atWriteLock = "at the write lock"
	atCommit    = "at the commit"
)

// changeStored runs change once at the given moment, with the entries of filer locked,
// and returns the body to send. At the commit no lock of the gateway helps any more.
func changeStored(s3a *S3ApiServer, filer *ambiguousPutFiler, moment, payload string, routed bool, change func()) io.Reader {
	if routed {
		s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, s3a.option.Filers[0])
		s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{s3a.option.Filers[0]}, 1)
	} else {
		s3a.objectWriteLockClient = nil
		s3a.newObjectWriteLock = func(string, string) (objectWriteLock, error) { return noopObjectWriteLock{}, nil }
	}
	var once sync.Once
	locked := func() {
		once.Do(func() {
			filer.mu.Lock()
			defer filer.mu.Unlock()
			change()
		})
	}
	switch moment {
	case duringBody:
		return &heldBody{Reader: strings.NewReader(payload), release: locked}
	case atWriteLock:
		s3a.newObjectWriteLock = func(string, string) (objectWriteLock, error) {
			locked()
			return noopObjectWriteLock{}, nil
		}
	case atCommit:
		filer.txnCheck = func(*filer_pb.ObjectTransactionRequest) { once.Do(change) }
		filer.beforeCreate = func() { once.Do(change) }
	}
	return strings.NewReader(payload)
}

// putUnderObjectLock turns on versioning and Object Lock for the bucket and puts the
// entry under retention. It returns a copy of it.
func putUnderObjectLock(s3a *S3ApiServer, filer *ambiguousPutFiler, bucket, key string) *filer_pb.Entry {
	s3a.bucketConfigCache.Set(bucket, &BucketConfig{
		Name:             bucket,
		Versioning:       s3_constants.VersioningEnabled,
		ObjectLockConfig: &ObjectLockConfiguration{ObjectLockEnabled: s3_constants.ObjectLockEnabled},
	})
	entry := filer.entries["/buckets/"+bucket+"/"+key]
	entry.Extended = lockAttributes()
	return proto.Clone(entry).(*filer_pb.Entry)
}

func lockAttributes() map[string][]byte {
	return map[string][]byte{
		s3_constants.ExtObjectLockModeKey:     []byte(s3_constants.RetentionModeCompliance),
		s3_constants.ExtRetentionUntilDateKey: []byte(strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10)),
	}
}

func storedObjectEntry(name string) *filer_pb.Entry {
	return &filer_pb.Entry{Name: name, Content: []byte("original"),
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 8, Mtime: 1796900000}}
}

func storedMarkerEntry(name string) *filer_pb.Entry {
	return &filer_pb.Entry{Name: name, IsDirectory: true,
		Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755), Mime: s3_constants.FolderMimeType}}
}

func requireEntryKept(t *testing.T, filer *ambiguousPutFiler, key string, want *filer_pb.Entry) {
	t.Helper()
	require.NotNil(t, want, "the stored object never changed")
	filer.mu.Lock()
	defer filer.mu.Unlock()
	require.True(t, proto.Equal(want, filer.entries[key]), "the entry was replaced: %v", filer.entries[key])
}

func putBodyRequest(object string, body io.Reader, size int) *http.Request {
	r := httptest.NewRequest(http.MethodPut, "/b/"+object, body)
	r.ContentLength = int64(size)
	return mux.SetURLVars(r, map[string]string{"bucket": "b", "object": object})
}

// A PUT settles on writing in place before its body arrives. An object that is locked
// until the commit is the null version of its key then, and stays.
func TestPutObjectKeepsObjectLockedMeanwhile(t *testing.T) {
	for _, tt := range []struct {
		versioning, object, moment, ifMatch string
		routed                              bool
		want                                s3err.ErrorCode
	}{
		{object: "o", moment: duringBody, want: s3err.ErrOperationAborted},
		{object: "o", moment: duringBody, routed: true, want: s3err.ErrOperationAborted},
		{object: "o", moment: atWriteLock, want: s3err.ErrOperationAborted},
		{object: "o", moment: atCommit, want: s3err.ErrOperationAborted},
		{object: "o", moment: atCommit, routed: true, want: s3err.ErrOperationAborted},
		{object: "o", moment: atCommit, ifMatch: "*", routed: true, want: s3err.ErrOperationAborted},
		{versioning: s3_constants.VersioningSuspended, object: "o", moment: duringBody, want: s3err.ErrOperationAborted},
		{versioning: s3_constants.VersioningSuspended, object: "o", moment: duringBody, routed: true, want: s3err.ErrOperationAborted},
		{versioning: s3_constants.VersioningSuspended, object: "o", moment: atCommit, want: s3err.ErrOperationAborted},
		{versioning: s3_constants.VersioningSuspended, object: "o", moment: atCommit, routed: true, want: s3err.ErrOperationAborted},
		{versioning: s3_constants.VersioningSuspended, object: "o", moment: atCommit, ifMatch: "*", routed: true, want: s3err.ErrOperationAborted},
		{object: "o/", moment: duringBody, want: s3err.ErrAccessDenied},
		{object: "o/", moment: atWriteLock, want: s3err.ErrAccessDenied},
	} {
		t.Run(fmt.Sprintf("%s %s versioning=%s routed=%v if-match=%s", tt.object, tt.moment, tt.versioning, tt.routed, tt.ifMatch), func(t *testing.T) {
			s3a, filer, volume := newHeaderTestServer(t, tt.versioning)
			filer.entries["/buckets/b/o"] = storedObjectEntry("o")
			if strings.HasSuffix(tt.object, "/") {
				filer.entries["/buckets/b/o"] = storedMarkerEntry("o")
			}
			var kept *filer_pb.Entry
			body := changeStored(s3a, filer, tt.moment, "update", tt.routed, func() { kept = putUnderObjectLock(s3a, filer, "b", "o") })
			r := putBodyRequest(tt.object, body, len("update"))
			if tt.ifMatch != "" {
				r.Header.Set(s3_constants.IfMatch, tt.ifMatch)
			}
			rr := httptest.NewRecorder()

			s3a.PutObjectHandler(rr, r)

			requireS3Error(t, rr, tt.want)
			requireEntryKept(t, filer, "/buckets/b/o", kept)
			if tt.object == "o" {
				s3a.orphanCleanups.Wait(time.Minute)
				require.Len(t, volume.deleted(), 1, "the chunk of the refused upload")
			}
		})
	}
}

// Without Object Lock in the bucket, lock attributes of an entry do not protect it.
func TestPutObjectReplacesLockAttributesWithoutObjectLock(t *testing.T) {
	for _, ifMatch := range []string{"", "*"} {
		s3a, filer, _ := newHeaderTestServer(t, "")
		filer.entries["/buckets/b/o"] = storedObjectEntry("o")
		filer.entries["/buckets/b/o"].Extended = lockAttributes()
		r := putBodyRequest("o", changeStored(s3a, filer, "", "update", true, nil), len("update"))
		if ifMatch != "" {
			r.Header.Set(s3_constants.IfMatch, ifMatch)
		}
		rr := httptest.NewRecorder()

		s3a.PutObjectHandler(rr, r)

		require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
		filer.mu.Lock()
		require.Empty(t, filer.entries["/buckets/b/o"].Content)
		filer.mu.Unlock()
	}
}

// A policy on the tags of the object is decided on those that it has when the write
// replaces it.
func TestPutObjectIsDecidedOnTheTagsItReplaces(t *testing.T) {
	protect := map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "protected": []byte("true")}
	for _, tt := range []struct {
		versioning, object, moment string
		routed                     bool
	}{
		{object: "o", moment: duringBody},
		{object: "o", moment: duringBody, routed: true},
		{object: "o", moment: atWriteLock},
		{object: "o", moment: atCommit},
		{object: "o", moment: atCommit, routed: true},
		{versioning: s3_constants.VersioningSuspended, object: "o", moment: duringBody},
		{versioning: s3_constants.VersioningSuspended, object: "o", moment: duringBody, routed: true},
		{versioning: s3_constants.VersioningSuspended, object: "o", moment: atCommit},
		{versioning: s3_constants.VersioningSuspended, object: "o", moment: atCommit, routed: true},
		{versioning: s3_constants.VersioningEnabled, object: "o", moment: duringBody},
		{versioning: s3_constants.VersioningEnabled, object: "o", moment: duringBody, routed: true},
		{versioning: s3_constants.VersioningEnabled, object: "o", moment: atCommit},
		{versioning: s3_constants.VersioningEnabled, object: "o", moment: atCommit, routed: true},
		{object: "o/", moment: duringBody},
		{object: "o/", moment: atWriteLock},
		{object: "o/", moment: atCommit},
		{versioning: s3_constants.VersioningSuspended, object: "o/", moment: atCommit},
		{versioning: s3_constants.VersioningEnabled, object: "o/", moment: atCommit},
	} {
		for _, existed := range []bool{true, false} {
			for _, denied := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s %s versioning=%s routed=%v existed=%v denied=%v", tt.object, tt.moment, tt.versioning, tt.routed, existed, denied), func(t *testing.T) {
					s3a, filer := tagDenyServer(t, tt.versioning, "s3:PutObject")
					stored := storedObjectEntry("o")
					if strings.HasSuffix(tt.object, "/") {
						stored = storedMarkerEntry("o")
					}
					if existed {
						filer.entries["/buckets/b/o"] = stored
					}
					var kept *filer_pb.Entry
					body := changeStored(s3a, filer.ambiguousPutFiler, tt.moment, "update", tt.routed, func() {
						changed := proto.Clone(stored).(*filer_pb.Entry)
						changed.Extended = map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "unrelated": []byte("true")}
						if denied {
							maps.Copy(changed.Extended, protect)
						}
						filer.entries["/buckets/b/o"] = changed
						kept = proto.Clone(changed).(*filer_pb.Entry)
						if tt.versioning == s3_constants.VersioningEnabled && !tt.routed {
							// This filer does not make the parents of an entry.
							filer.entries["/buckets/b/o.versions"] = &filer_pb.Entry{Name: "o.versions", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
						}
					})
					rr := httptest.NewRecorder()

					s3a.PutObjectHandler(rr, asTagDenyWriter(putBodyRequest(tt.object, body, len("update"))))

					if denied {
						requireS3Error(t, rr, s3err.ErrAccessDenied)
						requireEntryKept(t, filer.ambiguousPutFiler, "/buckets/b/o", kept)
						return
					}
					require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
					if tt.versioning != s3_constants.VersioningEnabled || tt.object == "o/" {
						require.NotContains(t, filer.entry("/buckets/b/o").Extended, s3_constants.AmzObjectTaggingPrefix+"unrelated")
					}
				})
			}
		}
	}
}

// The condition of the request still decides if it and not the guard fails.
func TestPutObjectConditionFailsAtCommit(t *testing.T) {
	for _, versioning := range []string{"", s3_constants.VersioningSuspended} {
		s3a, filer := tagDenyServer(t, versioning, "s3:PutObject")
		var kept *filer_pb.Entry
		body := changeStored(s3a, filer.ambiguousPutFiler, atCommit, "update", true, func() {
			filer.entries["/buckets/b/o"] = storedObjectEntry("o")
			kept = storedObjectEntry("o")
		})
		r := putBodyRequest("o", body, len("update"))
		r.Header.Set(s3_constants.IfNoneMatch, "*")
		rr := httptest.NewRecorder()

		s3a.PutObjectHandler(rr, asTagDenyWriter(r))

		requireS3Error(t, rr, s3err.ErrPreconditionFailed)
		requireEntryKept(t, filer.ambiguousPutFiler, "/buckets/b/o", kept)
	}
}

// An object that changes before every commit is not replaced without a decision.
func TestPutObjectStopsWhenObjectKeepsChanging(t *testing.T) {
	s3a, filer := tagDenyServer(t, "", "s3:PutObject")
	filer.entries["/buckets/b/o"] = storedObjectEntry("o")
	filer.txnCheck = func(*filer_pb.ObjectTransactionRequest) { filer.entries["/buckets/b/o"].Attributes.Mtime++ }
	rr := httptest.NewRecorder()

	s3a.PutObjectHandler(rr, asTagDenyWriter(putBodyRequest("o", strings.NewReader("update"), len("update"))))

	requireS3Error(t, rr, s3err.ErrServiceUnavailable)
	require.Equal(t, replaceAttempts, filer.txnCount)
	require.Equal(t, "original", string(filer.entry("/buckets/b/o").Content))
}

// storeVersion stores a version of the object at key and makes it the latest.
func storeVersion(filer *ambiguousPutFiler, key, versionId string, tags ...string) (path string) {
	version := storedObjectEntry("v_" + versionId)
	version.Extended = map[string][]byte{s3_constants.ExtVersionIdKey: []byte(versionId)}
	for _, tag := range tags {
		version.Extended[s3_constants.AmzObjectTaggingPrefix+tag] = []byte("true")
	}
	folder := key + s3_constants.VersionsFolder
	filer.entries[folder] = &filer_pb.Entry{Name: folder[strings.LastIndex(folder, "/")+1:], IsDirectory: true, Attributes: &filer_pb.FuseAttributes{},
		Extended: map[string][]byte{
			s3_constants.ExtLatestVersionIdKey:       []byte(versionId),
			s3_constants.ExtLatestVersionFileNameKey: []byte(version.Name),
		}}
	filer.entries[folder+"/"+version.Name] = version
	return folder + "/" + version.Name
}

// The tags are those of the latest version, which is not the entry that the write
// stores or replaces. They change in the last moment, also when the version has the
// tags of the decision and another one becomes the latest.
func TestWriteIsDecidedOnTheTagsOfTheLatestVersion(t *testing.T) {
	first, second := generateVersionId(true), generateVersionId(true)
	if compareVersionIds(first, second) < 0 {
		first, second = second, first
	}
	for _, versioning := range []string{s3_constants.VersioningEnabled, s3_constants.VersioningSuspended} {
		for _, write := range []string{"put", "copy", "marker"} {
			for _, routed := range []bool{true, false} {
				for _, tt := range []struct {
					name   string
					change func(filer *ambiguousPutFiler, key, version string)
					denied bool
				}{
					{"tag", func(filer *ambiguousPutFiler, _, version string) {
						filer.entries[version].Extended[s3_constants.AmzObjectTaggingPrefix+"protected"] = []byte("true")
					}, true},
					{"unrelated tag", func(filer *ambiguousPutFiler, _, version string) {
						filer.entries[version].Extended[s3_constants.AmzObjectTaggingPrefix+"unrelated"] = []byte("true")
					}, false},
					{"new version", func(filer *ambiguousPutFiler, key, _ string) { storeVersion(filer, key, second, "protected") }, true},
				} {
					t.Run(fmt.Sprintf("%s %s %s routed=%v", versioning, write, tt.name, routed), func(t *testing.T) {
						bucket, object, key := "b", "o", "/buckets/b/o"
						s3a, stamping := tagDenyServer(t, versioning, "s3:PutObject")
						filer := stamping.ambiguousPutFiler
						r := putBodyRequest("o", strings.NewReader("update"), len("update"))
						handler := s3a.PutObjectHandler
						switch write {
						case "marker":
							object, key = "o/", "/buckets/b/o/"
							r = putBodyRequest(object, strings.NewReader("update"), len("update"))
							filer.entries["/buckets/b/o"] = &filer_pb.Entry{Name: "o", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
						case "copy":
							bucket, object, key = keepAliveDst, keepAliveObject, "/buckets/"+keepAliveDst+"/"+keepAliveObject
							filer = &ambiguousPutFiler{volume: startFakeVolumeServer(t), entries: map[string]*filer_pb.Entry{}, apply: true}
							s3a, _ = replacingCopyServer(t, filer)
							s3a.policyEngine = NewBucketPolicyEngine()
							require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy(bucket, `{"Version":"2012-10-17","Statement":[{
								"Effect":"Deny","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::`+bucket+`/*",
								"Condition":{"StringEquals":{"s3:ExistingObjectTag/protected":"true"}}}]}`))
							s3a.bucketConfigCache.Set(bucket, &BucketConfig{Name: bucket, Versioning: versioning})
							r, handler = copyObjectRequest("/"+keepAliveSrc+"/"+keepAliveObject), s3a.CopyObjectHandler
						}
						version := storeVersion(filer, key, first)
						var changed map[string]*filer_pb.Entry
						changeStored(s3a, filer, atCommit, "", routed, func() {
							tt.change(filer, key, version)
							changed = map[string]*filer_pb.Entry{}
							for path, entry := range filer.entries {
								changed[path] = proto.Clone(entry).(*filer_pb.Entry)
							}
						})
						s3a.newObjectWriteLock = func(string, string) (objectWriteLock, error) { return noopObjectWriteLock{}, nil }
						rr := httptest.NewRecorder()

						handler(rr, asTagDenyWriter(r))

						require.NotNil(t, changed, "the version never changed")
						if !tt.denied {
							require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
							latest, err := s3a.resolveObjectEntry(bucket, object, "")
							require.NoError(t, err)
							require.NotContains(t, latest.Extended, s3_constants.AmzObjectTaggingPrefix+"unrelated")
							return
						}
						requireS3Error(t, rr, s3err.ErrAccessDenied)
						filer.mu.Lock()
						defer filer.mu.Unlock()
						require.Len(t, filer.entries, len(changed))
						for path, entry := range changed {
							require.True(t, proto.Equal(entry, filer.entries[path]), path)
						}
					})
				}
			}
		}
	}
}

// An equal marker that is there already is not taken for the one that was refused.
func TestMarkerStoredBeforeDoesNotReplaceAVersion(t *testing.T) {
	for _, versioning := range []string{s3_constants.VersioningEnabled, s3_constants.VersioningSuspended} {
		for _, routed := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s routed=%v", versioning, routed), func(t *testing.T) {
				s3a, filer := tagDenyServer(t, versioning, "s3:PutObject")
				put := func() *httptest.ResponseRecorder {
					rr := httptest.NewRecorder()
					s3a.PutObjectHandler(rr, asTagDenyWriter(putBodyRequest("o/", strings.NewReader("update"), len("update"))))
					return rr
				}
				s3a.newObjectWriteLock = func(string, string) (objectWriteLock, error) { return noopObjectWriteLock{}, nil }
				first := put()
				require.Equal(t, http.StatusOK, first.Code, first.Body.String())

				filer.mu.Lock()
				version := storeVersion(filer.ambiguousPutFiler, "/buckets/b/o/", generateVersionId(true))
				filer.mu.Unlock()
				changeStored(s3a, filer.ambiguousPutFiler, atCommit, "", routed, func() {
					filer.entries[version].Extended[s3_constants.AmzObjectTaggingPrefix+"protected"] = []byte("true")
				})
				s3a.newObjectWriteLock = func(string, string) (objectWriteLock, error) { return noopObjectWriteLock{}, nil }

				requireS3Error(t, put(), s3err.ErrAccessDenied)
				require.True(t, hasLatestVersionPointer(filer.entry("/buckets/b/o/"+s3_constants.VersionsFolder)))
			})
		}
	}
}

// Where a folder of versions names none of them as the latest, and there is no null
// version, the filer cannot tell which entry is the object.
func TestPutObjectWithoutALatestVersion(t *testing.T) {
	for _, versioning := range []string{s3_constants.VersioningEnabled, s3_constants.VersioningSuspended} {
		for _, routed := range []bool{true, false} {
			for _, tt := range []struct {
				ifNoneMatch string
				protected   bool
				want        s3err.ErrorCode
			}{{"", true, s3err.ErrAccessDenied}, {"", false, s3err.ErrNone}, {"*", true, s3err.ErrAccessDenied}, {"*", false, s3err.ErrNone}} {
				t.Run(fmt.Sprintf("%s routed=%v if-none-match=%s protected=%v", versioning, routed, tt.ifNoneMatch, tt.protected), func(t *testing.T) {
					s3a, filer := tagDenyServer(t, versioning, "s3:PutObject")
					filer.entries["/buckets/b/o.versions"] = &filer_pb.Entry{Name: "o.versions", IsDirectory: true,
						Attributes: &filer_pb.FuseAttributes{Mtime: time.Now().Unix()}, Extended: map[string][]byte{"kept": []byte("true")}}
					body := changeStored(s3a, filer.ambiguousPutFiler, atCommit, "update", routed, func() {
						if tt.protected {
							storeVersion(filer.ambiguousPutFiler, "/buckets/b/o", generateVersionId(true), "protected")
						}
					})
					r := putBodyRequest("o", body, len("update"))
					if tt.ifNoneMatch != "" {
						r.Header.Set(s3_constants.IfNoneMatch, tt.ifNoneMatch)
					}
					rr := httptest.NewRecorder()

					s3a.PutObjectHandler(rr, asTagDenyWriter(r))

					if tt.want != s3err.ErrNone {
						requireS3Error(t, rr, tt.want)
					} else {
						require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
					}
				})
			}
		}
	}
}

// A form upload names its key in the form only.
func TestPostObjectIsDecidedOnTheTagsItReplaces(t *testing.T) {
	const deny = `{"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::` + postAuthzBucket + `/*","Condition":{"StringEquals":{"s3:ExistingObjectTag/protected":"true"}}}`
	for _, policy := range []string{"bucket", "identity"} {
		for _, key := range []string{"uploads/o", "uploads/o/"} {
			for _, denied := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s %s denied=%v", policy, key, denied), func(t *testing.T) {
					bucketPolicy := ""
					if policy == "bucket" {
						bucketPolicy = `{"Version":"2012-10-17","Statement":[` + strings.Replace(deny, `{`, `{"Principal":"*",`, 1) + `]}`
					}
					s3a, filer := newColdPostAclWriterServer(t, bucketPolicy)
					s3a.iam.objectEntryForPolicy = s3a.objectEntryForPolicy
					if policy == "identity" {
						require.NoError(t, s3a.iam.PutPolicy("keep", `{"Version":"2012-10-17","Statement":[
							{"Effect":"Allow","Action":"s3:*","Resource":"arn:aws:s3:::`+postAuthzBucket+`/*"},`+deny+`]}`))
						identity := s3a.iam.accessKeyIdent[postAclAccessKey]
						identity.PolicyNames, identity.Actions = []string{"keep"}, nil
					}
					path := "/buckets/" + postAuthzBucket + "/uploads/o"
					filer.entries[path] = storedObjectEntry("o")
					if strings.HasSuffix(key, "/") {
						filer.entries[path] = storedMarkerEntry("o")
					}
					var kept *filer_pb.Entry
					changeStored(s3a, filer, atWriteLock, "", false, func() {
						filer.entries[path].Extended = map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "protected": []byte(strconv.FormatBool(denied))}
						kept = proto.Clone(filer.entries[path]).(*filer_pb.Entry)
					})
					rr := httptest.NewRecorder()

					s3a.PostPolicyBucketHandler(rr, newSignedPostRequestFor(t, key, postAclAccessKey, postAclSecretKey, nil))

					if denied {
						require.Equal(t, http.StatusForbidden, rr.Code, rr.Body.String())
						requireEntryKept(t, filer, path, kept)
					} else {
						require.Equal(t, http.StatusNoContent, rr.Code, rr.Body.String())
					}
				})
			}
		}
	}
}

func TestExtractZipKeepsObjectsLockedMeanwhile(t *testing.T) {
	for _, versioning := range []string{"", s3_constants.VersioningSuspended} {
		t.Run("versioning="+versioning, func(t *testing.T) {
			s3a, filer := newExtractTestServer(t)
			s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: versioning})
			filer.entries["/buckets/b/o"] = storedObjectEntry("o")
			filer.entries["/buckets/b/d"] = storedMarkerEntry("d")
			var keptObject, keptMarker *filer_pb.Entry
			archive := string(makeZipArchive(t, map[string]string{"o": "update", "d/": ""}))
			body := changeStored(s3a, filer, duringBody, archive, false, func() {
				keptObject = putUnderObjectLock(s3a, filer, "b", "o")
				keptMarker = putUnderObjectLock(s3a, filer, "b", "d")
			})
			r := putBodyRequest("upload.zip", nil, 0)
			r.Header.Set(s3_constants.SeaweedFSExtract, "zip")
			rr := httptest.NewRecorder()

			s3a.extractZipObject(rr, r, "b", "upload.zip", io.NopCloser(body))

			require.Equal(t, "0", rr.Header().Get(s3_constants.SeaweedFSExtractedCount), rr.Body.String())
			requireEntryKept(t, filer, "/buckets/b/o", keptObject)
			requireEntryKept(t, filer, "/buckets/b/d", keptMarker)
		})
	}
}

// replacingCopyServer is copyLeakServer with a filer that checks the conditions of a
// transaction.
func replacingCopyServer(t *testing.T, filer *ambiguousPutFiler) (*S3ApiServer, []*filer_pb.FileChunk) {
	t.Helper()
	copies, _, copied := copyLeakServer(t, filer)
	s3a := newPutTestServer(t, startFakeFiler(t, filer))
	s3a.iam, s3a.bucketConfigCache = copies.iam, copies.bucketConfigCache
	return s3a, copied
}

func TestCopyObjectKeepsDestinationChangedMeanwhile(t *testing.T) {
	const duringCopy, atCommitOnly = "during the copy", "at the commit without an owner"
	dstKey := "/buckets/" + keepAliveDst + "/" + keepAliveObject
	lock := func(s3a *S3ApiServer, filer *ambiguousPutFiler) {
		putUnderObjectLock(s3a, filer, keepAliveDst, keepAliveObject)
	}
	tag := func(s3a *S3ApiServer, filer *ambiguousPutFiler) {
		filer.entries[dstKey].Extended = map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "protected": []byte("true")}
	}
	for _, versioning := range []string{"", s3_constants.VersioningSuspended} {
		for _, moment := range []string{duringCopy, atCommit, atCommitOnly} {
			for _, ifMatch := range []string{"", "*"} {
				for name, tt := range map[string]struct {
					change func(*S3ApiServer, *ambiguousPutFiler)
					want   s3err.ErrorCode
				}{"lock": {lock, s3err.ErrOperationAborted}, "tag": {tag, s3err.ErrAccessDenied}} {
					t.Run(fmt.Sprintf("%s %s versioning=%s if-match=%s", name, moment, versioning, ifMatch), func(t *testing.T) {
						volume := startFakeVolumeServer(t)
						filer := &ambiguousPutFiler{volume: volume, entries: map[string]*filer_pb.Entry{}, apply: true}
						s3a, copied := replacingCopyServer(t, filer)
						s3a.policyEngine = NewBucketPolicyEngine()
						require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy(keepAliveDst, `{"Version":"2012-10-17","Statement":[{
							"Effect":"Deny","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::`+keepAliveDst+`/*",
							"Condition":{"StringEquals":{"s3:ExistingObjectTag/protected":"true"}}}]}`))
						if name == "lock" {
							s3a.policyEngine.DeleteBucketPolicy(keepAliveDst)
						}
						s3a.bucketConfigCache.Set(keepAliveDst, &BucketConfig{Name: keepAliveDst, Versioning: versioning})
						filer.entries[dstKey] = storedObjectEntry(keepAliveObject)
						var kept *filer_pb.Entry
						change := func() {
							tt.change(s3a, filer)
							kept = proto.Clone(filer.entries[dstKey]).(*filer_pb.Entry)
						}
						changeStored(s3a, filer, strings.TrimSuffix(moment, " without an owner"), "", moment == atCommit, change)
						if versioning == s3_constants.VersioningSuspended {
							s3a.newObjectWriteLock = func(string, string) (objectWriteLock, error) { return noopObjectWriteLock{}, nil }
						}
						if moment == duringCopy {
							copyData := copyObjectData
							copyObjectData = func(s *S3ApiServer, e *filer_pb.Entry, r *http.Request, sb, db, so, do string) ([]*filer_pb.FileChunk, map[string][]byte, error) {
								filer.mu.Lock()
								change()
								filer.mu.Unlock()
								return copyData(s, e, r, sb, db, so, do)
							}
						}
						r := copyObjectRequest("/" + keepAliveSrc + "/" + keepAliveObject)
						if ifMatch != "" {
							r.Header.Set(s3_constants.IfMatch, ifMatch)
						}
						rr := httptest.NewRecorder()

						s3a.CopyObjectHandler(rr, r)

						requireS3Error(t, rr, tt.want)
						requireEntryKept(t, filer, dstKey, kept)
						s3a.orphanCleanups.Wait(time.Minute)
						require.Equal(t, fidsOf(copied), slices.Sorted(slices.Values(volume.deleted())))
					})
				}
			}
		}
	}
}

// A destination that changes for another reason is replaced in the next attempt.
func TestCopyObjectRetriesChangedDestination(t *testing.T) {
	for _, versioning := range []string{"", s3_constants.VersioningSuspended} {
		for _, ifMatch := range []string{"", "*"} {
			filer := &ambiguousPutFiler{volume: startFakeVolumeServer(t), entries: map[string]*filer_pb.Entry{}, apply: true}
			s3a, _ := replacingCopyServer(t, filer)
			s3a.bucketConfigCache.Set(keepAliveDst, &BucketConfig{Name: keepAliveDst, Versioning: versioning})
			dstKey := "/buckets/" + keepAliveDst + "/" + keepAliveObject
			filer.entries[dstKey] = storedObjectEntry(keepAliveObject)
			// Attributes without Object Lock in the bucket protect nothing.
			changeStored(s3a, filer, atCommit, "", true, func() { filer.entries[dstKey].Extended = lockAttributes() })
			s3a.newObjectWriteLock = func(string, string) (objectWriteLock, error) { return noopObjectWriteLock{}, nil }
			r := copyObjectRequest("/" + keepAliveSrc + "/" + keepAliveObject)
			if ifMatch != "" {
				r.Header.Set(s3_constants.IfMatch, ifMatch)
			}
			rr := httptest.NewRecorder()

			s3a.CopyObjectHandler(rr, r)

			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			require.Equal(t, 2, filer.txnCount)
			require.Len(t, filer.entries[dstKey].Chunks, 2)
		}
	}
}

// A copy answers as a PUT does when its destination changes before every commit.
func TestCopyObjectStopsWhenDestinationKeepsChanging(t *testing.T) {
	for _, routed := range []bool{true, false} {
		filer := &ambiguousPutFiler{volume: startFakeVolumeServer(t), entries: map[string]*filer_pb.Entry{}, apply: true}
		s3a, _ := replacingCopyServer(t, filer)
		dstKey := "/buckets/" + keepAliveDst + "/" + keepAliveObject
		filer.entries[dstKey] = storedObjectEntry(keepAliveObject)
		changeStored(s3a, filer, "", "", routed, nil)
		attempts := 0
		change := func() {
			attempts++
			filer.entries[dstKey].Attributes.Mtime++
			filer.entries[dstKey].Extended = lockAttributes()
		}
		filer.txnCheck = func(*filer_pb.ObjectTransactionRequest) { change() }
		filer.beforeCreate = change
		r := copyObjectRequest("/" + keepAliveSrc + "/" + keepAliveObject)
		r.Header.Set(s3_constants.IfMatch, "*")
		rr := httptest.NewRecorder()

		s3a.CopyObjectHandler(rr, r)

		requireS3Error(t, rr, s3err.ErrServiceUnavailable)
		require.Equal(t, replaceAttempts, attempts)
		require.Equal(t, "original", string(filer.entries[dstKey].Content))
	}
}

// Without an owner too, a copy of an object onto itself keeps what was stored since
// it was read.
func TestSelfCopyKeepsObjectChangedAtCommit(t *testing.T) {
	s3a, filer := tagDenyServer(t, "", "s3:PutObject")
	filer.entries["/buckets/b/o"] = storedObjectEntry("o")
	var kept *filer_pb.Entry
	changeStored(s3a, filer.ambiguousPutFiler, atCommit, "", false, func() {
		filer.entries["/buckets/b/o"].Extended = map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "protected": []byte("true")}
		kept = proto.Clone(filer.entries["/buckets/b/o"]).(*filer_pb.Entry)
	})
	r := putBodyRequest("o", nil, 0)
	r.Header.Set("X-Amz-Copy-Source", "/b/o")
	r.Header.Set(s3_constants.AmzUserMetaDirective, DirectiveReplace)
	rr := httptest.NewRecorder()

	s3a.CopyObjectHandler(rr, asTagDenyWriter(r))

	requireS3Error(t, rr, s3err.ErrAccessDenied)
	requireEntryKept(t, filer.ambiguousPutFiler, "/buckets/b/o", kept)
}

// Neither a copy of an object onto itself nor a rename sends data, and both can wait
// for the write lock.
func TestInPlaceUpdatesKeepObjectLockedMeanwhile(t *testing.T) {
	for _, tt := range []struct {
		name, object, header, value string
		marker                      bool
		handler                     func(*S3ApiServer) http.HandlerFunc
		want                        s3err.ErrorCode
	}{
		{name: "self-copy", object: "o", header: "X-Amz-Copy-Source", value: "/b/o", want: s3err.ErrOperationAborted,
			handler: func(s *S3ApiServer) http.HandlerFunc { return s.CopyObjectHandler }},
		{name: "self-copy of a marker", object: "o/", header: "X-Amz-Copy-Source", value: "/b/o/", marker: true, want: s3err.ErrAccessDenied,
			handler: func(s *S3ApiServer) http.HandlerFunc { return s.CopyObjectHandler }},
		{name: "rename", object: "moved", header: s3_constants.AmzRenameSource, value: "o", want: s3err.ErrOperationAborted,
			handler: func(s *S3ApiServer) http.HandlerFunc { return s.RenameObjectHandler }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s3a, filer, _ := newHeaderTestServer(t, "")
			filer.entries["/buckets/b/o"] = storedObjectEntry("o")
			if tt.marker {
				filer.entries["/buckets/b/o"] = storedMarkerEntry("o")
			}
			var kept *filer_pb.Entry
			changeStored(s3a, filer, atWriteLock, "", false, func() { kept = putUnderObjectLock(s3a, filer, "b", "o") })
			r := putBodyRequest(tt.object, nil, 0)
			r.Header.Set(tt.header, tt.value)
			r.Header.Set(s3_constants.AmzUserMetaDirective, DirectiveReplace)
			rr := httptest.NewRecorder()

			tt.handler(s3a)(rr, r)

			requireS3Error(t, rr, tt.want)
			requireEntryKept(t, filer, "/buckets/b/o", kept)
		})
	}
}

// A decision is repeated only for other tags: a session can have expired meanwhile.
func TestReplaceCheckDecidesOncePerTags(t *testing.T) {
	s3a, filer := tagDenyServer(t, "", "s3:PutObject")
	filer.entries["/buckets/b/o"] = storedObjectEntry("o")
	r := asTagDenyWriter(putBodyRequest("o", bytes.NewReader(nil), 0))
	c, code := s3a.newReplaceCheck(r, "b", "o", "/buckets/b/o")
	require.Equal(t, s3err.ErrNone, code)
	require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", `{"Version":"2012-10-17","Statement":[{
		"Effect":"Deny","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::b/*"}]}`))
	_, code = s3a.mayReplace(c, false)
	require.Equal(t, s3err.ErrNone, code)
	filer.setExtended("/buckets/b/o", map[string]string{s3_constants.AmzObjectTaggingPrefix + "k": "v"})
	_, code = s3a.mayReplace(c, false)
	require.Equal(t, s3err.ErrAccessDenied, code)
	require.False(t, policy_engine.ObjectTagUseNoted(r.Context()))
}
