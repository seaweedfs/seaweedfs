package s3api

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_lifecycle_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/stretchr/testify/require"
)

const writeOnceObject = "/buckets/b/a.bin"

// newWriteOnceServer is a gateway on a real filer, with the write-once file a.bin in
// bucket b, and the plain object src.
func newWriteOnceServer(t *testing.T, versioning string, routed bool) (*S3ApiServer, *faultLevelDBStore) {
	t.Helper()
	util_http.InitGlobalHttpClient()
	s3a, store, _ := newRealOwnerCompleteTestServer(t, versioning)
	s3a.iam = &IdentityAccessManagement{}
	if !routed {
		s3a.objectWriteLockClient = nil
	}
	ctx := context.Background()
	require.NoError(t, s3a.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		return filer_pb.CreateEntry(ctx, client, &filer_pb.CreateEntryRequest{
			Directory: filer.DirectoryEtcSeaweedFS,
			Entry: &filer_pb.Entry{
				Name:       filer.FilerConfName,
				Attributes: &filer_pb.FuseAttributes{FileMode: 0644},
				Content:    []byte(`{"locations":[{"locationPrefix":"/buckets/b/a.bin","worm":true}]}`),
			},
		})
	}))
	if versioning == s3_constants.VersioningSuspended {
		// The filer makes no folders in a bucket with a name as short as "b".
		for _, name := range []string{"a.bin", "src"} {
			require.NoError(t, store.InsertEntry(ctx, &filer.Entry{
				FullPath: util.FullPath("/buckets/b/" + name + s3_constants.VersionsFolder), Attr: filer.Attr{Mode: os.ModeDir | 0755},
			}))
		}
	}
	putWriteOnceObjects(t, store)
	return s3a, store
}

func putWriteOnceObjects(t *testing.T, store *faultLevelDBStore) {
	t.Helper()
	ctx, now := context.Background(), time.Now()
	require.NoError(t, store.InsertEntry(ctx, &filer.Entry{
		FullPath: writeOnceObject, Attr: filer.Attr{Mode: 0444, Mtime: now, Crtime: now},
		Content: []byte("kept"), WORMEnforcedAtTsNs: now.UnixNano(),
	}))
	require.NoError(t, store.InsertEntry(ctx, &filer.Entry{
		FullPath: "/buckets/b/src", Attr: filer.Attr{Mode: 0644, Mtime: now, Crtime: now}, Content: []byte("other"),
	}))
}

func requireWriteOnceObject(t *testing.T, store *faultLevelDBStore) {
	t.Helper()
	entry, err := store.FindEntry(context.Background(), writeOnceObject)
	require.NoError(t, err)
	require.Equal(t, "kept", string(entry.Content))
}

func TestWriteOnceFileStaysInTheBucket(t *testing.T) {
	serve := func(handler http.HandlerFunc, r *http.Request) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		handler(w, r)
		return w
	}
	requests := map[string]func(s3a *S3ApiServer) *httptest.ResponseRecorder{
		"delete": func(s3a *S3ApiServer) *httptest.ResponseRecorder {
			return serve(s3a.DeleteObjectHandler, objectRequest(http.MethodDelete, "a.bin", "", ""))
		},
		"delete of the null version": func(s3a *S3ApiServer) *httptest.ResponseRecorder {
			return serve(s3a.DeleteObjectHandler, objectRequest(http.MethodDelete, "a.bin", "versionId=null", ""))
		},
		"put": func(s3a *S3ApiServer) *httptest.ResponseRecorder {
			return serve(s3a.PutObjectHandler, objectRequest(http.MethodPut, "a.bin", "", ""))
		},
		"put below it": func(s3a *S3ApiServer) *httptest.ResponseRecorder {
			return serve(s3a.PutObjectHandler, objectRequest(http.MethodPut, "a.bin/child", "", ""))
		},
		"copy over it": func(s3a *S3ApiServer) *httptest.ResponseRecorder {
			r := objectRequest(http.MethodPut, "a.bin", "", "")
			r.Header.Set("X-Amz-Copy-Source", "/b/src")
			return serve(s3a.CopyObjectHandler, r)
		},
		"rename": func(s3a *S3ApiServer) *httptest.ResponseRecorder {
			r := objectRequest(http.MethodPut, "moved", "renameObject", "")
			r.Header.Set(s3_constants.AmzRenameSource, "a.bin")
			return serve(s3a.RenameObjectHandler, r)
		},
		"rename over it": func(s3a *S3ApiServer) *httptest.ResponseRecorder {
			r := objectRequest(http.MethodPut, "a.bin", "renameObject", "")
			r.Header.Set(s3_constants.AmzRenameSource, "src")
			return serve(s3a.RenameObjectHandler, r)
		},
	}
	for _, mode := range []struct {
		versioning string
		requests   []string
	}{
		{"", []string{"delete", "delete of the null version", "put", "put below it", "copy over it", "rename", "rename over it"}},
		{s3_constants.VersioningSuspended, []string{"delete", "delete of the null version", "put", "copy over it"}},
		{s3_constants.VersioningEnabled, []string{"delete of the null version"}},
	} {
		for _, routed := range []bool{true, false} {
			t.Run(testName(mode.versioning, routed), func(t *testing.T) {
				s3a, store := newWriteOnceServer(t, mode.versioning, routed)
				for _, name := range mode.requests {
					t.Run(name, func(t *testing.T) {
						putWriteOnceObjects(t, store)
						w := requests[name](s3a)
						require.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
						require.Contains(t, w.Body.String(), "AccessDenied")
						requireWriteOnceObject(t, store)
					})
				}
				if mode.versioning == s3_constants.VersioningEnabled {
					return // the others add a version or a delete marker and leave the file
				}

				t.Run("multipart complete", func(t *testing.T) {
					putWriteOnceObjects(t, store)
					input := &s3.CompleteMultipartUploadInput{Bucket: aws.String("b"), Key: aws.String("a.bin"), UploadId: aws.String("u1")}
					parts := &CompleteMultipartUpload{Parts: []CompletedPart{{PartNumber: 1, ETag: "5eb63bbbe01eeed093cb22bb8f5acdc3"}}}
					_, code := s3a.completeMultipartUpload(httptest.NewRequest(http.MethodPost, "/b/a.bin?uploadId=u1", nil), input, parts)
					require.Equal(t, s3err.ErrAccessDenied, code)
					requireWriteOnceObject(t, store)
				})

				t.Run("batch delete", func(t *testing.T) {
					putWriteOnceObjects(t, store)
					r := httptest.NewRequest(http.MethodPost, "/b?delete", bytes.NewReader(deleteObjectsBody("a.bin", "src")))
					w := serve(s3a.DeleteMultipleObjectsHandler, mux.SetURLVars(r, map[string]string{"bucket": "b"}))
					require.Equal(t, http.StatusOK, w.Code, w.Body.String())
					require.Equal(t, 1, strings.Count(w.Body.String(), "<Code>AccessDenied</Code>"), w.Body.String())
					requireWriteOnceObject(t, store)
					_, err := store.FindEntry(context.Background(), "/buckets/b/src")
					require.ErrorIs(t, err, filer_pb.ErrNotFound)
				})
			})
		}
	}
}

func testName(versioning string, routed bool) string {
	if versioning == "" {
		versioning = "Unversioned"
	}
	if routed {
		return versioning + "/routed"
	}
	return versioning + "/default filer"
}

// An expiration that finds the file is settled, so that the worker goes on with the
// next object.
func TestExpirationSkipsWriteOnceFile(t *testing.T) {
	for _, versioning := range []string{"", s3_constants.VersioningSuspended} {
		for _, routed := range []bool{true, false} {
			t.Run(testName(versioning, routed), func(t *testing.T) {
				s3a, store := newWriteOnceServer(t, versioning, routed)
				expire := func(kind s3_lifecycle_pb.ActionKind, versionId string) s3_lifecycle_pb.LifecycleDeleteOutcome {
					entry, err := s3a.getEntry("/buckets/b", "a.bin")
					require.NoError(t, err)
					resp, err := s3a.lifecycleDispatch(context.Background(), &s3_lifecycle_pb.LifecycleDeleteRequest{
						Bucket: "b", ObjectPath: "a.bin", VersionId: versionId, ActionKind: kind, ExpectedIdentity: computeEntryIdentity(entry),
					}, entry)
					require.NoError(t, err)
					t.Log(resp.Reason)
					requireWriteOnceObject(t, store)
					return resp.Outcome
				}
				if versioning == "" {
					require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_SKIPPED_OBJECT_LOCK, expire(s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS, ""))
					return
				}
				// The delete marker hides the file, which stays as a noncurrent version.
				require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_DONE, expire(s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS, ""))
				require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_SKIPPED_OBJECT_LOCK, expire(s3_lifecycle_pb.ActionKind_NONCURRENT_DAYS, "null"))

				// A null delete marker can be write-once itself.
				versions, name := writeOnceObject+s3_constants.VersionsFolder, s3a.getVersionFileName("null")
				require.NoError(t, store.InsertEntry(t.Context(), &filer.Entry{
					FullPath: util.FullPath(versions).Child(name), Attr: filer.Attr{Mode: 0444, Mtime: time.Now()}, WORMEnforcedAtTsNs: time.Now().UnixNano(),
					Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null"), s3_constants.ExtDeleteMarkerKey: []byte("true")},
				}))
				marker, err := s3a.getEntry(versions, name)
				require.NoError(t, err)
				resp, err := s3a.lifecycleDispatch(t.Context(), &s3_lifecycle_pb.LifecycleDeleteRequest{
					Bucket: "b", ObjectPath: "a.bin", VersionId: "null", ActionKind: s3_lifecycle_pb.ActionKind_NONCURRENT_DAYS,
					ExpectedIdentity: computeEntryIdentity(marker),
				}, marker)
				require.NoError(t, err)
				require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_SKIPPED_OBJECT_LOCK, resp.Outcome, resp.Reason)
			})
		}
	}
}

// putVersions stores the versions ids of key, oldest first, and has the last one
// latest. The one named kept is a write-once file.
func putVersions(t *testing.T, store *faultLevelDBStore, key, kept string, ids ...string) {
	t.Helper()
	ctx, folder := context.Background(), util.FullPath("/buckets/b/"+key+s3_constants.VersionsFolder)
	latest := ids[len(ids)-1]
	require.NoError(t, store.InsertEntry(ctx, &filer.Entry{
		FullPath: folder, Attr: filer.Attr{Mode: os.ModeDir | 0755},
		Extended: map[string][]byte{s3_constants.ExtLatestVersionIdKey: []byte(latest), s3_constants.ExtLatestVersionFileNameKey: []byte("v_" + latest)},
	}))
	for i, id := range ids {
		at := time.Now().Add(time.Duration(i-len(ids)) * time.Hour)
		entry := &filer.Entry{
			FullPath: folder.Child("v_" + id), Attr: filer.Attr{Mode: 0644, Mtime: at, Crtime: at},
			Content: []byte(id), Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(id)},
		}
		if id == kept {
			entry.Mode, entry.WORMEnforcedAtTsNs = 0444, at.UnixNano()
		}
		require.NoError(t, store.InsertEntry(ctx, entry))
	}
}

func TestRefusedDeleteOfAVersionLeavesItLatest(t *testing.T) {
	older, newer := invertedVersionId(time.Now().Add(-2*time.Hour)), invertedVersionId(time.Now().Add(-time.Hour))
	for _, routed := range []bool{true, false} {
		t.Run(testName(s3_constants.VersioningEnabled, routed), func(t *testing.T) {
			s3a, store := newWriteOnceServer(t, s3_constants.VersioningEnabled, routed)
			for _, tc := range []struct {
				key    string
				status int
				latest string
			}{
				{"a.bin.v", http.StatusForbidden, newer},
				{"free", http.StatusNoContent, older}, // no rule keeps it
			} {
				putVersions(t, store, tc.key, newer, older, newer)
				w := httptest.NewRecorder()
				s3a.DeleteObjectHandler(w, objectRequest(http.MethodDelete, tc.key, "versionId="+newer, ""))
				require.Equal(t, tc.status, w.Code, w.Body.String())
				folder, err := store.FindEntry(context.Background(), util.FullPath("/buckets/b/"+tc.key+s3_constants.VersionsFolder))
				require.NoError(t, err)
				require.Equal(t, tc.latest, string(folder.Extended[s3_constants.ExtLatestVersionIdKey]))
				_, err = store.FindEntry(context.Background(), folder.FullPath.Child("v_"+newer))
				require.Equal(t, tc.status == http.StatusForbidden, err == nil, "%v", err)
			}
		})
	}
}

func TestExpirationSkipsWriteOnceVersion(t *testing.T) {
	older, newer := invertedVersionId(time.Now().Add(-2*time.Hour)), invertedVersionId(time.Now().Add(-time.Hour))
	for _, routed := range []bool{true, false} {
		t.Run(testName(s3_constants.VersioningEnabled, routed), func(t *testing.T) {
			s3a, store := newWriteOnceServer(t, s3_constants.VersioningEnabled, routed)
			putVersions(t, store, "a.bin.v", older, older, newer)
			folder := "/buckets/b/a.bin.v" + s3_constants.VersionsFolder
			entry, err := s3a.getEntry(folder, "v_"+older)
			require.NoError(t, err)
			resp, err := s3a.lifecycleDispatch(context.Background(), &s3_lifecycle_pb.LifecycleDeleteRequest{
				Bucket: "b", ObjectPath: "a.bin.v", VersionId: older, ActionKind: s3_lifecycle_pb.ActionKind_NONCURRENT_DAYS, ExpectedIdentity: computeEntryIdentity(entry),
			}, entry)
			require.NoError(t, err)
			require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_SKIPPED_OBJECT_LOCK, resp.Outcome, resp.Reason)
			_, err = s3a.getEntry(folder, "v_"+older)
			require.NoError(t, err)
		})
	}
}

func TestDirectoryKeyWithAWriteOnceVersionIsNotDeleted(t *testing.T) {
	for _, routed := range []bool{true, false} {
		t.Run(testName(s3_constants.VersioningEnabled, routed), func(t *testing.T) {
			s3a, store := newWriteOnceServer(t, s3_constants.VersioningEnabled, routed)
			id := invertedVersionId(time.Now().Add(-time.Hour))
			require.NoError(t, store.InsertEntry(context.Background(), &filer.Entry{
				FullPath: "/buckets/b/a.bin.d", Attr: filer.Attr{Mode: os.ModeDir | 0755, Mime: s3_constants.FolderMimeType},
			}))
			putVersions(t, store, "a.bin.d/", id, id)
			w := httptest.NewRecorder()
			s3a.DeleteObjectHandler(w, objectRequest(http.MethodDelete, "a.bin.d/", "", ""))
			require.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
			_, err := store.FindEntry(context.Background(), util.FullPath("/buckets/b/a.bin.d/"+s3_constants.VersionsFolder+"/v_"+id))
			require.NoError(t, err)
		})
	}
}
