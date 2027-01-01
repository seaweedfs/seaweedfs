package gcs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"
)

func TestGCSRemoteStorageClientImplementsInterface(t *testing.T) {
	var _ remote_storage.RemoteStorageClient = (*gcsRemoteStorageClient)(nil)
}

func TestGCSErrRemoteObjectNotFoundIsAccessible(t *testing.T) {
	require.Error(t, remote_storage.ErrRemoteObjectNotFound)
	require.Equal(t, "remote object not found", remote_storage.ErrRemoteObjectNotFound.Error())
}

// TestMakeWithHTTPClientAllowedTypes covers the restriction a caller applies to
// credentials it does not control: a federated document never reaches the SDK,
// while an unrestricted caller keeps loading whatever the operator configured.
func TestMakeWithHTTPClientAllowedTypes(t *testing.T) {
	federated := `{"type":"external_account","audience":"a","subject_token_type":"t","token_url":"http://127.0.0.1:9/v1/token","credential_source":{"url":"http://169.254.169.254/"}}`
	conf := &remote_pb.RemoteConf{Type: "gcs", GcsGoogleApplicationCredentials: federated}

	_, err := MakeWithHTTPClient(conf, nil, StaticKeyCredentialTypes...)
	require.ErrorContains(t, err, `"external_account" is not accepted`)

	_, err = MakeWithHTTPClient(conf, nil)
	require.NoError(t, err)
}

func TestParseInlineCredentials(t *testing.T) {
	credType, tokenURL, err := ParseInlineCredentials(`{"type":"service_account"}`)
	require.NoError(t, err)
	require.Equal(t, "service_account", credType)
	require.Equal(t, defaultTokenURL, tokenURL)

	_, tokenURL, err = ParseInlineCredentials(`{"type":"service_account","token_uri":"https://example.com/t"}`)
	require.NoError(t, err)
	require.Equal(t, "https://example.com/t", tokenURL)

	_, _, err = ParseInlineCredentials(`not json`)
	require.Error(t, err)
}

// fakeGCS answers object reads with readStatus, the JSON object listing with
// listStatus/listBody, counting listings, and the JSON bucket listing with
// bucketsBody, or with 403 when that is empty.
type fakeGCS struct {
	readStatus  int
	listStatus  int
	listBody    string
	listCalls   atomic.Int32
	bucketsBody string
}

func (f *fakeGCS) client(t *testing.T) *gcsRemoteStorageClient {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/storage/v1/b/") && strings.HasSuffix(r.URL.Path, "/o") {
			f.listCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(f.listStatus)
			_, _ = io.WriteString(w, f.listBody)
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/storage/v1/b" {
			if f.bucketsBody == "" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, f.bucketsBody)
			return
		}
		w.WriteHeader(f.readStatus)
	}))
	t.Cleanup(srv.Close)
	client, err := storage.NewClient(context.Background(), option.WithEndpoint(srv.URL+"/storage/v1/"), option.WithoutAuthentication())
	require.NoError(t, err)
	t.Cleanup(func() { client.Close() })
	return &gcsRemoteStorageClient{conf: &remote_pb.RemoteConf{Name: "test"}, client: client}
}

func TestGCSReadNotFoundClassification(t *testing.T) {
	loc := &remote_pb.RemoteStorageLocation{Name: "test", Bucket: "bucket", Path: "/dir/obj.bin"}
	tests := []struct {
		name      string
		gcs       *fakeGCS
		notFound  bool
		wantLists int32
	}{
		{"missing object", &fakeGCS{readStatus: http.StatusNotFound, listStatus: http.StatusOK, listBody: `{"items":[{"name":"dir/obj.bin.bak"}]}`}, true, 2},
		{"missing bucket", &fakeGCS{readStatus: http.StatusNotFound, listStatus: http.StatusNotFound, listBody: `{"error":{"code":404}}`}, false, 2},
		{"bucket listing denied", &fakeGCS{readStatus: http.StatusNotFound, listStatus: http.StatusForbidden, listBody: `{"error":{"code":403}}`}, false, 2},
		{"object listed after the read missed it", &fakeGCS{readStatus: http.StatusNotFound, listStatus: http.StatusOK, listBody: `{"items":[{"name":"dir/obj.bin"}]}`}, false, 2},
		{"read denied", &fakeGCS{readStatus: http.StatusForbidden}, false, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := tt.gcs.client(t)

			_, err := client.ReadFile(loc, 0, 10)
			require.Equal(t, tt.notFound, err == remote_storage.ErrRemoteObjectNotFound, "ReadFile: %v", err)
			_, err = client.ReadFileAsStream(context.Background(), loc, 0, 10)
			require.Equal(t, tt.notFound, err == remote_storage.ErrRemoteObjectNotFound, "ReadFileAsStream: %v", err)
			require.Equal(t, tt.wantLists, tt.gcs.listCalls.Load())
		})
	}
}

func TestGCSReadIfMatch(t *testing.T) {
	tests := []struct {
		name          string
		ifMatch       string
		statted, live string // generations, with the ETag etag-<generation>
		wantErr       error
	}{
		{"same object", "etag-1", "1", "1", nil},
		{"replaced object", "etag-1", "2", "2", remote_storage.ErrRemoteObjectChanged},
		{"replaced between the check and the read", "etag-1", "1", "2", remote_storage.ErrRemoteObjectChanged},
		{"no condition", "", "2", "2", nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasPrefix(r.URL.Path, "/storage/v1/b/") {
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, `{"name":"dir/obj.bin","bucket":"bucket","size":"7","etag":"etag-`+tt.statted+`","generation":"`+tt.statted+`"}`)
					return
				}
				if generation := r.Header.Get("x-goog-if-generation-match"); generation != "" && generation != tt.live {
					w.WriteHeader(http.StatusPreconditionFailed)
					return
				}
				http.ServeContent(w, r, "", time.Unix(1700000000, 0), strings.NewReader("content"))
			}))
			t.Cleanup(srv.Close)
			client, err := storage.NewClient(context.Background(), option.WithEndpoint(srv.URL+"/storage/v1/"), option.WithoutAuthentication())
			require.NoError(t, err)
			t.Cleanup(func() { client.Close() })
			gcs := &gcsRemoteStorageClient{conf: &remote_pb.RemoteConf{Name: "test"}, client: client}

			data, err := gcs.ReadFile(&remote_pb.RemoteStorageLocation{Name: "test", Bucket: "bucket", Path: "/dir/obj.bin", IfMatchEtag: tt.ifMatch}, 2, 4)
			require.ErrorIs(t, err, tt.wantErr)
			if tt.wantErr == nil {
				require.Equal(t, "nten", string(data))
			}
		})
	}
}

func TestGCSDeleteBucketOfAMissingBucketSucceeds(t *testing.T) {
	tests := []struct {
		name    string
		status  int
		wantErr bool
	}{
		{"missing bucket", http.StatusNotFound, false},
		{"bucket not empty", http.StatusConflict, true},
		{"access denied", http.StatusForbidden, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := (&fakeGCS{readStatus: tt.status}).client(t)
			err := client.DeleteBucket("bucket")
			require.Equal(t, tt.wantErr, err != nil, "DeleteBucket: %v", err)
			require.Equal(t, tt.status == http.StatusConflict, errors.Is(err, remote_storage.ErrBucketNotEmpty))
		})
	}
}

func TestGCSListDirectoryOfAMissingBucket(t *testing.T) {
	for status, missing := range map[int]bool{http.StatusNotFound: true, http.StatusForbidden: false} {
		client := (&fakeGCS{listStatus: status, listBody: fmt.Sprintf(`{"error":{"code":%d}}`, status)}).client(t)
		err := client.ListDirectory(context.Background(), &remote_pb.RemoteStorageLocation{Bucket: "bucket", Path: "/"}, nil)
		require.Error(t, err)
		require.Equal(t, missing, errors.Is(err, remote_storage.ErrBucketNotFound), "%v", err)
	}
}

func TestGCSCreateBucketThatIsOursAlreadySucceeds(t *testing.T) {
	tests := []struct {
		name    string
		status  int
		buckets string // of the project
		wantErr string
		taken   bool
	}{
		{"our bucket", http.StatusConflict, `{"items":[{"name":"bucket"},{"name":"bucket2"}]}`, "", false},
		{"bucket of another project", http.StatusConflict, `{"items":[{"name":"bucket2"}]}`, "409", true},
		{"no other bucket in the project", http.StatusConflict, `{}`, "409", true},
		{"buckets of the project not listed", http.StatusConflict, "", "403", false},
		{"access denied", http.StatusForbidden, `{"items":[{"name":"bucket"}]}`, "403", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := (&fakeGCS{readStatus: tt.status, bucketsBody: tt.buckets}).client(t)
			client.projectID = "project"
			err := client.CreateBucket("bucket")
			if tt.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tt.wantErr)
			}
			require.Equal(t, tt.taken, errors.Is(err, remote_storage.ErrBucketNameTaken))
		})
	}
}

// TestGCSWriteFileStampsTheUploadedGeneration: another writer replaces the
// object right after the upload. The stamp still describes the upload, so a
// delete guarded by it leaves the replacement alone.
func TestGCSWriteFileStampsTheUploadedGeneration(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost {
			_, _ = io.WriteString(w, `{"name":"dir/obj.bin","bucket":"bucket","size":"7","etag":"uploaded","generation":"1","updated":"2026-12-11T07:00:00Z"}`)
			return
		}
		_, _ = io.WriteString(w, `{"name":"dir/obj.bin","bucket":"bucket","size":"11","etag":"replacement","generation":"2","updated":"2026-12-11T07:00:01Z"}`)
	}))
	t.Cleanup(srv.Close)
	client, err := storage.NewClient(context.Background(), option.WithEndpoint(srv.URL+"/storage/v1/"), option.WithoutAuthentication())
	require.NoError(t, err)
	t.Cleanup(func() { client.Close() })
	gcs := &gcsRemoteStorageClient{conf: &remote_pb.RemoteConf{Name: "test"}, client: client}

	loc := &remote_pb.RemoteStorageLocation{Name: "test", Bucket: "bucket", Path: "/dir/obj.bin"}
	entry := &filer_pb.Entry{Name: "obj.bin", Attributes: &filer_pb.FuseAttributes{FileSize: 7}}
	remoteEntry, err := gcs.WriteFile(loc, entry, strings.NewReader("content"))
	require.NoError(t, err)
	require.Equal(t, "uploaded", remoteEntry.RemoteETag)
	require.Equal(t, int64(7), remoteEntry.RemoteSize)
}
