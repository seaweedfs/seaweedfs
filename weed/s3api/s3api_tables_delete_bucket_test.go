package s3api

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	_ "github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/lance"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3vectors"
)

// The actions of users for a table bucket go with it, through every API that
// deletes one, as for an S3 bucket.
func TestDeletedTableBucketLeavesNoActions(t *testing.T) {
	kept := []string{"Read:lake-2", "Read:la*", "List", "s3tables:GetTable:other"}
	for name, tc := range map[string]struct {
		method, target, body string
		pruned               bool
	}{
		"S3 Tables":       {http.MethodDelete, "/buckets/" + url.PathEscape("arn:aws:s3tables:us-east-1:000000000000:bucket/lake"), "", true},
		"Lance drop":      {http.MethodPost, "/v1/namespace/lake/drop", `{}`, true},
		"Lance overwrite": {http.MethodPost, "/v1/namespace/lake/create", `{"mode":"Overwrite"}`, false},
		"S3 Vectors":      {http.MethodPost, "/DeleteVectorBucket", `{"vectorBucketName":"lake"}`, true},
		"refused":         {http.MethodPost, "/DeleteVectorBucket", `{"vectorBucketName":"` + rowsTestBucket + `"}`, false},
	} {
		t.Run(name, func(t *testing.T) {
			s3a, router, fs := newRowsTestServerOnFiler(t)
			trusted := s3tables.NewManager()
			trusted.SetTrusted(true)
			require.NoError(t, trusted.Execute(t.Context(), s3tables.NewManagerClient(fs.Client), "CreateTableBucket",
				&s3tables.CreateTableBucketRequest{Name: "lake", Format: s3tables.FormatLance}, nil, "owner"))
			addRowsIdentity(s3a, "root", s3_constants.ACTION_ADMIN)
			users, err := credential.NewCredentialManager(credential.StoreTypeMemory, nil, "")
			require.NoError(t, err)
			s3a.iam.credentialManager = users
			actions := append([]string{"Read:lake", "Admin:lake", "Write:lake/ns/*", "s3tables:*:lake", "s3vectors:QueryVectors:lake"}, kept...)
			if name == "refused" {
				actions = append(actions, "Read:"+rowsTestBucket, "s3vectors:*:"+rowsTestBucket)
			}
			require.NoError(t, users.CreateUser(context.Background(), &iam_pb.Identity{Name: "former", Actions: actions}))
			// Every manager has the same store in memory.
			t.Cleanup(func() { users.DeleteUser(context.Background(), "former") })

			switch {
			case strings.HasPrefix(tc.target, "/v1/"):
				router = mux.NewRouter().SkipClean(true)
				lance.NewServer(s3a, s3a).RegisterRoutes(router)
			case tc.method == http.MethodPost:
				router = mux.NewRouter().SkipClean(true)
				s3vectors.NewServer(s3a, s3a, nil).RegisterRoutes(router)
			}
			r := httptest.NewRequest(tc.method, "http://localhost:8333"+tc.target, strings.NewReader(tc.body))
			signRowsRequest(t, r, "root", strings.NewReader(tc.body))
			w := httptest.NewRecorder()
			router.ServeHTTP(w, r)
			require.Equal(t, name != "refused", w.Code == http.StatusOK, "%d %s", w.Code, w.Body.String())

			former, err := users.GetUser(context.Background(), "former")
			require.NoError(t, err)
			if tc.pruned {
				require.Equal(t, kept, former.Actions)
			} else {
				require.Equal(t, actions, former.Actions)
			}
		})
	}
}

// With another folder for S3 buckets, one can have the name of a table bucket.
func TestDeletedBucketLeavesActionsToOneOfTheSameName(t *testing.T) {
	for name, tc := range map[string]struct {
		target string
		status int
	}{
		"table bucket": {"/buckets/" + url.PathEscape("arn:aws:s3tables:us-east-1:000000000000:bucket/lake"), http.StatusOK},
		"S3 bucket":    {"/lake", http.StatusNoContent},
	} {
		for _, both := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, both %v", name, both), func(t *testing.T) {
				s3a, router, fs := newRowsTestServerOnFiler(t)
				s3a.option.BucketsPath = "/objects"
				if both || name == "table bucket" {
					trusted := s3tables.NewManager()
					trusted.SetTrusted(true)
					require.NoError(t, trusted.Execute(t.Context(), s3tables.NewManagerClient(fs.Client), "CreateTableBucket",
						&s3tables.CreateTableBucketRequest{Name: "lake"}, nil, "owner"))
				}
				if both || name == "S3 bucket" {
					require.NoError(t, s3a.mkdir("/objects", "lake", nil))
				}
				addRowsIdentity(s3a, "root", s3_constants.ACTION_ADMIN)
				users, err := credential.NewCredentialManager(credential.StoreTypeMemory, nil, "")
				require.NoError(t, err)
				s3a.iam.credentialManager = users
				actions := []string{"Read:lake", "s3tables:*:lake", "List"}
				require.NoError(t, users.CreateUser(context.Background(), &iam_pb.Identity{Name: "sharer", Actions: actions}))
				t.Cleanup(func() { users.DeleteUser(context.Background(), "sharer") })

				r := httptest.NewRequest(http.MethodDelete, "http://localhost:8333"+tc.target, nil)
				signRowsRequest(t, r, "root", strings.NewReader(""))
				w := httptest.NewRecorder()
				if name == "S3 bucket" {
					r = mux.SetURLVars(r, map[string]string{"bucket": "lake"})
					s3a.DeleteBucketHandler(w, r)
				} else {
					router.ServeHTTP(w, r)
				}
				require.Equal(t, tc.status, w.Code, w.Body.String())

				sharer, err := users.GetUser(context.Background(), "sharer")
				require.NoError(t, err)
				if both {
					require.Equal(t, actions, sharer.Actions)
				} else {
					require.Equal(t, []string{"List"}, sharer.Actions)
				}
			})
		}
	}
}
