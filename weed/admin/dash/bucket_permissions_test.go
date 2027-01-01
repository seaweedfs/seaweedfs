package dash

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3vectors"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Deleting a bucket tells who still has permissions for its name, and removes
// them only when asked to.
func TestPermissionsOfADeletedBucket(t *testing.T) {
	ctx := context.Background()
	filer := &bucketTestFiler{entries: map[string]*filer_pb.Entry{"/buckets/gone": {Name: "gone", IsDirectory: true}}}
	s := newBucketTestAdmin(t, filer)
	s.credentialManager = newAdminServerWithMemoryStore(t).credentialManager
	require.NoError(t, s.credentialManager.CreateUser(ctx, &iam_pb.Identity{Name: "gone-reader", Actions: []string{"Read:gone", "Write:gone/logs", "Read:other"}}))
	require.NoError(t, s.credentialManager.CreateUser(ctx, &iam_pb.Identity{Name: "gone-other", Actions: []string{"Read:gone*"}}))
	t.Cleanup(func() { // the store is shared with other tests
		s.credentialManager.DeleteUser(ctx, "gone-reader")
		s.credentialManager.DeleteUser(ctx, "gone-other")
	})
	actions := func() []string {
		user, err := s.credentialManager.GetUser(ctx, "gone-reader")
		require.NoError(t, err)
		return user.Actions
	}
	type answer struct {
		Error   string
		Warning string
		Users   []credential.BucketUser `json:"users_with_permissions"`
	}
	serve := func(handler http.HandlerFunc) (int, answer) {
		recorder := httptest.NewRecorder()
		handler(recorder, mux.SetURLVars(httptest.NewRequest(http.MethodDelete, "/", nil), map[string]string{"bucket": "gone"}))
		var got answer
		require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &got))
		return recorder.Code, got
	}

	// While the bucket is there, its permissions are in use.
	code, _ := serve(s.DeleteBucketPermissions)
	require.Equal(t, http.StatusConflict, code)
	require.Len(t, actions(), 3)

	code, got := serve(s.DeleteBucket)
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, answer{Users: []credential.BucketUser{{Username: "gone-reader", Actions: []string{"Read:gone", "Write:gone/logs"}}}}, got)
	require.Len(t, actions(), 3)

	delete(filer.entries, "/buckets/gone")
	code, got = serve(s.DeleteBucketPermissions)
	require.Equal(t, http.StatusOK, code)
	require.Empty(t, got.Users)
	require.Equal(t, []string{"Read:other"}, actions())
}

// Table buckets stay in /buckets when the filer has another folder for S3
// buckets. Only a table bucket is in use there.
func TestPermissionsOfATableBucketBesideAnotherFolder(t *testing.T) {
	ctx := context.Background()
	entry := &filer_pb.Entry{Name: "lake", IsDirectory: true, Extended: map[string][]byte{s3tables.ExtendedKeyTableBucket: []byte("true")}}
	s := newBucketTestAdmin(t, &bucketTestFiler{buckets: "/objects", entries: map[string]*filer_pb.Entry{"/buckets/lake": entry}})
	s.credentialManager = newAdminServerWithMemoryStore(t).credentialManager
	require.NoError(t, s.credentialManager.CreateUser(ctx, &iam_pb.Identity{Name: "lake-reader", Actions: []string{"s3tables:*:lake", "Read:other"}}))
	t.Cleanup(func() { s.credentialManager.DeleteUser(ctx, "lake-reader") })
	actionsAfterRemoval := func(want error) []string {
		_, err := s.RemoveDeletedBucketFromUsers(ctx, "lake")
		require.ErrorIs(t, err, want)
		user, err := s.credentialManager.GetUser(ctx, "lake-reader")
		require.NoError(t, err)
		return user.Actions
	}

	require.Equal(t, []string{"s3tables:*:lake", "Read:other"}, actionsAfterRemoval(errBucketInUse))
	entry.Extended = nil
	require.Equal(t, []string{"Read:other"}, actionsAfterRemoval(nil))
}

// The users are named too when a table bucket or a vector bucket is deleted.
func TestUsersOfADeletedTableBucket(t *testing.T) {
	ctx := context.Background()
	fs := s3tablestest.Start(t)
	client := s3tables.NewManagerClient(fs.Client)
	trusted := newS3TablesManager()
	trusted.SetTrusted(true)
	s := &AdminServer{
		grpcDialOption:       grpc.WithTransportCredentials(insecure.NewCredentials()),
		cachedFilers:         []string{string(dashAuthAddress(fs.Address))},
		lastFilerUpdate:      time.Now(),
		filerCacheExpiration: time.Hour,
		credentialManager:    newAdminServerWithMemoryStore(t).credentialManager,
		s3TablesManager:      trusted,
		s3VectorsServer:      s3vectors.NewServer(client, nil, nil),
	}
	require.NoError(t, s.credentialManager.CreateUser(ctx, &iam_pb.Identity{Name: "gone-reader", Actions: []string{"s3vectors:*:gone", "Read:other"}}))
	t.Cleanup(func() { s.credentialManager.DeleteUser(ctx, "gone-reader") })

	for _, tc := range []struct {
		handler http.HandlerFunc
		target  string
	}{
		{s.DeleteS3VectorsBucket, "/?bucket=gone"},
		{s.DeleteS3TablesBucket, "/?bucket=arn:aws:s3tables:us-east-1:000000000000:bucket/gone"},
	} {
		require.NoError(t, trusted.Execute(ctx, client, "CreateTableBucket", &s3tables.CreateTableBucketRequest{Name: "gone", Format: s3tables.FormatLance}, nil, "000000000000"))
		recorder := httptest.NewRecorder()
		tc.handler(recorder, httptest.NewRequest(http.MethodDelete, tc.target, nil))
		require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
		var got struct {
			Bucket string
			Users  []credential.BucketUser `json:"users_with_permissions"`
		}
		require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &got))
		require.Equal(t, "gone", got.Bucket)
		require.Equal(t, []credential.BucketUser{{Username: "gone-reader", Actions: []string{"s3vectors:*:gone"}}}, got.Users)
	}
}
