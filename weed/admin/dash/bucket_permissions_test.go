package dash

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/require"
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
