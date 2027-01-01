package dash

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

var errBucketInUse = errors.New("the bucket exists, so its permissions are in use")

// GetBucketUsers returns the users whose own actions name the bucket.
func (s *AdminServer) GetBucketUsers(ctx context.Context, bucketName string) ([]credential.BucketUser, error) {
	if s.credentialManager == nil {
		return nil, errors.New("credential manager not available")
	}
	config, err := s.credentialManager.LoadConfiguration(ctx)
	if err != nil {
		return nil, fmt.Errorf("read the users: %w", err)
	}
	return credential.UsersOfBucket(config, bucketName), nil
}

// RemoveDeletedBucketFromUsers removes the actions that name a bucket which no
// longer exists, and returns the users that still have some.
func (s *AdminServer) RemoveDeletedBucketFromUsers(ctx context.Context, bucketName string) ([]credential.BucketUser, error) {
	if s.credentialManager == nil {
		return nil, errors.New("credential manager not available")
	}
	filerConfig, err := s.getFilerConfig()
	if err != nil {
		return nil, fmt.Errorf("failed to get filer configuration: %w", err)
	}
	err = s.WithFilerClient(func(client filer_pb.SeaweedFilerClient) error {
		// Table buckets do not follow the configured folder.
		for _, dir := range []string{filerConfig.BucketsPath, s3tables.TablesPath} {
			resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: bucketName})
			if errors.Is(err, filer_pb.ErrNotFound) {
				continue
			}
			if err != nil {
				return fmt.Errorf("look up bucket %s: %w", bucketName, err)
			}
			if dir == filerConfig.BucketsPath || s3tables.IsTableBucketEntry(resp.Entry) {
				return fmt.Errorf("%w: %s", errBucketInUse, bucketName)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if _, err := s.credentialManager.RemoveBucketFromUsers(ctx, bucketName); err != nil {
		return nil, err
	}
	return s.GetBucketUsers(ctx, bucketName)
}

// DeleteBucketPermissions removes what users could do with a deleted bucket.
func (s *AdminServer) DeleteBucketPermissions(w http.ResponseWriter, r *http.Request) {
	bucketName := mux.Vars(r)["bucket"]
	if bucketName == "" {
		writeJSONError(w, http.StatusBadRequest, "Bucket name is required")
		return
	}
	users, err := s.RemoveDeletedBucketFromUsers(r.Context(), bucketName)
	if errors.Is(err, errBucketInUse) {
		writeJSONError(w, http.StatusConflict, err.Error())
		return
	}
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "Failed to remove permissions: "+err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"bucket":                 bucketName,
		"users_with_permissions": users,
	})
}
