package dash

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"path"
	"slices"
	"strings"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

var errBucketInUse = errors.New("the bucket exists, so its permissions are in use")

func (s *AdminServer) loadBucketUsers(ctx context.Context) (*iam_pb.S3ApiConfiguration, error) {
	if s.credentialManager == nil {
		return nil, errors.New("credential manager not available")
	}
	config, err := s.credentialManager.LoadConfiguration(ctx)
	if err != nil {
		return nil, fmt.Errorf("read the users: %w", err)
	}
	return config, nil
}

// GetBucketUsers returns the users whose own actions name the bucket.
func (s *AdminServer) GetBucketUsers(ctx context.Context, bucketName string) ([]credential.BucketUser, error) {
	config, err := s.loadBucketUsers(ctx)
	if err != nil {
		return nil, err
	}
	return credential.UsersOfBucket(config, bucketName), nil
}

// DeletedBucket names the users whose permissions name a deleted bucket: one
// that gets this name later is open to them.
type DeletedBucket struct {
	Bucket  string                  `json:"bucket"`
	Users   []credential.BucketUser `json:"users_with_permissions,omitempty"`
	Warning string                  `json:"warning,omitempty"`
}

func (s *AdminServer) usersOfDeletedBuckets(ctx context.Context, bucketNames ...string) []DeletedBucket {
	config, err := s.loadBucketUsers(ctx)
	if err != nil {
		glog.Warningf("users with permissions for the deleted buckets %q: %v", bucketNames, err)
	}
	var deleted []DeletedBucket
	for _, bucketName := range bucketNames {
		bucket := DeletedBucket{Bucket: bucketName}
		if err != nil {
			bucket.Warning = "Cannot tell which users still have permissions that name the bucket: " + err.Error()
		} else {
			bucket.Users = credential.UsersOfBucket(config, bucketName)
		}
		deleted = append(deleted, bucket)
	}
	return deleted
}

// BucketFolders returns the names of the buckets among paths, by path.
func (s *AdminServer) BucketFolders(ctx context.Context, paths ...string) map[string]string {
	filerConfig, err := s.getFilerConfig()
	if err != nil {
		glog.Warningf("look for buckets in the paths to delete: %v", err)
	}
	bucketsPath := path.Clean(filerConfig.BucketsPath)
	buckets := make(map[string]string)
	err = s.WithFilerClient(func(client filer_pb.SeaweedFilerClient) error {
		for _, p := range paths {
			dir, name := path.Dir(p), path.Base(p)
			if dir != bucketsPath && dir != s3tables.TablesPath || strings.HasPrefix(name, ".") {
				continue
			}
			resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
			if errors.Is(err, filer_pb.ErrNotFound) {
				continue
			}
			if err != nil {
				glog.Warningf("look up %s to see if it is a bucket: %v", p, err)
				continue
			}
			if resp.Entry.IsDirectory && (dir == bucketsPath || s3tables.IsTableBucketEntry(resp.Entry)) {
				buckets[p] = name
			}
		}
		return nil
	})
	if err != nil {
		glog.Warningf("look for buckets in the paths to delete: %v", err)
	}
	return buckets
}

// DeletedBucketFolders returns the deleted buckets that users still have
// permissions for, or may have if the users cannot be read.
func (s *AdminServer) DeletedBucketFolders(ctx context.Context, bucketNames ...string) []DeletedBucket {
	if len(bucketNames) == 0 {
		return nil
	}
	slices.Sort(bucketNames)
	return slices.DeleteFunc(s.usersOfDeletedBuckets(ctx, slices.Compact(bucketNames)...), func(bucket DeletedBucket) bool {
		return len(bucket.Users) == 0 && bucket.Warning == ""
	})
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
