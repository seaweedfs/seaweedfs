package credential

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/util/wildcard"
)

// actionServices are the services that come before the operation in an action.
var actionServices = []string{"s3", "s3tables", "s3vectors"}

// ActionNamesBucket reports whether a configured action string like
// "Read:bucket", "Write:bucket/prefix" or "Write:bucket/prefix/*" is scoped
// exclusively to the given bucket. A wildcard in the bucket segment (e.g. "*"
// or "buck*/x") may cover other buckets and is never single-bucket scoped; a
// wildcard confined to the object path stays scoped to this bucket.
func ActionNamesBucket(action, bucket string) bool {
	name, resource, found := strings.Cut(action, ":")
	if !found {
		return false
	}
	if slices.ContainsFunc(actionServices, func(service string) bool { return wildcard.MatchesWildcard(name, service) }) {
		// Such as "s3tables:GetTable:bucket". A wildcard also matches the rest of
		// a name, as in "s3*:bucket", and a path can have a colon.
		operation, scope, scoped := strings.Cut(resource, ":")
		if scoped && !strings.Contains(operation, "/") {
			resource = scope
		} else if !strings.ContainsAny(name, "*?") {
			return false
		}
	}
	bucketSeg, _, _ := strings.Cut(resource, "/")
	if strings.ContainsAny(bucketSeg, "*?") {
		return false
	}
	return bucketSeg == bucket
}

// BucketUser is a user with actions that name a bucket.
type BucketUser struct {
	Username string   `json:"username"`
	Actions  []string `json:"actions"`
	// IsStatic users are in a file of the S3 servers and are changed there.
	IsStatic bool `json:"is_static,omitempty"`
}

// UsersOfBucket returns the users whose own actions name the bucket. Policies
// are not looked at.
func UsersOfBucket(config *iam_pb.S3ApiConfiguration, bucket string) []BucketUser {
	var users []BucketUser
	for _, identity := range config.GetIdentities() {
		var actions []string
		for _, action := range identity.Actions {
			if ActionNamesBucket(action, bucket) {
				actions = append(actions, action)
			}
		}
		if len(actions) > 0 {
			users = append(users, BucketUser{Username: identity.Name, Actions: actions, IsStatic: identity.IsStatic})
		}
	}
	return users
}

// RemoveBucketFromUsers removes the actions that name the bucket from every
// stored user, one user at a time, so that other changes of IAM stay. Wildcards
// and global actions are kept, as they may cover other buckets. It reports
// whether any user was changed, also together with an error.
func (cm *CredentialManager) RemoveBucketFromUsers(ctx context.Context, bucket string) (bool, error) {
	usernames, err := cm.ListUsers(ctx)
	if err != nil {
		return false, err
	}
	scoped := func(action string) bool { return ActionNamesBucket(action, bucket) }
	changed := false
	var firstErr error
	for _, username := range usernames {
		if cm.IsStaticIdentity(username) {
			continue
		}
		identity, err := cm.GetUser(ctx, username)
		if err == nil {
			if identity == nil || identity.IsStatic || !slices.ContainsFunc(identity.Actions, scoped) {
				continue
			}
			err = cm.ChangeUser(ctx, username, func(stored *iam_pb.Identity) error {
				stored.Actions = slices.DeleteFunc(stored.Actions, scoped)
				return nil
			})
		}
		if err == nil {
			changed = true
		} else if firstErr == nil && !errors.Is(err, ErrUserNotFound) {
			firstErr = err
		}
	}
	return changed, firstErr
}
