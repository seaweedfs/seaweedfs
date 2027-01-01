package credential

import (
	"context"
	"maps"
	"slices"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
)

func TestActionNamesBucket(t *testing.T) {
	cases := []struct {
		action string
		bucket string
		want   bool
	}{
		{"Read:bucket", "bucket", true},
		{"Write:bucket/prefix", "bucket", true},
		{"Write:bucket/prefix/*", "bucket", true},
		{"Write:bucket/*", "bucket", true},
		{"Read:other/prefix/*", "bucket", false},
		{"Write:*", "bucket", false},
		{"Write:buck*/x", "bucket", false},
		{"Write:bucketother", "bucket", false},
		{"Admin", "bucket", false},
		{"s3tables:GetTable:bucket", "bucket", true},
		{"s3vectors:*:bucket", "bucket", true},
		{"s3tables:GetTable:other", "bucket", false},
		{"s3tables:GetTable:*", "bucket", false},
		{"s3tables:GetTable", "GetTable", false},
		{"s3*:GetTable:bucket", "bucket", true},
		{"s3table?:*:bucket", "bucket", true},
		{"*:GetTable:bucket", "bucket", true},
		{"s3*:bucket", "bucket", true},
		{"s3*:GetTable:other", "bucket", false},
		{"s3*:GetTable:buck*", "bucket", false},
		{"s3*:GetTable:*", "bucket", false},
		{"s3*:*", "bucket", false},
		{"*:bucket/a:b", "bucket", true},
		{"*:other/a:bucket", "bucket", false},
		{"Rea?:bucket/a:b", "bucket", true},
	}
	for _, c := range cases {
		if got := ActionNamesBucket(c.action, c.bucket); got != c.want {
			t.Errorf("ActionNamesBucket(%q, %q) = %v, want %v", c.action, c.bucket, got, c.want)
		}
	}
}

func TestRemoveBucketFromUsers(t *testing.T) {
	ctx := context.Background()
	cm := &CredentialManager{Store: &bucketUserStore{users: map[string]*iam_pb.Identity{
		"alice": {Name: "alice", Actions: []string{"Read:b", "Write:b/logs/*", "Read:other", "List"}, PolicyNames: []string{"p"}},
		"bob":   {Name: "bob", Actions: []string{"Read:b*"}},
		"file":  {Name: "file", Actions: []string{"Read:b"}},
	}}}
	cm.SetStaticIdentities([]*iam_pb.Identity{{Name: "file", IsStatic: true}})

	for _, want := range []bool{true, false} {
		changed, err := cm.RemoveBucketFromUsers(ctx, "b")
		if err != nil || changed != want {
			t.Fatalf("changed = %v, %v, want %v", changed, err, want)
		}
	}
	for name, want := range map[string][]string{"alice": {"Read:other", "List"}, "bob": {"Read:b*"}, "file": {"Read:b"}} {
		user, _ := cm.GetUser(ctx, name)
		if !slices.Equal(user.Actions, want) {
			t.Errorf("%s: actions %v, want %v", name, user.Actions, want)
		}
	}
}

type bucketUserStore struct {
	CredentialStore
	users map[string]*iam_pb.Identity
}

func (s *bucketUserStore) ListUsers(context.Context) ([]string, error) {
	return slices.Sorted(maps.Keys(s.users)), nil
}

func (s *bucketUserStore) GetUser(_ context.Context, username string) (*iam_pb.Identity, error) {
	return s.users[username], nil
}

func (s *bucketUserStore) UpdateUser(_ context.Context, username string, identity *iam_pb.Identity) error {
	s.users[username] = identity
	return nil
}
