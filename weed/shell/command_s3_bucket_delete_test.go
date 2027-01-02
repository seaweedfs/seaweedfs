package shell

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type bucketDeleteTestServer struct {
	iam_pb.UnimplementedSeaweedIdentityAccessManagementServer
	filer_pb.UnimplementedSeaweedFilerServer
	config  *iam_pb.S3ApiConfiguration
	deleted []string
}

func (s *bucketDeleteTestServer) GetConfiguration(context.Context, *iam_pb.GetConfigurationRequest) (*iam_pb.GetConfigurationResponse, error) {
	if s.config == nil {
		return nil, errors.New("users cannot be read")
	}
	return &iam_pb.GetConfigurationResponse{Configuration: s.config}, nil
}

func (s *bucketDeleteTestServer) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{DirBuckets: "/buckets"}, nil
}

func (s *bucketDeleteTestServer) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if req.Name != "b" {
		return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: req.Name, IsDirectory: true}}, nil
}

func (s *bucketDeleteTestServer) DeleteEntry(_ context.Context, req *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	s.deleted = append(s.deleted, req.Name)
	return &filer_pb.DeleteEntryResponse{}, nil
}

func TestS3BucketDeleteListsUsersOfTheBucket(t *testing.T) {
	server := &bucketDeleteTestServer{config: &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{
		{Name: "alice", Actions: []string{"Read:b", "Write:b/logs/*", "Read:other"}},
		{Name: "bob", Actions: []string{"Read:other", "List"}},
	}}}
	var output bytes.Buffer
	require.NoError(t, (&commandS3BucketDelete{}).Do([]string{"-name", "b"}, newUserDeleteTestCommandEnv(t, server), &output))
	require.Equal(t, []string{"b"}, server.deleted)
	require.Equal(t, "user alice still has permissions that name bucket b: Read:b,Write:b/logs/*\n", output.String())

	// The users are only told about: the bucket is deleted without them too.
	server = &bucketDeleteTestServer{}
	output.Reset()
	require.NoError(t, (&commandS3BucketDelete{}).Do([]string{"-name", "b"}, newUserDeleteTestCommandEnv(t, server), &output))
	require.Equal(t, []string{"b"}, server.deleted)
	require.Contains(t, output.String(), "users cannot be read")
}

func TestS3TablesBucketDeleteListsUsersOfTheBucket(t *testing.T) {
	server := struct {
		iam_pb.SeaweedIdentityAccessManagementServer
		*s3tablestest.MemFiler
	}{&bucketDeleteTestServer{config: &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{
		{Name: "alice", Actions: []string{"s3tables:GetTable:lake", "Read:other"}},
	}}}, s3tablestest.Start(t)}
	commandEnv := newUserDeleteTestCommandEnv(t, server)
	require.NoError(t, executeS3Tables(commandEnv, "CreateTableBucket", &s3tables.CreateTableBucketRequest{Name: "lake"}, nil, "000000000000"))
	var output bytes.Buffer
	require.NoError(t, (&commandS3TablesBucket{}).Do([]string{"-delete", "-name", "lake", "-account", "000000000000"}, commandEnv, &output))
	require.Equal(t, "Deleted table bucket\nuser alice still has permissions that name bucket lake: s3tables:GetTable:lake\n", output.String())
}
