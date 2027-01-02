package shell

import (
	"context"
	"flag"
	"fmt"
	"io"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_objectlock"
)

func init() {
	Commands = append(Commands, &commandS3BucketDelete{})
}

type commandS3BucketDelete struct {
}

func (c *commandS3BucketDelete) Name() string {
	return "s3.bucket.delete"
}

func (c *commandS3BucketDelete) Help() string {
	return `delete a bucket by a given name

	s3.bucket.delete -name <bucket_name>

	The permissions of users that name the bucket stay. They are listed, as they
	also apply to a new bucket with this name.
`
}

func (c *commandS3BucketDelete) HasTag(CommandTag) bool {
	return false
}

func (c *commandS3BucketDelete) Do(args []string, commandEnv *CommandEnv, writer io.Writer) (err error) {

	bucketCommand := flag.NewFlagSet(c.Name(), flag.ContinueOnError)
	bucketName := bucketCommand.String("name", "", "bucket name")
	if err = bucketCommand.Parse(args); err != nil {
		return err
	}

	if *bucketName == "" {
		return fmt.Errorf("empty bucket name")
	}

	_, parseErr := commandEnv.parseUrl(findInputDirectory(bucketCommand.Args()))
	if parseErr != nil {
		return parseErr
	}

	var filerBucketsPath string
	filerBucketsPath, err = readFilerBucketsPath(commandEnv)
	if err != nil {
		return fmt.Errorf("read buckets: %w", err)
	}

	// Check if bucket has Object Lock enabled and if there are locked objects
	ctx := context.Background()
	err = commandEnv.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		return s3_objectlock.CheckBucketForLockedObjects(ctx, client, filerBucketsPath, *bucketName)
	})
	if err != nil {
		return err
	}

	err = commandEnv.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		_, err := filer_pb.DoRemoveRequest(ctx, client, &filer_pb.DeleteEntryRequest{
			Directory: filerBucketsPath, Name: *bucketName, IsDeleteData: true, IsRecursive: true, IgnoreRecursiveError: true, RefuseObjectLocked: true,
		})
		return err
	})
	if err != nil {
		return err
	}

	listUsersOfDeletedBucket(commandEnv, writer, *bucketName)
	return nil
}

// The bucket is gone by now, so a failure here does not fail the command.
func listUsersOfDeletedBucket(commandEnv *CommandEnv, writer io.Writer, bucketName string) {
	err := commandEnv.withIamClient(func(ctx context.Context, client iam_pb.SeaweedIdentityAccessManagementClient) error {
		resp, err := client.GetConfiguration(ctx, &iam_pb.GetConfigurationRequest{})
		if err != nil {
			return err
		}
		for _, user := range credential.UsersOfBucket(resp.Configuration, bucketName) {
			fmt.Fprintf(writer, "user %s still has permissions that name bucket %s: %s\n", user.Username, bucketName, strings.Join(user.Actions, ","))
		}
		return nil
	})
	if err != nil {
		fmt.Fprintf(writer, "cannot tell which users still have permissions that name bucket %s: %v\n", bucketName, err)
	}
}
