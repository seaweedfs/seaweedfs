package shell

import (
	"context"
	"flag"
	"fmt"
	"io"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

func init() {
	Commands = append(Commands, &commandS3BucketQuota{})
}

type commandS3BucketQuota struct {
}

func (c *commandS3BucketQuota) Name() string {
	return "s3.bucket.quota"
}

func (c *commandS3BucketQuota) Help() string {
	return `set/remove/enable/disable quota for a bucket

	Example:
		s3.bucket.quota -name=<bucket_name> -op=set -sizeMB=1024

	Removing or disabling the quota, or setting it to 0, also clears the
	read-only flag that s3.bucket.quota.enforce may have set on the bucket, but
	not one that was set with fs.configure.
`
}

func (c *commandS3BucketQuota) HasTag(CommandTag) bool {
	return false
}

func (c *commandS3BucketQuota) Do(args []string, commandEnv *CommandEnv, writer io.Writer) (err error) {

	bucketCommand := flag.NewFlagSet(c.Name(), flag.ContinueOnError)
	bucketName := bucketCommand.String("name", "", "bucket name")
	operationName := bucketCommand.String("op", "set", "operation name [set|get|remove|enable|disable]")
	sizeMB := bucketCommand.Int64("sizeMB", 0, "bucket quota size in MiB")
	if err = bucketCommand.Parse(args); err != nil {
		return err
	}

	if *bucketName == "" {
		return fmt.Errorf("empty bucket name")
	}

	switch *operationName {
	case "set", "get", "remove", "enable", "disable":
	default:
		return fmt.Errorf("unknown -op %q, expecting set, get, remove, enable or disable", *operationName)
	}

	err = commandEnv.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {

		ctx := context.Background()

		resp, err := client.GetFilerConfiguration(ctx, &filer_pb.GetFilerConfigurationRequest{})
		if err != nil {
			return fmt.Errorf("get filer configuration: %w", err)
		}
		filerBucketsPath := resp.DirBuckets

		lookupResp, err := client.LookupDirectoryEntry(ctx, &filer_pb.LookupDirectoryEntryRequest{
			Directory: filerBucketsPath,
			Name:      *bucketName,
		})
		if err != nil {
			return fmt.Errorf("did not find bucket %s: %v", *bucketName, err)
		}
		if *operationName == "get" {
			fmt.Fprintf(writer, "bucket quota: %dMiB \n", lookupResp.Entry.Quota/1024/1024)
			return nil
		}

		clearReadOnly := *operationName == "remove" || *operationName == "disable" || *operationName == "set" && *sizeMB <= 0
		if err := filer_pb.MutateEntry(ctx, client, filerBucketsPath, *bucketName, func(bucketEntry *filer_pb.Entry) error {
			switch *operationName {
			case "set":
				bucketEntry.Quota = *sizeMB * 1024 * 1024
			case "remove":
				bucketEntry.Quota = 0
			case "enable":
				if bucketEntry.Quota < 0 {
					bucketEntry.Quota = -bucketEntry.Quota
				}
			case "disable":
				if bucketEntry.Quota > 0 {
					bucketEntry.Quota = -bucketEntry.Quota
				}
			}
			return nil
		}); err != nil {
			return err
		}

		println("updated quota for bucket", *bucketName)

		if clearReadOnly {
			// with the quota removed or disabled, s3.bucket.quota.enforce can no
			// longer clear a read-only flag it turned on, so lift it here
			cleared, err := filer.ClearBucketReadOnly(ctx, client, filerBucketsPath, *bucketName)
			if err != nil {
				return err
			}
			if cleared {
				fmt.Fprintf(writer, "cleared read-only for bucket %s\n", *bucketName)
			}
		}

		return nil

	})

	return err

}
