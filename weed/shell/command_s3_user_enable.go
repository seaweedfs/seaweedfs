package shell

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
)

func init() {
	Commands = append(Commands, &commandS3UserEnable{})
}

type commandS3UserEnable struct {
}

func (c *commandS3UserEnable) Name() string {
	return "s3.user.enable"
}

func (c *commandS3UserEnable) Help() string {
	return `enable a disabled S3 IAM user

	s3.user.enable -name <username>
`
}

func (c *commandS3UserEnable) HasTag(CommandTag) bool {
	return false
}

func (c *commandS3UserEnable) Do(args []string, commandEnv *CommandEnv, writer io.Writer) error {
	f := flag.NewFlagSet(c.Name(), flag.ContinueOnError)
	name := f.String("name", "", "user name")
	if err := f.Parse(args); err != nil {
		return err
	}

	if *name == "" {
		return fmt.Errorf("-name is required")
	}

	err := commandEnv.withIamClient(func(ctx context.Context, client iam_pb.SeaweedIdentityAccessManagementClient) error {
		return credential.ChangeUserOfFiler(ctx, client, *name, func(identity *iam_pb.Identity) error {
			identity.Disabled = false
			return nil
		})
	})
	if err != nil {
		return fmt.Errorf("enable user %q: %w", *name, err)
	}

	return json.NewEncoder(writer).Encode(map[string]string{"name": *name, "status": "enabled"})
}
