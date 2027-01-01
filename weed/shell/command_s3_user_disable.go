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
	Commands = append(Commands, &commandS3UserDisable{})
}

type commandS3UserDisable struct {
}

func (c *commandS3UserDisable) Name() string {
	return "s3.user.disable"
}

func (c *commandS3UserDisable) Help() string {
	return `disable an S3 IAM user

	s3.user.disable -name <username>

	Disabled users cannot authenticate. Their credentials and policies
	are preserved and will take effect again when the user is re-enabled.
`
}

func (c *commandS3UserDisable) HasTag(CommandTag) bool {
	return false
}

func (c *commandS3UserDisable) Do(args []string, commandEnv *CommandEnv, writer io.Writer) error {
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
			identity.Disabled = true
			return nil
		})
	})
	if err != nil {
		return fmt.Errorf("disable user %q: %w", *name, err)
	}

	return json.NewEncoder(writer).Encode(map[string]string{"name": *name, "status": "disabled"})
}
