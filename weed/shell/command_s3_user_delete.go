package shell

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
)

func init() {
	Commands = append(Commands, &commandS3UserDelete{})
}

type commandS3UserDelete struct {
}

func (c *commandS3UserDelete) Name() string {
	return "s3.user.delete"
}

func (c *commandS3UserDelete) Help() string {
	return `delete an S3 IAM user

	s3.user.delete -name <username>

	The user's inline policies and group memberships are removed with it.
	A user that still has service accounts is not deleted.
`
}

func (c *commandS3UserDelete) HasTag(CommandTag) bool {
	return false
}

func (c *commandS3UserDelete) Do(args []string, commandEnv *CommandEnv, writer io.Writer) error {
	f := flag.NewFlagSet(c.Name(), flag.ContinueOnError)
	name := f.String("name", "", "user name")
	if err := f.Parse(args); err != nil {
		return err
	}

	if *name == "" {
		return fmt.Errorf("-name is required")
	}

	err := commandEnv.withIamClient(func(ctx context.Context, client iam_pb.SeaweedIdentityAccessManagementClient) error {
		resp, err := client.ListServiceAccounts(ctx, &iam_pb.ListServiceAccountsRequest{})
		if err != nil {
			return fmt.Errorf("list service accounts: %w", err)
		}
		var ids []string
		for _, sa := range resp.ServiceAccounts {
			if sa.GetParentUser() == *name {
				ids = append(ids, sa.Id)
			}
		}
		if len(ids) > 0 {
			return fmt.Errorf("cannot delete user %s: user has %d service account(s). Delete them first with s3.serviceaccount.delete: %s",
				*name, len(ids), strings.Join(ids, ", "))
		}
		_, err = client.DeleteUser(ctx, &iam_pb.DeleteUserRequest{Username: *name})
		return err
	})
	if err != nil {
		return err
	}

	return json.NewEncoder(writer).Encode(map[string]string{"name": *name})
}
