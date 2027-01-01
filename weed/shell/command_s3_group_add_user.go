package shell

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"slices"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func init() {
	Commands = append(Commands, &commandS3GroupAddUser{})
}

type commandS3GroupAddUser struct {
}

func (c *commandS3GroupAddUser) Name() string {
	return "s3.group.add-user"
}

func (c *commandS3GroupAddUser) Help() string {
	return `add a user to an S3 IAM group

	s3.group.add-user -group <groupname> -user <username>
`
}

func (c *commandS3GroupAddUser) HasTag(CommandTag) bool {
	return false
}

func (c *commandS3GroupAddUser) Do(args []string, commandEnv *CommandEnv, writer io.Writer) error {
	f := flag.NewFlagSet(c.Name(), flag.ContinueOnError)
	group := f.String("group", "", "group name")
	user := f.String("user", "", "user name")
	if err := f.Parse(args); err != nil {
		return err
	}
	if *group == "" {
		return fmt.Errorf("-group is required")
	}
	if *user == "" {
		return fmt.Errorf("-user is required")
	}

	return commandEnv.withIamClient(func(ctx context.Context, client iam_pb.SeaweedIdentityAccessManagementClient) error {
		err := credential.ChangeGroupOfFiler(ctx, client, *group, func(stored *iam_pb.Group) (*iam_pb.Group, error) {
			if _, err := client.GetUser(ctx, &iam_pb.GetUserRequest{Username: *user}); status.Code(err) == codes.NotFound {
				return nil, fmt.Errorf("user %s not found", *user)
			} else if err != nil {
				return nil, err
			}
			if stored == nil {
				return nil, fmt.Errorf("group %s not found", *group)
			}
			if slices.Contains(stored.Members, *user) {
				return nil, fmt.Errorf("user %s is already a member of group %s", *user, *group)
			}
			stored.Members = append(stored.Members, *user)
			return stored, nil
		})
		if err != nil {
			return err
		}
		return json.NewEncoder(writer).Encode(map[string]string{"group": *group, "user": *user})
	})
}
