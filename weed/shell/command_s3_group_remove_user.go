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
)

func init() {
	Commands = append(Commands, &commandS3GroupRemoveUser{})
}

type commandS3GroupRemoveUser struct {
}

func (c *commandS3GroupRemoveUser) Name() string {
	return "s3.group.remove-user"
}

func (c *commandS3GroupRemoveUser) Help() string {
	return `remove a user from an S3 IAM group

	s3.group.remove-user -group <groupname> -user <username>
`
}

func (c *commandS3GroupRemoveUser) HasTag(CommandTag) bool {
	return false
}

func (c *commandS3GroupRemoveUser) Do(args []string, commandEnv *CommandEnv, writer io.Writer) error {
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
			if stored == nil {
				return nil, fmt.Errorf("group %s not found", *group)
			}
			if !slices.Contains(stored.Members, *user) {
				return nil, fmt.Errorf("user %s is not a member of group %s", *user, *group)
			}
			stored.Members = slices.DeleteFunc(stored.Members, func(m string) bool { return m == *user })
			return stored, nil
		})
		if err != nil {
			return err
		}
		return json.NewEncoder(writer).Encode(map[string]string{"group": *group, "removed": *user})
	})
}
