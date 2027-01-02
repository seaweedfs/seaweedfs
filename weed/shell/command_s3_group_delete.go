package shell

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func init() {
	Commands = append(Commands, &commandS3GroupDelete{})
}

type commandS3GroupDelete struct {
}

func (c *commandS3GroupDelete) Name() string {
	return "s3.group.delete"
}

func (c *commandS3GroupDelete) Help() string {
	return `delete an S3 IAM group

	s3.group.delete -name <groupname>

	The group must have no members and no policies, attached or inline.
`
}

func (c *commandS3GroupDelete) HasTag(CommandTag) bool {
	return false
}

func (c *commandS3GroupDelete) Do(args []string, commandEnv *CommandEnv, writer io.Writer) error {
	f := flag.NewFlagSet(c.Name(), flag.ContinueOnError)
	name := f.String("name", "", "group name")
	if err := f.Parse(args); err != nil {
		return err
	}
	if *name == "" {
		return fmt.Errorf("-name is required")
	}

	return commandEnv.withIamClient(func(ctx context.Context, client iam_pb.SeaweedIdentityAccessManagementClient) error {
		err := credential.ChangeGroupOfFiler(ctx, client, *name, func(stored *iam_pb.Group) (*iam_pb.Group, error) {
			if stored == nil {
				return nil, fmt.Errorf("group %s not found", *name)
			}
			if len(stored.Members) > 0 {
				return nil, fmt.Errorf("cannot delete group %s: has %d member(s)", *name, len(stored.Members))
			}
			if len(stored.PolicyNames) > 0 {
				return nil, fmt.Errorf("cannot delete group %s: has %d attached policy(ies)", *name, len(stored.PolicyNames))
			}
			inline, err := client.ListGroupInlinePolicies(ctx, &iam_pb.ListGroupInlinePoliciesRequest{GroupName: *name})
			if err != nil && status.Code(err) != codes.Unimplemented {
				return nil, fmt.Errorf("list the inline policies of group %s: %w", *name, err)
			}
			if count := len(inline.GetPolicies()); count > 0 {
				return nil, fmt.Errorf("cannot delete group %s: has %d inline policy(ies)", *name, count)
			}
			return nil, nil
		})
		if err != nil {
			return err
		}
		return json.NewEncoder(writer).Encode(map[string]string{"deleted": *name})
	})
}
