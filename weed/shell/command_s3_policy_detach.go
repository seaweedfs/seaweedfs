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
	Commands = append(Commands, &commandS3PolicyDetach{})
}

type commandS3PolicyDetach struct {
}

func (c *commandS3PolicyDetach) Name() string {
	return "s3.policy.detach"
}

func (c *commandS3PolicyDetach) Help() string {
	return `detach a policy from an S3 IAM user

	s3.policy.detach -policy <policy_name> -user <username>
`
}

func (c *commandS3PolicyDetach) HasTag(CommandTag) bool {
	return false
}

func (c *commandS3PolicyDetach) Do(args []string, commandEnv *CommandEnv, writer io.Writer) error {
	f := flag.NewFlagSet(c.Name(), flag.ContinueOnError)
	policy := f.String("policy", "", "policy name")
	user := f.String("user", "", "user name")
	if err := f.Parse(args); err != nil {
		return err
	}

	if *policy == "" {
		return fmt.Errorf("-policy is required")
	}
	if *user == "" {
		return fmt.Errorf("-user is required")
	}

	return commandEnv.withIamClient(func(ctx context.Context, client iam_pb.SeaweedIdentityAccessManagementClient) error {
		err := credential.ChangeUserOfFiler(ctx, client, *user, func(identity *iam_pb.Identity) error {
			if !slices.Contains(identity.PolicyNames, *policy) {
				return fmt.Errorf("policy %q is not attached to the user", *policy)
			}
			identity.PolicyNames = removeFromSlice(identity.PolicyNames, []string{*policy})
			return nil
		})
		if err != nil {
			return fmt.Errorf("detach policy from user %q: %w", *user, err)
		}

		return json.NewEncoder(writer).Encode(map[string]string{"policy": *policy, "user": *user})
	})
}
