package shell

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func init() {
	Commands = append(Commands, &commandS3IAMImport{})
}

type commandS3IAMImport struct {
}

func (c *commandS3IAMImport) Name() string {
	return "s3.iam.import"
}

func (c *commandS3IAMImport) Help() string {
	return `import S3 IAM configuration from a JSON file

	s3.iam.import -file backup.json -apply

	Replaces the entire IAM configuration (users, credentials, policies,
	service accounts, groups) with the contents of the file. Policies that the
	file does not have are kept.

	Requires -apply to confirm, since this overwrites the current configuration.
`
}

func (c *commandS3IAMImport) HasTag(CommandTag) bool {
	return false
}

func (c *commandS3IAMImport) Do(args []string, commandEnv *CommandEnv, writer io.Writer) error {
	f := flag.NewFlagSet(c.Name(), flag.ContinueOnError)
	file := f.String("file", "", "input JSON file")
	apply := f.Bool("apply", false, "confirm overwrite of the entire IAM configuration")
	if err := f.Parse(args); err != nil {
		return err
	}

	if *file == "" {
		return fmt.Errorf("-file is required")
	}
	if !*apply {
		return fmt.Errorf("this overwrites the entire IAM configuration; use -apply to confirm")
	}

	data, err := os.ReadFile(util.ResolvePath(*file))
	if err != nil {
		return fmt.Errorf("read file: %w", err)
	}

	config := &iam_pb.S3ApiConfiguration{}
	if err := filer.ParseS3ConfigurationFromBytes(data, config); err != nil {
		return fmt.Errorf("parse configuration: %w", err)
	}

	for _, policy := range config.Policies {
		if err := credential.ValidatePolicyName(policy.Name); err != nil {
			return err
		}
		// as strict as the filer's PutPolicy, which must not refuse one halfway
		var submitted policy_engine.SubmittedPolicy
		err := json.Unmarshal([]byte(policy.Content), &submitted)
		if err == nil {
			err = policy_engine.ValidatePolicy(&submitted.PolicyDocument)
		}
		if err != nil {
			return fmt.Errorf("policy %s: %w", policy.Name, err)
		}
	}

	// PutConfiguration leaves the policies out. They go first, so that no user
	// or group refers to one that is not there yet.
	for _, policy := range config.Policies {
		err := commandEnv.withIamClient(func(ctx context.Context, client iam_pb.SeaweedIdentityAccessManagementClient) error {
			_, err := client.PutPolicy(ctx, &iam_pb.PutPolicyRequest{Name: policy.Name, Content: policy.Content})
			return err
		})
		if err != nil {
			return fmt.Errorf("put policy %s: %w; the users, service accounts and groups were not imported", policy.Name, err)
		}
	}

	err = commandEnv.withIamClient(func(ctx context.Context, client iam_pb.SeaweedIdentityAccessManagementClient) error {
		_, err := client.PutConfiguration(ctx, &iam_pb.PutConfigurationRequest{
			Configuration: config,
		})
		return err
	})
	if err != nil {
		return fmt.Errorf("put IAM configuration: %w", err)
	}

	fmt.Fprintf(writer, "Imported IAM configuration from %s\n", *file)
	fmt.Fprintf(writer, "  Users:            %d\n", len(config.Identities))
	fmt.Fprintf(writer, "  Policies:         %d\n", len(config.Policies))
	fmt.Fprintf(writer, "  Service Accounts: %d\n", len(config.ServiceAccounts))
	fmt.Fprintf(writer, "  Groups:           %d\n", len(config.Groups))
	return nil
}
