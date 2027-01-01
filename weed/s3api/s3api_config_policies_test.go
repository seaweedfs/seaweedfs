package s3api

import (
	"context"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/stretchr/testify/require"
)

// The filer does not answer while the config file is read.
func TestPoliciesOfTheConfigFileAreStoredLater(t *testing.T) {
	ctx := context.Background()
	filer, away := s3tablestest.Start(t), false
	newManager := func() *S3IAMIntegration {
		manager := newTestIAMManagerWithPolicyStore(t, "filer")
		manager.SetFilerClient(func(_ context.Context, _ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
			if away {
				return errors.New("filer is away")
			}
			return fn(filer.Client)
		})
		return NewS3IAMIntegration(manager, "")
	}
	document := &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{Effect: "Allow", Action: []string{"s3:*"}, Resource: []string{"*"}}}}
	newManager().iamManager.LoadStaticPolicies(ctx, map[string]*policy.PolicyDocument{"former": document})
	require.NotNil(t, filer.Get("/etc/iam/policies", "former.json"))

	integration := newManager()
	away = true
	integration.iamManager.LoadStaticPolicies(ctx, map[string]*policy.PolicyDocument{"new": document})
	iam := &IdentityAccessManagement{reloadCh: make(chan struct{}, 1)}
	iam.SetIAMIntegration(integration)
	require.Len(t, iam.reloadCh, 1, "nobody tries again")
	require.NotNil(t, filer.Get("/etc/iam/policies", "former.json"))

	away = false
	require.NoError(t, iam.storeStaticPolicies())
	require.Nil(t, filer.Get("/etc/iam/policies", "former.json"))
	require.NotNil(t, filer.Get("/etc/iam/policies", "new.json"))
}
