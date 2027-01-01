package s3api

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// A role is written before this server has any connection to the filer.
func TestRolesOfTheConfigReachAFilerNotYetConnected(t *testing.T) {
	filer := &stsKeyTestFiler{entries: map[string]*filer_pb.Entry{}}
	address := startSTSKeyTestFiler(t, filer)
	config := writeTempIamConfig(t, `{"sts":{"signingKey":"c2lnbmluZy1rZXktb2YtdGhlLWlhbS1jb25maWctZmlsZQ=="},
		"policy":{"defaultEffect":"Deny","storeType":"memory"},"roleStore":{"storeType":"filer"}}`)
	manager, err := loadIAMManagerFromConfig(config, func() string { return address }, func() string { return "" })
	require.NoError(t, err)
	require.NoError(t, manager.CreateRole(context.Background(), "", "reader", &integration.RoleDefinition{
		RoleName:    "reader",
		TrustPolicy: &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{Effect: "Allow", Principal: "*", Action: []string{"sts:AssumeRole"}}}},
	}))
}
