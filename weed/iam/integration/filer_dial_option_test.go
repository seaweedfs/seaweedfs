package integration

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
)

func TestFilerStoresDialWithTheOptionOfTheManager(t *testing.T) {
	ctx := context.Background()
	var filer string
	// Each step has a filer that nothing is connected to yet.
	newFiler := func() { filer = startTestFiler(t, newMemFiler())() }
	document := &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{
		Effect: "Allow", Action: []string{"s3:GetObject"}, Resource: []string{"*"},
	}}}

	for _, noCache := range []bool{false, true} {
		storeConfig := map[string]interface{}{"noCache": noCache}
		m := NewIAMManager()
		m.SetGrpcDialOption(grpc.WithTransportCredentials(insecure.NewCredentials()))
		newFiler()
		require.NoError(t, m.Initialize(&IAMConfig{
			STS:           &sts.STSConfig{SigningKey: []byte("signing-key-of-the-sessions-00000"), Issuer: "sts"},
			Policy:        &policy.PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "filer", StoreConfig: storeConfig},
			Roles:         &RoleStoreConfig{StoreType: "filer", StoreConfig: storeConfig},
			OIDCProviders: &OIDCProviderStoreConfig{StoreType: "filer"},
		}, func() string { return filer }))
		m.SetSessionRevocationStore(NewFilerSessionRevocationStore(nil, func() string { return filer }))
		m.SetOIDCProviderAuditSink(NewFilerAuditSink(nil, func() string { return filer }))

		newFiler()
		require.NoError(t, m.policyEngine.StoreConfigPolicies(ctx, map[string]*policy.PolicyDocument{"Read": document}))
		newFiler()
		require.NoError(t, m.roleStore.StoreRole(ctx, "", "reader", &RoleDefinition{RoleName: "reader"}))
		newFiler()
		_, err := m.ListOIDCProviders(ctx)
		require.NoError(t, err)
		newFiler()
		require.NoError(t, m.RevokeSession(ctx, "session-1", time.Now().Add(time.Hour), ""))
		newFiler()
		require.NoError(t, m.oidcAuditSink.Emit(ctx, &OIDCProviderAuditEvent{Type: OIDCAuditEventCreated, ARN: "arn"}))
	}
}
