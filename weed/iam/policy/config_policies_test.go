package policy_test

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/credential/filer_etc"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func allow(action string) *policy.PolicyDocument {
	return &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{
		Effect: "Allow", Action: []string{action}, Resource: []string{"arn:aws:s3:::docs/*"},
	}}}
}

// Policies of the config file and of the IAM API are in the same directory of the filer.
func TestPoliciesThatLeaveTheConfigFileLeaveTheFiler(t *testing.T) {
	ctx := context.Background()
	for name, config := range map[string]map[string]any{"cached": nil, "not cached": {"noCache": true}} {
		t.Run(name, func(t *testing.T) {
			filer := s3tablestest.Start(t)
			api := &filer_etc.FilerEtcStore{}
			api.SetFilerAddressFunc(func() pb.ServerAddress {
				return pb.ServerAddress(strings.Replace(filer.Address, ":", ":0.", 1))
			}, grpc.WithTransportCredentials(insecure.NewCredentials()))
			ofUser := func(action string) (document policy_engine.PolicyDocument) {
				content, err := json.Marshal(allow(action))
				require.NoError(t, err)
				require.NoError(t, json.Unmarshal(content, &document))
				return document
			}
			away := false
			newServer := func() *policy.PolicyEngine {
				engine := policy.NewPolicyEngine()
				require.NoError(t, engine.InitializeWithProvider(&policy.PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "filer", StoreConfig: config}, func() string { return "filer:8888" }))
				engine.SetFilerClient(func(_ context.Context, _ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
					if away {
						return errors.New("filer is away")
					}
					return fn(filer.Client)
				})
				return engine
			}
			// stored returns the action that each policy allows.
			stored := func() map[string]string {
				policies, err := api.GetPolicies(ctx)
				require.NoError(t, err)
				actions := map[string]string{}
				for name, document := range policies {
					actions[name] = document.Statement[0].Action.Strings()[0]
				}
				return actions
			}

			require.NoError(t, api.CreatePolicy(ctx, "user", ofUser("s3:GetObject")))
			require.NoError(t, api.CreatePolicyWithDetails(ctx, "both", ofUser("s3:GetObject"), credential.PolicyDetails{Description: "d"}))
			server := newServer()
			require.NoError(t, server.StoreConfigPolicies(ctx, map[string]*policy.PolicyDocument{
				"file": allow("s3:PutObject"), "file.v2": allow("s3:PutObject"), "both": allow("s3:PutObject"), "edited": allow("s3:PutObject"),
			}))
			require.NoError(t, server.AddPolicy("", "bucket-policy:docs", allow("s3:PutObject")))
			require.NoError(t, api.UpdatePolicy(ctx, "edited", ofUser("s3:GetObject")))
			// An early release had other names.
			old, err := json.MarshalIndent(allow("s3:PutObject"), "", "  ")
			require.NoError(t, err)
			_, err = filer.Client.CreateEntry(ctx, &filer_pb.CreateEntryRequest{Directory: "/etc/iam/policies", Entry: &filer_pb.Entry{
				Name: "policy_old.json", Content: old, Attributes: &filer_pb.FuseAttributes{FileMode: 0600},
			}})
			require.NoError(t, err)
			require.Equal(t, map[string]string{
				"user": "s3:GetObject", "both": "s3:GetObject", "edited": "s3:GetObject",
				"file": "s3:PutObject", "file.v2": "s3:PutObject", "policy_old": "s3:PutObject", "bucket-policy:docs": "s3:PutObject",
			}, stored())

			// The next version of the file changes one and has none of the others.
			server = newServer()
			_, err = server.GetPolicy(ctx, "", "file.v2")
			require.NoError(t, err)
			away = true
			next := map[string]*policy.PolicyDocument{"file": allow("s3:DeleteObject")}
			require.Error(t, server.StoreConfigPolicies(ctx, next))
			away = false
			require.NoError(t, server.StoreConfigPolicies(ctx, next))
			assert.Equal(t, map[string]string{
				"user": "s3:GetObject", "both": "s3:GetObject", "edited": "s3:GetObject",
				"file": "s3:DeleteObject", "bucket-policy:docs": "s3:PutObject",
			}, stored())
			for _, gone := range []string{"file.v2", "old"} {
				_, err = server.GetPolicy(ctx, "", gone)
				assert.Error(t, err, gone)
			}

			require.NoError(t, newServer().StoreConfigPolicies(ctx, nil))
			assert.ElementsMatch(t, []string{"user", "both", "edited", "bucket-policy:docs"}, slices.Collect(maps.Keys(stored())))
		})
	}
}
