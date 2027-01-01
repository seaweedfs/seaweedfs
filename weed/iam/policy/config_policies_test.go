package policy_test

import (
	"context"
	"encoding/json"
	"errors"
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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func allow(action string) *policy.PolicyDocument {
	return &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{
		Effect: "Allow", Action: []string{action}, Resource: []string{"arn:aws:s3:::docs/*"},
	}}}
}

// Policies of the config file and of the IAM API are in the same directory of the filer.
func TestPoliciesOfTheConfigFileOnTheFiler(t *testing.T) {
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

			// The next version of the file changes one and has none of the others. No server can
			// tell whether another one has those in its file, or uses them.
			server = newServer()
			away = true
			next := map[string]*policy.PolicyDocument{"file": allow("s3:DeleteObject")}
			require.Error(t, server.StoreConfigPolicies(ctx, next))
			away = false
			require.NoError(t, server.StoreConfigPolicies(ctx, next))
			expected := map[string]string{
				"user": "s3:GetObject", "both": "s3:GetObject", "edited": "s3:GetObject",
				"file": "s3:DeleteObject", "file.v2": "s3:PutObject", "policy_old": "s3:PutObject", "bucket-policy:docs": "s3:PutObject",
			}
			assert.Equal(t, expected, stored())
			others, err := server.OtherConfigPolicies(ctx, next)
			require.NoError(t, err)
			assert.ElementsMatch(t, []string{"file.v2", "policy_old"}, others)

			// Neither does a server whose file has no policies, or one with a file of its own.
			require.NoError(t, newServer().StoreConfigPolicies(ctx, nil))
			require.NoError(t, newServer().StoreConfigPolicies(ctx, map[string]*policy.PolicyDocument{"other": allow("s3:PutObject")}))
			expected["other"] = "s3:PutObject"
			assert.Equal(t, expected, stored())

			// Once it is deleted with the IAM API, it is gone for all.
			require.NoError(t, api.DeletePolicy(ctx, "policy_old"))
			require.NoError(t, server.StoreConfigPolicies(ctx, next))
			_, err = server.GetPolicy(ctx, "", "old")
			assert.Error(t, err)
		})
	}
}

// An old and a new version of the file are in use while the servers restart one after another.
func TestServersWithDifferentConfigFilesKeepTheirPolicies(t *testing.T) {
	ctx := context.Background()
	older := map[string]*policy.PolicyDocument{"former": allow("s3:PutObject"), "both": allow("s3:PutObject")}
	newer := map[string]*policy.PolicyDocument{"new": allow("s3:PutObject"), "both": allow("s3:PutObject")}
	for name, starts := range map[string][]map[string]*policy.PolicyDocument{
		"old first": {older, newer}, "new first": {newer, older}, "old again": {older, newer, older, newer}, "one without policies": {older, newer, nil},
	} {
		t.Run(name, func(t *testing.T) {
			filer := s3tablestest.Start(t)
			for _, policies := range starts {
				engine := policy.NewPolicyEngine()
				require.NoError(t, engine.InitializeWithProvider(&policy.PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "filer"}, func() string { return "filer:8888" }))
				engine.SetFilerClient(func(_ context.Context, _ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
					return fn(filer.Client)
				})
				require.NoError(t, engine.StoreConfigPolicies(ctx, policies))
			}
			for _, policyName := range []string{"former", "new", "both"} {
				assert.NotNil(t, filer.Get("/etc/iam/policies", policyName+".json"), policyName)
			}
		})
	}
}

// One policy that the filer does not take is stored by the next attempt, and one that it will
// never take does not keep the attempts going.
func TestPoliciesOfTheConfigFileAreStoredAgainAfterAnError(t *testing.T) {
	ctx := context.Background()
	filer := s3tablestest.Start(t)
	engine := policy.NewPolicyEngine()
	require.NoError(t, engine.InitializeWithProvider(&policy.PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "filer"}, func() string { return "filer:8888" }))
	engine.SetFilerClient(func(_ context.Context, _ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
		return fn(filer.Client)
	})
	isStored := func(name string) bool { return filer.Get("/etc/iam/policies", name+".json") != nil }

	next := map[string]*policy.PolicyDocument{"one": allow("s3:PutObject"), "two": allow("s3:PutObject"), "no statements": {Version: "2012-10-17"}, "long": allow("s3:PutObject")}
	isFull := true
	filer.OnCreate(func(req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		switch {
		case req.Entry.Name == "one.json" && isFull:
			return nil, status.Error(codes.Internal, "the disk is full")
		case req.Entry.Name == "long.json":
			return &filer_pb.CreateEntryResponse{Error: "too long", ErrorCode: filer_pb.FilerError_ENTRY_NAME_TOO_LONG}, nil
		}
		return nil, nil
	})
	require.ErrorContains(t, engine.StoreConfigPolicies(ctx, next), "the disk is full")
	assert.True(t, isStored("two"), "the others go on")

	isFull = false
	require.NoError(t, engine.StoreConfigPolicies(ctx, next))
	assert.True(t, isStored("one"))
	assert.False(t, isStored("long"))
	assert.False(t, isStored("no statements"))
}
