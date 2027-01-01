package s3api

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/stretchr/testify/require"
)

func newTestIAMManager(t *testing.T) *integration.IAMManager {
	t.Helper()
	return newTestIAMManagerWithPolicyStore(t, "memory")
}

// newTestIAMManagerWithPolicyStore has no filer: a filer policy store finds nothing.
func newTestIAMManagerWithPolicyStore(t *testing.T, storeType string) *integration.IAMManager {
	t.Helper()
	mgr := integration.NewIAMManager()
	require.NoError(t, mgr.Initialize(&integration.IAMConfig{
		STS: &sts.STSConfig{
			TokenDuration:    sts.FlexibleDuration{Duration: time.Hour},
			MaxSessionLength: sts.FlexibleDuration{Duration: 12 * time.Hour},
			Issuer:           "test",
			SigningKey:       []byte("test-signing-key-32-characters!!"),
			AccountId:        "111122223333",
		},
		Policy: &policy.PolicyEngineConfig{DefaultEffect: "Allow", StoreType: storeType},
		Roles:  &integration.RoleStoreConfig{StoreType: "memory"},
	}, func() string { return "" }))
	return mgr
}

func TestPutPolicy_SyncsToIAMManager(t *testing.T) {
	mgr := newTestIAMManager(t)
	iam := &IdentityAccessManagement{}
	iam.SetIAMIntegration(NewS3IAMIntegration(mgr, ""))

	policyDoc, _ := json.Marshal(map[string]interface{}{
		"Version": "2012-10-17",
		"Statement": []map[string]interface{}{
			{"Effect": "Allow", "Action": "s3:*", "Resource": "arn:aws:s3:::backup/*"},
		},
	})

	require.NoError(t, iam.PutPolicy("BackupAll", string(policyDoc)))

	allowed, err := mgr.IsActionAllowed(context.Background(), &integration.ActionRequest{
		Principal:   "arn:aws:iam::111122223333:user/test",
		Action:      "s3:PutObject",
		Resource:    "arn:aws:s3:::backup/file.txt",
		PolicyNames: []string{"BackupAll"},
	})
	require.NoError(t, err)
	require.True(t, allowed, "PutPolicy should sync to IAM Manager policy engine")
}

func TestDeletePolicy_SyncsToIAMManager(t *testing.T) {
	mgr := newTestIAMManager(t)
	iam := &IdentityAccessManagement{}
	iam.SetIAMIntegration(NewS3IAMIntegration(mgr, ""))

	policyDoc, _ := json.Marshal(map[string]interface{}{
		"Version": "2012-10-17",
		"Statement": []map[string]interface{}{
			{"Effect": "Allow", "Action": "s3:*", "Resource": "arn:aws:s3:::backup/*"},
		},
	})

	require.NoError(t, iam.PutPolicy("BackupAll", string(policyDoc)))
	require.NoError(t, iam.DeletePolicy("BackupAll"))

	allowed, err := mgr.IsActionAllowed(context.Background(), &integration.ActionRequest{
		Principal:   "arn:aws:iam::111122223333:user/test",
		Action:      "s3:PutObject",
		Resource:    "arn:aws:s3:::backup/file.txt",
		PolicyNames: []string{"BackupAll"},
	})
	require.NoError(t, err)
	require.False(t, allowed, "DeletePolicy should remove from IAM Manager policy engine")
}

// TestSetIAMIntegration_FlushesLoadedPolicies reproduces the startup race: a
// policy is loaded into the IAM cache before the integration is attached (so the
// sync was skipped), then SetIAMIntegration must flush it into the manager's
// engine. Without the flush, policy_names identities get AccessDenied until an
// external IAM change triggers a reload.
func TestSetIAMIntegration_FlushesLoadedPolicies(t *testing.T) {
	iam := &IdentityAccessManagement{}

	policyDoc, _ := json.Marshal(map[string]interface{}{
		"Version": "2012-10-17",
		"Statement": []map[string]interface{}{
			{"Effect": "Allow", "Action": "s3:*", "Resource": "arn:aws:s3:::backup/*"},
		},
	})

	// Integration not attached yet, so this only lands in the legacy engine.
	require.NoError(t, iam.PutPolicy("BackupAll", string(policyDoc)))

	mgr := newTestIAMManager(t)
	iam.SetIAMIntegration(NewS3IAMIntegration(mgr, ""))

	allowed, err := mgr.IsActionAllowed(context.Background(), &integration.ActionRequest{
		Principal:   "arn:aws:iam::111122223333:user/test",
		Action:      "s3:PutObject",
		Resource:    "arn:aws:s3:::backup/file.txt",
		PolicyNames: []string{"BackupAll"},
	})
	require.NoError(t, err)
	require.True(t, allowed, "SetIAMIntegration should flush already-loaded policies into the IAM Manager")
}

// TestResyncIAMManager_ReflectsCurrentPolicies pins the property that prevents
// the stale-snapshot race: SyncRuntimePolicies replaces the full desired set, so
// the resync must derive that set from the live iam.policies map at apply time,
// not from a view captured earlier. Here the map is mutated out from under an
// already-synced policy, and the next resync must converge the manager onto the
// new map rather than reinstating the old state.
func TestResyncIAMManager_ReflectsCurrentPolicies(t *testing.T) {
	mgr := newTestIAMManager(t)
	iam := &IdentityAccessManagement{}
	iam.SetIAMIntegration(NewS3IAMIntegration(mgr, ""))

	doc := func(name string) string {
		b, _ := json.Marshal(map[string]interface{}{
			"Version": "2012-10-17",
			"Statement": []map[string]interface{}{
				{"Effect": "Allow", "Action": "s3:*", "Resource": "arn:aws:s3:::" + name + "/*"},
			},
		})
		return string(b)
	}
	allows := func(name string) bool {
		allowed, err := mgr.IsActionAllowed(context.Background(), &integration.ActionRequest{
			Principal:   "arn:aws:iam::111122223333:user/test",
			Action:      "s3:PutObject",
			Resource:    "arn:aws:s3:::" + name + "/file.txt",
			PolicyNames: []string{name},
		})
		require.NoError(t, err)
		return allowed
	}

	require.NoError(t, iam.PutPolicy("alpha", doc("alpha")))
	require.True(t, allows("alpha"))

	// Swap the map contents without going through PutPolicy/DeletePolicy, then
	// resync. A snapshot-based sync would push a pre-swap view; the fresh-read
	// resync must mirror the current map: alpha gone, beta present.
	iam.m.Lock()
	delete(iam.policies, "alpha")
	iam.policies["beta"] = &iam_pb.Policy{Name: "beta", Content: doc("beta")}
	iam.m.Unlock()
	iam.resyncIAMManagerPolicies()

	require.False(t, allows("alpha"), "resync should drop a policy no longer in the map")
	require.True(t, allows("beta"), "resync should add a policy newly in the map")
}

func TestResync_SkipsUnparsablePolicy(t *testing.T) {
	mgr := newTestIAMManager(t)
	iam := &IdentityAccessManagement{}
	iam.SetIAMIntegration(NewS3IAMIntegration(mgr, ""))

	doc, _ := json.Marshal(map[string]interface{}{
		"Version": "2012-10-17",
		"Statement": []map[string]interface{}{
			{"Effect": "Allow", "Action": "s3:*", "Resource": "arn:aws:s3:::good/*"},
		},
	})

	iam.m.Lock()
	iam.policies = map[string]*iam_pb.Policy{
		"broken": {Name: "broken"},
		"good":   {Name: "good", Content: string(doc)},
	}
	iam.m.Unlock()
	iam.resyncIAMManagerPolicies()

	allowed, err := mgr.IsActionAllowed(context.Background(), &integration.ActionRequest{
		Principal:   "arn:aws:iam::111122223333:user/test",
		Action:      "s3:PutObject",
		Resource:    "arn:aws:s3:::good/file.txt",
		PolicyNames: []string{"good"},
	})
	require.NoError(t, err)
	require.True(t, allowed, "an unparsable policy must not block the rest of the sync")
}

// A policy whose stored definition stops parsing must stop granting access:
// enforcing a document the operator can no longer see is worse than denying.
func TestResync_UnparsablePolicyStopsGranting(t *testing.T) {
	mgr := newTestIAMManager(t)
	iam := &IdentityAccessManagement{}
	iam.SetIAMIntegration(NewS3IAMIntegration(mgr, ""))

	doc, _ := json.Marshal(map[string]interface{}{
		"Version": "2012-10-17",
		"Statement": []map[string]interface{}{
			{"Effect": "Allow", "Action": "s3:*", "Resource": "arn:aws:s3:::good/*"},
		},
	})
	allows := func() bool {
		allowed, err := mgr.IsActionAllowed(context.Background(), &integration.ActionRequest{
			Principal:   "arn:aws:iam::111122223333:user/test",
			Action:      "s3:PutObject",
			Resource:    "arn:aws:s3:::good/file.txt",
			PolicyNames: []string{"good"},
		})
		require.NoError(t, err)
		return allowed
	}

	require.NoError(t, iam.PutPolicy("good", string(doc)))
	require.True(t, allows())

	iam.m.Lock()
	iam.policies["good"] = &iam_pb.Policy{Name: "good", Content: "{not json"}
	iam.m.Unlock()
	iam.resyncIAMManagerPolicies()

	require.False(t, allows(), "an unparsable policy must not keep granting its old permissions")
}

// A replacement the IAM Manager's engine refuses removes the old entry and
// leaves the rest of the sync running.
func TestResync_UnloadablePolicyStopsGranting(t *testing.T) {
	mgr := newTestIAMManager(t)
	iam := &IdentityAccessManagement{}
	iam.SetIAMIntegration(NewS3IAMIntegration(mgr, ""))

	allowDoc := func(bucket string) string {
		doc, _ := json.Marshal(map[string]interface{}{
			"Version": "2012-10-17",
			"Statement": []map[string]interface{}{
				{"Effect": "Allow", "Action": "s3:*", "Resource": "arn:aws:s3:::" + bucket + "/*"},
			},
		})
		return string(doc)
	}
	allows := func(name string) bool {
		allowed, err := mgr.IsActionAllowed(context.Background(), &integration.ActionRequest{
			Principal:   "arn:aws:iam::111122223333:user/test",
			Action:      "s3:PutObject",
			Resource:    "arn:aws:s3:::" + name + "/file.txt",
			PolicyNames: []string{name},
		})
		require.NoError(t, err)
		return allowed
	}

	require.NoError(t, iam.PutPolicy("good", allowDoc("good")))
	require.True(t, allows("good"))

	iam.m.Lock()
	iam.policies["good"] = &iam_pb.Policy{Name: "good", Content: `{"Version":"2012-10-17","Statement":[{"Effect":"deny","Action":"s3:*","Resource":"*"}]}`}
	iam.policies["other"] = &iam_pb.Policy{Name: "other", Content: allowDoc("other")}
	iam.m.Unlock()
	iam.resyncIAMManagerPolicies()

	require.False(t, allows("good"), "a policy the engine refuses must not keep granting its old permissions")
	require.True(t, allows("other"), "a policy the engine refuses must not block the rest of the sync")
}

// A synced Deny scoped with NotResource overrides another policy's Allow.
func TestResync_NotResourceDenyIsEnforced(t *testing.T) {
	mgr := newTestIAMManager(t)
	iam := &IdentityAccessManagement{}
	iam.SetIAMIntegration(NewS3IAMIntegration(mgr, ""))

	require.NoError(t, iam.PutPolicy("allow", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}`))
	require.NoError(t, iam.PutPolicy("deny", `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:PutObject","NotResource":"arn:aws:s3:::other/*"}]}`))

	allows := func(bucket string) bool {
		allowed, err := mgr.IsActionAllowed(context.Background(), &integration.ActionRequest{
			Principal:   "arn:aws:iam::111122223333:user/test",
			Action:      "s3:PutObject",
			Resource:    "arn:aws:s3:::" + bucket + "/file.txt",
			PolicyNames: []string{"allow", "deny"},
		})
		require.NoError(t, err)
		return allowed
	}
	require.False(t, allows("protected"))
	require.True(t, allows("other"))
}

// Group inline, managed and -config policies take effect with every policy store.
func TestResync_EveryPolicyStore(t *testing.T) {
	const (
		allowAll  = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}`
		denyAll   = `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:*","Resource":"*"}]}`
		principal = "arn:aws:iam::111122223333:user/test"
		resource  = "arn:aws:s3:::docs/key"
	)
	for _, storeType := range []string{"memory", "filer", "cached-filer"} {
		t.Run(storeType, func(t *testing.T) {
			ctx := context.Background()
			mgr := newTestIAMManagerWithPolicyStore(t, storeType)
			store := &memory.MemoryStore{}
			require.NoError(t, store.Initialize(nil, ""))
			iam := &IdentityAccessManagement{
				credentialManager: &credential.CredentialManager{Store: store},
				groups:            make(map[string]*iam_pb.Group),
				userGroups:        make(map[string][]string),
			}
			iam.SetIAMIntegration(NewS3IAMIntegration(mgr, ""))

			requireEffect := func(allows, denies bool, step string, names ...string) {
				t.Helper()
				allowed, err := mgr.IsActionAllowed(ctx, &integration.ActionRequest{
					Principal: principal, Action: "s3:GetObject", Resource: resource, PolicyNames: names,
				})
				require.NoError(t, err)
				require.Equal(t, allows, allowed, step)
				denied, err := mgr.IsPrincipalActionExplicitlyDenied(ctx, principal, "s3:GetObject", resource, names, "", nil, nil)
				require.NoError(t, err)
				require.Equal(t, denies, denied, step)
			}

			require.NoError(t, iam.PutPolicy("managed", allowAll))
			requireEffect(true, false, "managed policy", "managed")

			var deny policy_engine.PolicyDocument
			require.NoError(t, json.Unmarshal([]byte(denyAll), &deny))
			require.NoError(t, store.PutGroupInlinePolicy(ctx, "staff", "deny", deny))
			require.NoError(t, iam.PutGroup(&iam_pb.Group{Name: "staff", Members: []string{"test"}}))
			names := iam.attachedPolicyNames(&Identity{Name: "test", PolicyNames: []string{"managed"}})
			require.Len(t, names, 2)
			requireEffect(false, true, "group inline policy", names...)

			require.NoError(t, iam.PutPolicy("managed", denyAll))
			requireEffect(false, true, "changed policy", "managed")
			require.NoError(t, iam.DeletePolicy("managed"))
			requireEffect(false, false, "deleted policy", "managed")

			for _, content := range []string{allowAll, denyAll} {
				config, err := json.Marshal(map[string]any{"policies": []map[string]string{{"name": "static", "content": content}}})
				require.NoError(t, err)
				require.NoError(t, iam.loadS3ApiConfigurationFromFile(writeTempIamConfig(t, string(config))))
				requireEffect(content == allowAll, content == denyAll, "policy of the -config file", "static")
			}
		})
	}
}

// The mirror of a bucket policy follows the bucket. A filer policy store keeps it
// beside the managed policies, and the copy loaded with those can be older.
func TestResync_LeavesBucketPolicyMirrorAlone(t *testing.T) {
	ctx := context.Background()
	for _, storeType := range []string{"memory", "filer"} {
		t.Run(storeType, func(t *testing.T) {
			mgr := newTestIAMManagerWithPolicyStore(t, storeType)
			iam := &IdentityAccessManagement{}
			iam.SetIAMIntegration(NewS3IAMIntegration(mgr, ""))

			require.NoError(t, iam.PutPolicy("bucket-policy:docs", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}`))
			allowed, err := mgr.IsActionAllowed(ctx, &integration.ActionRequest{
				Principal:   "arn:aws:iam::111122223333:user/test",
				Action:      "s3:GetObject",
				Resource:    "arn:aws:s3:::docs/key",
				PolicyNames: []string{"none"},
			})
			require.NoError(t, err)
			require.False(t, allowed)
		})
	}
}

// Reading the -config file again drops the policies it no longer has, and no others.
func TestReloadedConfigFileDropsItsPolicies(t *testing.T) {
	const (
		allowAll = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}`
		identity = `"identities":[{"name":"file-user","credentials":[{"accessKey":"AKIAITEST","secretKey":"c2VjcmV0"}],"policyNames":["gone"]}]`
	)
	for _, storeType := range []string{"memory", "filer"} {
		t.Run(storeType, func(t *testing.T) {
			ctx := context.Background()
			mgr := newTestIAMManagerWithPolicyStore(t, storeType)
			store := &memory.MemoryStore{}
			require.NoError(t, store.Initialize(nil, ""))
			iam := &IdentityAccessManagement{
				credentialManager: &credential.CredentialManager{Store: store},
				reloadCh:          make(chan struct{}, 1),
			}
			iam.SetIAMIntegration(NewS3IAMIntegration(mgr, ""))
			load := func(names ...string) {
				t.Helper()
				policies := []map[string]string{}
				for _, name := range names {
					policies = append(policies, map[string]string{"name": name, "content": allowAll})
				}
				list, err := json.Marshal(policies)
				require.NoError(t, err)
				require.NoError(t, iam.loadS3ApiConfigurationFromFile(writeTempIamConfig(t, `{`+identity+`,"policies":`+string(list)+`}`)))
			}
			requireAllowed := func(want bool, name string) {
				t.Helper()
				allowed, err := mgr.IsActionAllowed(ctx, &integration.ActionRequest{
					Principal:   "arn:aws:iam::111122223333:user/file-user",
					Action:      "s3:GetObject",
					Resource:    "arn:aws:s3:::docs/key",
					PolicyNames: []string{name},
				})
				require.NoError(t, err)
				require.Equal(t, want, allowed, name)
				_, err = iam.GetPolicy(name)
				require.Equal(t, want, err == nil, name)
			}

			var document policy_engine.PolicyDocument
			require.NoError(t, json.Unmarshal([]byte(allowAll), &document))
			require.NoError(t, store.CreatePolicy(ctx, "stored", document))
			require.NoError(t, store.CreatePolicy(ctx, "shared", document))
			require.NoError(t, iam.LoadS3ApiConfigurationFromCredentialManager())
			load("kept", "gone", "shared", "pushed")
			require.NoError(t, iam.PutPolicy("pushed", allowAll))
			require.Empty(t, iam.reloadCh)

			load("kept")
			requireAllowed(false, "gone")
			for _, name := range []string{"kept", "stored", "pushed"} {
				requireAllowed(true, name)
			}

			// The stored policy that the file's one had replaced comes back.
			require.Len(t, iam.reloadCh, 1)
			require.NoError(t, iam.LoadS3ApiConfigurationFromCredentialManager())
			requireAllowed(false, "gone")
			for _, name := range []string{"kept", "stored", "shared"} {
				requireAllowed(true, name)
			}
		})
	}
}
