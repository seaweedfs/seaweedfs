package s3api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go/service/iam"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/stretchr/testify/require"
)

const (
	readDocsDocument = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::docs/*"}]}`
	readPicsDocument = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::pics/*"}]}`

	configIdentities = `"identities":[{"name":"file-user","credentials":[{"accessKey":"AKIAITEST","secretKey":"c2VjcmV0"}],"policyNames":["file-policy"]}]`
	configPolicies   = `"policies":[{"name":"file-policy","document":` + readDocsDocument + `}]`
	configRoles      = `"roles":[{"roleName":"file-role","trustPolicy":{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"sts:AssumeRole"}]},"attachedPolicies":["file-policy"]}]`
	configSTS        = `"sts":{"signingKey":"dGVzdC1zaWduaW5nLWtleS0zMi1jaGFyYWN0ZXJzLWxvbmc="}`
	filerPolicyStore = `"policy":{"storeType":"filer"}`
)

type configPolicyTest struct {
	t      *testing.T
	option *S3ApiServerOption
	iam    *IdentityAccessManagement
	mgr    *integration.IAMManager
	api    *EmbeddedIamApi
}

// newConfigPolicyTest starts a gateway's IAM with the given -config and
// -iam.config contents. Equal contents are one file with two names.
func newConfigPolicyTest(t *testing.T, config, iamConfig string) *configPolicyTest {
	t.Helper()
	resetMemoryStore()
	t.Cleanup(resetMemoryStore)

	option := &S3ApiServerOption{}
	if config != "" {
		option.Config = writeTempIamConfig(t, config)
	}
	if iamConfig == config {
		option.IamConfig = option.Config + ".link"
		require.NoError(t, os.Link(option.Config, option.IamConfig))
	} else if iamConfig != "" {
		option.IamConfig = writeTempIamConfig(t, iamConfig)
	}
	access := NewIdentityAccessManagementWithStore(option, nil, "memory")
	t.Cleanup(access.Shutdown)
	var filerAddress atomic.Value // a retry of the load reads it in the background
	filerAddress.Store("")
	mgr, err := loadIAMManagerFromConfig(option.IamConfig, func() string { return filerAddress.Load().(string) }, func() string { return "test-signing-key-32-characters!!" })
	require.NoError(t, err)
	filerAddress.Store("filer:8888")
	filer := s3tablestest.Start(t)
	mgr.SetFilerClient(func(_ context.Context, _ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
		return fn(filer.Client)
	})
	access.SetIAMIntegration(NewS3IAMIntegration(mgr, ""))
	return &configPolicyTest{t, option, access, mgr, NewEmbeddedIamApi(access.credentialManager, access, false)}
}

// store writes file-policy to the credential store without the IAM API, as a
// server with another config file does.
func (s *configPolicyTest) store(content string) {
	s.t.Helper()
	var document policy_engine.PolicyDocument
	require.NoError(s.t, json.Unmarshal([]byte(content), &document))
	require.NoError(s.t, s.iam.credentialManager.CreatePolicy(context.Background(), "file-policy", document))
	s.load()
}

func (s *configPolicyTest) load() {
	s.t.Helper()
	require.NoError(s.t, s.iam.LoadS3ApiConfigurationFromCredentialManager())
}

// readAgain rewrites the -config file and reads it again.
func (s *configPolicyTest) readAgain(content string) {
	s.t.Helper()
	require.NoError(s.t, os.WriteFile(s.option.Config, []byte(content), 0o600))
	require.NoError(s.t, s.iam.loadS3ApiConfigurationFromFile(s.option.Config))
}

// reload is readAgain and the load of the store that follows it.
func (s *configPolicyTest) reload(content string) {
	s.t.Helper()
	s.readAgain(content)
	s.load()
}

func (s *configPolicyTest) create(name string) *iamError {
	_, iamErr := s.api.CreatePolicy(context.Background(), url.Values{"PolicyName": {name}, "PolicyDocument": {readPicsDocument}})
	return iamErr
}

func (s *configPolicyTest) createVersion() *iamError {
	_, iamErr := s.api.CreatePolicyVersion(context.Background(), url.Values{"PolicyArn": {iamPolicyArn("file-policy")}, "PolicyDocument": {readPicsDocument}, "SetAsDefault": {"true"}})
	return iamErr
}

// requireReads checks, in the IAM manager and in the gateway's own engine, which
// of the buckets docs and pics file-policy lets its holders read.
func (s *configPolicyTest) requireReads(docs, pics bool, step string) {
	s.t.Helper()
	for bucket, want := range map[string]bool{"docs": docs, "pics": pics} {
		allowed, err := s.mgr.IsActionAllowed(context.Background(), &integration.ActionRequest{
			Principal:   "arn:aws:iam::111122223333:user/test",
			Action:      "s3:GetObject",
			Resource:    "arn:aws:s3:::" + bucket + "/key",
			PolicyNames: []string{"file-policy"},
		})
		require.NoError(s.t, err)
		require.Equal(s.t, want, allowed, "%s: IAM manager, %s", step, bucket)

		r := httptest.NewRequest("GET", "/"+bucket+"/key", nil)
		result := s.iam.evaluateAttachedIAMPolicies(r, &Identity{Name: "test", PolicyNames: []string{"file-policy"}}, s3_constants.ACTION_READ, bucket, "key")
		require.Equal(s.t, want, result == attachedIAMPolicyAllow, "%s: gateway, %s", step, bucket)
	}
}

func requireIamErrorCode(t *testing.T, iamErr *iamError, code string) {
	t.Helper()
	require.NotNil(t, iamErr)
	require.Equal(t, code, iamErr.Code)
}

// A name that -config or -iam.config gives to a policy always stands for the
// document in the file, whatever the store has under it.
func TestConfigFilePolicyKeepsItsDocument(t *testing.T) {
	const shared = `{` + configSTS + `,` + configIdentities + `,` + configRoles + `,` + configPolicies + `}`
	for _, tc := range []struct{ name, config, iamConfig string }{
		{"config", `{` + configIdentities + `,` + configPolicies + `}`, `{` + configSTS + `}`},
		{"config without identities", `{` + configPolicies + `}`, `{` + configSTS + `}`},
		{"config with filer policy store", `{` + configIdentities + `,` + configPolicies + `}`, `{` + configSTS + `,` + filerPolicyStore + `}`},
		{"iam config", "", `{` + configSTS + `,` + configPolicies + `}`},
		{"iam config with capitalized key", "", `{` + configSTS + `,"policies":[{"name":"file-policy","Document":` + readDocsDocument + `}]}`},
		{"iam config with filer policy store", "", `{` + configSTS + `,` + filerPolicyStore + `,` + configPolicies + `}`},
		{"iam config beside config", `{` + configIdentities + `}`, `{` + configSTS + `,` + configRoles + `,` + configPolicies + `}`},
		{"one file for both", shared, shared},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newConfigPolicyTest(t, tc.config, tc.iamConfig)
			s.requireReads(true, false, "startup")

			requireIamErrorCode(t, s.create("file-policy"), iam.ErrCodeEntityAlreadyExistsException)
			require.Nil(t, s.create("new-policy"))
			requireIamErrorCode(t, s.createVersion(), iam.ErrCodeUnmodifiableEntityException)

			s.store(readPicsDocument)
			s.requireReads(true, false, "stored")
			require.NoError(t, s.iam.PutPolicy("file-policy", readPicsDocument))
			s.requireReads(true, false, "pushed")

			requireIamErrorCode(t, s.createVersion(), iam.ErrCodeUnmodifiableEntityException)

			// The stored copy can be cleaned up, the policy of the file stays.
			_, iamErr := s.api.DeletePolicy(context.Background(), url.Values{"PolicyArn": {iamPolicyArn("file-policy")}})
			require.Nil(t, iamErr)
			stored, err := s.iam.credentialManager.GetPolicy(context.Background(), "file-policy")
			require.NoError(t, err)
			require.Nil(t, stored)
			require.NoError(t, s.iam.DeletePolicy("file-policy"))
			s.load()
			s.requireReads(true, false, "deleted")
		})
	}
}

// A document in the file that does not parse keeps its name as well.
func TestConfigFilePolicyWithoutUsableDocument(t *testing.T) {
	s := newConfigPolicyTest(t, `{`+configIdentities+`,"policies":[{"name":"file-policy","content":"{"}]}`, "")
	s.store(readPicsDocument)
	s.requireReads(false, false, "stored")
	requireIamErrorCode(t, s.create("file-policy"), iam.ErrCodeEntityAlreadyExistsException)
}

// Reading -config again follows its policies: edited, removed and added ones.
func TestReloadedConfigFilePolicies(t *testing.T) {
	const withPolicy, without = `{` + configIdentities + `,` + configPolicies + `}`, `{` + configIdentities + `}`
	s := newConfigPolicyTest(t, withPolicy, "")

	s.readAgain(`{` + configIdentities + `,"policies":[{"name":"file-policy","document":` + readPicsDocument + `}]}`)
	s.requireReads(false, true, "edited")

	s.reload(without)
	s.requireReads(false, false, "removed")
	require.Nil(t, s.create("file-policy"))
	s.load()
	s.requireReads(false, true, "created through the API")

	s.reload(withPolicy)
	s.requireReads(true, false, "added again")
}

// A policy removed from a file that is both -config and -iam.config does not come
// back with the document it had at startup.
func TestReloadedSharedConfigFile(t *testing.T) {
	const before = `{` + configSTS + `,` + configIdentities + `,`
	s := newConfigPolicyTest(t, before+configPolicies+`}`, before+configPolicies+`}`)

	s.readAgain(before + `"policies":[{"name":"file-policy","document":` + readPicsDocument + `}]}`)
	s.requireReads(false, true, "edited")
	s.readAgain(before + `"policies":[]}`)
	s.requireReads(false, false, "removed")
	s.store(readDocsDocument)
	s.requireReads(false, false, "the copy of the startup in the store")
	s.reload(before + `"policies":[]}`)
	s.requireReads(false, false, "read once more")
	s.reload(before + configPolicies + `}`)
	s.requireReads(true, false, "added again")
}

// A policy that is only in a separate -iam.config file outlasts a change of -config.
func TestReloadedConfigKeepsPolicyOnlyInIamConfig(t *testing.T) {
	s := newConfigPolicyTest(t, `{`+configIdentities+`}`, `{`+configSTS+`,`+configPolicies+`}`)
	s.reload(`{` + configIdentities + `,"policies":[{"name":"other","document":` + readPicsDocument + `}]}`)
	s.requireReads(true, false, "added another")
	s.reload(`{` + configIdentities + `}`)
	s.requireReads(true, false, "removed it")
}

// Until the store is loaded, a Deny that left the file holds without a gap.
func TestReloadedConfigHasNoGapForDeny(t *testing.T) {
	const allow = `{"name":"allow","document":{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}}`
	const deny = `{"name":"deny","document":{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:*","Resource":"*"}]}}`
	s := newConfigPolicyTest(t, `{`+configIdentities+`,"policies":[`+allow+`,`+deny+`]}`, `{`+configSTS+`}`)

	started, stop, result := make(chan struct{}), make(chan struct{}), make(chan bool)
	refused := func() bool {
		allowed, err := s.mgr.IsActionAllowed(context.Background(), &integration.ActionRequest{
			Principal:   "arn:aws:iam::111122223333:user/test",
			Action:      "s3:GetObject",
			Resource:    "arn:aws:s3:::docs/key",
			PolicyNames: []string{"allow", "deny"},
		})
		return !allowed && err == nil
	}
	go func() {
		gap := !refused()
		close(started)
		for {
			select {
			case <-stop:
				result <- gap
				return
			default:
			}
			gap = !refused() || gap
		}
	}()
	<-started
	for range 300 {
		s.readAgain(`{` + configIdentities + `,"policies":[` + allow + `]}`)
		s.readAgain(`{` + configIdentities + `,"policies":[` + allow + `,` + deny + `]}`)
	}
	close(stop)
	require.False(t, <-result)
}

// -iam.config is read once, so its policies outlast a change of -config.
func TestReloadedConfigKeepsIamConfigPolicies(t *testing.T) {
	s := newConfigPolicyTest(t, `{`+configIdentities+`,"policies":[{"name":"file-policy","document":`+readPicsDocument+`}]}`, `{`+configSTS+`,`+configRoles+`,`+configPolicies+`}`)
	s.requireReads(false, true, "both files have it")

	s.reload(`{` + configIdentities + `}`)
	s.requireReads(true, false, "removed from -config")
	requireIamErrorCode(t, s.create("file-policy"), iam.ErrCodeEntityAlreadyExistsException)
}

// A stored policy that gives way to a config file is reported, whether the store
// was loaded before or after the policies of -iam.config were known.
func TestStoredPolicyWithConfigFileNameIsReported(t *testing.T) {
	s := newConfigPolicyTest(t, `{`+configIdentities+`}`, `{`+configSTS+`}`)
	s.store(readPicsDocument)
	require.Empty(t, s.iam.shadowedPolicyNames)

	mgr, err := loadIAMManagerFromConfig(writeTempIamConfig(t, `{`+configSTS+`,`+configPolicies+`}`), func() string { return "" }, func() string { return "" })
	require.NoError(t, err)
	s.iam.SetIAMIntegration(NewS3IAMIntegration(mgr, ""))
	require.Equal(t, map[string]bool{"file-policy": true}, s.iam.shadowedPolicyNames)

	s = newConfigPolicyTest(t, `{`+configIdentities+`}`, `{`+configSTS+`,`+configPolicies+`}`)
	require.Empty(t, s.iam.shadowedPolicyNames)
	s.store(readPicsDocument)
	require.Equal(t, map[string]bool{"file-policy": true}, s.iam.shadowedPolicyNames)
}

type unreadablePolicyStore struct {
	*memory.MemoryStore
	err error
}

func (s *unreadablePolicyStore) GetPolicies(ctx context.Context) (map[string]policy_engine.PolicyDocument, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.MemoryStore.GetPolicies(ctx)
}

// A policy stays in force until it is known what the store has under its name: the
// -config file and the store can both define it.
func TestConfigFilePoliciesBesideStoredOnes(t *testing.T) {
	const (
		allowAll = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}`
		denyAll  = `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:*","Resource":"*"}]}`
		user     = `{"name":"file-user","credentials":[{"accessKey":"AKIAITEST","secretKey":"c2VjcmV0"}]}`
	)
	for _, storeType := range []string{"memory", "filer"} {
		for _, identities := range []string{user, ""} {
			t.Run(storeType+" store, identities "+strconv.FormatBool(identities != ""), func(t *testing.T) {
				ctx := context.Background()
				mgr := newTestIAMManagerWithPolicyStore(t, storeType)
				store := &unreadablePolicyStore{MemoryStore: &memory.MemoryStore{}}
				require.NoError(t, store.Initialize(nil, ""))
				iam := &IdentityAccessManagement{
					credentialManager: &credential.CredentialManager{Store: store},
					reloadCh:          make(chan struct{}, 1),
				}
				iam.SetIAMIntegration(NewS3IAMIntegration(mgr, ""))
				loadFile := func(contents map[string]string) {
					t.Helper()
					policies := []map[string]string{}
					for name, content := range contents {
						policies = append(policies, map[string]string{"name": name, "content": content})
					}
					list, err := json.Marshal(policies)
					require.NoError(t, err)
					require.NoError(t, iam.reloadS3ApiConfigurationFromFile(writeTempIamConfig(t, `{"identities":[`+identities+`],"policies":`+string(list)+`}`)))
				}
				// requireAllowed checks the IAM manager and the gateway's own engine.
				requireAllowed := func(want bool, step string, names ...string) {
					t.Helper()
					allowed, err := mgr.IsActionAllowed(ctx, &integration.ActionRequest{
						Principal:   "arn:aws:iam::111122223333:user/test",
						Action:      "s3:GetObject",
						Resource:    "arn:aws:s3:::docs/key",
						PolicyNames: names,
					})
					require.NoError(t, err)
					require.Equal(t, want, allowed, "IAM manager: %s", step)
					r := httptest.NewRequest("GET", "/docs/key", nil)
					result := iam.evaluateAttachedIAMPolicies(r, &Identity{Name: "test", PolicyNames: names}, s3_constants.ACTION_READ, "docs", "key")
					require.Equal(t, want, result == attachedIAMPolicyAllow, "gateway: %s", step)
				}

				var allow, deny policy_engine.PolicyDocument
				require.NoError(t, json.Unmarshal([]byte(allowAll), &allow))
				require.NoError(t, json.Unmarshal([]byte(denyAll), &deny))
				require.NoError(t, store.CreatePolicy(ctx, "stored", allow))
				require.NoError(t, store.CreatePolicy(ctx, "shared", deny))
				loadFile(map[string]string{"kept": allowAll, "gone": allowAll, "shared": denyAll})
				require.NoError(t, iam.LoadS3ApiConfigurationFromCredentialManager())
				requireAllowed(true, "in the file", "gone")
				loadFile(map[string]string{"kept": allowAll, "gone": allowAll, "shared": denyAll})
				require.Empty(t, iam.reloadCh)

				// The file drops two policies, and the store cannot be read at first.
				store.err = errors.New("unavailable")
				loadFile(map[string]string{"kept": allowAll})
				require.Len(t, iam.reloadCh, 1, "the store has to be read again")
				requireAllowed(false, "before the store is read", "stored", "shared")
				require.ErrorIs(t, iam.LoadS3ApiConfigurationFromCredentialManager(), store.err)
				requireAllowed(false, "store cannot be read", "stored", "shared")
				requireAllowed(true, "store cannot be read", "gone")

				store.err = nil
				require.NoError(t, iam.LoadS3ApiConfigurationFromCredentialManager())
				requireAllowed(false, "the store has it", "stored", "shared")
				requireAllowed(false, "the store does not have it", "gone")
				requireAllowed(true, "still in the file", "kept")

				// The other way round, the file keeps a policy that the store loses.
				loadFile(map[string]string{"kept": allowAll, "shared": denyAll})
				require.NoError(t, store.MemoryStore.DeletePolicy(ctx, "shared"))
				require.NoError(t, iam.DeletePolicy("shared"))
				requireAllowed(false, "deleted from the store", "stored", "shared")
				require.NoError(t, iam.LoadS3ApiConfigurationFromCredentialManager())
				requireAllowed(false, "deleted from the store, after a reload", "stored", "shared")
			})
		}
	}
}
