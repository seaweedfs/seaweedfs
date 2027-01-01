package s3api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A config file the proto parser reads as empty - an unpopulated secret mount,
// a singular "identity" - used to leave the gateway serving every anonymous
// request, including ListBuckets and bucket creation.
func TestConfigWithoutIdentitiesDeniesAnonymous(t *testing.T) {
	for name, config := range map[string]string{
		"no identities key": `{}`,
		"empty":             `{"identities":[]}`,
		"unrecognised key":  `{"identity":[{"name":"admin","credentials":[{"accessKey":"adminkey","secretKey":"adminsecret"}],"actions":["Admin"]}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			resetMemoryStore()
			clearEnvironmentVariableCredentials(t)

			path := writeTempIamConfig(t, config)
			iam := NewIdentityAccessManagementWithStore(&S3ApiServerOption{Config: path}, nil, "memory")

			assert.True(t, iam.isEnabled(), "naming a config file asks for authentication, even if it yields no identity")

			handlerCalled := false
			handler := iam.Auth(func(w http.ResponseWriter, r *http.Request) {
				handlerCalled = true
			}, s3_constants.ACTION_LIST)

			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/", nil))

			assert.False(t, handlerCalled, "ListBuckets must not run for an anonymous caller")
			assert.Equal(t, http.StatusForbidden, recorder.Code)
		})
	}
}

// `weed mini` and `docker run seaweedfs` name no config file and stay open.
func TestNoConfigKeepsAnonymousAllowed(t *testing.T) {
	resetMemoryStore()
	clearEnvironmentVariableCredentials(t)

	iam := NewIdentityAccessManagementWithStore(&S3ApiServerOption{}, nil, "memory")

	assert.False(t, iam.isEnabled(), "auth must stay off when no config file and no identities are configured")
}

// scriptedStore answers a load with what the test sets.
type scriptedStore struct {
	memory.MemoryStore
	mu         sync.Mutex
	identities []*iam_pb.Identity
	err        error
}

func (s *scriptedStore) GetName() credential.CredentialStoreTypeName { return "scripted" }

func (s *scriptedStore) LoadConfiguration(context.Context) (*iam_pb.S3ApiConfiguration, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return &iam_pb.S3ApiConfiguration{Identities: s.identities}, s.err
}

func (s *scriptedStore) set(err error, names ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.err, s.identities = err, nil
	for _, name := range names {
		s.identities = append(s.identities, &iam_pb.Identity{Name: name})
	}
}

func unreadableFiles(files ...string) error {
	return &credential.UnreadableIdentitiesError{Files: files, Err: fmt.Errorf("%v cannot be read", files)}
}

func startWithScriptedStore(t *testing.T, err error, names ...string) (*IdentityAccessManagement, *scriptedStore) {
	t.Helper()
	clearEnvironmentVariableCredentials(t)
	startup, reload := iamStartupRetryInterval, iamReloadRetryInterval
	iamStartupRetryInterval, iamReloadRetryInterval = time.Millisecond, time.Millisecond
	store := &scriptedStore{}
	store.set(err, names...)
	stores := credential.Stores
	credential.Stores = append(stores[:len(stores):len(stores)], store)
	iam := NewIdentityAccessManagementWithStore(&S3ApiServerOption{}, nil, string(store.GetName()))
	t.Cleanup(func() {
		iam.Shutdown()
		credential.Stores = stores
		iamStartupRetryInterval, iamReloadRetryInterval = startup, reload
	})
	return iam, store
}

func assertAnonymousAccess(t *testing.T, iam *IdentityAccessManagement, allowed bool) {
	t.Helper()
	status, errCode := http.StatusForbidden, s3err.ErrAccessDenied
	if allowed {
		status, errCode = http.StatusOK, s3err.ErrNone
	}
	recorder := httptest.NewRecorder()
	iam.Auth(func(w http.ResponseWriter, r *http.Request) {}, s3_constants.ACTION_READ).
		ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/bucket/key", nil))
	assert.Equal(t, status, recorder.Code)
	_, got := iam.AuthenticateRequest(httptest.NewRequest(http.MethodGet, "/", nil))
	assert.Equal(t, errCode, got)
}

// A store that does not answer is not an empty store: what it holds decides once it was read.
func TestStoreThatFailsToLoadIsNotEmpty(t *testing.T) {
	for name, identities := range map[string][]string{
		"empty":           nil,
		"with identities": {"alice"},
	} {
		t.Run(name, func(t *testing.T) {
			iam, store := startWithScriptedStore(t, errors.New("the store does not answer"))
			assertAnonymousAccess(t, iam, false)

			store.set(nil, identities...)
			iam.scheduleReload("test")
			require.Eventually(t, func() bool { return !iam.storeUnread.Load() }, time.Minute, time.Millisecond)
			assertAnonymousAccess(t, iam, len(identities) == 0)
			assert.Equal(t, len(identities), len(iam.identities))
		})
	}
}

// Each step is a load; loaded is what is in use after it.
func TestLoadsWithUnreadableIdentityFiles(t *testing.T) {
	type step struct {
		unreadable []string
		stored     []string
		loaded     []string
		keepsOld   bool
	}
	for name, steps := range map[string][]step{
		"from the start, and later changes of the others": {
			{unreadable: []string{"b.json"}, stored: []string{"alice"}, loaded: []string{"alice"}},
			{unreadable: []string{"b.json"}, stored: []string{"alice", "carol"}, loaded: []string{"alice", "carol"}},
			{unreadable: []string{"b.json"}, stored: []string{"carol"}, loaded: []string{"carol"}},
			{stored: []string{"bob", "carol"}, loaded: []string{"bob", "carol"}},
		},
		"repaired, then rewritten": {
			{unreadable: []string{"b.json"}, stored: []string{"alice"}, loaded: []string{"alice"}},
			{stored: []string{"alice", "bob"}, loaded: []string{"alice", "bob"}},
			{unreadable: []string{"b.json"}, stored: []string{"alice"}, loaded: []string{"alice", "bob"}, keepsOld: true},
			{stored: []string{"alice", "bob"}, loaded: []string{"alice", "bob"}},
		},
		"in use, whatever the file is called": {
			{stored: []string{"alice", "bob"}, loaded: []string{"alice", "bob"}},
			{unreadable: []string{"other.json"}, stored: []string{"alice"}, loaded: []string{"alice", "bob"}, keepsOld: true},
			{stored: []string{"alice"}, loaded: []string{"alice"}},
		},
		"named after an identity that another file has": {
			{unreadable: []string{"bob.json"}, stored: []string{"bob"}, loaded: []string{"bob"}},
			{unreadable: []string{"bob.json"}, stored: []string{"bob", "carol"}, loaded: []string{"bob", "carol"}},
		},
		"one more than before": {
			{unreadable: []string{"b.json"}, stored: []string{"alice", "carol"}, loaded: []string{"alice", "carol"}},
			{unreadable: []string{"b.json", "c.json"}, stored: []string{"alice"}, loaded: []string{"alice", "carol"}, keepsOld: true},
			{unreadable: []string{"b.json"}, stored: []string{"alice"}, loaded: []string{"alice"}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			var iam *IdentityAccessManagement
			var store *scriptedStore
			for i, step := range steps {
				var err error
				if len(step.unreadable) > 0 {
					err = unreadableFiles(step.unreadable...)
				}
				if i == 0 {
					iam, store = startWithScriptedStore(t, err, step.stored...)
				} else {
					store.set(err, step.stored...)
					assert.Equal(t, step.keepsOld, iam.LoadS3ApiConfigurationFromCredentialManager() != nil, "load %d", i)
				}
				var loaded []string
				for _, identity := range iam.identities {
					loaded = append(loaded, identity.Name)
				}
				assert.ElementsMatch(t, step.loaded, loaded, "load %d", i)
				assertAnonymousAccess(t, iam, false)
			}
		})
	}
}

// A pushed identity is in use, also when its file was unreadable, or the store was not
// read at all, before the push.
func TestPushedIdentityStaysWhileItsFileIsUnreadable(t *testing.T) {
	for name, err := range map[string]error{
		"its file was unreadable": unreadableFiles("bob.json", "broken.json"),
		"the store was not read":  errors.New("the store does not answer"),
	} {
		t.Run(name, func(t *testing.T) {
			iam, store := startWithScriptedStore(t, err)
			require.NoError(t, store.CreateUser(context.Background(), &iam_pb.Identity{Name: "bob"}))
			require.NoError(t, iam.UpsertIdentity(&iam_pb.Identity{Name: "bob"}))
			store.set(unreadableFiles("bob.json", "broken.json"), "alice")
			require.Error(t, iam.LoadS3ApiConfigurationFromCredentialManager())
			assert.NotNil(t, iam.lookupByIdentityName("bob"))

			if !iam.storeUnread.Load() {
				store.set(unreadableFiles("broken.json"), "alice", "bob")
				require.NoError(t, iam.LoadS3ApiConfigurationFromCredentialManager())
				assert.Len(t, iam.identities, 2)
			}
		})
	}
}

// An identity of the config file does not depend on a file of the store.
func TestUnreadableFileWithTheNameOfAStaticIdentity(t *testing.T) {
	iam, store := startWithScriptedStore(t, errors.New("the store does not answer"))
	config := &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{{Name: "bob"}}}
	require.NoError(t, iam.loadS3ApiConfiguration(config))
	iam.markStaticIdentities(config)
	store.set(unreadableFiles("bob.json"), "alice")
	require.NoError(t, iam.LoadS3ApiConfigurationFromCredentialManager())
	assert.NotNil(t, iam.lookupByIdentityName("alice"))
}

// A configuration that lacks identities is not given to what would write it back.
func TestUnreadableIdentityFilesAreNotWrittenBack(t *testing.T) {
	iam, _ := startWithScriptedStore(t, unreadableFiles("b.json"), "alice")
	api := &EmbeddedIamApi{credentialManager: iam.credentialManager, iam: iam}
	require.Error(t, api.GetS3ApiConfiguration(&iam_pb.S3ApiConfiguration{}))
}

func TestUnreadableIdentityAloneIsNotAnEmptyStore(t *testing.T) {
	iam, _ := startWithScriptedStore(t, unreadableFiles("b.json"))
	assertAnonymousAccess(t, iam, false)
}

// The rest of the configuration failing to load does not hide that there are identities.
func TestIdentitiesOfAFailedReloadRequireAuthentication(t *testing.T) {
	iam, store := startWithScriptedStore(t, nil)
	assertAnonymousAccess(t, iam, true)

	store.set(errors.New("a group cannot be read"), "alice")
	require.Error(t, iam.LoadS3ApiConfigurationFromCredentialManager())
	assertAnonymousAccess(t, iam, false)
}

// AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY register an admin identity of
// their own, which would decide isAuthEnabled before the config file does.
func clearEnvironmentVariableCredentials(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "")
}

// The proto parser drops what it does not recognise, so a typo has to be named
// at startup or the resulting lockout has no visible cause.
func TestUnknownS3ConfigKeys(t *testing.T) {
	assert.Equal(t, []string{"identity"}, unknownS3ConfigKeys([]byte(`{"identity":[],"accounts":[]}`)))
	assert.Empty(t, unknownS3ConfigKeys([]byte(`{"identities":[],"service_accounts":[],"serviceAccounts":[],"policies":[],"groups":[]}`)))
	assert.Empty(t, unknownS3ConfigKeys([]byte(`{"kms":{},"sts":{},"policy":{},"providers":[],"roles":[]}`)), "sections owned by other subsystems are not typos")
	assert.Empty(t, unknownS3ConfigKeys([]byte(`not json`)))
}
