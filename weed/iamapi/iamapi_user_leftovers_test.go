package iamapi

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/credential/filer_etc"
	credential_grpc "github.com/seaweedfs/seaweedfs/weed/credential/grpc"
	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/credential/postgres"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/store_test"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/security"
	weed_server "github.com/seaweedfs/seaweedfs/weed/server"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// entryFiler is a filer that keeps small files.
type entryFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	mu      sync.Mutex
	entries map[string]*filer_pb.Entry
	refused string // the name of a file that is not written
	locked  bool   // there is one lock only
}

func (f *entryFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	entry, found := f.entries[req.Directory+"/"+req.Name]
	if !found {
		return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: proto.Clone(entry).(*filer_pb.Entry)}, nil
}

func (f *entryFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream grpc.ServerStreamingServer[filer_pb.ListEntriesResponse]) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for path, entry := range f.entries {
		if path != req.Directory+"/"+entry.Name {
			continue
		}
		if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: proto.Clone(entry).(*filer_pb.Entry)}); err != nil {
			return err
		}
	}
	return nil
}

func (f *entryFiler) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if req.Entry.Name == f.refused {
		return nil, status.Error(codes.Internal, "not written")
	}
	f.entries[req.Directory+"/"+req.Entry.Name] = req.Entry
	return &filer_pb.CreateEntryResponse{}, nil
}

func (f *entryFiler) UpdateEntry(_ context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if req.Entry.Name == f.refused {
		return nil, status.Error(codes.Internal, "not written")
	}
	f.entries[req.Directory+"/"+req.Entry.Name] = req.Entry
	return &filer_pb.UpdateEntryResponse{}, nil
}

func (f *entryFiler) DeleteEntry(_ context.Context, req *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.entries, req.Directory+"/"+req.Name)
	return &filer_pb.DeleteEntryResponse{}, nil
}

func (f *entryFiler) DistributedLock(_ context.Context, req *filer_pb.LockRequest) (*filer_pb.LockResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.locked && req.RenewToken == "" {
		return &filer_pb.LockResponse{Error: "lock already owned", LockOwner: req.Owner}, nil
	}
	f.locked = true
	return &filer_pb.LockResponse{RenewToken: "token", LockOwner: req.Owner}, nil
}

func (f *entryFiler) DistributedUnlock(context.Context, *filer_pb.UnlockRequest) (*filer_pb.UnlockResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.locked = false
	return &filer_pb.UnlockResponse{}, nil
}

// failingStore fails its next write with the name.
type failingStore struct {
	credential.CredentialStore
	failing string
	before  func(call string) // another client of the filer
}

func (s *failingStore) LoadConfiguration(ctx context.Context) (*iam_pb.S3ApiConfiguration, error) {
	config, err := s.CredentialStore.LoadConfiguration(ctx)
	if s.before != nil {
		s.before("after LoadConfiguration")
	}
	return config, err
}

func (s *failingStore) fail(write string) error {
	if s.failing != write {
		return nil
	}
	s.failing = ""
	return status.Error(codes.Unavailable, "no filer")
}

func (s *failingStore) UpdateUser(ctx context.Context, username string, identity *iam_pb.Identity) error {
	if s.before != nil {
		s.before("UpdateUser")
	}
	if err := s.fail("UpdateUser"); err != nil {
		return err
	}
	err := s.CredentialStore.UpdateUser(ctx, username, identity)
	if s.before != nil {
		s.before("after UpdateUser")
	}
	return err
}

// leftoverTest is a weed iam next to a filer. alice has two inline policies and is in
// devs, bob has one and is in ops. Nobody is carol, but an earlier carol left something.
type leftoverTest struct {
	t       *testing.T
	srv     *IamApiServer
	filer   *entryFiler
	store   credential.CredentialStore // where users are in the end
	failing *failingStore
}

func newLeftoverTest(t *testing.T, storeName string) *leftoverTest {
	ctx := context.Background()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := pb.ServerAddress("127.0.0.1:1." + strconv.Itoa(listener.Addr().(*net.TCPAddr).Port))
	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())
	getFiler := func() pb.ServerAddress { return address }

	etc := &filer_etc.FilerEtcStore{}
	etc.SetFilerAddressFunc(getFiler, dialOption)
	memoryStore := &memory.MemoryStore{}
	require.NoError(t, memoryStore.Initialize(nil, ""))
	postgresStore := &postgres.PostgresStore{}
	if strings.HasSuffix(storeName, "postgres") {
		db := store_test.NewPostgresTestDatabase(t)
		config := viper.New()
		for key, value := range map[string]any{
			"hostname": db.Hostname, "port": db.Port, "username": db.User, "password": db.Password,
			"database": db.Database, "schema": db.Schema, "sslmode": db.SSLMode,
		} {
			config.Set(key, value)
		}
		require.NoError(t, postgresStore.Initialize(config, ""))
		t.Cleanup(postgresStore.Shutdown)
	}
	remote := &credential_grpc.IamGrpcStore{}
	remote.SetFilerAddressFunc(getFiler, dialOption)

	ofFiler := map[string]credential.CredentialStore{
		"filer_etc": etc, "memory": memoryStore, "grpc over filer_etc": etc, "grpc over memory": memoryStore,
		"postgres": postgresStore, "grpc over postgres": postgresStore,
	}[storeName]
	ofIam := ofFiler
	lt := &leftoverTest{t: t}
	if strings.HasPrefix(storeName, "grpc") {
		ofIam = remote
	}
	if _, keeps := ofIam.(credential.InlinePolicyStore); !keeps {
		lt.failing = &failingStore{CredentialStore: ofIam}
		ofIam = lt.failing
	}

	server := grpc.NewServer()
	lt.filer = &entryFiler{entries: map[string]*filer_pb.Entry{}}
	filer_pb.RegisterSeaweedFilerServer(server, lt.filer)
	iam_pb.RegisterSeaweedIdentityAccessManagementServer(server,
		weed_server.NewIamGrpcServer(&credential.CredentialManager{Store: ofFiler}, security.NewGuard(nil, "", 0, "", 0, "", "")))
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	cm := &credential.CredentialManager{Store: ofIam}
	configure := &IamS3ApiConfigure{option: &IamServerOption{Filers: []pb.ServerAddress{address}, GrpcDialOption: dialOption}, credentialManager: cm}
	iamInstance := &s3api.IdentityAccessManagement{}
	iamInstance.SetCredentialManagerForTest(cm)
	lt.srv = &IamApiServer{s3ApiConfig: configure, iam: iamInstance}

	deny := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:GetObject","Resource":"arn:aws:s3:::x/*"}]}`
	policies := func(names ...string) map[string]policy_engine.PolicyDocument {
		docs := map[string]policy_engine.PolicyDocument{}
		for _, name := range names {
			doc := targetedTestPolicy
			if strings.HasPrefix(name, "deny") {
				doc = deny
			}
			parsed, err := GetPolicyDocument(&doc)
			require.NoError(t, err)
			docs[name] = parsed
		}
		return docs
	}
	for _, name := range []string{"alice", "bob"} {
		require.NoError(t, ofFiler.CreateUser(ctx, &iam_pb.Identity{Name: name}))
	}
	require.NoError(t, ofFiler.CreateGroup(ctx, &iam_pb.Group{Name: "devs", Members: []string{"alice"}}))
	require.NoError(t, ofFiler.CreateGroup(ctx, &iam_pb.Group{Name: "ops", Members: []string{"carol", "bob"}}))
	require.NoError(t, ofFiler.CreateServiceAccount(ctx, &iam_pb.ServiceAccount{Id: "sa:carol:1", ParentUser: "carol"}))
	require.NoError(t, configure.writeLegacyPolicies(ctx, &Policies{InlinePolicies: map[string]map[string]policy_engine.PolicyDocument{
		"alice": policies("deny-alice", "allow-alice"), "bob": policies("deny-bob"), "carol": policies("deny-carol", "allow-carol"),
	}}))
	if ofFiler == credential.CredentialStore(memoryStore) {
		for name, doc := range policies("deny-stored", "allow-stored") {
			require.NoError(t, memoryStore.PutUserInlinePolicy(ctx, "carol", name, doc))
		}
	}
	lt.store = ofFiler
	return lt
}

func (lt *leftoverTest) do(want int, action, userName string, params ...string) {
	lt.t.Helper()
	form := url.Values{"Action": {action}, "UserName": {userName}}
	for i := 0; i < len(params); i += 2 {
		form.Set(params[i], params[i+1])
	}
	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rr := httptest.NewRecorder()
	lt.srv.DoActions(rr, req)
	require.Equal(lt.t, want, rr.Code, "%s %s: %s", action, userName, rr.Body)
}

// belongings returns what is stored under a name, wherever that is.
func (lt *leftoverTest) belongings(name string) []string {
	lt.t.Helper()
	ctx := context.Background()
	store := lt.store
	found := map[string]bool{}
	var policies Policies
	require.NoError(lt.t, lt.srv.s3ApiConfig.GetPolicies(&policies))
	for policyName := range policies.InlinePolicies[name] {
		found[policyName] = true
	}
	stored, err := store.(credential.InlinePolicyStore).ListUserInlinePolicies(ctx, name)
	require.NoError(lt.t, err)
	for _, policyName := range stored {
		found[policyName] = true
	}
	groups, err := store.ListGroups(ctx)
	require.NoError(lt.t, err)
	for _, groupName := range groups {
		g, err := store.GetGroup(ctx, groupName)
		require.NoError(lt.t, err)
		for _, member := range g.Members {
			if member == name {
				found[groupName] = true
			}
		}
	}
	accounts, err := store.ListServiceAccounts(ctx)
	require.NoError(lt.t, err)
	for _, sa := range accounts {
		if sa.ParentUser == name {
			found[sa.Id] = true
		}
	}
	names := []string{}
	for what := range found {
		names = append(names, what)
	}
	return names
}

func TestUsersGetAndKeepWhatIsTheirs(t *testing.T) {
	ofAlice := []string{"deny-alice", "allow-alice", "devs"}
	for _, storeName := range []string{"filer_etc", "memory", "grpc over filer_etc", "grpc over memory", "postgres", "grpc over postgres"} {
		for name, tc := range map[string]struct {
			run  func(lt *leftoverTest)
			want map[string][]string
		}{
			"create": {
				func(lt *leftoverTest) { lt.do(http.StatusOK, "CreateUser", "carol") },
				map[string][]string{"alice": ofAlice, "carol": {}},
			},
			"start": {
				func(lt *leftoverTest) { require.NoError(lt.t, lt.srv.moveLegacyPolicies(context.Background())) },
				map[string][]string{"alice": ofAlice},
			},
			"create again": {
				func(lt *leftoverTest) { lt.do(http.StatusConflict, "CreateUser", "alice") },
				map[string][]string{"alice": ofAlice},
			},
			"create with a key": {
				func(lt *leftoverTest) { lt.do(http.StatusOK, "CreateAccessKey", "carol") },
				map[string][]string{"alice": ofAlice, "carol": {}},
			},
			"rename": {
				func(lt *leftoverTest) { lt.do(http.StatusOK, "UpdateUser", "alice", "NewUserName", "carol") },
				map[string][]string{"alice": {}, "carol": ofAlice},
			},
			"start and rename": {
				func(lt *leftoverTest) {
					require.NoError(lt.t, lt.srv.moveLegacyPolicies(context.Background()))
					lt.do(http.StatusOK, "UpdateUser", "alice", "NewUserName", "carol")
				},
				map[string][]string{"alice": {}, "carol": ofAlice},
			},
			"rename that fails, and again": {
				func(lt *leftoverTest) {
					if lt.failing == nil {
						lt.do(http.StatusOK, "UpdateUser", "alice", "NewUserName", "carol")
						return
					}
					lt.failing.failing = "UpdateUser"
					lt.do(http.StatusInternalServerError, "UpdateUser", "alice", "NewUserName", "carol")
					require.ElementsMatch(lt.t, ofAlice, lt.belongings("alice"))
					lt.do(http.StatusOK, "UpdateUser", "alice", "NewUserName", "carol")
				},
				map[string][]string{"alice": {}, "carol": ofAlice},
			},
			"delete and create": {
				func(lt *leftoverTest) {
					lt.do(http.StatusOK, "DeleteUser", "alice")
					require.Empty(lt.t, lt.belongings("alice"))
					lt.do(http.StatusNotFound, "DeleteUser", "alice")
					lt.do(http.StatusOK, "CreateUser", "alice")
				},
				map[string][]string{"alice": {}},
			},
			"finish a delete": {
				func(lt *leftoverTest) {
					lt.do(http.StatusConflict, "DeleteUser", "carol")
					require.NoError(lt.t, lt.store.DeleteServiceAccount(context.Background(), "sa:carol:1"))
					lt.do(http.StatusOK, "DeleteUser", "carol")
					lt.do(http.StatusNotFound, "DeleteUser", "carol")
				},
				map[string][]string{"alice": ofAlice, "carol": {}},
			},
		} {
			t.Run(storeName+"/"+name, func(t *testing.T) {
				lt := newLeftoverTest(t, storeName)
				tc.run(lt)
				tc.want["bob"] = []string{"deny-bob", "ops"}
				for userName, want := range tc.want {
					if storeName == "grpc over memory" && strings.HasPrefix(name, "rename") || storeName == "grpc over memory" && name == "start and rename" {
						// The grpc store saves groups with the configuration, and the memory store
						// takes none from that.
						want = slices.DeleteFunc(slices.Clone(want), func(what string) bool { return what == "devs" })
						require.ElementsMatch(t, want, slices.DeleteFunc(lt.belongings(userName), func(what string) bool { return what == "devs" }), userName)
						continue
					}
					require.ElementsMatch(t, want, lt.belongings(userName), userName)
				}
			})
		}
	}
}

// Another client creates carol while alice is renamed to that.
func TestRenameToANameThatIsTakenMeanwhile(t *testing.T) {
	ofAlice := []string{"deny-alice", "allow-alice", "devs"}
	for _, storeName := range []string{"grpc over filer_etc", "grpc over memory"} {
		for name, at := range map[string]struct {
			call  string
			count int
		}{
			"before the clean-up":    {"after LoadConfiguration", 1},
			"within the clean-up":    {"after LoadConfiguration", 2},
			"before the user record": {"UpdateUser", 1},
		} {
			t.Run(storeName+"/"+name, func(t *testing.T) {
				ctx := context.Background()
				lt := newLeftoverTest(t, storeName)
				calls := 0
				lt.failing.before = func(call string) {
					if call != at.call {
						return
					}
					if calls++; calls == at.count {
						require.NoError(t, lt.failing.CredentialStore.CreateUser(ctx, &iam_pb.Identity{
							Name: "carol", Credentials: []*iam_pb.Credential{{AccessKey: "AKIACAROL", SecretKey: "secret"}},
						}))
					}
				}
				lt.do(http.StatusConflict, "UpdateUser", "alice", "NewUserName", "carol")
				lt.failing.before = nil
				require.GreaterOrEqual(t, calls, at.count)

				carol, err := lt.store.GetUser(ctx, "carol")
				require.NoError(t, err)
				require.Len(t, carol.Credentials, 1)
				_, err = lt.store.GetUser(ctx, "alice")
				require.NoError(t, err)
				require.ElementsMatch(t, ofAlice, lt.belongings("alice"))
				for _, what := range lt.belongings("carol") {
					require.NotContains(t, ofAlice, what)
				}
			})
		}
	}
}

// Another client creates a user with the old name right after the rename.
func TestRenameThatFreesTheNameForAnotherUser(t *testing.T) {
	ctx := context.Background()
	lt := newLeftoverTest(t, "grpc over filer_etc")
	alice := &iam_pb.Identity{Name: "alice", Credentials: []*iam_pb.Credential{{AccessKey: "AKIAALICE", SecretKey: "secret"}}}
	require.NoError(t, lt.store.UpdateUser(ctx, "alice", alice))
	lt.failing.before = func(call string) {
		if call == "after UpdateUser" {
			require.NoError(t, lt.failing.CredentialStore.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))
		}
	}
	lt.do(http.StatusOK, "UpdateUser", "alice", "NewUserName", "carol")
	require.Subset(t, lt.belongings("carol"), []string{"deny-alice", "allow-alice"})
	require.Empty(t, lt.belongings("alice"))
}

// Another client creates carol and gives it a policy while this one is about to create it.
func TestCreatingAUserThatIsCreatedMeanwhile(t *testing.T) {
	ctx := context.Background()
	document := targetedTestPolicy
	doc, err := GetPolicyDocument(&document)
	require.NoError(t, err)
	for _, action := range []string{"CreateUser", "CreateAccessKey"} {
		t.Run(action, func(t *testing.T) {
			lt := newLeftoverTest(t, "grpc over memory")
			lt.failing.before = func(string) {
				lt.failing.before = nil
				require.NoError(t, lt.failing.CredentialStore.CreateUser(ctx, &iam_pb.Identity{Name: "carol"}))
				configure := lt.srv.s3ApiConfig.(*IamS3ApiConfigure)
				policies, err := configure.readLegacyPolicies()
				require.NoError(t, err)
				policies.InlinePolicies["carol"] = map[string]policy_engine.PolicyDocument{"new": doc}
				require.NoError(t, configure.writeLegacyPolicies(ctx, &policies))
			}
			if action == "CreateUser" {
				lt.do(http.StatusConflict, action, "carol")
			} else {
				lt.do(http.StatusOK, action, "carol")
			}
			require.Equal(t, []string{"new"}, lt.belongings("carol"))
		})
	}
}

// A user that would get the policies of an earlier one is not created.
func TestCreateUserAgainAfterAFailedCleanup(t *testing.T) {
	for _, action := range []string{"CreateUser", "CreateAccessKey"} {
		t.Run(action, func(t *testing.T) {
			lt := newLeftoverTest(t, "memory")
			lt.filer.refused = filer.IamPoliciesFile
			lt.do(http.StatusInternalServerError, action, "carol")
			_, err := lt.store.GetUser(context.Background(), "carol")
			require.ErrorIs(t, err, credential.ErrUserNotFound)
			lt.filer.refused = ""
			lt.do(http.StatusOK, action, "carol")
			require.Empty(t, lt.belongings("carol"))
		})
	}
}

// creatingStore runs created after it has created a user.
type creatingStore struct {
	*memory.MemoryStore
	created func()
}

func (s *creatingStore) CreateUser(ctx context.Context, identity *iam_pb.Identity) error {
	defer s.created()
	return s.MemoryStore.CreateUser(ctx, identity)
}

// Another weed iam that starts would give a new user what is left in the file under its name.
func TestPoliciesAreNotMovedWhileAUserIsCreated(t *testing.T) {
	for _, action := range []string{"CreateUser", "CreateAccessKey"} {
		t.Run(action, func(t *testing.T) {
			lt := newLeftoverTest(t, "memory")
			locked := false
			lt.srv.iam.GetCredentialManager().Store = &creatingStore{lt.store.(*memory.MemoryStore), func() {
				lt.filer.mu.Lock()
				defer lt.filer.mu.Unlock()
				locked = lt.filer.locked
			}}
			lt.do(http.StatusOK, action, "carol")
			require.True(t, locked)
			require.False(t, lt.filer.locked)
			require.Empty(t, lt.belongings("carol"))
		})
	}
}
