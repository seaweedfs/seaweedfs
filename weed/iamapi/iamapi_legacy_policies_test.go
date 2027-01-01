package iamapi

import (
	"context"
	"errors"
	"net/url"
	"slices"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// hookedStore runs beforeCreate before it creates a policy, and fails on the one in broken.
type hookedStore struct {
	*memory.MemoryStore
	beforeCreate func()
	broken       string
}

func (s *hookedStore) CreatePolicy(ctx context.Context, name string, document policy_engine.PolicyDocument) error {
	runOnce(&s.beforeCreate)
	if name == s.broken {
		return errors.New("broken")
	}
	return s.MemoryStore.CreatePolicy(ctx, name, document)
}

type documents = map[string]policy_engine.PolicyDocument

// namesIn lists the policies as kind/owner/name.
func namesIn(policies *Policies) (names []string) {
	for kind, owners := range policies.byKind() {
		for owner, byName := range owners {
			for name := range byName {
				names = append(names, []string{"managed", "user", "group"}[kind]+"/"+owner+"/"+name)
			}
		}
	}
	slices.Sort(names)
	return names
}

// newLegacyServer returns a server whose policies are all in the bundle: two of each kind.
func newLegacyServer(t *testing.T) (*IamS3ApiConfigure, *hookedStore, bundleFiler) {
	t.Helper()
	ctx := context.Background()
	store := &hookedStore{MemoryStore: &memory.MemoryStore{}}
	require.NoError(t, store.Initialize(nil, ""))
	require.NoError(t, store.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))
	require.NoError(t, store.CreateGroup(ctx, &iam_pb.Group{Name: "ops"}))
	configure, fake := newConfigureWithBundle(t, store)
	two := func() documents {
		return documents{"one": samplePolicyDocument("arn:aws:s3:::one"), "two": samplePolicyDocument("arn:aws:s3:::two")}
	}
	fake.setBundle(t, Policies{
		Policies:            two(),
		InlinePolicies:      map[string]documents{"alice": two()},
		GroupInlinePolicies: map[string]documents{"ops": two()},
	})
	return configure, store, fake
}

func storedNames(t *testing.T, configure *IamS3ApiConfigure) []string {
	t.Helper()
	stored, err := configure.loadStoredPolicies(context.Background())
	require.NoError(t, err)
	return namesIn(stored)
}

func deletePolicy(t *testing.T, configure *IamS3ApiConfigure, name string) {
	t.Helper()
	_, iamErr := (&IamApiServer{s3ApiConfig: configure}).DeletePolicy(&iam_pb.S3ApiConfiguration{}, url.Values{"PolicyArn": {policyArnPrefix + name}})
	require.Nil(t, iamErr)
}

var allLegacyNames = []string{"group/ops/one", "group/ops/two", "managed//one", "managed//two", "user/alice/one", "user/alice/two"}

// The policies of the bundle that a write is not about stay as they are by then, also if another
// server has deleted one since they were read.
func TestAWriteLeavesTheOtherPoliciesOfTheBundle(t *testing.T) {
	configure, store, fake := newLegacyServer(t)
	store.beforeCreate = func() { deletePolicy(t, configure, "one") }
	_, iamErr := (&IamApiServer{s3ApiConfig: configure}).CreatePolicy(nil, url.Values{"PolicyName": {"new"}, "PolicyDocument": {
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::new"]}]}`}})
	require.Nil(t, iamErr)
	assert.Equal(t, []string{"managed//new"}, storedNames(t, configure))
	bundle := fake.bundle(t)
	assert.Equal(t, slices.DeleteFunc(slices.Clone(allLegacyNames), func(name string) bool { return name == "managed//one" }), namesIn(&bundle))
}

func TestAChangedPolicyLeavesTheBundle(t *testing.T) {
	changed := samplePolicyDocument("arn:aws:s3:::changed")
	for kind, prefix := range []string{"managed//", "user/alice/", "group/ops/"} {
		t.Run(prefix, func(t *testing.T) {
			configure, _, fake := newLegacyServer(t)
			read := func() (*Policies, documents) {
				var policies Policies
				require.NoError(t, configure.GetPolicies(&policies))
				for _, byName := range policies.byKind()[kind] {
					return &policies, byName
				}
				return nil, nil
			}
			inBundle := func() []string { bundle := fake.bundle(t); return namesIn(&bundle) }

			outdated, byOutdatedName := read()
			policies, byName := read()
			byName["one"] = changed
			require.NoError(t, configure.PutPolicies(policies))
			assert.Equal(t, []string{prefix + "one"}, storedNames(t, configure))
			assert.NotContains(t, inBundle(), prefix+"one")
			assert.Len(t, inBundle(), 5)

			byOutdatedName["one"] = samplePolicyDocument("arn:aws:s3:::outdated")
			require.Error(t, configure.PutPolicies(outdated), "it was read before the change")
			policies, byName = read()
			assert.Equal(t, changed, byName["one"])

			delete(byName, "one")
			delete(byName, "two")
			require.NoError(t, configure.PutPolicies(policies))
			assert.Empty(t, storedNames(t, configure))
			assert.NotContains(t, inBundle(), prefix+"two")
			assert.Len(t, inBundle(), 4)
		})
	}
}

// A policy that is in the store and in the bundle is gone from both after it is deleted.
func TestADeletedPolicyDoesNotComeBackFromTheBundle(t *testing.T) {
	configure, store, _ := newLegacyServer(t)
	require.NoError(t, store.PutPolicy(context.Background(), "one", samplePolicyDocument("arn:aws:s3:::stored")))
	deletePolicy(t, configure, "one")
	var policies Policies
	require.NoError(t, configure.GetPolicies(&policies))
	assert.NotContains(t, policies.Policies, "one")
}

// The S3 servers find the policies only in the store, so they are moved at the start.
func TestPoliciesOfTheBundleAreMovedAtTheStart(t *testing.T) {
	ctx := context.Background()
	configure, store, fake := newLegacyServer(t)
	bundle := fake.bundle(t)
	bundle.InlinePolicies["nobody"] = documents{"p": samplePolicyDocument("arn:aws:s3:::p")}
	bundle.GroupInlinePolicies["none"] = documents{"p": samplePolicyDocument("arn:aws:s3:::p")}
	bundle.Policies["broken"] = samplePolicyDocument("arn:aws:s3:::broken")
	fake.setBundle(t, bundle)
	stored := samplePolicyDocument("arn:aws:s3:::stored")
	require.NoError(t, store.PutPolicy(ctx, "two", stored))

	var outdated Policies
	require.NoError(t, configure.GetPolicies(&outdated))
	store.broken = "broken"
	require.ErrorContains(t, configure.moveLegacyPolicies(ctx, ""), "broken")
	assert.Equal(t, allLegacyNames, storedNames(t, configure))
	bundle = fake.bundle(t)
	assert.Equal(t, []string{"group/none/p", "managed//broken", "user/nobody/p"}, namesIn(&bundle))
	document, err := store.GetPolicy(ctx, "two")
	require.NoError(t, err)
	assert.Equal(t, stored, *document, "the store has the newer one")

	store.broken = ""
	require.NoError(t, configure.moveLegacyPolicies(ctx, ""))
	assert.Contains(t, storedNames(t, configure), "managed//broken")

	// A request that has read the policies before they were moved.
	delete(outdated.Policies, "one")
	require.Error(t, configure.PutPolicies(&outdated))
	deletePolicy(t, configure, "one")
	require.NoError(t, configure.moveLegacyPolicies(ctx, ""))
	assert.NotContains(t, storedNames(t, configure), "managed//one")
	assert.False(t, fake.LockHeld(legacyPoliciesLockName))
}

// A write that fails does not keep the next one waiting.
func TestTheBundleIsNotLockedAfterAFailedWrite(t *testing.T) {
	configure, _, fake := newLegacyServer(t)
	fake.OnCreate(func(*filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		return nil, status.Error(codes.Internal, "not written")
	})
	require.ErrorContains(t, configure.moveLegacyPolicies(context.Background(), ""), "not written")
	assert.False(t, fake.LockHeld(legacyPoliciesLockName))
}

// Without the lock, another server may have changed the policies that are still to be moved.
func TestPoliciesAreNotMovedWithoutTheLock(t *testing.T) {
	configure, _, fake := newLegacyServer(t)
	asked := 0
	err := configure.moveLockedPolicies(context.Background(), func() error {
		if asked++; asked > 2 {
			return errors.New("lost")
		}
		return nil
	}, "")
	require.ErrorContains(t, err, "lost")
	stored := storedNames(t, configure)
	assert.Len(t, stored, 2)
	bundle := fake.bundle(t)
	assert.ElementsMatch(t, allLegacyNames, append(namesIn(&bundle), stored...))

	outdated := &Policies{Policies: documents{"new": samplePolicyDocument("arn:aws:s3:::outdated")}}
	fake.setBundle(t, Policies{Policies: documents{"new": samplePolicyDocument("arn:aws:s3:::new")}})
	require.Error(t, configure.changeLegacyPolicies(context.Background(), outdated, &Policies{}))
	assert.Contains(t, fake.bundle(t).Policies, "new")
}

// The store takes the policy, as the actions of the user stand for it, but keeps no document.
func TestAPolicyStaysInTheBundleIfTheStoreKeepsNoDocuments(t *testing.T) {
	configure, store, fake := newLegacyServer(t)
	configure.credentialManager.Store = actionsOnlyStore{store}
	require.NoError(t, configure.moveLegacyPolicies(context.Background(), ""))
	bundle := fake.bundle(t)
	assert.Equal(t, []string{"group/ops/one", "group/ops/two", "user/alice/one", "user/alice/two"}, namesIn(&bundle))
}
