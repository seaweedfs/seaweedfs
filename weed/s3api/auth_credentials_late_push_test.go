package s3api

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
)

// commonStore is a store that other servers use too. The reads of single items fail with err
// if that is set, and a load of everything is told to loads.
type commonStore struct {
	credential.CredentialStore
	err   error
	loads chan struct{}
}

func (s *commonStore) LoadConfiguration(ctx context.Context) (*iam_pb.S3ApiConfiguration, error) {
	if s.loads != nil {
		s.loads <- struct{}{}
	}
	return s.CredentialStore.LoadConfiguration(ctx)
}

func (s *commonStore) GetName() credential.CredentialStoreTypeName {
	return credential.StoreTypeFilerEtc
}

func (s *commonStore) GetUser(ctx context.Context, name string) (*iam_pb.Identity, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.CredentialStore.GetUser(ctx, name)
}

func (s *commonStore) GetGroup(ctx context.Context, name string) (*iam_pb.Group, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.CredentialStore.GetGroup(ctx, name)
}

func (s *commonStore) GetPolicy(ctx context.Context, name string) (*policy_engine.PolicyDocument, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.CredentialStore.GetPolicy(ctx, name)
}

// A push that arrives after a later change does not undo it: the server takes what is
// stored by then.
func TestLatePushTakesWhatIsStored(t *testing.T) {
	ctx := context.Background()
	const readAll = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`
	const listAll = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"*"}]}`
	user := func(keys ...string) *iam_pb.Identity {
		ident := &iam_pb.Identity{Name: "bob", Actions: []string{"Read"}}
		for _, key := range keys {
			ident.Credentials = append(ident.Credentials, &iam_pb.Credential{AccessKey: key, SecretKey: key + "-secret"})
		}
		return ident
	}
	document := func(t *testing.T, content string) (document policy_engine.PolicyDocument) {
		require.NoError(t, document.UnmarshalJSON([]byte(content)))
		return document
	}
	type servers struct {
		s3a   *S3ApiServer
		store *commonStore
	}
	setup := func(t *testing.T) servers {
		s3a := newTestS3ApiServerWithMemoryIAM(t, []*iam_pb.Identity{user("key1", "key2")})
		store := &commonStore{CredentialStore: s3a.iam.credentialManager.GetStore()}
		require.NoError(t, store.CreateGroup(ctx, &iam_pb.Group{Name: "devs", Members: []string{"bob", "carol"}}))
		require.NoError(t, store.PutPolicy(ctx, "access", document(t, readAll)))
		s3a.iam.credentialManager.Store = store
		require.NoError(t, s3a.iam.LoadS3ApiConfigurationFromCredentialManager())
		return servers{s3a, store}
	}
	// What the server has of the user's keys, the group's members and the policy.
	type state struct {
		keys    []string
		members []string
		policy  string
	}
	stateOf := func(s servers) (now state) {
		for _, key := range []string{"key1", "key2"} {
			if _, _, found := s.s3a.iam.LookupByAccessKey(key); found {
				now.keys = append(now.keys, key)
			}
		}
		s.s3a.iam.m.RLock()
		defer s.s3a.iam.m.RUnlock()
		for _, member := range []string{"bob", "carol"} {
			if len(s.s3a.iam.userGroups[member]) > 0 {
				now.members = append(now.members, member)
			}
		}
		if policy := s.s3a.iam.policies["access"]; policy != nil {
			now.policy = policy.Content
		}
		return now
	}
	pushOld := func(s servers) error {
		return errors.Join(
			s.s3a.iam.UpsertIdentity(user("key1", "key2")),
			s.s3a.iam.PutGroup(&iam_pb.Group{Name: "devs", Members: []string{"bob", "carol"}}),
			s.s3a.iam.PutPolicy("access", readAll),
		)
	}
	before := state{keys: []string{"key1", "key2"}, members: []string{"bob", "carol"}}

	t.Run("deleted", func(t *testing.T) {
		for _, removedFirst := range []bool{true, false} {
			s := setup(t)
			require.NoError(t, s.store.DeleteUser(ctx, "bob"))
			require.NoError(t, s.store.DeleteGroup(ctx, "devs"))
			require.NoError(t, s.store.DeletePolicy(ctx, "access"))
			if removedFirst {
				s.s3a.iam.RemoveIdentity("bob")
				s.s3a.iam.RemoveGroup("devs")
				require.NoError(t, s.s3a.iam.DeletePolicy("access"))
			}
			require.NoError(t, pushOld(s))
			assert.Equal(t, state{}, stateOf(s))
			assert.Nil(t, s.s3a.iam.lookupByIdentityName("bob"))
		}
	})

	t.Run("changed", func(t *testing.T) {
		s := setup(t)
		require.NoError(t, s.store.DeleteAccessKey(ctx, "bob", "key1"))
		require.NoError(t, s.store.UpdateGroup(ctx, &iam_pb.Group{Name: "devs", Members: []string{"carol"}}))
		require.NoError(t, s.store.PutPolicy(ctx, "access", document(t, listAll)))
		require.NoError(t, pushOld(s))
		now := stateOf(s)
		assert.JSONEq(t, listAll, now.policy)
		now.policy = ""
		assert.Equal(t, state{keys: []string{"key2"}, members: []string{"carol"}}, now)
	})

	t.Run("store cannot be read", func(t *testing.T) {
		s := setup(t)
		s.store.err, s.store.loads = errors.New("unavailable"), make(chan struct{})
		for _, push := range []func() error{
			func() error { return s.s3a.iam.UpsertIdentity(user("key1")) },
			func() error { return s.s3a.iam.PutGroup(&iam_pb.Group{Name: "devs"}) },
			func() error { return s.s3a.iam.PutPolicy("access", listAll) },
		} {
			assert.ErrorIs(t, push(), s.store.err)
			<-s.store.loads // a reload follows
		}
		now := stateOf(s)
		assert.JSONEq(t, readAll, now.policy)
		now.policy = ""
		assert.Equal(t, before, now)
	})
}
