package filer_etc

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func addTag(key string) func(details *credential.PolicyDetails) error {
	return func(details *credential.PolicyDetails) error {
		details.Tags = append(details.Tags, &iam_pb.UserTag{Key: key, Value: "v"})
		return nil
	}
}

func tagKeys(details credential.PolicyDetails) (keys []string) {
	for _, tag := range details.Tags {
		keys = append(keys, tag.Key)
	}
	return keys
}

// A policy keeps its description and its tags when its document is replaced, and loses them when
// it is deleted.
func TestPolicyDetails(t *testing.T) {
	ctx := context.Background()
	store := newPolicyTestStore(t)
	read, write := testPolicyDocument("s3:GetObject", "arn:aws:s3:::b/*"), testPolicyDocument("s3:PutObject", "arn:aws:s3:::b/*")
	check := func(document policy_engine.PolicyDocument, description string, tags ...string) {
		t.Helper()
		stored, err := store.GetPolicy(ctx, "p")
		require.NoError(t, err)
		assert.Equal(t, &document, stored)
		details, err := store.GetPolicyDetails(ctx, "p")
		require.NoError(t, err)
		assert.Equal(t, description, details.Description)
		assert.Equal(t, tags, tagKeys(details))
	}

	_, err := store.GetPolicyDetails(ctx, "p")
	assert.ErrorIs(t, err, credential.ErrPolicyNotFound)
	assert.ErrorIs(t, store.ChangePolicyDetails(ctx, "p", addTag("a")), credential.ErrPolicyNotFound)
	assert.ErrorIs(t, store.UpdatePolicy(ctx, "p", write), credential.ErrPolicyNotFound)
	names, err := store.ListPolicyNames(ctx)
	require.NoError(t, err)
	assert.Empty(t, names, "neither makes a policy")

	require.NoError(t, store.CreatePolicyWithDetails(ctx, "p", read, credential.PolicyDetails{
		Description: "reads", Tags: []*iam_pb.UserTag{{Key: "a", Value: "1"}},
	}))
	check(read, "reads", "a")
	assert.ErrorIs(t, store.CreatePolicyWithDetails(ctx, "p", write, credential.PolicyDetails{Description: "writes"}), credential.ErrPolicyAlreadyExists)
	assert.ErrorIs(t, store.CreatePolicy(ctx, "p", write), credential.ErrPolicyAlreadyExists)
	check(read, "reads", "a")
	require.NoError(t, store.ChangePolicyDetails(ctx, "p", addTag("b")))
	check(read, "reads", "a", "b")
	require.NoError(t, store.UpdatePolicy(ctx, "p", write))
	check(write, "reads", "a", "b")
	require.NoError(t, store.PutPolicy(ctx, "p", read))
	check(read, "reads", "a", "b")

	require.NoError(t, store.DeletePolicy(ctx, "p"))
	_, err = store.GetPolicyDetails(ctx, "p")
	assert.ErrorIs(t, err, credential.ErrPolicyNotFound)
	require.NoError(t, store.PutPolicy(ctx, "p", read))
	check(read, "")
}

// A policy from before the policies had files of their own gets one with its first tag.
func TestPolicyDetailsOfAPolicyInTheOldFile(t *testing.T) {
	ctx := context.Background()
	store, server := newPolicyTestStoreWithServer(t)
	document := testPolicyDocument("s3:GetObject", "arn:aws:s3:::b/*")
	policies := newPoliciesCollection()
	policies.Policies["old"] = document
	require.NoError(t, store.saveLegacyPoliciesCollection(ctx, policies))

	details, err := store.GetPolicyDetails(ctx, "old")
	require.NoError(t, err)
	assert.Empty(t, details)
	require.NoError(t, store.ChangePolicyDetails(ctx, "old", addTag("a")))

	details, err = store.GetPolicyDetails(ctx, "old")
	require.NoError(t, err)
	assert.Equal(t, []string{"a"}, tagKeys(details))
	stored, err := store.GetPolicy(ctx, "old")
	require.NoError(t, err)
	assert.Equal(t, &document, stored)
	server.mu.RLock()
	defer server.mu.RUnlock()
	assert.Contains(t, server.entries, filerEntryKey(filer.IamConfigDirectory+"/"+IamPoliciesDirectory, "old.json"))
}

// Another server changes a policy after this one has read it and before this one writes it.
func TestPolicyDetailsNextToChangesOfAnotherServer(t *testing.T) {
	ctx := context.Background()
	read, write := testPolicyDocument("s3:GetObject", "arn:aws:s3:::b/*"), testPolicyDocument("s3:PutObject", "arn:aws:s3:::b/*")
	tag := func(key string) func(store *FilerEtcStore) error {
		return func(store *FilerEtcStore) error { return store.ChangePolicyDetails(ctx, "p", addTag(key)) }
	}
	replace := func(store *FilerEtcStore) error { return store.UpdatePolicy(ctx, "p", write) }
	put := func(store *FilerEtcStore) error { return store.PutPolicy(ctx, "p", write) }
	remove := func(store *FilerEtcStore) error { return store.DeletePolicy(ctx, "p") }
	for _, tt := range []struct {
		name            string
		change, another func(store *FilerEtcStore) error
		document        *policy_engine.PolicyDocument
		tags            []string
	}{
		{"two tags", tag("b"), tag("c"), &read, []string{"a", "c", "b"}},
		{"a document and a tag", replace, tag("c"), &write, []string{"a", "c"}},
		{"a tag and a document", tag("b"), replace, &write, []string{"a", "b"}},
		{"a document that may be new and a tag", put, tag("c"), &write, []string{"a", "c"}},
		{"a tag and a deletion", tag("b"), remove, nil, nil},
		{"a document and a deletion", replace, remove, nil, nil},
		{"a document that may be new and a deletion", put, remove, &write, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			store, server := newPolicyTestStoreWithServer(t)
			another := &FilerEtcStore{filerAddressFunc: store.filerAddressFunc, grpcDialOption: store.grpcDialOption}
			require.NoError(t, store.CreatePolicyWithDetails(ctx, "p", read, credential.PolicyDetails{Tags: []*iam_pb.UserTag{{Key: "a"}}}))
			var changed atomic.Bool
			server.mu.Lock()
			server.beforeCreate = func(string, string) error {
				if changed.CompareAndSwap(false, true) {
					assert.NoError(t, tt.another(another))
				}
				return nil
			}
			server.mu.Unlock()

			err := tt.change(store)
			stored, getErr := store.GetPolicy(ctx, "p")
			require.NoError(t, getErr)
			assert.Equal(t, tt.document, stored)
			if tt.document == nil {
				assert.ErrorIs(t, err, credential.ErrPolicyNotFound)
				return
			}
			require.NoError(t, err)
			details, err := store.GetPolicyDetails(ctx, "p")
			require.NoError(t, err)
			assert.Equal(t, tt.tags, tagKeys(details))
		})
	}
}

// A policy in the file of all policies is deleted while it gets its first tag, or another
// document. Whichever comes first, it is gone after that.
func TestPolicyDetailsNextToTheDeletionFromTheOldFile(t *testing.T) {
	ctx := context.Background()
	tag := func(store *FilerEtcStore) error { return store.ChangePolicyDetails(ctx, "old", addTag("a")) }
	replace := func(store *FilerEtcStore) error {
		return store.UpdatePolicy(ctx, "old", testPolicyDocument("s3:PutObject", "arn:aws:s3:::b/*"))
	}
	remove := func(store *FilerEtcStore) error { return store.DeletePolicy(ctx, "old") }
	for _, tt := range []struct {
		name         string
		first, other func(store *FilerEtcStore) error
		hook         func(server *policyTestFilerServer, run func(string, string) error) // where other runs inside first
	}{
		{"deleted before the new file is written", tag, remove, func(server *policyTestFilerServer, run func(string, string) error) { server.beforeCreate = run }},
		{"deleted before the new file with another document is written", replace, remove, func(server *policyTestFilerServer, run func(string, string) error) { server.beforeCreate = run }},
		{"tagged before the old file is written", remove, tag, func(server *policyTestFilerServer, run func(string, string) error) { server.beforeCreate = run }},
		{"tagged after the old file is written", remove, tag, func(server *policyTestFilerServer, run func(string, string) error) { server.beforeDelete = run }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			store, server := newPolicyTestStoreWithServer(t)
			another := &FilerEtcStore{filerAddressFunc: store.filerAddressFunc, grpcDialOption: store.grpcDialOption}
			policies := newPoliciesCollection()
			policies.Policies["old"] = testPolicyDocument("s3:GetObject", "arn:aws:s3:::b/*")
			policies.Policies["other"] = policies.Policies["old"]
			require.NoError(t, store.saveLegacyPoliciesCollection(ctx, policies))
			var ran atomic.Bool
			server.mu.Lock()
			tt.hook(server, func(string, string) error {
				if ran.CompareAndSwap(false, true) {
					if err := tt.other(another); err != nil {
						assert.ErrorIs(t, err, credential.ErrPolicyNotFound)
					}
				}
				return nil
			})
			server.mu.Unlock()

			if err := tt.first(store); err != nil {
				assert.ErrorIs(t, err, credential.ErrPolicyNotFound)
			}
			assert.True(t, ran.Load())
			names, err := store.ListPolicyNames(ctx)
			require.NoError(t, err)
			assert.Equal(t, []string{"other"}, names)
		})
	}
}

// What changeStoredPolicy finds when it looks at the file of all policies again.
func TestPolicyDetailsAfterTheNewFileIsWritten(t *testing.T) {
	ctx := context.Background()
	old, replacement := testPolicyDocument("s3:GetObject", "arn:aws:s3:::b/*"), testPolicyDocument("s3:PutObject", "arn:aws:s3:::b/*")
	failed := errors.New("no filer")
	for name, tt := range map[string]struct {
		meanwhile func(store *FilerEtcStore) error
		want      error
		document  policy_engine.PolicyDocument
		tags      []string
	}{
		"a policy created in place of the deleted one stays": {
			func(store *FilerEtcStore) error {
				if err := store.DeletePolicy(ctx, "old"); err != nil {
					return err
				}
				return store.CreatePolicyWithDetails(ctx, "old", replacement, credential.PolicyDetails{Tags: []*iam_pb.UserTag{{Key: "new"}}})
			},
			credential.ErrPolicyNotFound, replacement, []string{"new"},
		},
		"the policy is as it was if that fails": {func(*FilerEtcStore) error { return failed }, failed, old, nil},
		"a tag of another server stays if that fails": {
			func(store *FilerEtcStore) error {
				return errors.Join(store.ChangePolicyDetails(ctx, "old", addTag("b")), failed)
			},
			failed, old, []string{"a", "b"},
		},
		"a document of another server stays if that fails": {
			func(store *FilerEtcStore) error {
				return errors.Join(store.UpdatePolicy(ctx, "old", replacement), failed)
			},
			failed, replacement, []string{"a"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			store, server := newPolicyTestStoreWithServer(t)
			another := &FilerEtcStore{filerAddressFunc: store.filerAddressFunc, grpcDialOption: store.grpcDialOption}
			policies := newPoliciesCollection()
			policies.Policies["old"] = old
			require.NoError(t, store.saveLegacyPoliciesCollection(ctx, policies))
			var ran atomic.Bool
			server.mu.Lock()
			server.beforeLookup = func(_ context.Context, _, name string) error {
				server.mu.RLock()
				_, written := server.entries[filerEntryKey(filer.IamConfigDirectory+"/"+IamPoliciesDirectory, "old.json")]
				server.mu.RUnlock()
				if name == filer.IamPoliciesFile && written && ran.CompareAndSwap(false, true) {
					return tt.meanwhile(another)
				}
				return nil
			}
			server.mu.Unlock()

			assert.ErrorContains(t, store.ChangePolicyDetails(ctx, "old", addTag("a")), tt.want.Error())
			assert.True(t, ran.Load())
			document, err := store.GetPolicy(ctx, "old")
			require.NoError(t, err)
			assert.Equal(t, &tt.document, document)
			details, err := store.GetPolicyDetails(ctx, "old")
			require.NoError(t, err)
			assert.Equal(t, tt.tags, tagKeys(details))
		})
	}
}

// The client leaves while the new file is written, and another server deletes the policy.
func TestPolicyDetailsWhenTheClientLeaves(t *testing.T) {
	ctx, leave := context.WithCancel(context.Background())
	defer leave()
	store, server := newPolicyTestStoreWithServer(t)
	another := &FilerEtcStore{filerAddressFunc: store.filerAddressFunc, grpcDialOption: store.grpcDialOption}
	policies := newPoliciesCollection()
	policies.Policies["old"] = testPolicyDocument("s3:GetObject", "arn:aws:s3:::b/*")
	require.NoError(t, store.saveLegacyPoliciesCollection(ctx, policies))
	beforeWrite(server, func() {
		assert.NoError(t, another.DeletePolicy(context.Background(), "old"))
		leave()
	})

	assert.ErrorIs(t, store.ChangePolicyDetails(ctx, "old", addTag("a")), credential.ErrPolicyNotFound)
	names, err := store.ListPolicyNames(context.Background())
	require.NoError(t, err)
	assert.Empty(t, names)
}
