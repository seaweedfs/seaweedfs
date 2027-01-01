// Package store_test has the tests that every credential store passes.
package store_test

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// fill sets every field of a message, also one that is new.
func fill(t *testing.T, message protoreflect.Message, value string) {
	fields := message.Descriptor().Fields()
	for i := range fields.Len() {
		field := fields.Get(i)
		name := fmt.Sprint(value, "-", field.Name())
		switch {
		case field.IsList() && field.Kind() == protoreflect.MessageKind:
			for n := range 2 {
				fill(t, message.Mutable(field).List().AppendMutable().Message(), fmt.Sprint(name, n))
			}
		case field.IsList() && field.Kind() == protoreflect.StringKind:
			for n := range 2 {
				message.Mutable(field).List().Append(protoreflect.ValueOfString(fmt.Sprint(name, n)))
			}
		case field.IsList() || field.IsMap():
			require.Failf(t, "no value for the field", "%s", field.FullName())
		case field.Kind() == protoreflect.MessageKind:
			fill(t, message.Mutable(field).Message(), name)
		case field.Kind() == protoreflect.StringKind:
			message.Set(field, protoreflect.ValueOfString(name))
		case field.Kind() == protoreflect.BoolKind:
			message.Set(field, protoreflect.ValueOfBool(true))
		case field.Kind() == protoreflect.Int64Kind:
			message.Set(field, protoreflect.ValueOfInt64(int64(1700000000+i)))
		default:
			require.Failf(t, "no value for the field", "%s", field.FullName())
		}
	}
}

func fullPolicy(t *testing.T, bucket string) policy_engine.PolicyDocument {
	var document policy_engine.PolicyDocument
	require.NoError(t, json.Unmarshal([]byte(`{"Version": "2012-10-17", "Id": "all", "Statement": [{
		"Sid": "one", "Effect": "Deny", "Principal": {"AWS": ["alice", "bob"]}, "NotPrincipal": {"AWS": "carol"},
		"Action": ["s3:GetObject", "s3:PutObject"], "Resource": "arn:aws:s3:::`+bucket+`/*", "NotResource": ["arn:aws:s3:::`+bucket+`/<a>&"],
		"Condition": {"IpAddress": {"aws:SourceIp": ["10.0.0.0/8", "::1/128"]}}}, {"Effect": "Allow", "Action": "s3:*", "Resource": "*"}]}`), &document))
	for _, value := range []reflect.Value{reflect.ValueOf(document), reflect.ValueOf(document.Statement[0])} {
		for i := range value.NumField() {
			require.False(t, value.Field(i).IsZero(), "no value for the field %s", value.Type().Field(i).Name)
		}
	}
	return document
}

func same(t *testing.T, step string, want, got proto.Message) {
	t.Helper()
	if !proto.Equal(want, got) {
		assert.Equal(t, prototext.Format(want), prototext.Format(got), step)
	}
}

func samePolicy(t *testing.T, step string, want policy_engine.PolicyDocument, got *policy_engine.PolicyDocument) {
	t.Helper()
	require.NotNil(t, got, step)
	wantJSON, err := json.Marshal(want)
	require.NoError(t, err)
	gotJSON, err := json.Marshal(got)
	require.NoError(t, err)
	assert.JSONEq(t, string(wantJSON), string(gotJSON), step)
}

// TestKeepsAllFields checks that an empty store gives back users, keys, service accounts, groups
// and policies with every field as it was written, whichever way they are written and read.
func TestKeepsAllFields(t *testing.T, store credential.CredentialStore) {
	ctx := context.Background()
	const accountId = "sa:alice:1"

	newAccount := func(value string) *iam_pb.ServiceAccount {
		account := &iam_pb.ServiceAccount{}
		fill(t, account.ProtoReflect(), value)
		account.Id, account.ParentUser = accountId, "alice"
		return account
	}
	newUser := func(name, value string) *iam_pb.Identity {
		user := &iam_pb.Identity{}
		fill(t, user.ProtoReflect(), value)
		user.Name, user.ServiceAccountIds = name, []string{accountId}
		user.IsStatic = false // says that the user is one of the config file, which no store has
		return user
	}
	newGroup := func(value string) *iam_pb.Group {
		group := &iam_pb.Group{}
		fill(t, group.ProtoReflect(), value)
		group.Name = "ops"
		return group
	}

	var user *iam_pb.Identity
	var account *iam_pb.ServiceAccount
	var group *iam_pb.Group
	checkUser := func(step string) {
		t.Helper()
		got, err := store.GetUser(ctx, user.Name)
		require.NoError(t, err, step)
		same(t, step, user, got)
		got, err = store.GetUserByAccessKey(ctx, user.Credentials[0].AccessKey)
		require.NoError(t, err, step)
		same(t, step+", by key", user, got)
	}
	checkAccount := func(step string) {
		t.Helper()
		got, err := store.GetServiceAccount(ctx, accountId)
		require.NoError(t, err, step)
		same(t, step, account, got)
		got, err = store.GetServiceAccountByAccessKey(ctx, account.Credential.AccessKey)
		require.NoError(t, err, step)
		same(t, step+", by key", account, got)
		all, err := store.ListServiceAccounts(ctx)
		require.NoError(t, err, step)
		require.Len(t, all, 1, step)
		same(t, step+", listed", account, all[0])
	}
	checkGroup := func(step string) {
		t.Helper()
		got, err := store.GetGroup(ctx, group.Name)
		require.NoError(t, err, step)
		same(t, step, group, got)
	}
	checkAll := func(step string) *iam_pb.S3ApiConfiguration {
		t.Helper()
		checkAccount(step)
		checkUser(step)
		checkGroup(step)
		config, err := store.LoadConfiguration(ctx)
		require.NoError(t, err, step)
		require.Len(t, config.Identities, 1, step)
		same(t, step+", loaded", user, config.Identities[0])
		require.Len(t, config.ServiceAccounts, 1, step)
		same(t, step+", loaded", account, config.ServiceAccounts[0])
		require.Len(t, config.Groups, 1, step)
		same(t, step+", loaded", group, config.Groups[0])
		return config
	}

	// A store keeps nothing that belongs to its caller, who goes on to change it.
	account = newAccount("v1")
	require.NoError(t, store.CreateServiceAccount(ctx, proto.Clone(account).(*iam_pb.ServiceAccount)))
	user = newUser("alice", "v1")
	require.NoError(t, store.CreateUser(ctx, proto.Clone(user).(*iam_pb.Identity)))
	group = newGroup("v1")
	require.NoError(t, store.CreateGroup(ctx, proto.Clone(group).(*iam_pb.Group)))
	checkAll("create")

	account, user, group = newAccount("v2"), newUser("alice", "v2"), newGroup("v2")
	require.NoError(t, store.UpdateServiceAccount(ctx, accountId, account))
	require.NoError(t, store.UpdateUser(ctx, "alice", user))
	require.NoError(t, store.UpdateGroup(ctx, group))
	checkAll("update")
	wanted := proto.Clone(account).(*iam_pb.ServiceAccount)
	account.Disabled, account.Credential.Status = false, ""
	read, err := store.GetServiceAccount(ctx, accountId)
	require.NoError(t, err)
	read.Actions[0] = "changed by a reader"
	account = wanted
	checkAccount("changed by a caller")

	key := &iam_pb.Credential{}
	fill(t, key.ProtoReflect(), "v3")
	user.Credentials = append(user.Credentials, key)
	require.NoError(t, store.CreateAccessKey(ctx, "alice", proto.Clone(key).(*iam_pb.Credential)))
	checkUser("a new key")
	require.NoError(t, store.DeleteAccessKey(ctx, "alice", user.Credentials[1].AccessKey))
	user.Credentials = append(user.Credentials[:1:1], key)
	checkUser("a deleted key")

	policies := map[string]policy_engine.PolicyDocument{"read": fullPolicy(t, "b1"), "write": fullPolicy(t, "b2")}
	for name, document := range policies {
		require.NoError(t, store.PutPolicy(ctx, name, document))
	}
	require.NoError(t, store.AttachUserPolicy(ctx, "alice", "read"))
	user.PolicyNames = append(user.PolicyNames, "read")
	checkUser("an attached policy")
	require.NoError(t, store.DetachUserPolicy(ctx, "alice", user.PolicyNames[0]))
	user.PolicyNames = user.PolicyNames[1:]
	checkUser("a detached policy")

	details := credential.PolicyDetails{Description: "reads", Tags: []*iam_pb.UserTag{{Key: "team", Value: "storage"}}}
	require.NoError(t, store.(credential.PolicyDetailsStore).ChangePolicyDetails(ctx, "read", func(stored *credential.PolicyDetails) error {
		*stored = details
		return nil
	}))
	inline := store.(interface {
		credential.InlinePolicyStore
		credential.GroupInlinePolicyStore
	})
	require.NoError(t, inline.PutUserInlinePolicy(ctx, "alice", "inline", policies["read"]))
	require.NoError(t, inline.PutGroupInlinePolicy(ctx, "ops", "inline", policies["write"]))
	checkPolicies := func(step string) {
		t.Helper()
		all, err := store.GetPolicies(ctx)
		require.NoError(t, err, step)
		assert.Len(t, all, len(policies), step)
		for name, document := range policies {
			got, err := store.GetPolicy(ctx, name)
			require.NoError(t, err, step)
			samePolicy(t, step, document, got)
			loaded := all[name]
			samePolicy(t, step, document, &loaded)
		}
		gotDetails, err := store.(credential.PolicyDetailsStore).GetPolicyDetails(ctx, "read")
		require.NoError(t, err, step)
		assert.Equal(t, details.Description, gotDetails.Description, step)
		require.Len(t, gotDetails.Tags, 1, step)
		same(t, step, details.Tags[0], gotDetails.Tags[0])
		got, err := inline.GetUserInlinePolicy(ctx, user.Name, "inline")
		require.NoError(t, err, step)
		samePolicy(t, step+", user", policies["read"], got)
		got, err = inline.GetGroupInlinePolicy(ctx, "ops", "inline")
		require.NoError(t, err, step)
		samePolicy(t, step+", group", policies["write"], got)
	}
	checkPolicies("policies")

	// The whole configuration is saved as it was read, and then with other records.
	config := checkAll("before the save")
	require.NoError(t, store.SaveConfiguration(ctx, config))
	checkAll("save")
	checkPolicies("save")
	account, user, group = newAccount("v4"), newUser("alice", "v4"), newGroup("v4")
	config.ServiceAccounts, config.Identities, config.Groups = []*iam_pb.ServiceAccount{account}, []*iam_pb.Identity{user}, []*iam_pb.Group{group}
	require.NoError(t, store.SaveConfiguration(ctx, config))
	checkAll("save of other records")
	checkPolicies("save of other records")

	if renamer, ok := store.(credential.UserRenamer); ok {
		account.ParentUser = "bob"
		require.NoError(t, store.UpdateServiceAccount(ctx, accountId, account))
		require.NoError(t, renamer.RenameUser(ctx, "alice", "bob"))
		user.Name = "bob"
		checkAll("rename")
		checkPolicies("rename")
	}

	config.ServiceAccounts, config.Groups = nil, nil
	user.ServiceAccountIds = nil
	require.NoError(t, store.SaveConfiguration(ctx, config))
	config, err = store.LoadConfiguration(ctx)
	require.NoError(t, err)
	assert.Empty(t, config.ServiceAccounts, "removed")
	assert.Empty(t, config.Groups, "removed")
}
