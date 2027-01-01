package filer_etc

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func putEntry(t *testing.T, server *policyTestFilerServer, dir, name string, content []byte) {
	t.Helper()
	_, err := server.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{
		Directory: dir,
		Entry:     &filer_pb.Entry{Name: name, Content: content},
	})
	require.NoError(t, err)
}

// A mid-rewrite identity file (empty content, as seen while a secrets tool
// truncates and rewrites the file) must fail the snapshot instead of being
// silently dropped. Silently dropping it would make a full reload install an
// incomplete identity set and deny unrelated clients mid-reload.
func TestLoadConfigurationFailsOnEmptyIdentityFile(t *testing.T) {
	ctx := context.Background()
	store, server := newPolicyTestStoreWithServer(t)

	identDir := filer.IamConfigDirectory + "/" + IamIdentitiesDirectory
	putEntry(t, server, identDir, "alice.json", []byte(`{"name":"alice","credentials":[{"accessKey":"AK","secretKey":"SK"}]}`))
	putEntry(t, server, identDir, "bob.json", []byte{}) // mid-rewrite: empty

	_, err := store.LoadConfiguration(ctx)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "bob.json")
}

// A malformed identity file (partial JSON from a mid-rewrite) must also fail
// the snapshot rather than being skipped.
func TestLoadConfigurationFailsOnMalformedIdentityFile(t *testing.T) {
	ctx := context.Background()
	store, server := newPolicyTestStoreWithServer(t)

	identDir := filer.IamConfigDirectory + "/" + IamIdentitiesDirectory
	putEntry(t, server, identDir, "alice.json", []byte(`{"name":"alice"}`))
	putEntry(t, server, identDir, "bob.json", []byte(`{"name":"bob"`)) // truncated

	_, err := store.LoadConfiguration(ctx)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "bob.json")
}

// A mid-rewrite policy file must fail the snapshot rather than be dropped.
func TestLoadManagedPoliciesFailsOnEmptyPolicyFile(t *testing.T) {
	ctx := context.Background()
	store, server := newPolicyTestStoreWithServer(t)

	polDir := filer.IamConfigDirectory + "/" + IamPoliciesDirectory
	putEntry(t, server, polDir, "good.json", []byte(`{"Version":"2012-10-17","Statement":[]}`))
	putEntry(t, server, polDir, "bad.json", []byte{}) // mid-rewrite: empty

	_, err := store.LoadManagedPolicies(ctx)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "bad.json")
}

// A non-JSON auxiliary file (README, .DS_Store, a migration backup) in an IAM
// directory must not fail the snapshot: only *.json files are IAM objects.
func TestLoadConfigurationIgnoresNonJsonAuxiliaryFiles(t *testing.T) {
	ctx := context.Background()
	store, server := newPolicyTestStoreWithServer(t)

	identDir := filer.IamConfigDirectory + "/" + IamIdentitiesDirectory
	putEntry(t, server, identDir, "alice.json", []byte(`{"name":"alice","credentials":[{"accessKey":"AK","secretKey":"SK"}]}`))
	putEntry(t, server, identDir, "README.txt", []byte(`not an identity`))
	putEntry(t, server, identDir, "alice.json.old", []byte(`{"name":"alice"}`))

	polDir := filer.IamConfigDirectory + "/" + IamPoliciesDirectory
	putEntry(t, server, polDir, "p.json", []byte(`{"Version":"2012-10-17","Statement":[]}`))
	putEntry(t, server, polDir, "notes.md", []byte(`# policies`))

	cfg, err := store.LoadConfiguration(ctx)
	require.NoError(t, err)
	require.Len(t, cfg.Identities, 1)
	assert.Equal(t, "alice", cfg.Identities[0].Name)
}

// A valid JSON file with an empty name (e.g. `{}`) would unmarshal cleanly but
// install a garbage empty-key record that can displace a real one. Reject it.
func TestLoadConfigurationFailsOnEmptyIdentityName(t *testing.T) {
	ctx := context.Background()
	store, server := newPolicyTestStoreWithServer(t)

	identDir := filer.IamConfigDirectory + "/" + IamIdentitiesDirectory
	putEntry(t, server, identDir, "alice.json", []byte(`{"name":"alice"}`))
	putEntry(t, server, identDir, "empty.json", []byte(`{}`))

	_, err := store.LoadConfiguration(ctx)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "empty.json")
}

// What a load makes of the file x.json, next to other.json and with or without a
// legacy file, and what the migration then leaves for the next load.
func TestLoadConfigurationByStateOfAnIdentityFile(t *testing.T) {
	const (
		complete = iota
		lacksX   // the others, and an UnreadableIdentitiesError that names the file
		fails
	)
	identDir := filer.IamConfigDirectory + "/" + IamIdentitiesDirectory
	chunked := []*filer_pb.FileChunk{{FileId: "1,2", Size: 9}}
	for _, tc := range []struct {
		name       string
		file       *filer_pb.Entry // nil: not listed
		goneLookup bool
		legacy     string // the identity of the legacy file
		others     string // the identity of one more file
		want       int
		identities []string
	}{
		{name: "readable", file: &filer_pb.Entry{Content: []byte(`{"name":"x"}`)}, identities: []string{"x", "other"}},
		{name: "readable, legacy copy", file: &filer_pb.Entry{Content: []byte(`{"name":"x"}`)}, legacy: "x", identities: []string{"x", "other"}},
		{name: "of another name", file: &filer_pb.Entry{Content: []byte(`{"name":"y"}`)}, identities: []string{"y", "other"}},
		{name: "of another name, legacy copy", file: &filer_pb.Entry{Content: []byte(`{"name":"y"}`)}, legacy: "y", identities: []string{"y", "other"}},
		{name: "not listed, legacy copy", legacy: "x", identities: []string{"x", "other"}},
		{name: "chunked", file: &filer_pb.Entry{Chunks: chunked}, want: lacksX, identities: []string{"other"}},
		{name: "empty", file: &filer_pb.Entry{}, want: lacksX, identities: []string{"other"}},
		{name: "cut off", file: &filer_pb.Entry{Content: []byte(`{"name":"x`)}, want: lacksX, identities: []string{"other"}},
		{name: "nameless", file: &filer_pb.Entry{Content: []byte(`{}`)}, want: lacksX, identities: []string{"other"}},
		{name: "null", file: &filer_pb.Entry{Content: []byte(`null`)}, want: lacksX, identities: []string{"other"}},
		{name: "null credential", file: &filer_pb.Entry{Content: []byte(`{"name":"x","credentials":[null]}`)}, want: lacksX, identities: []string{"other"}},
		{name: "chunked, legacy copy", file: &filer_pb.Entry{Chunks: chunked}, legacy: "x", want: fails},
		{name: "empty, legacy copy of another name", file: &filer_pb.Entry{}, legacy: "y", want: fails},
		{name: "gone", file: &filer_pb.Entry{}, goneLookup: true, identities: []string{"other"}},
		{name: "gone, legacy copy", file: &filer_pb.Entry{}, goneLookup: true, legacy: "x", identities: []string{"other"}},
		{name: "gone, user of another file", file: &filer_pb.Entry{}, goneLookup: true, others: "x", identities: []string{"other", "x"}},
		{name: "gone, another legacy user", file: &filer_pb.Entry{}, goneLookup: true, legacy: "y", identities: []string{"other", "y"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store, server := newPolicyTestStoreWithServer(t)
			putEntry(t, server, identDir, "other.json", []byte(`{"name":"other"}`))
			if tc.file != nil {
				tc.file.Name = "x.json"
				_, err := server.CreateEntry(ctx, &filer_pb.CreateEntryRequest{Directory: identDir, Entry: tc.file})
				require.NoError(t, err)
			}
			if tc.legacy != "" {
				putEntry(t, server, filer.IamConfigDirectory, IamLegacyIdentityFile, []byte(`{"identities":[{"name":"`+tc.legacy+`","actions":["Admin"]}]}`))
			}
			if tc.others != "" {
				putEntry(t, server, identDir, "a.json", []byte(`{"name":"`+tc.others+`"}`))
			}
			if tc.goneLookup {
				server.beforeLookup = func(_ context.Context, _, name string) error {
					if name == "x.json" {
						server.mu.Lock()
						defer server.mu.Unlock()
						delete(server.entries, filerEntryKey(identDir, name))
					}
					return nil
				}
			}

			// The second load sees what the migration of the first one wrote.
			for load := 1; load <= 2; load++ {
				cfg, err := store.LoadConfiguration(ctx)
				var unreadable *credential.UnreadableIdentitiesError
				switch tc.want {
				case complete:
					require.NoError(t, err)
				case lacksX:
					require.ErrorAs(t, err, &unreadable)
					assert.Equal(t, []string{"x.json"}, unreadable.Files)
				case fails:
					require.ErrorContains(t, err, "x.json")
					assert.False(t, errors.As(err, &unreadable))
					assert.True(t, storedFile(server, filer.IamConfigDirectory, IamLegacyIdentityFile))
					continue
				}
				var names []string
				for _, identity := range cfg.Identities {
					names = append(names, identity.Name)
				}
				assert.ElementsMatch(t, tc.identities, names, "load %d", load)
			}
		})
	}
}

// A user whose file cannot be read exists: it is not created over, but can be deleted.
func TestCreateUserOverAnUnreadableFile(t *testing.T) {
	ctx := context.Background()
	store, server := newPolicyTestStoreWithServer(t)
	identDir := filer.IamConfigDirectory + "/" + IamIdentitiesDirectory
	putEntry(t, server, identDir, "x.json", []byte(`{"name":"x","credentials":[null]}`))
	require.Error(t, store.CreateUser(ctx, &iam_pb.Identity{Name: "x"}))
	_, err := store.GetUser(ctx, "x")
	require.Error(t, err, "the file was replaced")
	require.Error(t, store.ChangeUser(ctx, "x", func(*iam_pb.Identity) error {
		t.Error("changed a user that cannot be read")
		return nil
	}))
	require.NoError(t, store.DeleteUser(ctx, "x"))
	require.NoError(t, store.CreateUser(ctx, &iam_pb.Identity{Name: "x"}))
}

// A filer that does not answer says nothing about the identity.
func TestLoadConfigurationFailsWhenTheFilerDoesNotAnswer(t *testing.T) {
	store, server := newPolicyTestStoreWithServer(t)

	identDir := filer.IamConfigDirectory + "/" + IamIdentitiesDirectory
	putEntry(t, server, identDir, "alice.json", []byte(`{"name":"alice"}`))
	server.contentlessListEntry[filerEntryKey(identDir, "alice.json")] = struct{}{}
	server.beforeLookup = func(_ context.Context, _, name string) error {
		if name == "alice.json" {
			return status.Error(codes.Internal, "store is down")
		}
		return nil
	}

	_, err := store.LoadConfiguration(context.Background())
	require.Error(t, err)
	var unreadable *credential.UnreadableIdentitiesError
	assert.False(t, errors.As(err, &unreadable))
}

func TestLoadConfigurationFailsOnEmptyGroupName(t *testing.T) {
	ctx := context.Background()
	store, server := newPolicyTestStoreWithServer(t)

	groupDir := filer.IamConfigDirectory + "/" + IamGroupsDirectory
	putEntry(t, server, groupDir, "empty.json", []byte(`{}`))

	_, err := store.LoadConfiguration(ctx)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "empty.json")
}

func TestLoadConfigurationFailsOnEmptyServiceAccountId(t *testing.T) {
	ctx := context.Background()
	store, server := newPolicyTestStoreWithServer(t)

	saDir := filer.IamConfigDirectory + "/" + IamServiceAccountsDirectory
	putEntry(t, server, saDir, "empty.json", []byte(`{}`))

	_, err := store.LoadConfiguration(ctx)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "empty.json")
}

// A valid full snapshot loads without error (regression guard).
func TestLoadConfigurationSucceedsOnValidFiles(t *testing.T) {
	ctx := context.Background()
	store, server := newPolicyTestStoreWithServer(t)

	identDir := filer.IamConfigDirectory + "/" + IamIdentitiesDirectory
	putEntry(t, server, identDir, "alice.json", []byte(`{"name":"alice","credentials":[{"accessKey":"AK","secretKey":"SK"}]}`))
	putEntry(t, server, identDir, "bob.json", []byte(`{"name":"bob","credentials":[{"accessKey":"BK","secretKey":"SK"}]}`))

	cfg, err := store.LoadConfiguration(ctx)
	require.NoError(t, err)
	names := make([]string, 0, len(cfg.Identities))
	for _, id := range cfg.Identities {
		names = append(names, id.Name)
	}
	assert.ElementsMatch(t, []string{"alice", "bob"}, names)
}

// changeAfterLoad runs change once, at the first filer lookup after the load
// read the legacy file, so it lands before the migration writes anything.
func changeAfterLoad(server *policyTestFilerServer, change func()) {
	var lookups atomic.Int32
	server.beforeLookup = func(context.Context, string, string) error {
		if lookups.Add(1) == 2 {
			change()
		}
		return nil
	}
}

func setEntry(server *policyTestFilerServer, dir, name string, content []byte) {
	_, _ = server.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{Directory: dir, Entry: &filer_pb.Entry{Name: name, Content: content, Attributes: &filer_pb.FuseAttributes{}}})
}

func storedIdentity(t *testing.T, server *policyTestFilerServer, name string) *iam_pb.Identity {
	t.Helper()
	server.mu.RLock()
	entry, found := server.entries[filerEntryKey(filer.IamConfigDirectory+"/"+IamIdentitiesDirectory, name+".json")]
	server.mu.RUnlock()
	if !found {
		return nil
	}
	identity := &iam_pb.Identity{}
	require.NoError(t, json.Unmarshal(entry.Content, identity))
	return identity
}

func storedFile(server *policyTestFilerServer, dir, name string) bool {
	server.mu.RLock()
	defer server.mu.RUnlock()
	_, found := server.entries[filerEntryKey(dir, name)]
	return found
}

// The legacy-file migration runs after the load read every IAM file. A
// revoke that lands in between must not be undone by the migration.
func TestMigrationKeepsChangesMadeAfterTheLoad(t *testing.T) {
	ctx := context.Background()
	identDir := filer.IamConfigDirectory + "/" + IamIdentitiesDirectory
	granted := []byte(`{"name":"anonymous","actions":["Read:b"]}`)
	revoked := []byte(`{"name":"anonymous","actions":["Read:c"]}`)
	legacy := func(identities string) []byte { return []byte(`{"identities":[` + identities + `]}`) }

	t.Run("rewritten identity file", func(t *testing.T) {
		store, server := newPolicyTestStoreWithServer(t)
		setEntry(server, filer.IamConfigDirectory, IamLegacyIdentityFile, legacy(string(granted)))
		setEntry(server, identDir, "anonymous.json", granted)
		changeAfterLoad(server, func() { setEntry(server, identDir, "anonymous.json", revoked) })

		_, err := store.LoadConfiguration(ctx)
		require.NoError(t, err)
		assert.Equal(t, []string{"Read:c"}, storedIdentity(t, server, "anonymous").GetActions())
		assert.True(t, storedFile(server, filer.IamConfigDirectory, IamLegacyIdentityOldFile))
	})

	t.Run("removed identity file", func(t *testing.T) {
		store, server := newPolicyTestStoreWithServer(t)
		setEntry(server, filer.IamConfigDirectory, IamLegacyIdentityFile, legacy(`{"name":"alice"}`))
		setEntry(server, identDir, "bob.json", []byte(`{"name":"bob"}`))
		changeAfterLoad(server, func() {
			_, _ = server.DeleteEntry(ctx, &filer_pb.DeleteEntryRequest{Directory: identDir, Name: "bob.json"})
		})

		_, err := store.LoadConfiguration(ctx)
		require.NoError(t, err)
		assert.Nil(t, storedIdentity(t, server, "bob"))
		assert.NotNil(t, storedIdentity(t, server, "alice"))
	})

	t.Run("removed identity file also in the legacy file", func(t *testing.T) {
		store, server := newPolicyTestStoreWithServer(t)
		setEntry(server, filer.IamConfigDirectory, IamLegacyIdentityFile, legacy(`{"name":"alice"},{"name":"bob","actions":["Read:b"]}`))
		setEntry(server, identDir, "bob.json", []byte(`{"name":"bob","actions":["Read:b"]}`))
		changeAfterLoad(server, func() {
			_, _ = server.DeleteEntry(ctx, &filer_pb.DeleteEntryRequest{Directory: identDir, Name: "bob.json"})
		})

		_, err := store.LoadConfiguration(ctx)
		require.NoError(t, err)
		assert.Nil(t, storedIdentity(t, server, "bob"))
		assert.NotNil(t, storedIdentity(t, server, "alice"))
	})

	t.Run("rewritten legacy file", func(t *testing.T) {
		store, server := newPolicyTestStoreWithServer(t)
		setEntry(server, filer.IamConfigDirectory, IamLegacyIdentityFile, legacy(string(granted)))
		changeAfterLoad(server, func() {
			setEntry(server, filer.IamConfigDirectory, IamLegacyIdentityFile, legacy(string(revoked)))
		})

		_, err := store.LoadConfiguration(ctx)
		require.NoError(t, err)
		if identity := storedIdentity(t, server, "anonymous"); identity != nil {
			assert.Equal(t, []string{"Read:c"}, identity.GetActions())
		}

		s3cfg, err := store.LoadConfiguration(ctx)
		require.NoError(t, err)
		require.Len(t, s3cfg.Identities, 1)
		assert.Equal(t, []string{"Read:c"}, s3cfg.Identities[0].GetActions())
		assert.Equal(t, []string{"Read:c"}, storedIdentity(t, server, "anonymous").GetActions())
		assert.False(t, storedFile(server, filer.IamConfigDirectory, IamLegacyIdentityFile))
		assert.True(t, storedFile(server, filer.IamConfigDirectory, IamLegacyIdentityOldFile))
	})
}

// An entry the migration cannot write must not leave the groups after it only in
// the legacy file, where a group update cannot find them.
func TestMigrationWritesTheEntriesAfterOneItCannotWrite(t *testing.T) {
	ctx := context.Background()
	store, server := newPolicyTestStoreWithServer(t)
	setEntry(server, filer.IamConfigDirectory, IamLegacyIdentityFile, []byte(`{"identities":[{"name":"alice"}],"serviceAccounts":[{"id":"sa-legacy","parentUser":"alice"}],"groups":[{"name":"devs","members":["alice"]}]}`))
	legacyKey := filerEntryKey(filer.IamConfigDirectory, IamLegacyIdentityFile)
	server.entries[legacyKey].Attributes = &filer_pb.FuseAttributes{FileMode: 0600, Uid: 1000, Gid: 1000}

	_, err := store.LoadConfiguration(ctx)
	require.NoError(t, err)
	assert.NotNil(t, storedIdentity(t, server, "alice"))
	require.NoError(t, store.UpdateGroup(ctx, &iam_pb.Group{Name: "devs"}))
	require.True(t, storedFile(server, filer.IamConfigDirectory, IamLegacyIdentityFile))
	attrs := server.entries[legacyKey].Attributes
	assert.Equal(t, []uint32{0600, 1000, 1000}, []uint32{attrs.FileMode, attrs.Uid, attrs.Gid})
}

// While an entry it cannot write keeps the legacy file, the records it did write must not
// come back from that file once they are deleted.
func TestPartialMigrationKeepsDeletedRecordsDeleted(t *testing.T) {
	ctx := context.Background()
	store, server := newPolicyTestStoreWithServer(t)
	setEntry(server, filer.IamConfigDirectory, IamLegacyIdentityFile, []byte(`{"identities":[{"name":"alice"},{"name":"bob"}],"serviceAccounts":[{"id":"sa-legacy","parentUser":"alice"}],"groups":[{"name":"devs","members":["alice"]}]}`))

	_, err := store.LoadConfiguration(ctx)
	require.NoError(t, err)
	require.NoError(t, store.DeleteGroup(ctx, "devs"))
	require.NoError(t, store.DeleteUser(ctx, "bob"))

	cfg, err := store.LoadConfiguration(ctx)
	require.NoError(t, err)
	assert.Empty(t, cfg.Groups)
	require.Len(t, cfg.Identities, 1)
	assert.Equal(t, "alice", cfg.Identities[0].Name)
	require.Len(t, cfg.ServiceAccounts, 1)
	assert.Equal(t, "sa-legacy", cfg.ServiceAccounts[0].Id)
	assert.False(t, storedFile(server, filer.IamConfigDirectory+"/"+IamGroupsDirectory, "devs.json"))
	assert.Nil(t, storedIdentity(t, server, "bob"))
	assert.True(t, storedFile(server, filer.IamConfigDirectory, IamLegacyIdentityFile))
}

// A loader whose migration stopped partway must not bring the legacy file back after
// another loader finished the migration and the record was deleted since.
func TestPartialMigrationLeavesAFinishedMigrationAlone(t *testing.T) {
	ctx := context.Background()
	store, server := newPolicyTestStoreWithServer(t)
	setEntry(server, filer.IamConfigDirectory, IamLegacyIdentityFile, []byte(`{"identities":[{"name":"alice"},{"name":"bob"}]}`))
	var finished atomic.Bool
	server.beforeCreate = func(dir, name string) error {
		if name != "bob.json" || !finished.CompareAndSwap(false, true) {
			return nil
		}
		_, err := server.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{
			OldDirectory: filer.IamConfigDirectory, OldName: IamLegacyIdentityFile,
			NewDirectory: filer.IamConfigDirectory, NewName: IamLegacyIdentityOldFile,
		})
		assert.NoError(t, err)
		return status.Error(codes.Internal, "write failed")
	}

	_, err := store.LoadConfiguration(ctx)
	require.NoError(t, err)
	assert.False(t, storedFile(server, filer.IamConfigDirectory, IamLegacyIdentityFile))

	cfg, err := store.LoadConfiguration(ctx)
	require.NoError(t, err)
	require.Len(t, cfg.Identities, 1)
	assert.Equal(t, "alice", cfg.Identities[0].Name)
}

func TestFailedRenameKeepsTheUser(t *testing.T) {
	ctx := context.Background()
	store, server := newPolicyTestStoreWithServer(t)
	setEntry(server, filer.IamConfigDirectory+"/"+IamIdentitiesDirectory, "alice.json", []byte(`{"name":"alice","credentials":[{"accessKey":"AK","secretKey":"SK"}]}`))
	server.beforeCreate = func(string, string) error { return status.Error(codes.Unavailable, "filer is restarting") }

	identity, err := store.GetUser(ctx, "alice")
	require.NoError(t, err)
	identity.Name = "bob"
	require.Error(t, store.UpdateUser(ctx, "alice", identity))
	assert.NotNil(t, storedIdentity(t, server, "alice"))
}

func TestRenameThatCannotRemoveTheOldRecord(t *testing.T) {
	ctx := context.Background()
	identDir := filer.IamConfigDirectory + "/" + IamIdentitiesDirectory
	unavailable := status.Error(codes.Unavailable, "filer is restarting")
	rename := func(t *testing.T, beforeDelete func(server *policyTestFilerServer, name string) error) (*policyTestFilerServer, error) {
		store, server := newPolicyTestStoreWithServer(t)
		setEntry(server, identDir, "alice.json", []byte(`{"name":"alice"}`))
		server.beforeDelete = func(_, name string) error { return beforeDelete(server, name) }
		return server, store.UpdateUser(ctx, "alice", &iam_pb.Identity{Name: "bob"})
	}
	remove := func(server *policyTestFilerServer, name string) {
		server.mu.Lock()
		defer server.mu.Unlock()
		delete(server.entries, filerEntryKey(identDir, name))
	}

	t.Run("the new record is taken back", func(t *testing.T) {
		server, err := rename(t, func(_ *policyTestFilerServer, name string) error {
			if name == "alice.json" {
				return unavailable
			}
			return nil
		})
		require.Error(t, err)
		assert.NotNil(t, storedIdentity(t, server, "alice"))
		assert.Nil(t, storedIdentity(t, server, "bob"))
	})

	for _, when := range []string{"alice.json", "bob.json"} {
		t.Run("another user has the new name before the delete of "+when, func(t *testing.T) {
			server, err := rename(t, func(server *policyTestFilerServer, name string) error {
				if name == when {
					setEntry(server, identDir, "bob.json", []byte(`{"name":"bob","actions":["Read:b"]}`))
				}
				if name == "alice.json" {
					return unavailable
				}
				return nil
			})
			require.Error(t, err)
			assert.NotNil(t, storedIdentity(t, server, "alice"))
			assert.Equal(t, []string{"Read:b"}, storedIdentity(t, server, "bob").GetActions())
		})
	}

	t.Run("another server saves the same record under the new name", func(t *testing.T) {
		server, err := rename(t, func(server *policyTestFilerServer, name string) error {
			if name != "alice.json" {
				return nil
			}
			server.mu.Lock()
			defer server.mu.Unlock()
			server.entries[filerEntryKey(identDir, "bob.json")].Attributes.MtimeNs++
			return unavailable
		})
		require.Error(t, err)
		assert.NotNil(t, storedIdentity(t, server, "bob"))
	})

	t.Run("the request removed it and its answer was lost", func(t *testing.T) {
		server, err := rename(t, func(server *policyTestFilerServer, name string) error {
			remove(server, name)
			return unavailable
		})
		require.NoError(t, err)
		assert.Nil(t, storedIdentity(t, server, "alice"))
		assert.NotNil(t, storedIdentity(t, server, "bob"))
	})

	t.Run("another server deletes the user meanwhile", func(t *testing.T) {
		store, server := newPolicyTestStoreWithServer(t)
		setEntry(server, identDir, "alice.json", []byte(`{"name":"alice"}`))
		beforeWrite(server, func() { remove(server, "alice.json") })
		require.ErrorIs(t, store.UpdateUser(ctx, "alice", &iam_pb.Identity{Name: "bob"}), credential.ErrUserNotFound)
		assert.Nil(t, storedIdentity(t, server, "bob"))
	})
}

func TestRenameWhoseCreateLostItsAnswer(t *testing.T) {
	ctx := context.Background()
	store, server := newPolicyTestStoreWithServer(t)
	require.NoError(t, store.CreateUser(ctx, &iam_pb.Identity{Name: "alice", Actions: []string{"Read:a"}}))
	server.afterCreate = func(string, string) error { return status.Error(codes.Unavailable, "filer is restarting") }

	require.NoError(t, store.UpdateUser(ctx, "alice", &iam_pb.Identity{Name: "bob", Actions: []string{"Read:a"}}))
	assert.Nil(t, storedIdentity(t, server, "alice"))
	assert.Equal(t, []string{"Read:a"}, storedIdentity(t, server, "bob").GetActions())
}

func TestRenameKeepsAUserOfTheNewName(t *testing.T) {
	ctx := context.Background()
	store, server := newPolicyTestStoreWithServer(t)
	for _, name := range []string{"alice", "bob"} {
		require.NoError(t, store.CreateUser(ctx, &iam_pb.Identity{Name: name, Actions: []string{"Read:" + name}}))
	}
	require.ErrorIs(t, store.UpdateUser(ctx, "alice", &iam_pb.Identity{Name: "bob"}), credential.ErrUserAlreadyExists)
	assert.NotNil(t, storedIdentity(t, server, "alice"))
	assert.Equal(t, []string{"Read:bob"}, storedIdentity(t, server, "bob").GetActions())
}
