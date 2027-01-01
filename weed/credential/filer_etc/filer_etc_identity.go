package filer_etc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	IamIdentitiesDirectory      = "identities"
	IamServiceAccountsDirectory = "service_accounts"
	IamLegacyIdentityFile       = "identity.json"
	IamLegacyIdentityOldFile    = "identity.json.old"
)

// parseIdentity reads the file of an identity. Nothing that goes through the
// credentials of one expects a null there.
func parseIdentity(content []byte) (*iam_pb.Identity, error) {
	identity := &iam_pb.Identity{}
	if err := json.Unmarshal(content, identity); err != nil {
		return nil, err
	}
	if slices.Contains(identity.Credentials, nil) {
		return nil, errors.New("a credential is null")
	}
	return identity, nil
}

func (store *FilerEtcStore) LoadConfiguration(ctx context.Context) (*iam_pb.S3ApiConfiguration, error) {
	s3cfg := &iam_pb.S3ApiConfiguration{}

	// 1. Load from legacy single file (low priority)
	content, foundLegacy, err := store.readInsideFiler(ctx, filer.IamConfigDirectory, IamLegacyIdentityFile)
	if err != nil {
		return s3cfg, err
	}
	if foundLegacy && len(content) > 0 {
		if err := filer.ParseS3ConfigurationFromBytes(content, s3cfg); err != nil {
			glog.Errorf("Failed to parse legacy IAM configuration: %v", err)
			return s3cfg, err
		}
	}

	fromLegacy := map[any]bool{}
	for _, identity := range s3cfg.Identities {
		fromLegacy[identity] = true
	}
	for _, sa := range s3cfg.ServiceAccounts {
		fromLegacy[sa] = true
	}
	for _, g := range s3cfg.Groups {
		fromLegacy[g] = true
	}

	// 2. Load from multi-file structure (high priority, overrides legacy details)
	hasLegacyIdentities := len(s3cfg.Identities) > 0
	gone, err := store.loadFromMultiFile(ctx, s3cfg)
	var unreadable *credential.UnreadableIdentitiesError
	if err != nil && !errors.As(err, &unreadable) {
		return s3cfg, err
	}
	if unreadable != nil && hasLegacyIdentities {
		// Any legacy identity may be an older copy of what the file has.
		return s3cfg, fmt.Errorf("%s may have older copies: %v", IamLegacyIdentityFile, err)
	}
	incomplete := err
	// The legacy copy of a deleted user does not come back.
	s3cfg.Identities = slices.DeleteFunc(s3cfg.Identities, func(identity *iam_pb.Identity) bool {
		return fromLegacy[identity] && slices.Contains(gone, identity.Name)
	})

	// 3. Load service accounts
	if err := store.loadServiceAccountsFromMultiFile(ctx, s3cfg); err != nil {
		return s3cfg, fmt.Errorf("failed to load service accounts: %w", err)
	}

	// 3b. Load groups
	if err := store.loadGroupsFromMultiFile(ctx, s3cfg); err != nil {
		return s3cfg, fmt.Errorf("failed to load groups: %w", err)
	}

	// 4. Perform migration if we loaded legacy config
	// This ensures that all identities (including legacy ones) are written to individual files
	// and the legacy file is renamed.
	if foundLegacy {
		loaded := map[string]bool{}
		for _, name := range gone {
			loaded[IamIdentitiesDirectory+"/"+name] = true
		}
		for _, identity := range s3cfg.Identities {
			if !fromLegacy[identity] {
				loaded[IamIdentitiesDirectory+"/"+identity.Name] = true
			}
		}
		for _, sa := range s3cfg.ServiceAccounts {
			if !fromLegacy[sa] {
				loaded[IamServiceAccountsDirectory+"/"+sa.Id] = true
			}
		}
		for _, g := range s3cfg.Groups {
			if !fromLegacy[g] {
				loaded[IamGroupsDirectory+"/"+g.Name] = true
			}
		}
		if err := store.migrateToMultiFile(ctx, content, loaded); err != nil {
			glog.Errorf("Failed to migrate IAM configuration to multi-file layout: %v", err)
		}
	}

	return s3cfg, incomplete
}

// loadFromMultiFile goes on after a file that cannot be read as an identity, and
// then returns an UnreadableIdentitiesError. gone has the users whose files were
// deleted since the listing.
func (store *FilerEtcStore) loadFromMultiFile(ctx context.Context, s3cfg *iam_pb.S3ApiConfiguration) (gone []string, err error) {
	var unreadable []string
	var errs []error

	// Helper to find existing identity index
	findIdentity := func(name string) int {
		for i, identity := range s3cfg.Identities {
			if identity.Name == name {
				return i
			}
		}
		return -1
	}

	// 1. List identities
	err = store.withFilerClient(func(client filer_pb.SeaweedFilerClient) error {
		dir := filer.IamConfigDirectory + "/" + IamIdentitiesDirectory
		entries, err := listEntries(ctx, client, dir)
		if err != nil {
			if err == filer_pb.ErrNotFound {
				// If directory doesn't exist, it's not multi-file yet
				return nil
			}
			return err
		}

		for _, entry := range entries {
			if entry.IsDirectory {
				continue
			}
			if !strings.HasSuffix(entry.Name, ".json") {
				continue
			}

			content := entry.Content
			var err error
			if len(content) == 0 {
				content, err = filer.ReadInsideFiler(ctx, client, dir, entry.Name)
				if errors.Is(err, filer_pb.ErrNotFound) {
					gone = append(gone, strings.TrimSuffix(entry.Name, ".json"))
					continue
				}
				if err != nil && !errors.Is(err, filer.ErrDataInChunks) {
					return fmt.Errorf("failed to read identity file %s: %w", entry.Name, err)
				}
			}

			var identity *iam_pb.Identity
			if err != nil {
				err = fmt.Errorf("failed to read identity file %s: %w", entry.Name, err)
			} else if len(content) == 0 {
				err = fmt.Errorf("identity file %s is empty", entry.Name)
			} else if identity, err = parseIdentity(content); err != nil {
				err = fmt.Errorf("failed to unmarshal identity %s: %w", entry.Name, err)
			} else if identity.Name == "" {
				err = fmt.Errorf("identity file %s has empty name", entry.Name)
			}
			if err != nil {
				unreadable = append(unreadable, entry.Name)
				errs = append(errs, err)
				continue
			}

			// Merge logic: Overwrite existing or Append
			idx := findIdentity(identity.Name)
			if idx != -1 {
				s3cfg.Identities[idx] = identity
			} else {
				s3cfg.Identities = append(s3cfg.Identities, identity)
			}
		}
		return nil
	})

	if err != nil {
		return gone, err
	}
	if len(errs) > 0 {
		return gone, &credential.UnreadableIdentitiesError{Files: unreadable, Err: errors.Join(errs...)}
	}
	return gone, nil
}

func (store *FilerEtcStore) migrateToMultiFile(ctx context.Context, legacyContent []byte, loaded map[string]bool) error {
	var legacyEntry *filer_pb.Entry
	if err := store.withFilerClient(func(client filer_pb.SeaweedFilerClient) error {
		resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{
			Directory: filer.IamConfigDirectory,
			Name:      IamLegacyIdentityFile,
		})
		if errors.Is(err, filer_pb.ErrNotFound) {
			return nil
		}
		if err == nil {
			legacyEntry = resp.Entry
		}
		return err
	}); err != nil {
		return err
	}
	if legacyEntry == nil || !bytes.Equal(legacyEntry.Content, legacyContent) ||
		len(legacyEntry.Content) == 0 && len(legacyEntry.GetChunks()) > 0 {
		glog.V(0).Infof("%s changed during the IAM load, migrating it at the next load", IamLegacyIdentityFile)
		return nil
	}
	legacy := &iam_pb.S3ApiConfiguration{}
	if err := filer.ParseS3ConfigurationFromBytes(legacyEntry.Content, legacy); err != nil {
		return err
	}

	glog.Infof("Migrating IAM configuration to multi-file layout...")

	// A per-entry file is newer than the legacy copy, and may have been
	// rewritten or removed after this load read it: never write it back.
	createIfAbsent := func(subDir, name string, v any) error {
		if loaded[subDir+"/"+name] {
			return nil
		}
		return store.createIfAbsent(ctx, subDir, name, v)
	}
	// An entry that fails keeps the legacy file in place, but not the entries after it.
	remaining := proto.Clone(legacy).(*iam_pb.S3ApiConfiguration)
	remaining.Identities, remaining.ServiceAccounts, remaining.Groups = nil, nil, nil
	var errs []error
	failed := func(err error) bool {
		errs = append(errs, err)
		return err != nil
	}
	// A name that is no file name was never read back once migrated. It stays in the renamed file.
	unusable := func(name string) bool {
		err := checkFileName(name)
		if err != nil {
			glog.Errorf("left out of the IAM migration: %v", err)
		}
		return err != nil
	}
	for _, identity := range legacy.Identities {
		if unusable(identity.Name) {
			remaining.Identities = append(remaining.Identities, identity)
			continue
		}
		if failed(createIfAbsent(IamIdentitiesDirectory, identity.Name, identity)) {
			remaining.Identities = append(remaining.Identities, identity)
		}
	}
	for _, sa := range legacy.ServiceAccounts {
		err := validateServiceAccountId(sa.Id)
		if err == nil {
			err = createIfAbsent(IamServiceAccountsDirectory, sa.Id, sa)
		}
		if failed(err) {
			remaining.ServiceAccounts = append(remaining.ServiceAccounts, sa)
		}
	}
	for _, g := range legacy.Groups {
		g.Name = strings.TrimSpace(g.Name)
		if g.Name != "" && unusable(g.Name) {
			remaining.Groups = append(remaining.Groups, g)
			continue
		}
		err := fmt.Errorf("group name is required")
		if g.Name != "" {
			err = createIfAbsent(IamGroupsDirectory, g.Name, g)
		}
		if failed(err) {
			remaining.Groups = append(remaining.Groups, g)
		}
	}
	if err := errors.Join(errs...); err != nil {
		if len(remaining.Identities)+len(remaining.ServiceAccounts)+len(remaining.Groups) ==
			len(legacy.Identities)+len(legacy.ServiceAccounts)+len(legacy.Groups) {
			return err
		}
		// The written entries now have their own files: left here too, the next load would
		// read back one that was deleted since. Another loader may have finished the
		// migration meanwhile, so the rewrite applies only to the file this one read.
		var buf bytes.Buffer
		if writeErr := filer.ProtoToText(&buf, remaining); writeErr != nil {
			return errors.Join(err, writeErr)
		}
		entry := proto.Clone(legacyEntry).(*filer_pb.Entry)
		filer.SetInlineContent(entry, buf.Bytes(), util.Md5(buf.Bytes()))
		return errors.Join(err, store.withFilerClient(func(client filer_pb.SeaweedFilerClient) error {
			return filer_pb.CreateEntry(ctx, client, &filer_pb.CreateEntryRequest{
				Directory: filer.IamConfigDirectory,
				Entry:     entry,
				Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
					Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: legacyEntry,
				}}},
			})
		}))
	}

	// 4. Rename legacy file
	return store.withFilerClient(func(client filer_pb.SeaweedFilerClient) error {
		_, err := client.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{
			OldDirectory: filer.IamConfigDirectory,
			OldName:      IamLegacyIdentityFile,
			NewDirectory: filer.IamConfigDirectory,
			NewName:      IamLegacyIdentityOldFile,
		})
		return err
	})
}

func (store *FilerEtcStore) SaveConfiguration(ctx context.Context, config *iam_pb.S3ApiConfiguration) error {
	for _, identity := range config.Identities {
		if err := checkFileName(identity.Name); err != nil {
			return err
		}
	}
	for _, g := range config.Groups {
		if err := checkFileName(g.Name); err != nil {
			return err
		}
	}

	// 1. Save all identities
	for _, identity := range config.Identities {
		if err := store.saveIdentity(ctx, identity); err != nil {
			return err
		}
	}

	// 2. Save all service accounts
	for _, sa := range config.ServiceAccounts {
		if err := store.saveServiceAccount(ctx, sa); err != nil {
			return err
		}
	}

	// 2b. Save all groups
	for _, g := range config.Groups {
		if err := store.saveGroup(ctx, g); err != nil {
			return err
		}
	}

	// 3. Cleanup removed identities (Full Sync)
	if err := store.withFilerClient(func(client filer_pb.SeaweedFilerClient) error {
		dir := filer.IamConfigDirectory + "/" + IamIdentitiesDirectory
		entries, err := listEntries(ctx, client, dir)
		if err != nil {
			if err == filer_pb.ErrNotFound {
				return nil
			}
			return err
		}

		validNames := make(map[string]bool)
		for _, id := range config.Identities {
			validNames[id.Name+".json"] = true
		}

		for _, entry := range entries {
			if !entry.IsDirectory && !validNames[entry.Name] {
				// Delete obsolete identity file
				if err := filer_pb.DoRemove(ctx, client, dir, entry.Name, false, false, false, false, nil); err != nil {
					glog.Warningf("Failed to delete obsolete identity file %s: %v", entry.Name, err)
				}
			}
		}
		return nil
	}); err != nil {
		return err
	}

	// 4. Cleanup removed service accounts (Full Sync)
	if err := store.withFilerClient(func(client filer_pb.SeaweedFilerClient) error {
		dir := filer.IamConfigDirectory + "/" + IamServiceAccountsDirectory
		entries, err := listEntries(ctx, client, dir)
		if err != nil {
			if err == filer_pb.ErrNotFound {
				return nil
			}
			return err
		}

		validNames := make(map[string]bool)
		for _, sa := range config.ServiceAccounts {
			validNames[sa.Id+".json"] = true
		}

		for _, entry := range entries {
			if !entry.IsDirectory && !validNames[entry.Name] {
				if err := filer_pb.DoRemove(ctx, client, dir, entry.Name, false, false, false, false, nil); err != nil {
					glog.Warningf("Failed to delete obsolete service account file %s: %v", entry.Name, err)
				}
			}
		}
		return nil
	}); err != nil {
		return err
	}

	// 5. Cleanup removed groups (Full Sync)
	if err := store.withFilerClient(func(client filer_pb.SeaweedFilerClient) error {
		dir := filer.IamConfigDirectory + "/" + IamGroupsDirectory
		entries, err := listEntries(ctx, client, dir)
		if err != nil {
			if err == filer_pb.ErrNotFound {
				return nil
			}
			return err
		}

		validNames := make(map[string]bool)
		for _, g := range config.Groups {
			validNames[g.Name+".json"] = true
		}

		for _, entry := range entries {
			if !entry.IsDirectory && !validNames[entry.Name] {
				if err := filer_pb.DoRemove(ctx, client, dir, entry.Name, false, false, false, false, nil); err != nil {
					glog.Warningf("Failed to delete obsolete group file %s: %v", entry.Name, err)
				}
			}
		}
		return nil
	}); err != nil {
		return err
	}

	return nil
}

func (store *FilerEtcStore) CreateUser(ctx context.Context, identity *iam_pb.Identity) error {
	return store.putRecord(ctx, IamIdentitiesDirectory, identity.Name, identity, credential.ErrUserAlreadyExists, nil)
}

func (store *FilerEtcStore) GetUser(ctx context.Context, username string) (*iam_pb.Identity, error) {
	if checkFileName(username) != nil {
		return nil, credential.ErrUserNotFound
	}
	var identity *iam_pb.Identity
	err := store.withFilerClient(func(client filer_pb.SeaweedFilerClient) error {
		data, err := filer.ReadInsideFiler(ctx, client, filer.IamConfigDirectory+"/"+IamIdentitiesDirectory, username+".json")
		if err != nil {
			if err == filer_pb.ErrNotFound {
				return credential.ErrUserNotFound
			}
			return err
		}
		if len(data) == 0 {
			return credential.ErrUserNotFound
		}
		identity, err = parseIdentity(data)
		return err
	})
	return identity, err
}

func (store *FilerEtcStore) UpdateUser(ctx context.Context, username string, identity *iam_pb.Identity) error {
	// If username changes, we need to delete old and create new. But usually UpdateUser keeps username unless renames are allowed.
	// identity.Name vs username.
	if username != identity.Name {
		// Rename case
		if _, err := store.GetUser(ctx, username); err != nil {
			return err
		}
		written, err := store.createRenamedUser(ctx, identity)
		if err != nil {
			return err
		}
		// The old record goes last, so that a failure never loses the user.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		return store.removeRenamedUser(ctx, username, identity.Name, written)
	}
	if checkFileName(username) != nil {
		return credential.ErrUserNotFound
	}
	return store.putRecord(ctx, IamIdentitiesDirectory, username, identity, nil, credential.ErrUserNotFound)
}

// createRenamedUser saves a user under its new name and returns the entry it wrote, whose mtime
// tells it from what another server saves there.
func (store *FilerEtcStore) createRenamedUser(ctx context.Context, identity *iam_pb.Identity) (*filer_pb.Entry, error) {
	if err := checkFileName(identity.Name); err != nil {
		return nil, err
	}
	data, err := json.MarshalIndent(identity, "", "  ")
	if err != nil {
		return nil, err
	}
	now := time.Now()
	written := &filer_pb.Entry{
		Name:    identity.Name + ".json",
		Content: data,
		Attributes: &filer_pb.FuseAttributes{
			Mtime:    now.Unix(),
			MtimeNs:  int32(now.Nanosecond()),
			Crtime:   now.Unix(),
			FileMode: uint32(0644),
			FileSize: uint64(len(data)),
			Md5:      util.Md5(data),
		},
	}
	dir := filer.IamConfigDirectory + "/" + IamIdentitiesDirectory
	err = store.withFilerClient(func(client filer_pb.SeaweedFilerClient) error {
		return filer_pb.CreateEntry(context.WithoutCancel(ctx), client, &filer_pb.CreateEntryRequest{
			Directory: dir,
			Entry:     proto.Clone(written).(*filer_pb.Entry),
			Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS}}},
		})
	})
	if err == nil {
		return written, nil
	}
	// A create whose answer was lost may have been applied.
	lookupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	if lookupErr := store.withFilerClient(func(client filer_pb.SeaweedFilerClient) error {
		_, lookupErr := lookupWritten(lookupCtx, client, dir, written)
		return lookupErr
	}); lookupErr == nil {
		return written, nil
	}
	if errors.Is(err, filer_pb.ErrPreconditionFailed) || status.Code(err) == codes.FailedPrecondition {
		return nil, credential.ErrUserAlreadyExists
	}
	return nil, err
}

// lookupWritten returns the entry as the filer stores it, if nobody has replaced or changed it
// since it was written.
func lookupWritten(ctx context.Context, client filer_pb.SeaweedFilerClient, dir string, written *filer_pb.Entry) (*filer_pb.Entry, error) {
	resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: written.Name})
	if err != nil {
		return nil, err
	}
	stored, attr := resp.Entry, resp.Entry.GetAttributes()
	if !bytes.Equal(stored.Content, written.Content) || attr.GetMtime() != written.Attributes.Mtime || attr.GetMtimeNs() != written.Attributes.MtimeNs {
		return nil, fmt.Errorf("%s/%s was changed by another server", dir, written.Name)
	}
	return stored, nil
}

// deleteWritten deletes an entry unless somebody has replaced or changed it since it was written.
func (store *FilerEtcStore) deleteWritten(ctx context.Context, dir string, written *filer_pb.Entry) error {
	return store.withFilerClient(func(client filer_pb.SeaweedFilerClient) error {
		stored, err := lookupWritten(ctx, client, dir, written)
		if err != nil {
			return err
		}
		fullPath := dir + "/" + written.Name
		resp, err := client.ObjectTransaction(ctx, &filer_pb.ObjectTransactionRequest{
			LockKey:   fullPath,
			RequestId: uuid.NewString(),
			RouteKey:  s3_constants.ObjectWriteRouteKeyPrefix + fullPath,
			Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
				Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: stored,
			}}},
			Mutations: []*filer_pb.ObjectMutation{{
				Type: filer_pb.ObjectMutation_DELETE, Directory: dir, Name: written.Name, IsDeleteData: true,
			}},
		})
		if err != nil {
			return err
		}
		if resp.Error != "" {
			return errors.New(resp.Error)
		}
		return nil
	})
}

// removeRenamedUser removes the record under the old name of a user that is stored under the new
// one. If it cannot, it takes the new record back, so that the rename can be repeated.
func (store *FilerEtcStore) removeRenamedUser(ctx context.Context, oldName, newName string, written *filer_pb.Entry) error {
	err := store.DeleteUser(ctx, oldName)
	if err == nil {
		return nil
	}
	var undoErr error
	// Not found means that another server has deleted the user.
	if !errors.Is(err, credential.ErrUserNotFound) {
		_, undoErr = store.GetUser(ctx, oldName)
		if errors.Is(undoErr, credential.ErrUserNotFound) {
			return nil // the failed request did remove it
		}
	}
	if undoErr == nil {
		undoErr = store.deleteWritten(ctx, filer.IamConfigDirectory+"/"+IamIdentitiesDirectory, written)
	}
	if undoErr != nil {
		glog.Warningf("the record that a failed rename of user %s saved as %s was not taken back; if it is still there, delete user %s to repeat the rename: %v", oldName, newName, newName, undoErr)
	}
	return err
}

func (store *FilerEtcStore) DeleteUser(ctx context.Context, username string) error {
	// Verify existence first to return ErrUserNotFound if applicable. A file that
	// cannot be read can be deleted.
	if _, err := store.GetUser(ctx, username); errors.Is(err, credential.ErrUserNotFound) {
		return err
	}

	return store.withFilerClient(func(client filer_pb.SeaweedFilerClient) error {
		resp, err := client.DeleteEntry(ctx, &filer_pb.DeleteEntryRequest{
			Directory: filer.IamConfigDirectory + "/" + IamIdentitiesDirectory,
			Name:      username + ".json",
		})
		if err != nil {
			if strings.Contains(err.Error(), filer_pb.ErrNotFound.Error()) {
				return credential.ErrUserNotFound
			}
			return err
		}
		if resp != nil && resp.Error != "" {
			if strings.Contains(resp.Error, filer_pb.ErrNotFound.Error()) {
				return credential.ErrUserNotFound
			}
			return fmt.Errorf("delete user %s: %s", username, resp.Error)
		}
		return nil
	})
}

func (store *FilerEtcStore) ListUsers(ctx context.Context) ([]string, error) {
	var usernames []string
	err := store.withFilerClient(func(client filer_pb.SeaweedFilerClient) error {
		entries, err := listEntries(ctx, client, filer.IamConfigDirectory+"/"+IamIdentitiesDirectory)
		if err != nil {
			if err == filer_pb.ErrNotFound {
				return nil
			}
			return err
		}
		for _, entry := range entries {
			if !entry.IsDirectory && len(entry.Name) > 5 && entry.Name[len(entry.Name)-5:] == ".json" {
				usernames = append(usernames, entry.Name[:len(entry.Name)-5])
			}
		}
		return nil
	})
	return usernames, err
}

func (store *FilerEtcStore) GetUserByAccessKey(ctx context.Context, accessKey string) (*iam_pb.Identity, error) {
	// Optimized: Iterate over identity files directly instead of loading full config.
	// This avoids triggering migration side effects.

	var foundIdentity *iam_pb.Identity

	err := store.withFilerClient(func(client filer_pb.SeaweedFilerClient) error {
		dir := filer.IamConfigDirectory + "/" + IamIdentitiesDirectory
		entries, err := listEntries(ctx, client, dir)
		if err != nil {
			// If not found, check legacy file? No, optimization requested to avoid side effects.
			// If migration hasn't run, this will return empty/not found.
			if err == filer_pb.ErrNotFound {
				return nil
			}
			return err
		}

		for _, entry := range entries {
			if entry.IsDirectory || !strings.HasSuffix(entry.Name, ".json") {
				continue
			}

			// Read file content
			var content []byte
			if len(entry.Content) > 0 {
				content = entry.Content
			} else {
				c, err := filer.ReadInsideFiler(ctx, client, dir, entry.Name)
				if err != nil {
					continue
				}
				content = c
			}

			if len(content) > 0 {
				identity, err := parseIdentity(content)
				if err != nil {
					continue
				}

				for _, cred := range identity.Credentials {
					if cred.AccessKey == accessKey {
						foundIdentity = identity
						return nil // Found match, stop iteration
					}
				}
			}
		}
		return nil
	})

	if err != nil {
		return nil, err
	}

	if foundIdentity != nil {
		return foundIdentity, nil
	}

	return nil, credential.ErrAccessKeyNotFound
}

func (store *FilerEtcStore) CreateAccessKey(ctx context.Context, username string, cred *iam_pb.Credential) error {
	return store.ChangeUser(ctx, username, func(identity *iam_pb.Identity) error {
		for _, existing := range identity.Credentials {
			if existing.AccessKey == cred.AccessKey {
				return fmt.Errorf("access key %s already exists", cred.AccessKey)
			}
		}
		identity.Credentials = append(identity.Credentials, cred)
		return nil
	})
}

func (store *FilerEtcStore) DeleteAccessKey(ctx context.Context, username string, accessKey string) error {
	// The callers take "user not found" for a key that is gone.
	if err := checkFileName(username); err != nil {
		return err
	}
	return store.ChangeUser(ctx, username, func(identity *iam_pb.Identity) error {
		for i, cred := range identity.Credentials {
			if cred.AccessKey == accessKey {
				identity.Credentials = append(identity.Credentials[:i], identity.Credentials[i+1:]...)
				return nil
			}
		}
		return credential.ErrAccessKeyNotFound
	})
}

// Helpers

// checkFileName refuses the name of a user or group whose <name>.json is not a file directly
// in its directory: the filer resolves "..", and makes a file on the way into a directory.
func checkFileName(name string) error {
	if name == "" || strings.Contains(name, "/") {
		return fmt.Errorf("%w %q: it must not be empty or contain '/'", credential.ErrInvalidName, name)
	}
	return nil
}

// ChangeUser implements credential.RecordChanger
func (store *FilerEtcStore) ChangeUser(ctx context.Context, username string, change func(identity *iam_pb.Identity) error) error {
	if checkFileName(username) != nil {
		return credential.ErrUserNotFound
	}
	return store.updateInsideFiler(ctx, filer.IamConfigDirectory+"/"+IamIdentitiesDirectory, username+".json", func(content []byte) ([]byte, error) {
		if len(content) == 0 {
			return nil, credential.ErrUserNotFound
		}
		identity, err := parseIdentity(content)
		if err != nil {
			return nil, err
		}
		if err := change(identity); err != nil {
			return nil, err
		}
		return json.MarshalIndent(identity, "", "  ")
	})
}

// putRecord saves a user or a group as a whole. It answers ifFound or ifMissing, if set, for
// one that is stored already or not. Another server may create or delete it at any time.
func (store *FilerEtcStore) putRecord(ctx context.Context, subDir, name string, record any, ifFound, ifMissing error) error {
	if err := checkFileName(name); err != nil {
		return err
	}
	return store.updateInsideFiler(ctx, filer.IamConfigDirectory+"/"+subDir, name+".json", func(content []byte) ([]byte, error) {
		refused := ifFound
		if len(content) == 0 {
			refused = ifMissing
		}
		if refused != nil {
			return nil, refused
		}
		return json.MarshalIndent(record, "", "  ")
	})
}

func (store *FilerEtcStore) saveIdentity(ctx context.Context, identity *iam_pb.Identity) error {
	if err := checkFileName(identity.Name); err != nil {
		return err
	}
	return store.withFilerClient(func(client filer_pb.SeaweedFilerClient) error {
		data, err := json.MarshalIndent(identity, "", "  ")
		if err != nil {
			return err
		}
		return filer.SaveInsideFiler(context.Background(), client, filer.IamConfigDirectory+"/"+IamIdentitiesDirectory, identity.Name+".json", data)
	})
}

func (store *FilerEtcStore) createIfAbsent(ctx context.Context, subDir, name string, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	contentMd5 := util.Md5(data)
	return store.withFilerClient(func(client filer_pb.SeaweedFilerClient) error {
		err := filer_pb.CreateEntry(ctx, client, &filer_pb.CreateEntryRequest{
			Directory: filer.IamConfigDirectory + "/" + subDir,
			Entry: &filer_pb.Entry{
				Name:    name + ".json",
				Content: data,
				Attributes: &filer_pb.FuseAttributes{
					Mtime:    time.Now().Unix(),
					Crtime:   time.Now().Unix(),
					FileMode: uint32(0644),
					FileSize: uint64(len(data)),
					Md5:      contentMd5,
				},
			},
			OExcl: true,
		})
		if errors.Is(err, filer_pb.ErrEntryAlreadyExists) {
			return nil
		}
		return err
	})
}

func (store *FilerEtcStore) readInsideFiler(ctx context.Context, dir string, name string) ([]byte, bool, error) {
	var content []byte
	found := false
	err := store.withFilerClient(func(client filer_pb.SeaweedFilerClient) error {
		c, err := filer.ReadInsideFiler(ctx, client, dir, name)
		if err != nil {
			if err == filer_pb.ErrNotFound {
				return nil
			}
			return err
		}
		content = c
		found = true
		return nil
	})
	return content, found, err
}

func listEntries(ctx context.Context, client filer_pb.SeaweedFilerClient, dir string) ([]*filer_pb.Entry, error) {
	var entries []*filer_pb.Entry
	err := filer_pb.SeaweedList(ctx, client, dir, "", func(entry *filer_pb.Entry, isLast bool) error {
		entries = append(entries, entry)
		return nil
	}, "", false, 100000)
	if err != nil {
		return nil, err
	}
	return entries, nil
}

// AttachUserPolicy attaches a managed policy to a user by policy name
func (store *FilerEtcStore) AttachUserPolicy(ctx context.Context, username string, policyName string) error {
	return store.ChangeUser(ctx, username, func(identity *iam_pb.Identity) error {
		policy, err := store.GetPolicy(ctx, policyName)
		if err != nil {
			return err
		}
		if policy == nil {
			return credential.ErrPolicyNotFound
		}
		if slices.Contains(identity.PolicyNames, policyName) {
			return credential.ErrPolicyAlreadyAttached
		}
		identity.PolicyNames = append(identity.PolicyNames, policyName)
		return nil
	})
}

// DetachUserPolicy detaches a managed policy from a user
func (store *FilerEtcStore) DetachUserPolicy(ctx context.Context, username string, policyName string) error {
	return store.ChangeUser(ctx, username, func(identity *iam_pb.Identity) error {
		if !slices.Contains(identity.PolicyNames, policyName) {
			return credential.ErrPolicyNotAttached
		}
		identity.PolicyNames = slices.DeleteFunc(identity.PolicyNames, func(name string) bool { return name == policyName })
		return nil
	})
}

// ListAttachedUserPolicies returns the list of policy names attached to a user
func (store *FilerEtcStore) ListAttachedUserPolicies(ctx context.Context, username string) ([]string, error) {
	identity, err := store.GetUser(ctx, username)
	if err != nil {
		return nil, err
	}
	return identity.PolicyNames, nil
}
