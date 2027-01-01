package credential

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/iam"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// LoadStaticAccessKeys reads the access key ids in a static S3 config file, which no user or
// service account of the store may get.
func (cm *CredentialManager) LoadStaticAccessKeys(path string) error {
	content, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	config := &iam_pb.S3ApiConfiguration{}
	if err := filer.ParseS3ConfigurationFromBytes(content, config); err != nil {
		return fmt.Errorf("parse %s: %w", path, err)
	}
	cm.setStaticAccessKeys(config)
	return nil
}

func (cm *CredentialManager) setStaticAccessKeys(config *iam_pb.S3ApiConfiguration) {
	keys := make(map[string]bool)
	for id := range accessKeyOwners(config) {
		if id, resolved := util.ExpandEnvRefs(id); resolved {
			keys[id] = true
		}
	}
	cm.staticMu.Lock()
	cm.staticAccessKeys = keys
	cm.staticMu.Unlock()
}

func (cm *CredentialManager) isStaticAccessKey(id string) bool {
	cm.staticMu.RLock()
	defer cm.staticMu.RUnlock()
	return cm.staticAccessKeys[id] || slices.ContainsFunc(cm.staticIdentities, func(ident *iam_pb.Identity) bool {
		return hasAccessKey(ident.Credentials, id)
	})
}

// checkNewAccessKeys refuses the access key ids in creds that are not in known, those which the
// user or service account has already, and that anybody has or a session could have.
func (cm *CredentialManager) checkNewAccessKeys(ctx context.Context, known []*iam_pb.Credential, creds ...*iam_pb.Credential) error {
	var config *iam_pb.S3ApiConfiguration
	for _, cred := range creds {
		id := cred.GetAccessKey()
		if id == "" || hasAccessKey(known, id) {
			continue
		}
		if iam.IsTemporaryAccessKeyId(id) {
			return accessKeyInUseError(id)
		}
		if config == nil {
			if cm.Store.GetName() == StoreTypeGrpc {
				return nil // the filer checks
			}
			var err error
			if config, err = cm.loadReadable(ctx); err != nil {
				return err
			}
		}
		if cm.isStaticAccessKey(id) || iam.FindAccessKeyOwner(config, id) != nil {
			return accessKeyInUseError(id)
		}
	}
	return nil
}

func accessKeyInUseError(id string) error {
	if iam.IsTemporaryAccessKeyId(id) {
		return fmt.Errorf("%w: %s has the form of a session's", ErrAccessKeyInUse, id)
	}
	return fmt.Errorf("%w: %s", ErrAccessKeyInUse, id)
}

// checkSavedAccessKeys refuses a configuration that gives an access key id a second owner, or
// one to an id of a session. One that is stored like that does not keep everything else from being saved.
func (cm *CredentialManager) checkSavedAccessKeys(ctx context.Context, config *iam_pb.S3ApiConfiguration) error {
	var stored map[string][]string
	for id, owners := range accessKeyOwners(config) {
		if len(owners) < 2 && !cm.isStaticAccessKey(id) && !iam.IsTemporaryAccessKeyId(id) {
			continue
		}
		if stored == nil {
			if cm.Store.GetName() == StoreTypeGrpc {
				return nil // the filer checks
			}
			current, err := cm.loadReadable(ctx)
			if err != nil {
				return err
			}
			stored = accessKeyOwners(current)
		}
		if len(owners) < 2 && len(stored[id]) > 0 && !cm.isStaticAccessKey(id) {
			continue // has the form of a session's, and its user may have been renamed
		}
		for _, owner := range owners {
			if !slices.Contains(stored[id], owner) {
				return accessKeyInUseError(id)
			}
		}
	}
	return nil
}

// loadReadable leaves out the users that cannot be read: they must not keep others from changing.
func (cm *CredentialManager) loadReadable(ctx context.Context) (*iam_pb.S3ApiConfiguration, error) {
	config, err := cm.Store.LoadConfiguration(ctx)
	var unreadable *UnreadableIdentitiesError
	if err != nil && !errors.As(err, &unreadable) {
		return nil, fmt.Errorf("look for the owner of an access key: %w", err)
	}
	return config, nil
}

func hasAccessKey(creds []*iam_pb.Credential, id string) bool {
	return slices.ContainsFunc(creds, func(cred *iam_pb.Credential) bool { return cred.GetAccessKey() == id })
}

// accessKeyOwners maps access key ids to the users and service accounts that have them.
func accessKeyOwners(config *iam_pb.S3ApiConfiguration) map[string][]string {
	owners := make(map[string][]string)
	add := func(id, owner string) {
		if id != "" && !slices.Contains(owners[id], owner) {
			owners[id] = append(owners[id], owner)
		}
	}
	for _, ident := range config.GetIdentities() {
		for _, cred := range ident.Credentials {
			add(cred.GetAccessKey(), "user "+ident.Name)
		}
	}
	for _, sa := range config.GetServiceAccounts() {
		add(sa.Credential.GetAccessKey(), "service account "+sa.Id)
	}
	return owners
}
