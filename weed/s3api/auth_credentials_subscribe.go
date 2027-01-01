package s3api

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const oidcProvidersDir = filer.IamConfigDirectory + "/oidc-providers"

// rolesDir is the filer role store's default base path (sts.DefaultRoleBasePath).
const rolesDir = filer.IamConfigDirectory + "/roles"

// watchedDirectories are the directories of the metadata subscription.
func (s3a *S3ApiServer) watchedDirectories() []string {
	watched := []string{
		s3a.option.BucketsPath,
		filer.IamConfigDirectory,
		filer.IamConfigDirectory + "/identities",
		filer.IamConfigDirectory + "/policies",
		filer.IamConfigDirectory + "/service_accounts",
		filer.IamConfigDirectory + "/groups",
		oidcProvidersDir,
		rolesDir,
	}
	// A role or OIDC provider store configured with its own basePath is watched there too.
	for _, dir := range []string{s3a.roleStoreDir(), s3a.oidcProviderStoreDir()} {
		if !slices.Contains(watched, dir) {
			watched = append(watched, dir)
		}
	}
	return watched
}

func (s3a *S3ApiServer) subscribeMetaEvents(clientName string, lastTsNs int64, prefix string, directoriesToWatch []string) {

	processEventFn := func(resp *filer_pb.SubscribeMetadataResponse) error {

		message := resp.EventNotification

		// For rename/move operations, NewParentPath contains the destination directory.
		// We process both source and destination dirs so moves out of watched
		// directories (e.g., IAM config dirs) are not missed.
		dir := resp.Directory
		if message.NewParentPath != "" {
			dir = message.NewParentPath
		}

		// Handle all metadata changes (create, update, delete, rename)
		// These handlers check for nil entries internally
		_ = s3a.onBucketMetadataChange(dir, message.OldEntry, message.NewEntry)
		_ = s3a.onIamConfigChange(dir, message.OldEntry, message.NewEntry)
		_ = s3a.onOIDCProviderChange(dir, message.OldEntry, message.NewEntry)
		s3a.onRoleChange(dir)
		_ = s3a.onCircuitBreakerConfigChange(dir, message.OldEntry, message.NewEntry)
		s3a.onNotificationTargetsChange(dir, message.OldEntry, message.NewEntry)

		// For moves across directories, replay a delete event for the source directory
		if message.NewParentPath != "" && resp.Directory != message.NewParentPath {
			_ = s3a.onBucketMetadataChange(resp.Directory, message.OldEntry, nil)
			_ = s3a.onIamConfigChange(resp.Directory, message.OldEntry, nil)
			_ = s3a.onOIDCProviderChange(resp.Directory, message.OldEntry, nil)
			s3a.onRoleChange(resp.Directory)
			_ = s3a.onCircuitBreakerConfigChange(resp.Directory, message.OldEntry, nil)
			s3a.onNotificationTargetsChange(resp.Directory, message.OldEntry, nil)
		}

		// For same-directory renames, replay a delete event for the old name
		// so handlers can clean up stale state (e.g., old bucket names)
		if message.OldEntry != nil && message.NewEntry != nil &&
			(message.NewParentPath == "" || message.NewParentPath == resp.Directory) &&
			message.OldEntry.Name != message.NewEntry.Name {
			_ = s3a.onBucketMetadataChange(dir, message.OldEntry, nil)
			_ = s3a.onCircuitBreakerConfigChange(dir, message.OldEntry, nil)
			s3a.onNotificationTargetsChange(dir, message.OldEntry, nil)
		}

		return nil
	}

	metadataFollowOption := &pb.MetadataFollowOption{
		ClientName:             clientName,
		ClientId:               s3a.randomClientId,
		ClientEpoch:            1,
		SelfSignature:          0,
		PathPrefix:             prefix,
		AdditionalPathPrefixes: nil,
		DirectoriesToWatch:     directoriesToWatch,
		StartTsNs:              lastTsNs,
		StopTsNs:               0,
		EventErrorType:         pb.FatalOnError,
	}
	util.RetryUntil("followIamChanges", func() error {
		metadataFollowOption.ClientEpoch++
		return pb.WithFilerClientFollowMetadata(s3a, metadataFollowOption, processEventFn)
	}, func(err error) bool {
		glog.V(1).Infof("iam follow metadata changes: %v", err)
		return true
	})
}

// FollowIamConfigChanges reloads the identities after each change under /etc/iam
// until ctx is done, for a server that has no S3ApiServer to subscribe for it.
func (iam *IdentityAccessManagement) FollowIamConfigChanges(ctx context.Context, option *S3ApiServerOption) {
	iam.m.RLock()
	filerClient := iam.filerClient
	iam.m.RUnlock()
	// The credential store then reads from the filer that is followed.
	iam.SetFilerClient(filerClient)

	metadataFollowOption := &pb.MetadataFollowOption{
		ClientName:       "iam",
		ClientId:         util.RandomInt32(),
		PathPrefix:       filer.IamConfigDirectory,
		StartTsNs:        metadataFollowStart(option),
		FilerTokenSource: security.FilerAdminToken,
		ParentContext:    ctx,
	}
	for i := 1; ctx.Err() == nil; i++ {
		iam.scheduleReload(filer.IamConfigDirectory)
		current := filerClient.GetCurrentFiler()
		metadataFollowOption.ClientEpoch++
		err := pb.FollowMetadata(current, option.GrpcDialOption, metadataFollowOption, func(resp *filer_pb.SubscribeMetadataResponse) error {
			iam.scheduleReload(resp.Directory)
			return nil
		})
		glog.V(1).Infof("iam follow metadata changes on %s: %v", current, err)
		filerClient.SwitchCurrentFiler(current, option.Filers[i%len(option.Filers)])
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
		}
	}
}

// onIamConfigChange handles IAM config file changes (create, update, delete).
// It reloads even with a static -config file: the merge protects the file's
// identities, and the filer->s3 push alone is best-effort.
func (s3a *S3ApiServer) onIamConfigChange(dir string, oldEntry *filer_pb.Entry, newEntry *filer_pb.Entry) error {
	if s3a.iam == nil {
		return nil
	}

	// Coalesce bursts through the reload queue instead of one full synchronous
	// reload per event: independently-refreshing credentials can rewrite several
	// files within the same second.

	// 1. Handle the single files: identity.json, and policies.json with the inline policies.
	// A group's inline policies change without a write to the group's own file.
	if dir == filer.IamConfigDirectory {
		for _, entry := range []*filer_pb.Entry{oldEntry, newEntry} {
			if entry != nil && (entry.Name == filer.IamIdentityFile || entry.Name == filer.IamPoliciesFile) {
				s3a.iam.scheduleReload(dir + "/" + entry.Name)
				break
			}
		}
		return nil
	}

	// 2. Handle multiple-file identities, policies, service accounts and groups
	isIdentityDir := dir == filer.IamConfigDirectory+"/identities" || strings.HasPrefix(dir, filer.IamConfigDirectory+"/identities/")
	isPolicyDir := dir == filer.IamConfigDirectory+"/policies" || strings.HasPrefix(dir, filer.IamConfigDirectory+"/policies/")
	isServiceAccountDir := dir == filer.IamConfigDirectory+"/service_accounts" || strings.HasPrefix(dir, filer.IamConfigDirectory+"/service_accounts/")
	isGroupDir := dir == filer.IamConfigDirectory+"/groups" || strings.HasPrefix(dir, filer.IamConfigDirectory+"/groups/")

	if isIdentityDir || isPolicyDir || isServiceAccountDir || isGroupDir {
		s3a.iam.scheduleReload(dir)
	}

	return nil
}

// onOIDCProviderChange refreshes the IAM-managed OIDC provider runtime view
// whenever the directory of the persisted store changes — both
// for mutations originated on this S3 server (the local IAM API also calls
// RefreshOIDCProvidersFromStore inline, but the subscribe path costs nothing
// extra) and for mutations originated on peer S3 servers, which this is the
// only mechanism to learn about. A single refresh covers create, update,
// delete, and rename because the store is small and a full reload is the
// safest way to reach a consistent view.
func (s3a *S3ApiServer) onOIDCProviderChange(dir string, oldEntry *filer_pb.Entry, newEntry *filer_pb.Entry) error {
	if base := s3a.oidcProviderStoreDir(); dir != base && !strings.HasPrefix(dir, base+"/") {
		return nil
	}
	if s3a.iam == nil || s3a.iam.iamIntegration == nil {
		return nil
	}
	s3iam, ok := s3a.iam.iamIntegration.(*S3IAMIntegration)
	if !ok || s3iam.iamManager == nil {
		return nil
	}
	if err := s3iam.iamManager.RefreshOIDCProvidersFromStore(context.Background()); err != nil {
		glog.Warningf("OIDC provider refresh after %s change failed: %v", dir, err)
		return err
	}
	glog.V(2).Infof("Refreshed IAM-managed OIDC providers after %s change", dir)
	return nil
}

// roleStoreDir is the directory the persisted role store keeps roles in: its
// configured basePath, else the default. The metadata subscription watches it.
func (s3a *S3ApiServer) roleStoreDir() string {
	return s3a.iamStoreDir((*integration.IAMManager).RoleStoreDirectory, rolesDir)
}

// oidcProviderStoreDir is roleStoreDir for the OIDC provider store.
func (s3a *S3ApiServer) oidcProviderStoreDir() string {
	return s3a.iamStoreDir((*integration.IAMManager).OIDCProviderStoreDirectory, oidcProvidersDir)
}

func (s3a *S3ApiServer) iamStoreDir(configured func(*integration.IAMManager) string, otherwise string) string {
	if s3a.iam != nil {
		if provider, ok := s3a.iam.iamIntegration.(IAMManagerProvider); ok {
			if mgr := provider.GetIAMManager(); mgr != nil {
				if dir := configured(mgr); dir != "" {
					return dir
				}
			}
		}
	}
	return otherwise
}

// onRoleChange drops the cached role definitions when the persisted role
// store's directory changes, so a role created, changed or deleted on a peer
// takes effect here on the next lookup instead of after the cache TTL.
func (s3a *S3ApiServer) onRoleChange(dir string) {
	base := s3a.roleStoreDir()
	if dir != base && !strings.HasPrefix(dir, base+"/") {
		return
	}
	if s3a.iam == nil || s3a.iam.iamIntegration == nil {
		return
	}
	s3iam, ok := s3a.iam.iamIntegration.(*S3IAMIntegration)
	if !ok || s3iam.iamManager == nil {
		return
	}
	s3iam.iamManager.InvalidateRoleCache()
	glog.V(2).Infof("Invalidated cached roles after %s change", dir)
}

// onCircuitBreakerConfigChange handles circuit breaker config file changes (create, update, delete)
func (s3a *S3ApiServer) onCircuitBreakerConfigChange(dir string, oldEntry *filer_pb.Entry, newEntry *filer_pb.Entry) error {
	if dir != s3_constants.CircuitBreakerConfigDir {
		return nil
	}

	// Handle deletion: reset to empty config
	if newEntry == nil && oldEntry != nil && oldEntry.Name == s3_constants.CircuitBreakerConfigFile {
		glog.V(1).Infof("Circuit breaker config file deleted, resetting to defaults")
		return s3a.cb.loadCircuitBreakerConfig(&s3_pb.S3CircuitBreakerConfig{})
	}

	// Handle create/update
	if newEntry != nil && newEntry.Name == s3_constants.CircuitBreakerConfigFile {
		if err := s3a.cb.LoadS3ApiConfigurationFromBytes(newEntry.Content); err != nil {
			return err
		}
		glog.V(1).Infof("updated %s/%s", dir, newEntry.Name)
	}
	return nil
}

// reload bucket metadata
func (s3a *S3ApiServer) onBucketMetadataChange(dir string, oldEntry *filer_pb.Entry, newEntry *filer_pb.Entry) error {
	if dir == s3a.option.BucketsPath {
		s3a.maintainBucketOwnerIndex(oldEntry, newEntry)
		changed := newEntry
		if newEntry == nil {
			changed = oldEntry
		}
		if changed != nil {
			c, outcome := s3a.applyBucketEvent(changed, newEntry == nil)
			glog.V(1).Infof("bucket event for %s/%s, deleted=%v: outcome %d", dir, changed.Name, newEntry == nil, outcome)
			removeName, updateName, _ := bucketPolicyMirrorOps(oldEntry, newEntry)
			if outcome == bucketEventApplied {
				s3a.mirrorBucketPolicyToIAM(oldEntry, newEntry)
				s3a.settleBucketPolicyMirror(changed.Name, c)
			} else if (changed.Name == removeName || changed.Name == updateName) && (outcome == bucketEventUnordered || s3a.bucketPolicyIAMManager() != nil) {
				s3a.mirrorNewestBucketPolicy(changed.Name)
			}
			if newEntry == nil {
				s3a.recursiveListDeclined.Delete(oldEntry.Name)
			}
		}
		// A bucket policy change can deny requests already being served.
		removeName, updateName, _ := bucketPolicyMirrorOps(oldEntry, newEntry)
		s3a.iam.revalidateBucketInFlight(removeName)
		s3a.iam.revalidateBucketInFlight(updateName)
		// So can a change to its public access block.
		if !bytes.Equal(oldEntry.GetExtended()[s3_constants.ExtPublicAccessBlockKey], newEntry.GetExtended()[s3_constants.ExtPublicAccessBlockKey]) {
			s3a.iam.revalidateBucketInFlight(newEntry.GetName())
		}
	}
	return nil
}
