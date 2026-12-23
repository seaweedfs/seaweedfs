package replication

import (
	"context"
	"fmt"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/repl_util"
	"github.com/seaweedfs/seaweedfs/weed/replication/sink"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
)

type Replicator struct {
	sink        sink.ReplicationSink
	source      *source.FilerSource
	excludeDirs []string
}

func NewReplicator(sourceConfig util.Configuration, configPrefix string, dataSink sink.ReplicationSink) *Replicator {

	source := &source.FilerSource{}
	source.Initialize(sourceConfig, configPrefix)
	source.SetFilerTokenSource(security.FilerAdminToken)

	if err := repl_util.InitializeSSEForReplication(source); err != nil {
		glog.Warningf("SSE initialization failed: %v (encrypted objects may fail to replicate)", err)
	}

	dataSink.SetSourceFiler(source)
	if tokenSink, ok := dataSink.(interface {
		SetFilerTokenSource(security.FilerTokenSource)
	}); ok {
		tokenSink.SetFilerTokenSource(security.FilerAdminToken)
	}

	return &Replicator{
		sink:        dataSink,
		source:      source,
		excludeDirs: sourceConfig.GetStringSlice(configPrefix + "excludeDirectories"),
	}
}

// CheckSinkDigest refuses a filer sink whose filer uses a different digest
// from the source filer's; see CheckSinkDigest.
func (r *Replicator) CheckSinkDigest() error {
	return CheckSinkDigest(r.source.GrpcAddress(), r.source.Digest, r.sink)
}

func (r *Replicator) Replicate(ctx context.Context, key string, message *filer_pb.EventNotification) error {
	if message.IsFromOtherCluster && r.sink.GetName() == "filer" {
		return nil
	}

	oldEntry := message.OldEntry
	newEntry := message.NewEntry
	newParentPath := message.NewParentPath

	oldInSource := util.IsEqualOrUnder(key, r.source.Dir) && !r.isExcluded(key)

	// For rename events (both old and new entry present), check both paths
	// against the source directory. Convert cross-boundary renames to
	// create or delete so the sink stays consistent.
	var newFullPath, targetParent string
	if oldEntry != nil && newEntry != nil {
		newFullPath, targetParent = metadataEventTarget(key, newEntry, newParentPath)
		newInSource := util.IsEqualOrUnder(newFullPath, r.source.Dir) && !r.isExcluded(newFullPath)

		if !oldInSource && !newInSource {
			return nil
		}
		if !oldInSource {
			// Rename into watched directory: treat as create
			oldEntry = nil
			key = newFullPath
			newParentPath = targetParent
		} else if !newInSource {
			// Rename out of watched directory: treat as delete
			newEntry = nil
			newParentPath = ""
		}
	} else if !oldInSource {
		glog.V(4).Infof("skipping %v outside of %v", key, r.source.Dir)
		return nil
	}

	var dateKey string
	if r.sink.IsIncremental() {
		var mTime int64
		if newEntry != nil {
			mTime = newEntry.Attributes.Mtime
		} else if oldEntry != nil {
			mTime = oldEntry.Attributes.Mtime
		}
		dateKey = time.Unix(mTime, 0).Format("2006-01-02")
	}
	oldSinkKey := r.sourceToSinkKey(key, dateKey)
	glog.V(3).Infof("replicate %s => %s", key, oldSinkKey)

	newSinkKey := oldSinkKey
	newSinkParentPath := newParentPath
	if oldEntry != nil && newEntry != nil {
		newSinkKey = r.sourceToSinkKey(newFullPath, dateKey)
		newSinkParentPath = r.sourceToSinkPath(targetParent, dateKey)
	} else if newParentPath != "" && util.IsEqualOrUnder(newParentPath, r.source.Dir) {
		newSinkParentPath = r.sourceToSinkPath(newParentPath, dateKey)
	}

	if oldEntry != nil && newEntry == nil {
		glog.V(4).Infof("deleting %v", oldSinkKey)
		return sink.DeleteEntryVersion(r.sink, oldSinkKey, oldEntry, 0, message.DeleteChunks, filer.IsMetadataOnlyDelete(oldEntry), message.Signatures)
	}
	if oldEntry == nil && newEntry != nil {
		glog.V(4).Infof("creating %v", oldSinkKey)
		return r.sink.CreateEntry(oldSinkKey, newEntry, message.Signatures)
	}
	if oldEntry == nil && newEntry == nil {
		glog.V(0).Infof("weird message %v: no old or new entry", key)
		return nil
	}

	if oldSinkKey != newSinkKey {
		return ReplicateRename(r.sink, oldSinkKey, newSinkKey, util.FullPath(newFullPath), message, 0)
	}

	// oldSinkKey == newSinkKey: pure in-place update (same path, content/attrs changed).
	foundExisting, err := r.sink.UpdateEntry(oldSinkKey, oldEntry, newSinkParentPath, newEntry, message.DeleteChunks, message.Signatures)
	if foundExisting {
		glog.V(4).Infof("updated %v", oldSinkKey)
		return err
	}
	err = r.sink.DeleteEntry(oldSinkKey, oldEntry.IsDirectory, false, message.Signatures)
	if err != nil {
		return fmt.Errorf("delete old entry %v: %w", oldSinkKey, err)
	}
	glog.V(4).Infof("creating missing %v", newSinkKey)
	return r.sink.CreateEntry(newSinkKey, newEntry, message.Signatures)
}

// ReplicateRename moves a watched entry when the sink should remove the old name.
// Pass zero for mutationTsNs when the notification has no timestamp.
func ReplicateRename(dst sink.ReplicationSink, oldKey, newKey string, sourcePath util.FullPath, event *filer_pb.EventNotification, mutationTsNs int64) error {
	if mover, ok := dst.(sink.EntryMover); ok {
		glog.V(4).Infof("moving %v => %v", oldKey, newKey)
		return mover.MoveEntry(oldKey, newKey, event.OldEntry, event.NewEntry, event.Signatures)
	}

	var skip bool
	if !event.NewEntry.IsDirectory {
		var err error
		skip, err = repl_util.SkipRemoteOnly(newKey, event.NewEntry)
		if err != nil {
			return err
		}
	}
	if skip {
		// A snapshot may already have backed up a newer version at the new name.
		checker, ok := dst.(sink.RenameTargetChecker)
		if !ok {
			return nil
		}
		if newer, err := checker.RenameTargetSuperseded(newKey, sourcePath, event.NewEntry); err != nil || !newer {
			return err
		}
	} else {
		// Publish the new name first so an interrupted copy leaves the old one intact.
		glog.V(4).Infof("creating renamed %v", newKey)
		if err := sink.CreateRenameTarget(dst, newKey, sourcePath, event.NewEntry, event.Signatures); err != nil {
			return fmt.Errorf("create renamed entry %v: %w", newKey, err)
		}
	}
	if err := sink.DeleteEntryVersion(dst, oldKey, event.OldEntry, mutationTsNs, false, false, event.Signatures); err != nil {
		return fmt.Errorf("delete old entry %v: %w", oldKey, err)
	}
	return nil
}

func (r *Replicator) isExcluded(path string) bool {
	for _, excludeDir := range r.excludeDirs {
		if util.IsEqualOrUnder(path, excludeDir) {
			return true
		}
	}
	return false
}

func (r *Replicator) sourceToSinkKey(sourceKey, dateKey string) string {
	return util.Join(r.sink.GetSinkToDirectory(), dateKey, sourceKey[len(r.source.Dir):])
}

func (r *Replicator) sourceToSinkPath(sourcePath, dateKey string) string {
	return util.Join(r.sink.GetSinkToDirectory(), dateKey, sourcePath[len(r.source.Dir):])
}

func metadataEventTarget(key string, newEntry *filer_pb.Entry, newParentPath string) (targetKey, targetParent string) {
	if newEntry == nil {
		return "", ""
	}

	targetParent = newParentPath
	if targetParent == "" {
		targetParent, _ = util.FullPath(key).DirAndName()
	}

	return util.Join(targetParent, newEntry.Name), targetParent
}

// ReadFilerSignature returns the filer's signature and the digest it reports,
// empty for a filer that predates the setting.
func ReadFilerSignature(grpcDialOption grpc.DialOption, filer pb.ServerAddress, tokenSource security.FilerTokenSource) (filerSignature int32, digest string, readErr error) {
	if readErr = pb.WithGrpcFilerClient(false, 0, filer, grpcDialOption, tokenSource, func(client filer_pb.SeaweedFilerClient) error {
		if resp, err := client.GetFilerConfiguration(context.Background(), &filer_pb.GetFilerConfigurationRequest{}); err != nil {
			return fmt.Errorf("GetFilerConfiguration %s: %v", filer, err)
		} else {
			filerSignature = resp.Signature
			digest = resp.Digest
		}
		return nil
	}); readErr != nil {
		return 0, "", readErr
	}
	return filerSignature, digest, nil
}
