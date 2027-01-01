package command

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand"
	"path/filepath"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

func (option *RemoteGatewayOptions) followBucketUpdatesAndUploadToRemote(filerSource *source.FilerSource) error {

	// read filer remote storage mount mappings
	if detectErr := option.collectRemoteStorageConf(); detectErr != nil {
		return fmt.Errorf("read mount info: %w", detectErr)
	}

	if err := option.noteStart(); err != nil {
		return err
	}

	eachEntryFunc, err := option.makeBucketedEventProcessor(filerSource)
	if err != nil {
		return err
	}

	lastOffsetTs, err := collectLastSyncOffset(option, option.grpcDialOption, pb.ServerAddress(*option.filerAddress), option.bucketsDir, *option.timeAgo, option.resumeTsNs, option.filerTokenSource)
	if err != nil {
		return err
	}
	processor := newWriteBackProcessor(eachEntryFunc, lastOffsetTs.UnixNano())

	var lastLogTsNs = time.Now().UnixNano()
	processEventFnWithOffset := pb.AddOffsetFunc(admitAroundUnmounts(processor), 3*time.Second, func(counter int64, lastTsNs int64) error {
		offsetTsNs := processor.processedTsWatermark.Load()
		if offsetTsNs == 0 {
			return nil
		}
		now := time.Now().UnixNano()
		glog.V(0).Infof("remote sync %s progressed to %v %0.2f/sec", *option.filerAddress, time.Unix(0, offsetTsNs), float64(counter)/(float64(now-lastLogTsNs)/1e9))
		lastLogTsNs = now
		return remote_storage.SetSyncOffset(option.grpcDialOption, pb.ServerAddress(*option.filerAddress), option.bucketsDir, resumeTsNsFor(processor), option.filerTokenSource)
	})

	option.clientEpoch++

	metadataFollowOption := &pb.MetadataFollowOption{
		ClientName:             "filer.remote.sync",
		ClientId:               option.clientId,
		ClientEpoch:            option.clientEpoch,
		SelfSignature:          0,
		PathPrefix:             option.bucketsDir + "/",
		AdditionalPathPrefixes: []string{filer.DirectoryEtcRemote},
		DirectoriesToWatch:     nil,
		StartTsNs:              lastOffsetTs.UnixNano(),
		StopTsNs:               0,
		EventErrorType:         pb.RetryForeverOnError,
		FilerTokenSource:       option.filerTokenSource,
		GetResumeTsNs: func() int64 {
			return resumeTsNsFor(processor)
		},
		Resubscribe: processor.ResubscribeCh(),
	}

	err = pb.FollowMetadata(pb.ServerAddress(*option.filerAddress), option.grpcDialOption, metadataFollowOption, processEventFnWithOffset)
	option.resumeTsNs = saveResumeOffset(option.grpcDialOption, pb.ServerAddress(*option.filerAddress), option.bucketsDir, processor, option.filerTokenSource)
	return err
}

// admitAroundUnmounts keeps the log order around a mount table that ends a mount:
// what was deleted before is deleted on the remote too, and what comes after stays.
func admitAroundUnmounts(processor *MetadataProcessor) pb.ProcessMetadataFunc {
	return func(resp *filer_pb.SubscribeMetadataResponse) error {
		unmounts := endsAMount(resp)
		if unmounts {
			processor.Drain()
		}
		processor.AddSyncJob(resp)
		if unmounts {
			processor.Drain()
		}
		return nil
	}
}

// endsAMount reports whether a mount of the table that an event replaced or
// deleted is not in the new one.
func endsAMount(resp *filer_pb.SubscribeMetadataResponse) bool {
	message := resp.GetEventNotification()
	if !isMountTable(resp.Directory, message.GetOldEntry()) {
		return false
	}
	var kept *remote_pb.RemoteStorageMapping
	if isMountTable(filer_pb.MetadataEventTargetDirectory(resp), message.NewEntry) {
		kept, _ = filer.UnmarshalRemoteStorageMappings(message.NewEntry.Content)
	}
	replaced, _ := filer.UnmarshalRemoteStorageMappings(message.OldEntry.Content)
	for dir, location := range replaced.Mappings {
		if !filer.IsSameRemoteLocation(kept.GetMappings()[dir], location) {
			return true
		}
	}
	return false
}

// noteStart notes the time by the clock of the filer, which stamps the changes
// that are followed from here.
func (option *RemoteGatewayOptions) noteStart() error {
	if err := option.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		pong, err := client.Ping(context.Background(), &filer_pb.PingRequest{})
		// A change is stamped up to half a second ahead of the clock.
		option.startedAtNs = pong.GetStartTimeNs() + int64(time.Second)
		return err
	}); err != nil {
		return fmt.Errorf("ask the filer for its time: %w", err)
	}
	return nil
}

// makeBucketedEventProcessor is the gateway half of the sync protocol
// documented atop filer_remote_sync_dir.go: the same source-of-truth rules
// applied per bucket, with each entry's object resolved through its own
// bucket's mount. Guards added to processUpdateEvent belong here too.
func (option *RemoteGatewayOptions) makeBucketedEventProcessor(filerSource *source.FilerSource) (pb.ProcessMetadataFunc, error) {

	// The mounts of today that a replay has not come to yet. It goes through
	// mount tables from before a bucket was mounted, and what happened in the
	// bucket until then is told apart by the time of the mount.
	option.mountsLock.RLock()
	later := maps.Clone(option.mappings.GetMappings())
	option.mountsLock.RUnlock()
	// Jobs of this stream can still run when the next one starts.
	startedAtNs := option.startedAtNs

	// keepLaterMounts puts them into a table of the log that took the place of
	// replaced. A table that had the mount or has it is where the replay comes to
	// it, so a table without it from then on has it unmounted. So has one written
	// since the start. The time of the mount does not tell: the gateway writes
	// the table some time after the creation of the bucket.
	keepLaterMounts := func(resp *filer_pb.SubscribeMetadataResponse, replaced, mappings *remote_pb.RemoteStorageMapping) {
		for bucket, mount := range later {
			had, has := replaced.Mappings[bucket], mappings.Mappings[bucket]
			if had.GetMountedAtNs() == mount.MountedAtNs || has.GetMountedAtNs() >= mount.MountedAtNs || eventTimeNs(resp) >= max(startedAtNs, mount.MountedAtNs) {
				delete(later, bucket)
			} else {
				// Also in place of an earlier mount of the bucket.
				mappings.Mappings[bucket] = mount
			}
		}
	}

	handleCreateBucket := func(entry *filer_pb.Entry, createdAtNs int64) error {
		if !entry.IsDirectory {
			return nil
		}
		if entry.RemoteEntry != nil {
			// this directory is imported from "remote.mount.buckets" or "remote.mount"
			return nil
		}
		remoteConf, remoteLocation, isNew, err := option.mountNewBucket(entry.Name, createdAtNs)
		if remoteLocation == nil || err != nil {
			return err
		}

		bucketName := remoteLocation.Bucket
		bucketPath := util.FullPath(option.bucketsDir).Child(entry.Name)
		client, err := remote_storage.GetRemoteStorage(remoteConf)
		if err != nil {
			option.dropOwnMount(string(bucketPath), remoteLocation, nil)
			return err
		}

		glog.V(0).Infof("create bucket %s", bucketName)
		if err := client.CreateBucket(bucketName); err != nil {
			option.dropOwnMount(string(bucketPath), remoteLocation, nil)
			return fmt.Errorf("create bucket %s in %s: %w", bucketName, remoteConf.Name, err)
		}
		if isNew {
			// What a deleted bucket left on the remote is not for the next one of the name.
			empty, err := isRemoteBucketEmpty(client, remoteLocation)
			if err == nil && !empty {
				err = fmt.Errorf("it has objects: %w", remote_storage.ErrBucketNameTaken)
			}
			if err != nil {
				option.dropOwnMount(string(bucketPath), remoteLocation, nil)
				return fmt.Errorf("create bucket %s in %s: %w", bucketName, remoteConf.Name, err)
			}
		}

		option.mountTableLock.Lock()
		defer option.mountTableLock.Unlock()
		// A copy: the insert gives it the time of the mount it finds in the
		// table, and other jobs read this one.
		return filer.InsertMountMapping(option, string(bucketPath), proto.Clone(remoteLocation).(*remote_pb.RemoteStorageLocation))

	}
	handleDeleteBucket := func(entry *filer_pb.Entry, renamed bool) error {
		if !entry.IsDirectory {
			return nil
		}

		client, remoteStorageMountLocation, err := option.findRemoteStorageClient(entry.Name)
		if err != nil {
			bucket := util.FullPath(option.bucketsDir).Child(entry.Name)
			if option.mountOf(string(bucket)) == nil {
				glog.V(0).Infof("remote bucket %s is not mounted, skipping delete", entry.Name)
				return nil
			}
			return fmt.Errorf("findRemoteStorageClient %s: %v", entry.Name, err)
		}

		glog.V(0).Infof("delete remote bucket %s", remoteStorageMountLocation.Bucket)
		err = client.DeleteBucket(remoteStorageMountLocation.Bucket)
		if errors.Is(err, remote_storage.ErrBucketNotEmpty) {
			// It would be refused again, and hold up the other buckets.
			glog.Warningf("bucket %s is gone, remote bucket %s stays: %v", entry.Name, remoteStorageMountLocation.Bucket, err)
			if renamed {
				// its mount is where the files that are renamed next come from
				return nil
			}
			err = nil
		}
		if err != nil {
			return fmt.Errorf("delete remote bucket %s: %w", remoteStorageMountLocation.Bucket, err)
		}

		bucketPath := util.FullPath(option.bucketsDir).Child(entry.Name)

		// A bucket that is created again under the name is mounted anew.
		unmounted := &remote_pb.RemoteStorageLocation{}
		option.mountsLock.Lock()
		delete(option.mappings.Mappings, string(bucketPath))
		option.addOwnMount(string(bucketPath), unmounted)
		option.mountsLock.Unlock()

		option.mountTableLock.Lock()
		defer option.mountTableLock.Unlock()
		removed, err := filer.DeleteMountMapping(option, string(bucketPath), remoteStorageMountLocation)
		if err != nil {
			// Mounted again for the next try, unless the table without it has come
			// or the stream has started again.
			option.dropOwnMount(string(bucketPath), unmounted, remoteStorageMountLocation)
		} else if !removed {
			// somebody else has written the table that will come
			option.dropOwnMount(string(bucketPath), unmounted, nil)
		}
		return err
	}

	// handleUnmountedBucket follows the deletion of a bucket whose mount the filer
	// has ended. Its remote bucket goes too if nothing is left in it.
	handleUnmountedBucket := func(name string, mounted *remote_pb.RemoteStorageLocation) error {
		bucketPath := string(util.FullPath(option.bucketsDir).Child(name))
		option.mountsLock.Lock()
		remoteConf, hasConf := option.remoteConfs[mounted.Name]
		// The table without the mount can come later than the next creation.
		if proto.Equal(option.mappings.GetMappings()[bucketPath], mounted) {
			delete(option.mappings.Mappings, bucketPath)
			option.addOwnMount(bucketPath, &remote_pb.RemoteStorageLocation{})
		}
		inUse := false
		for _, other := range option.mappings.GetMappings() {
			inUse = inUse || other.Name == mounted.Name && other.Bucket == mounted.Bucket
		}
		option.mountsLock.Unlock()
		if !hasConf || inUse || strings.Trim(mounted.Path, "/") != "" {
			glog.V(0).Infof("%s was deleted, %s stays", bucketPath, remote_storage.FormatLocation(mounted))
			return nil
		}

		client, err := remote_storage.GetRemoteStorage(remoteConf)
		if err != nil {
			return err
		}
		empty, err := isRemoteBucketEmpty(client, mounted)
		if err != nil {
			return fmt.Errorf("list remote bucket %s: %w", mounted.Bucket, err)
		}
		if !empty {
			glog.V(0).Infof("%s was deleted, remote bucket %s stays with what is in it", bucketPath, mounted.Bucket)
			return nil
		}
		glog.V(0).Infof("delete remote bucket %s", mounted.Bucket)
		err = client.DeleteBucket(mounted.Bucket)
		if errors.Is(err, remote_storage.ErrBucketNotEmpty) {
			// It would be refused again, and hold up the other buckets.
			glog.Warningf("%s was deleted, remote bucket %s stays: %v", bucketPath, mounted.Bucket, err)
			return nil
		}
		if err != nil {
			return fmt.Errorf("delete remote bucket %s: %w", mounted.Bucket, err)
		}
		return nil
	}

	handleEtcRemoteChanges := func(resp *filer_pb.SubscribeMetadataResponse) error {
		option.mountsLock.Lock()
		defer option.mountsLock.Unlock()
		message := resp.EventNotification
		if metadataEventUpdatesDirectory(resp, filer.DirectoryEtcRemote) {
			// update
			if message.NewEntry.Name == filer.REMOTE_STORAGE_MOUNT_FILE {
				newMappings, readErr := filer.UnmarshalRemoteStorageMappings(message.NewEntry.Content)
				if readErr != nil {
					return fmt.Errorf("unmarshal mappings: %w", readErr)
				}
				if newMappings.PrimaryBucketStorageName == "" {
					newMappings.PrimaryBucketStorageName = option.mappings.PrimaryBucketStorageName
				}
				// An unreadable old table is logged, and tells nothing.
				replaced, _ := filer.UnmarshalRemoteStorageMappings(message.OldEntry.GetContent())
				keepLaterMounts(resp, replaced, newMappings)
				option.applyOwnMounts(newMappings)
				option.mappings = newMappings
			}
			if strings.HasSuffix(message.NewEntry.Name, filer.REMOTE_STORAGE_CONF_SUFFIX) {
				conf := &remote_pb.RemoteConf{}
				if err := proto.Unmarshal(message.NewEntry.Content, conf); err != nil {
					return fmt.Errorf("unmarshal %s/%s: %v", filer.DirectoryEtcRemote, message.NewEntry.Name, err)
				}
				option.remoteConfs[conf.Name] = conf
			}
		} else if metadataEventRemovesFromDirectory(resp, filer.DirectoryEtcRemote) {
			// deletion
			if message.OldEntry.Name == filer.REMOTE_STORAGE_MOUNT_FILE {
				option.mappings = &remote_pb.RemoteStorageMapping{
					PrimaryBucketStorageName: option.mappings.PrimaryBucketStorageName,
					Mappings:                 map[string]*remote_pb.RemoteStorageLocation{},
				}
				deleted, _ := filer.UnmarshalRemoteStorageMappings(message.OldEntry.GetContent())
				keepLaterMounts(resp, deleted, option.mappings)
				option.applyOwnMounts(option.mappings)
			}
			if strings.HasSuffix(message.OldEntry.Name, filer.REMOTE_STORAGE_CONF_SUFFIX) {
				conf := &remote_pb.RemoteConf{}
				if err := proto.Unmarshal(message.OldEntry.Content, conf); err != nil {
					return fmt.Errorf("unmarshal %s/%s: %v", filer.DirectoryEtcRemote, message.OldEntry.Name, err)
				}
				delete(option.remoteConfs, conf.Name)
			}
		}

		return nil
	}

	eachEntryFunc := func(resp *filer_pb.SubscribeMetadataResponse) error {
		message := resp.EventNotification
		sourceInEtcRemote, targetInEtcRemote := metadataEventDirectoryMembership(resp, filer.DirectoryEtcRemote)
		if sourceInEtcRemote || targetInEtcRemote {
			return handleEtcRemoteChanges(resp)
		}

		if filer_pb.IsEmpty(resp) {
			return nil
		}
		if option.beforeMount(resp) {
			left, err := leftByMount(filerSource, resp)
			if left == nil || err != nil {
				return err
			}
			resp, message = left, left.EventNotification
		}
		if filer_pb.IsCreate(resp) {
			if message.NewParentPath == option.bucketsDir {
				if isSystemPath(message.NewParentPath, message.NewEntry.Name) {
					return nil
				}
				err := handleCreateBucket(message.NewEntry, eventTimeNs(resp))
				if errors.Is(err, remote_storage.ErrBucketNameInvalid) || errors.Is(err, remote_storage.ErrBucketNameTaken) && !*option.createBucketRandomSuffix {
					// The next try would have the same name, and no bucket is
					// synchronized past a creation that fails.
					glog.Errorf("bucket %s is not synchronized: %v", message.NewEntry.Name, err)
					return nil
				}
				return err
			}
			if isMultipartUploadFile(message.NewParentPath, message.NewEntry.Name) {
				return nil
			}
			if isSystemPath(message.NewParentPath, message.NewEntry.Name) {
				return nil
			}
			// Propagate delete markers as deletions on the remote.
			// Delete markers are zero-content version entries, so they
			// would be filtered out by the HasData check below.
			if isDeleteMarker(message.NewEntry) {
				if newParent, newName, ok := rewriteVersionedSourcePath(message.NewParentPath, message.NewEntry); ok {
					bucket, remoteStorageMountLocation, remoteStorage, ok := option.detectBucketInfo(newParent)
					if !ok {
						return nil
					}
					client, err := remote_storage.GetRemoteStorage(remoteStorage)
					if err != nil {
						return err
					}
					dest := toRemoteStorageLocation(bucket, util.NewFullPath(newParent, newName), remoteStorageMountLocation)
					return syncDeleteMarker(client, option, message, dest)
				}
				return nil
			}
			if !filer.HasData(message.NewEntry) && !isWholeEmptyFile(message.NewEntry) {
				return nil
			}
			bucket, remoteStorageMountLocation, remoteStorage, ok := option.detectBucketInfo(message.NewParentPath)
			if !ok {
				return nil
			}
			client, err := remote_storage.GetRemoteStorage(remoteStorage)
			if err != nil {
				return err
			}
			glog.V(2).Infof("create: %s/%s ts_ns=%d", filer_pb.MetadataEventTargetDirectory(resp), message.GetNewEntry().GetName(), resp.TsNs)
			if !shouldSendToRemote(message.NewEntry) {
				glog.V(2).Infof("skipping creating: %s/%s ts_ns=%d", filer_pb.MetadataEventTargetDirectory(resp), message.GetNewEntry().GetName(), resp.TsNs)
				return nil
			}
			// Rewrite internal versioning paths to the original S3 key
			// to prevent double-versioning when central also has versioning enabled
			parentPath, entryName := message.NewParentPath, message.NewEntry.Name
			isRewrittenVersion := false
			if newParent, newName, ok := rewriteVersionedSourcePath(parentPath, message.NewEntry); ok {
				glog.V(0).Infof("rewrite versioned path %s/%s -> %s/%s", parentPath, entryName, newParent, newName)
				parentPath, entryName = newParent, newName
				isRewrittenVersion = true
			}
			dest := toRemoteStorageLocation(bucket, util.NewFullPath(parentPath, entryName), remoteStorageMountLocation)
			if message.NewEntry.IsDirectory {
				glog.V(0).Infof("mkdir  %s", remote_storage.FormatLocation(dest))
				return client.WriteDirectory(dest, message.NewEntry)
			}
			if isRewrittenVersion {
				if locked, err := nullVersionLocked(option, message.NewParentPath); locked || err != nil {
					return err
				}
			}
			glog.V(0).Infof("create %s", remote_storage.FormatLocation(dest))
			remoteEntry, writeErr := retriedWriteFile(client, filerSource, message.NewParentPath, message.NewEntry, dest)
			if errors.Is(writeErr, errSuperseded) {
				glog.Errorf("skipping %s: %v", remote_storage.FormatLocation(dest), writeErr)
				return nil
			}
			if errors.Is(writeErr, errNotUploadable) {
				// logged and counted by retriedWriteFile; nothing can upload it
				return nil
			}
			if writeErr != nil {
				return writeErr
			}
			// Skip updateLocalEntry for versioned rewrites: an entry at
			// the logical key (e.g. file.xml) is another version, and
			// stamping the internal v_* entry with a RemoteEntry for
			// the logical key is semantically wrong.
			// Replay is safe because S3 PutObject is idempotent.
			if isRewrittenVersion {
				return nil
			}
			return updateLocalEntry(option, message.NewParentPath, message.NewEntry, remoteEntry, client, dest)
		}
		if filer_pb.IsDelete(resp) {
			if mounted := filer.EndedMount(message.OldEntry); mounted != nil && resp.Directory == option.bucketsDir {
				return handleUnmountedBucket(message.OldEntry.Name, mounted)
			}
			if filer.IsMetadataOnlyDelete(message.OldEntry) {
				glog.V(2).Infof("skipping remote delete of metadata-only delete: %s/%s", resp.Directory, message.OldEntry.Name)
				return nil
			}
			if resp.Directory == option.bucketsDir {
				if isSystemPath(resp.Directory, message.OldEntry.Name) {
					return nil
				}
				return handleDeleteBucket(message.OldEntry, false)
			}
			bucket, remoteStorageMountLocation, remoteStorage, ok := option.detectBucketInfo(resp.Directory)
			if !ok {
				return nil
			}
			client, err := remote_storage.GetRemoteStorage(remoteStorage)
			if err != nil {
				return err
			}
			return processDeleteEvent(option, client, string(bucket), remoteStorageMountLocation, resp)
		}
		if message.OldEntry != nil && message.NewEntry != nil {
			if resp.Directory == option.bucketsDir {
				if message.NewParentPath == option.bucketsDir {
					if message.OldEntry.Name == message.NewEntry.Name {
						return nil
					}
					if isSystemPath(resp.Directory, message.OldEntry.Name) || isSystemPath(message.NewParentPath, message.NewEntry.Name) {
						return nil
					}
					if err := handleCreateBucket(message.NewEntry, eventTimeNs(resp)); err != nil {
						return err
					}
					if err := handleDeleteBucket(message.OldEntry, true); err != nil {
						return err
					}
				}
			}
			if isMultipartUploadFile(message.NewParentPath, message.NewEntry.Name) {
				return nil
			}
			// Skip updates to internal version paths
			if isVersionedPath(message.NewParentPath, message.NewEntry) {
				if releasesVersionLock(message.OldEntry, message.NewEntry) {
					return syncGatewayKeptDeleteMarker(option, option, message.NewParentPath, message.NewEntry)
				}
				glog.V(2).Infof("skipping update of internal version path: %s/%s", message.NewParentPath, message.NewEntry.Name)
				return nil
			}
			if isSystemPath(message.NewParentPath, message.NewEntry.Name) {
				return nil
			}
			oldBucket, oldRemoteStorageMountLocation, oldRemoteStorage, oldOk := option.detectBucketInfo(resp.Directory)
			newBucket, newRemoteStorageMountLocation, newRemoteStorage, newOk := option.detectBucketInfo(message.NewParentPath)
			if oldOk && newOk {
				client, err := remote_storage.GetRemoteStorage(oldRemoteStorage)
				if err != nil {
					return err
				}
				if resp.Directory == message.NewParentPath && message.OldEntry.Name == message.NewEntry.Name {
					if filer.RemovesPrefixObject(message) {
						return deleteEntryObject(option, client, string(oldBucket), oldRemoteStorageMountLocation, resp)
					}
					// update the same entry; the sync-stamp check holds only
					// for updates in place: a rename keeps the mtime, so a
					// synced or pending-stamped rename must still run
					if !shouldSendToRemote(message.NewEntry) {
						glog.V(2).Infof("skipping updating: %s/%s ts_ns=%d", filer_pb.MetadataEventTargetDirectory(resp), message.GetNewEntry().GetName(), resp.TsNs)
						return nil
					}
					if message.NewEntry.IsDirectory {
						// update directory property
						return nil
					}
					if message.OldEntry.RemoteEntry != nil && filer.IsSameData(message.OldEntry, message.NewEntry) {
						glog.V(2).Infof("update meta: %s/%s ts_ns=%d", filer_pb.MetadataEventTargetDirectory(resp), message.GetNewEntry().GetName(), resp.TsNs)
						oldDest := toRemoteStorageLocation(oldBucket, util.NewFullPath(resp.Directory, message.OldEntry.Name), oldRemoteStorageMountLocation)
						updated, err := client.UpdateFileMetadata(oldDest, message.OldEntry, message.NewEntry)
						if err != nil {
							return unlessObjectDeleted(option, message, err)
						}
						remoteEntry := message.NewEntry.RemoteEntry
						if remoteEntry == nil {
							remoteEntry = message.OldEntry.RemoteEntry
						}
						// the metadata write can rewrite the object (S3 copies
						// it in place for a Content-Encoding change, minting a
						// new ETag): restamp from the object the update
						// produced when the backend reports it
						if updated != nil {
							remoteEntry = updated
						} else if recentUploads.supersedes(oldDest, remoteEntry) {
							glog.V(2).Infof("skipping restamp of %s: its upload is unstamped", remote_storage.FormatLocation(oldDest))
							return nil
						}
						return updateLocalEntry(option, message.NewParentPath, message.NewEntry, remoteEntry, client, oldDest)
					}
					if isDroppedLocalCopy(message.NewEntry) {
						// remote.uncache, eviction, or remote.meta.sync dropped
						// the local copy: the object at this key is the entry's
						// content, and uploading the chunkless entry replaces
						// it with zero bytes
						glog.V(2).Infof("skipping update of remote-only entry: %s/%s ts_ns=%d", filer_pb.MetadataEventTargetDirectory(resp), message.GetNewEntry().GetName(), resp.TsNs)
						return nil
					}
					newDest := toRemoteStorageLocation(newBucket, util.NewFullPath(message.NewParentPath, message.NewEntry.Name), newRemoteStorageMountLocation)
					remoteEntry, writeErr := retriedWriteFile(client, filerSource, message.NewParentPath, message.NewEntry, newDest)
					if errors.Is(writeErr, errSuperseded) {
						glog.Errorf("skipping %s: %v", remote_storage.FormatLocation(newDest), writeErr)
						return nil
					}
					if errors.Is(writeErr, errNotUploadable) {
						// logged and counted by retriedWriteFile; nothing can upload it
						return nil
					}
					if writeErr != nil {
						return writeErr
					}
					return updateLocalEntry(option, message.NewParentPath, message.NewEntry, remoteEntry, client, newDest)
				}
			}

			// the following is entry rename
			var oldDest *remote_pb.RemoteStorageLocation
			if oldOk {
				oldDest = toRemoteStorageLocation(oldBucket, util.NewFullPath(resp.Directory, message.OldEntry.Name), oldRemoteStorageMountLocation)
			}
			if newOk && !message.NewEntry.IsDirectory {
				// A remote-only entry's content is the object its
				// renamed-from path maps to; copying it on the remote
				// completes the rename. Deleting the source and uploading
				// the chunkless entry would lose the only copy.
				current, err := currentEntry(filerSource, message.NewParentPath, message.NewEntry.Name)
				if err != nil {
					return err
				}
				if isRemoteOnly(current) {
					if err := gatewayRemoteOnlyRename(option, option, resp, current); err != nil {
						return err
					}
					// a pending entry the filer copied on this rename
					// leaves the source its marker named
					return releaseGatewayRenamedSource(filerSource, option, message)
				}
				if current == nil && len(message.NewEntry.Extended[filer.ExtRemoteRenameSourceKey]) > 0 {
					// the rename's copy was pending and the entry has moved
					// on: a later rename carries the source in its own
					// marker and finishes or releases it, so this leaves it
					glog.V(0).Infof("keep %s: the pending rename moved on", util.NewFullPath(resp.Directory, message.OldEntry.Name))
					return nil
				}
			}
			// deleteOldFile removes the renamed-from object. When the entry
			// is written to a new key too, that runs first: the old key can
			// hold the only remote copy, and a rename whose local data turns
			// out to be gone (errSourceGone) leaves it where it is.
			var deleteOldFile func() error
			if oldOk {
				client, err := remote_storage.GetRemoteStorage(oldRemoteStorage)
				if err != nil {
					return err
				}
				if message.OldEntry.IsDirectory {
					return client.RemoveDirectory(oldDest)
				}
				if !newOk && isRemoteOnly(message.OldEntry) {
					glog.V(0).Infof("keep %s: the renamed entry's only content", remote_storage.FormatLocation(oldDest))
					return nil
				}
				deleteOldFile = func() error {
					glog.V(0).Infof("delete %s", remote_storage.FormatLocation(oldDest))
					if err := deleteRemoteFileIfUnchanged(client, oldDest, recentUploads.deleteStamps(oldDest, message.OldEntry.GetRemoteEntry())...); err != nil {
						return err
					}
					recentUploads.forget(oldDest)
					return nil
				}
				if !newOk || message.NewEntry.IsDirectory {
					if err := deleteOldFile(); err != nil {
						return err
					}
					deleteOldFile = nil
				}
			}
			if newOk {
				client, err := remote_storage.GetRemoteStorage(newRemoteStorage)
				if err != nil {
					return err
				}
				newDest := toRemoteStorageLocation(newBucket, util.NewFullPath(message.NewParentPath, message.NewEntry.Name), newRemoteStorageMountLocation)
				if message.NewEntry.IsDirectory {
					return client.WriteDirectory(newDest, message.NewEntry)
				}
				remoteEntry, writeErr := retriedWriteFile(client, filerSource, message.NewParentPath, message.NewEntry, newDest)
				if errors.Is(writeErr, errNotUploadable) {
					// logged and counted by retriedWriteFile; nothing can
					// upload it, and the old object stays
					if deleteOldFile != nil {
						glog.Errorf("not uploaded: keeping %s (renamed to %s)", remote_storage.FormatLocation(oldDest), remote_storage.FormatLocation(newDest))
					}
					return nil
				}
				if writeErr != nil && !errors.Is(writeErr, errSuperseded) {
					return writeErr
				}
				if errors.Is(writeErr, errSuperseded) {
					glog.Errorf("skipping %s: %v", remote_storage.FormatLocation(newDest), writeErr)
					if deleteOldFile != nil {
						if err := gatewaySupersededRename(filerSource, option, option, resp, deleteOldFile); err != nil {
							return err
						}
					}
					return releaseGatewayRenamedSource(filerSource, option, message)
				}
				if deleteOldFile != nil {
					if err := deleteOldFile(); err != nil {
						return err
					}
				}
				if err := updateLocalEntry(option, message.NewParentPath, message.NewEntry, remoteEntry, client, newDest); err != nil {
					return err
				}
				return releaseGatewayRenamedSource(filerSource, option, message)
			}
		}

		return nil
	}
	return retryKeptVersion(option, eachEntryFunc), nil
}

// gatewaySupersededRename settles the renamed-from object of a rename the
// filer has moved past, as uploadCurrentEntry does for filer.remote.sync: a
// remote-only entry is copied from it; otherwise it no longer holds the
// entry's content (the entry is gone, the superseding event writes its new
// content to the new key, or a later rename's source holds it), so it goes.
func gatewaySupersededRename(filerSource, filerClient filer_pb.FilerClient, option *RemoteGatewayOptions, resp *filer_pb.SubscribeMetadataResponse, deleteOldFile func() error) error {
	message := resp.EventNotification
	current, err := currentEntry(filerSource, message.NewParentPath, message.NewEntry.Name)
	if err != nil {
		return err
	}
	if isRemoteOnly(current) {
		if err := gatewayRemoteOnlyRename(filerClient, option, resp, current); err != nil {
			return err
		}
		src := util.FullPath(current.Extended[filer.ExtRemoteRenameSourceKey])
		if src == "" || src == util.NewFullPath(resp.Directory, message.OldEntry.Name) {
			return nil
		}
		// copied from an earlier rename's source: the entry no longer reads
		// the old object
	}
	return deleteOldFile()
}

// gatewayRemoteOnlyRename completes a rename whose content exists only as
// the object the renamed-from path maps to: the chunkless entry has nothing
// to upload. When the destination already holds what the entry's stamp
// describes (an earlier run copied it), only the stamp is refreshed.
// Otherwise the source object is copied over, the entry is stamped with the
// copy so reads stop resolving through the pending-source marker, and the
// source goes only while it is still the object the stamp describes. A source
// outside the gateway's coverage is never touched; the rename then completes
// only out of what the destination already holds. With neither object present
// the content is lost: the event fails and holds the offset for recovery.
func gatewayRemoteOnlyRename(filerClient filer_pb.FilerClient, option *RemoteGatewayOptions, resp *filer_pb.SubscribeMetadataResponse, current *filer_pb.Entry) error {
	message := resp.EventNotification
	srcPath := util.FullPath(current.Extended[filer.ExtRemoteRenameSourceKey])
	if srcPath == "" {
		srcPath = util.NewFullPath(resp.Directory, message.OldEntry.Name)
	}
	newBucket, newMountLocation, newStorage, ok := option.detectBucketInfo(message.NewParentPath)
	if !ok {
		return nil
	}
	client, err := remote_storage.GetRemoteStorage(newStorage)
	if err != nil {
		return err
	}
	dest := toRemoteStorageLocation(newBucket, util.NewFullPath(message.NewParentPath, current.Name), newMountLocation)
	stamp := message.OldEntry.GetRemoteEntry()
	if stamp == nil {
		stamp = proto.Clone(current.RemoteEntry).(*filer_pb.RemoteEntry)
	}

	// a source outside the gateway's coverage stays untouched; the rename
	// may only complete out of what the destination already holds
	srcDir, _ := srcPath.DirAndName()
	var srcClient remote_storage.RemoteStorageClient
	var source renameSource
	if srcBucket, srcMountLocation, srcStorage, ok := option.detectBucketInfo(srcDir); ok {
		if srcClient, err = remote_storage.GetRemoteStorage(srcStorage); err != nil {
			return err
		}
		source = renameSource{path: srcPath, loc: toRemoteStorageLocation(srcBucket, srcPath, srcMountLocation), stamp: stamp}
	}
	if existing, statErr := client.StatFile(dest); statErr == nil {
		if remote_storage.Describes(current.RemoteEntry, existing) {
			glog.V(0).Infof("%s already holds the renamed content", remote_storage.FormatLocation(dest))
			if len(current.Extended[filer.ExtRemoteRenameSourceKey]) > 0 {
				if err := updateLocalEntry(filerClient, message.NewParentPath, current, existing, client, dest); err != nil {
					return err
				}
			}
			if srcClient == nil {
				return nil
			}
			return deleteRenameSource(filerClient, srcClient, message.NewParentPath, current.Name, source, stamp)
		}
		glog.V(0).Infof("%s holds an object the entry does not describe (size %d, want %d); replacing it from %s", remote_storage.FormatLocation(dest), existing.RemoteSize, current.RemoteEntry.RemoteSize, srcPath)
	} else if !errors.Is(statErr, remote_storage.ErrRemoteObjectNotFound) {
		return statErr
	}
	if srcClient == nil {
		return fmt.Errorf("rename source %s is not under a mounted bucket and %s does not hold the content", srcPath, remote_storage.FormatLocation(dest))
	}
	stat, err := srcClient.StatFile(source.loc)
	if errors.Is(err, remote_storage.ErrRemoteObjectNotFound) {
		return fmt.Errorf("%s: content is on neither %s nor %s", util.NewFullPath(message.NewParentPath, current.Name), remote_storage.FormatLocation(source.loc), remote_storage.FormatLocation(dest))
	}
	if err != nil {
		return err
	}
	reader, err := openRemoteObject(srcClient, source.loc, stat.RemoteSize)
	if err != nil {
		return err
	}
	defer reader.Close()
	glog.V(0).Infof("copy %s -> %s", remote_storage.FormatLocation(source.loc), remote_storage.FormatLocation(dest))
	remoteEntry, err := client.WriteFile(dest, current, reader)
	if err != nil {
		return err
	}
	if err := updateLocalEntry(filerClient, message.NewParentPath, current, remoteEntry, client, dest); err != nil {
		return err
	}
	return deleteRenameSource(filerClient, srcClient, message.NewParentPath, current.Name, source, stamp)
}

// syncGatewayKeptDeleteMarker runs syncKeptDeleteMarker against the object
// key that the version file's bucket mount maps to.
func syncGatewayKeptDeleteMarker(filerClient filer_pb.FilerClient, option *RemoteGatewayOptions, versionsDir string, version *filer_pb.Entry) error {
	newParent, newName, ok := rewriteVersionedSourcePath(versionsDir, version)
	if !ok {
		return nil
	}
	bucket, remoteStorageMountLocation, remoteStorage, ok := option.detectBucketInfo(newParent)
	if !ok {
		return nil
	}
	client, err := remote_storage.GetRemoteStorage(remoteStorage)
	if err != nil {
		return err
	}
	dest := toRemoteStorageLocation(bucket, util.NewFullPath(newParent, newName), remoteStorageMountLocation)
	return syncKeptDeleteMarker(client, filerClient, versionsDir, dest)
}

// releaseGatewayRenamedSource releases the pending source a rename's old
// entry read, once the renamed entry no longer reads through a marker: the
// gateway-side releaseRenamedSource, with the source resolved through its
// own bucket's mount.
func releaseGatewayRenamedSource(filerSource filer_pb.FilerClient, option *RemoteGatewayOptions, message *filer_pb.EventNotification) error {
	srcPath := util.FullPath(message.OldEntry.GetExtended()[filer.ExtRemoteRenameSourceKey])
	if srcPath == "" {
		return nil
	}
	current, err := currentEntry(filerSource, message.NewParentPath, message.NewEntry.Name)
	if err != nil {
		return err
	}
	if current != nil && len(current.Extended[filer.ExtRemoteRenameSourceKey]) > 0 {
		return nil
	}
	srcDir, srcName := srcPath.DirAndName()
	srcBucket, srcMountLocation, srcStorage, ok := option.detectBucketInfo(srcDir)
	if !ok {
		return nil
	}
	current, err = currentEntry(filerSource, srcDir, srcName)
	if err != nil {
		return err
	}
	if isRemoteOnly(current) {
		glog.V(0).Infof("keep %s: a remote-only entry holds the pending rename's source", srcPath)
		return nil
	}
	srcClient, err := remote_storage.GetRemoteStorage(srcStorage)
	if err != nil {
		return err
	}
	srcLoc := toRemoteStorageLocation(srcBucket, srcPath, srcMountLocation)
	glog.V(0).Infof("delete %s, the source of a pending rename", remote_storage.FormatLocation(srcLoc))
	return deleteRemoteFileIfUnchanged(srcClient, srcLoc, message.OldEntry.GetRemoteEntry())
}

// mountNewBucket mounts a bucket that was created locally, before its events
// are followed, and returns where. A nil location means the bucket is not to be
// created on a remote storage. isNew is false when it was mounted already.
func (option *RemoteGatewayOptions) mountNewBucket(name string, createdAtNs int64) (remoteConf *remote_pb.RemoteConf, remoteLocation *remote_pb.RemoteStorageLocation, isNew bool, err error) {
	option.mountsLock.Lock()
	defer option.mountsLock.Unlock()

	if option.mappings.PrimaryBucketStorageName != "" && *option.createBucketAt == "" {
		*option.createBucketAt = option.mappings.PrimaryBucketStorageName
		glog.V(0).Infof("%s is set as the primary remote storage", *option.createBucketAt)
	}
	if len(option.mappings.Mappings) == 1 && *option.createBucketAt == "" {
		for _, mount := range option.mappings.Mappings {
			*option.createBucketAt = mount.Name
			glog.V(0).Infof("%s is set as the only remote storage", *option.createBucketAt)
		}
	}
	if *option.createBucketAt == "" {
		return nil, nil, false, nil
	}
	remoteConf, found := option.remoteConfs[*option.createBucketAt]
	if !found {
		return nil, nil, false, fmt.Errorf("un-configured remote storage %s", *option.createBucketAt)
	}

	bucketName := strings.ToLower(name)
	if *option.include != "" {
		if ok, _ := filepath.Match(*option.include, name); !ok {
			return nil, nil, false, nil
		}
	}
	if *option.exclude != "" {
		if ok, _ := filepath.Match(*option.exclude, name); ok {
			return nil, nil, false, nil
		}
	}

	bucketPath := util.FullPath(option.bucketsDir).Child(name)
	remoteLocation, found = option.mappings.Mappings[string(bucketPath)]
	if !found {
		if *option.createBucketRandomSuffix {
			// https://docs.aws.amazon.com/AmazonS3/latest/userguide/bucketnamingrules.html
			if len(bucketName)+5 > 63 {
				bucketName = bucketName[:58]
			}
			bucketName = fmt.Sprintf("%s-%04d", bucketName, rand.Uint32()%10000)
		}
		remoteLocation = &remote_pb.RemoteStorageLocation{
			Name:   *option.createBucketAt,
			Bucket: bucketName,
			Path:   "/",
			// tells a replay what is from before the bucket
			MountedAtNs: createdAtNs,
		}
		// need to add new mapping here before getting updates from metadata tailing
		option.mappings.Mappings[string(bucketPath)] = remoteLocation
		option.addOwnMount(string(bucketPath), remoteLocation)
	} else if at := remoteLocation.MountedAtNs; (at == createdAtNs || at == 0) && len(option.ownMounts[string(bucketPath)]) == 0 {
		// A replay of the creation that made this mount, which is in the table.
		// The remote may refuse to create its bucket twice.
		return nil, nil, false, nil
	}

	return remoteConf, remoteLocation, !found, nil
}

// isRemoteBucketEmpty reports whether there is no object in a remote bucket, or no
// such bucket any more.
func isRemoteBucketEmpty(client remote_storage.RemoteStorageClient, mounted *remote_pb.RemoteStorageLocation) (bool, error) {
	if checker, ok := client.(remote_storage.RemoteStorageBucketChecker); ok {
		return checker.IsBucketEmpty(mounted.Bucket)
	}
	errNotEmpty := errors.New("not empty")
	found := false
	err := client.ListDirectory(context.Background(), &remote_pb.RemoteStorageLocation{Name: mounted.Name, Bucket: mounted.Bucket, Path: "/"}, func(string, string, bool, *filer_pb.RemoteEntry) error {
		found = true
		return errNotEmpty
	})
	if found {
		return false, nil
	}
	// The deletion can come twice, and its bucket is gone then.
	if err == nil || errors.Is(err, remote_storage.ErrBucketNotFound) {
		return true, nil
	}
	buckets, listErr := client.ListBuckets()
	if listErr != nil {
		return false, err
	}
	for _, bucket := range buckets {
		if bucket.Name == mounted.Bucket {
			return false, err
		}
	}
	return true, nil
}

// addOwnMount notes that the gateway is about to write the mount of a bucket to
// the table, an empty one to unmount it. The caller holds mountsLock.
func (option *RemoteGatewayOptions) addOwnMount(bucketPath string, mount *remote_pb.RemoteStorageLocation) {
	if option.ownMounts == nil {
		option.ownMounts = make(map[string][]*remote_pb.RemoteStorageLocation)
	}
	option.ownMounts[bucketPath] = append(option.ownMounts[bucketPath], mount)
}

// dropOwnMount takes back the last addOwnMount of a bucket, if that was for mount:
// the bucket is mounted as it was before, or not at all.
func (option *RemoteGatewayOptions) dropOwnMount(bucketPath string, mount, before *remote_pb.RemoteStorageLocation) {
	option.mountsLock.Lock()
	defer option.mountsLock.Unlock()
	wrote := option.ownMounts[bucketPath]
	if len(wrote) == 0 || wrote[len(wrote)-1] != mount {
		return
	}
	if option.ownMounts[bucketPath] = wrote[:len(wrote)-1]; len(wrote) == 1 {
		delete(option.ownMounts, bucketPath)
	}
	if before != nil {
		option.mappings.Mappings[bucketPath] = before
	} else {
		delete(option.mappings.Mappings, bucketPath)
	}
}

// applyOwnMounts brings a table of the log up to what the gateway wrote after
// it. The tables come in the order they were written, so one that has what the
// oldest write left is from that write or later. Files written to a bucket
// without its mount would never go up. The caller holds mountsLock.
func (option *RemoteGatewayOptions) applyOwnMounts(mappings *remote_pb.RemoteStorageMapping) {
	for bucket, mounts := range option.ownMounts {
		has, wrote := mappings.Mappings[bucket], mounts[0]
		// The same place at an earlier time is the mount of a bucket deleted since.
		earlier := has.GetMountedAtNs() != 0 && has.GetMountedAtNs() < wrote.GetMountedAtNs()
		if !earlier && has.GetName() == wrote.GetName() && has.GetBucket() == wrote.GetBucket() && has.GetPath() == wrote.GetPath() {
			if mounts = mounts[1:]; len(mounts) == 0 {
				delete(option.ownMounts, bucket)
				continue
			}
			option.ownMounts[bucket] = mounts
		}
		if last := mounts[len(mounts)-1]; last.Name != "" {
			mappings.Mappings[bucket] = last
		} else {
			delete(mappings.Mappings, bucket)
		}
	}
}

// mountOf returns where bucketPath is mounted, nil if it is not.
func (option *RemoteGatewayOptions) mountOf(bucketPath string) *remote_pb.RemoteStorageLocation {
	option.mountsLock.RLock()
	defer option.mountsLock.RUnlock()
	return option.mappings.GetMappings()[bucketPath]
}

func (option *RemoteGatewayOptions) findRemoteStorageClient(bucketName string) (client remote_storage.RemoteStorageClient, remoteStorageMountLocation *remote_pb.RemoteStorageLocation, err error) {
	bucket := util.FullPath(option.bucketsDir).Child(bucketName)

	option.mountsLock.RLock()
	remoteStorageMountLocation, isMounted := option.mappings.Mappings[string(bucket)]
	remoteConf, hasClient := option.remoteConfs[remoteStorageMountLocation.GetName()]
	option.mountsLock.RUnlock()
	if !isMounted {
		return nil, remoteStorageMountLocation, fmt.Errorf("%s is not mounted", bucket)
	}
	if !hasClient {
		return nil, remoteStorageMountLocation, fmt.Errorf("%s mounted to un-configured %+v", bucket, remoteStorageMountLocation)
	}

	client, err = remote_storage.GetRemoteStorage(remoteConf)
	if err != nil {
		return nil, remoteStorageMountLocation, err
	}
	return client, remoteStorageMountLocation, nil
}

func (option *RemoteGatewayOptions) detectBucketInfo(actualDir string) (bucket util.FullPath, remoteStorageMountLocation *remote_pb.RemoteStorageLocation, remoteConf *remote_pb.RemoteConf, ok bool) {
	option.mountsLock.RLock()
	defer option.mountsLock.RUnlock()

	bucket, ok = extractBucketPath(option.bucketsDir, actualDir)
	if !ok {
		return "", nil, nil, false
	}
	var isMounted bool
	remoteStorageMountLocation, isMounted = option.mappings.Mappings[string(bucket)]
	if !isMounted {
		glog.Warningf("%s is not mounted", bucket)
		return "", nil, nil, false
	}
	var hasClient bool
	remoteConf, hasClient = option.remoteConfs[remoteStorageMountLocation.Name]
	if !hasClient {
		glog.Warningf("%s mounted to un-configured %+v", bucket, remoteStorageMountLocation)
		return "", nil, nil, false
	}
	return bucket, remoteStorageMountLocation, remoteConf, true
}

// beforeMount reports whether resp happened before a bucket it touches was
// mounted. The creation and deletion of the bucket itself belong to it.
func (option *RemoteGatewayOptions) beforeMount(resp *filer_pb.SubscribeMetadataResponse) bool {
	before := func(dir string, entry *filer_pb.Entry) bool {
		if entry == nil {
			return false
		}
		bucket, ok := extractBucketPath(option.bucketsDir, string(util.NewFullPath(dir, entry.Name)))
		return ok && beforeMount(resp, option.mountOf(string(bucket)))
	}
	message := resp.EventNotification
	return before(resp.Directory, message.OldEntry) || before(message.NewParentPath, message.NewEntry)
}

func extractBucketPath(bucketsDir, dir string) (util.FullPath, bool) {
	if bucketPath, ok := util.ExtractBucketPath(bucketsDir, dir, false); ok {
		return util.FullPath(bucketPath), true
	}
	return "", false
}

func (option *RemoteGatewayOptions) collectRemoteStorageConf() (err error) {

	mappings, err := filer.ReadMountMappings(option.grpcDialOption, pb.ServerAddress(*option.filerAddress), option.filerTokenSource)
	if err != nil {
		if err == filer_pb.ErrNotFound {
			return fmt.Errorf("remote storage is not configured in filer server")
		}
		return err
	}

	remoteConfs := make(map[string]*remote_pb.RemoteConf)
	var lastConfName string
	err = filer_pb.List(context.Background(), option, filer.DirectoryEtcRemote, "", func(entry *filer_pb.Entry, isLast bool) error {
		if !strings.HasSuffix(entry.Name, filer.REMOTE_STORAGE_CONF_SUFFIX) {
			return nil
		}
		conf := &remote_pb.RemoteConf{}
		if err := proto.Unmarshal(entry.Content, conf); err != nil {
			return fmt.Errorf("unmarshal %s/%s: %v", filer.DirectoryEtcRemote, entry.Name, err)
		}
		remoteConfs[conf.Name] = conf
		lastConfName = conf.Name
		return nil
	}, "", false, math.MaxUint32)
	if err != nil {
		return err
	}

	if mappings.PrimaryBucketStorageName == "" && len(remoteConfs) == 1 {
		glog.V(0).Infof("%s is set to the default remote storage", lastConfName)
		mappings.PrimaryBucketStorageName = lastConfName
	}

	// Jobs of the stream before may still be running. A mount that is not in the
	// table could not be made, and is made again under another name.
	option.mountsLock.Lock()
	defer option.mountsLock.Unlock()
	option.mappings, option.remoteConfs, option.ownMounts = mappings, remoteConfs, nil
	return nil
}
