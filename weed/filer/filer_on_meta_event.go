package filer

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// onMetadataChangeEvent is triggered after filer processed change events from local or remote filers
func (f *Filer) onMetadataChangeEvent(event *filer_pb.SubscribeMetadataResponse) {
	f.maybeReloadFilerConfiguration(event)
	f.maybeReloadNotificationWebhooks(event)
	f.maybeReloadRemoteStorageConfigurationAndMapping(event)
	f.onBucketEvents(event)
	f.onSharedCollectionEvents(event)
	f.onEmptyFolderCleanupEvents(event)
	f.onRemoteDeletionEvents(event)
}

// onBucketEvents also gets the events that this filer reads back from its own log
// and those of its peers, by when the name can be that of another bucket. What a
// deleted bucket had is dropped in dropDeletedBucket and dropReplayedBucket.
func (f *Filer) onBucketEvents(event *filer_pb.SubscribeMetadataResponse) {
	message := event.EventNotification
	oldDir := event.Directory
	newDir := filer_pb.MetadataEventTargetDirectory(event)

	if filer_pb.IsCreate(event) {
		if newDir == f.DirBucketsPath && message.NewEntry.IsDirectory && f.hasBucket(message.NewEntry.Name) {
			f.Store.OnBucketCreation(message.NewEntry.Name)
		}
	}
	if filer_pb.IsDelete(event) {
		if oldDir == f.DirBucketsPath && message.OldEntry.IsDirectory {
			f.knownBuckets.Delete(message.OldEntry.Name)
			f.Store.OnBucketDeletion(message.OldEntry.Name)
		}
	}
	if filer_pb.IsRename(event) {
		if oldDir == f.DirBucketsPath && message.OldEntry.IsDirectory {
			f.knownBuckets.Delete(message.OldEntry.Name)
			f.Store.OnBucketDeletion(message.OldEntry.Name)
		}
		if newDir == f.DirBucketsPath && message.NewEntry.IsDirectory && f.hasBucket(message.NewEntry.Name) {
			f.Store.OnBucketCreation(message.NewEntry.Name)
		}
	}
}

func (f *Filer) hasBucket(name string) bool {
	_, err := f.Store.FindEntry(context.Background(), util.FullPath(f.DirBucketsPath).Child(name))
	return !errors.Is(err, filer_pb.ErrNotFound)
}

// droppedBucket returns the bucket that event deletes or renames, or "".
func (f *Filer) droppedBucket(event *filer_pb.SubscribeMetadataResponse) string {
	oldEntry := event.EventNotification.OldEntry
	if event.Directory != f.DirBucketsPath || !oldEntry.GetIsDirectory() || !filer_pb.IsDelete(event) && !filer_pb.IsRename(event) {
		return ""
	}
	return oldEntry.Name
}

// dropDeletedBucket is for an event of this filer, while the change that it is
// about has the bucket locked. One that a rename replaced has what was moved there.
func (f *Filer) dropDeletedBucket(event *filer_pb.SubscribeMetadataResponse) {
	if bucket := f.droppedBucket(event); bucket != "" && !f.hasBucket(bucket) {
		f.Store.DropBucket(bucket)
	}
}

// dropReplayedBucket is for an event of a peer with a store of its own, whether or
// not it could be replayed. What is newer than the event stays: it is in a bucket
// that was made again.
func (f *Filer) dropReplayedBucket(event *filer_pb.SubscribeMetadataResponse) error {
	bucket := f.droppedBucket(event)
	if bucket == "" || strings.HasPrefix(bucket, ".") || !f.Store.CanDropWholeBucket() {
		return nil
	}
	dir := util.FullPath(f.DirBucketsPath).Child(bucket)
	defer f.lockReplayPaths(dir, "")()
	if f.followsBucketLog(dir) { // the log of the owner replaces the copy
		return nil
	}
	ctx, mutationTsNs := WithoutRemoteFetch(context.Background()), eventMutationTsNs(event)
	// Remote objects are for the replay to delete. One that it could not delete does
	// not keep the bucket here.
	message := &filer_pb.EventNotification{
		OldEntry:           event.EventNotification.OldEntry,
		DeleteChunks:       event.EventNotification.DeleteChunks,
		IsFromOtherCluster: true,
	}
	kept, err := f.deleteReplayedFolderChildren(ctx, dir, message, mutationTsNs, event.TsNs, nil)
	if err != nil || kept {
		return err
	}
	newer, err := f.replayBlockedByLocal(ctx, dir, mutationTsNs)
	if err != nil || newer {
		return err
	}
	f.Store.DropBucket(bucket)
	return nil
}

// onEmptyFolderCleanupEvents handles create/delete events for empty folder cleanup
func (f *Filer) onEmptyFolderCleanupEvents(event *filer_pb.SubscribeMetadataResponse) {
	if f.EmptyFolderCleaner == nil || !f.EmptyFolderCleaner.IsEnabled() {
		return
	}

	message := event.EventNotification
	directory := event.Directory
	eventTime := time.Unix(0, event.TsNs)

	// Handle delete events - trigger folder cleanup check
	if filer_pb.IsDelete(event) && message.OldEntry != nil {
		f.EmptyFolderCleaner.OnDeleteEvent(directory, message.OldEntry.Name, message.OldEntry.IsDirectory, eventTime)
		f.EmptyFolderCleaner.InvalidateBucketPolicy(directory, message.OldEntry.Name, message.OldEntry.IsDirectory)
	}

	// Handle create events - cancel pending cleanup for the folder
	if filer_pb.IsCreate(event) && message.NewEntry != nil {
		f.EmptyFolderCleaner.OnCreateEvent(directory, message.NewEntry.Name, message.NewEntry.IsDirectory)
		f.EmptyFolderCleaner.InvalidateBucketPolicy(directory, message.NewEntry.Name, message.NewEntry.IsDirectory)
	}

	// Handle update events - drop the cached bucket cleanup policy
	if filer_pb.IsUpdate(event) && message.NewEntry != nil {
		f.EmptyFolderCleaner.InvalidateBucketPolicy(directory, message.NewEntry.Name, message.NewEntry.IsDirectory)
	}

	// Handle rename/move events
	if filer_pb.IsRename(event) {
		// Treat the old location as a delete
		if message.OldEntry != nil {
			f.EmptyFolderCleaner.OnDeleteEvent(directory, message.OldEntry.Name, message.OldEntry.IsDirectory, eventTime)
			f.EmptyFolderCleaner.InvalidateBucketPolicy(directory, message.OldEntry.Name, message.OldEntry.IsDirectory)
		}
		// Treat the new location as a create
		if message.NewEntry != nil {
			newDir := message.NewParentPath
			if newDir == "" {
				newDir = directory
			}
			f.EmptyFolderCleaner.OnCreateEvent(newDir, message.NewEntry.Name, message.NewEntry.IsDirectory)
			f.EmptyFolderCleaner.InvalidateBucketPolicy(newDir, message.NewEntry.Name, message.NewEntry.IsDirectory)
		}
	}
}

func (f *Filer) maybeReloadFilerConfiguration(event *filer_pb.SubscribeMetadataResponse) {
	if takesAwayFilerConf(event) {
		// Not the event but the store says what is there: another filer's event can
		// come late, when the file has been written again.
		glog.V(0).Infof("processing %s ts_ns=%d: filer.conf deleted or moved away", event.Directory, event.TsNs)
		f.LoadFilerConf()
		return
	}
	if !filer_pb.MetadataEventTouchesDirectory(event, DirectoryEtcSeaweedFS) {
		return
	}

	entry := event.EventNotification.NewEntry
	if entry == nil {
		return
	}

	glog.V(0).Infof("processing %s ts_ns=%d", event.Directory, event.TsNs)
	if entry.Name == FilerConfName {
		f.reloadFilerConfiguration(entry)
	}
}

// takesAwayFilerConf tells whether the event deletes or moves filer.conf or a
// folder above it. A recursive delete sends the event of a file before the file is
// gone, and that of the folder after it.
func takesAwayFilerConf(event *filer_pb.SubscribeMetadataResponse) bool {
	if !filer_pb.IsDelete(event) && !filer_pb.IsRename(event) {
		return false
	}
	source := util.FullPath(filer_pb.MetadataEventSourceFullPath(event))
	conf := util.NewFullPath(DirectoryEtcSeaweedFS, FilerConfName)
	return conf == source || conf.IsUnder(source)
}

func (f *Filer) readEntry(chunks []*filer_pb.FileChunk, size uint64) ([]byte, error) {
	var buf bytes.Buffer
	err := StreamContent(f.MasterClient, &buf, chunks, 0, int64(size))
	if err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func (f *Filer) publishFilerConf(fc *FilerConf) {
	// NewFiler initializes FilerConf before sharing the filer with readers.
	if f.FilerConf == nil || f.FilerConf.rules == nil {
		f.FilerConf = fc
		return
	}
	f.FilerConf.rules.Store(fc.rules.Load())
}

// noteFilerConfUpdate is for what may have changed filer.conf: what another call
// has read of it before is outdated. It returns the number of this update.
func (f *Filer) noteFilerConfUpdate() int64 {
	f.filerConfMu.Lock()
	defer f.filerConfMu.Unlock()
	f.filerConfUpdates++
	return f.filerConfUpdates
}

// publishIfCurrent publishes what was read of filer.conf after the given update.
// After a later one it does not, and sets updates to that.
func (f *Filer) publishIfCurrent(fc *FilerConf, updates *int64) bool {
	f.filerConfMu.Lock()
	defer f.filerConfMu.Unlock()
	if *updates != f.filerConfUpdates {
		*updates = f.filerConfUpdates
		return false
	}
	f.publishFilerConf(fc)
	return true
}

func (f *Filer) reloadFilerConfiguration(entry *filer_pb.Entry) {
	updates := f.noteFilerConfUpdate()
	fc := NewFilerConf()
	err := fc.loadFromChunks(f, entry.Content, entry.GetChunks(), FileSize(entry))
	if err != nil {
		glog.Errorf("read filer conf chunks: %v", err)
		return
	}
	if !f.publishIfCurrent(fc, &updates) {
		f.LoadFilerConf()
	}
}

func (f *Filer) LoadFilerConf() {
	updates := f.noteFilerConfUpdate()
	for {
		fc := NewFilerConf()
		err := util.Retry("loadFilerConf", func() error {
			return fc.loadFromFiler(f)
		})
		if err != nil {
			glog.Errorf("read filer conf: %v", err)
			return
		}
		if f.publishIfCurrent(fc, &updates) {
			return
		}
	}
}

// //////////////////////////////////
// load and maintain remote storages
// //////////////////////////////////
func (f *Filer) LoadRemoteStorageConfAndMapping() {
	if err := f.RemoteStorage.LoadRemoteStorageConfigurationsAndMapping(f); err != nil {
		glog.Errorf("read remote conf and mapping: %v", err)
		return
	}
}
func (f *Filer) maybeReloadRemoteStorageConfigurationAndMapping(event *filer_pb.SubscribeMetadataResponse) {
	if !filer_pb.MetadataEventTouchesDirectory(event, DirectoryEtcRemote) {
		return
	}

	// a mount left behind after remote.unmount would still send deletes to a
	// remote the filer no longer owns
	f.LoadRemoteStorageConfAndMapping()
}
