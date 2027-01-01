package filer

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// HoldsPrefixObject reports whether entry is a directory that is also the object
// at its own key. Under a remote mount that is an object next to those below
// the directory.
func HoldsPrefixObject(entry *filer_pb.Entry) bool {
	return entry.IsPrefixObject() || entry.GetIsDirectory() && entry.IsInRemoteOnly()
}

func (entry *Entry) holdsPrefixObject() bool {
	_, marked := entry.Extended[s3_constants.SeaweedFSPrefixObject]
	return entry.IsDirectory() && (marked || len(entry.GetChunks()) > 0 || entry.IsInRemoteOnly())
}

// RemovesPrefixObject reports whether the change of a directory in place deleted the
// object at its key. An object that is uncached or refreshed from the remote loses its
// chunks too, but not its remote entry. What filer.sync brings does not say so: the
// other cluster may have had no object there. In doubt the remote object stays.
func RemovesPrefixObject(message *filer_pb.EventNotification) bool {
	oldEntry, newEntry := message.OldEntry, message.NewEntry
	if message.IsFromOtherCluster || !HoldsPrefixObject(oldEntry) || !newEntry.GetIsDirectory() {
		return false
	}
	_, marked := oldEntry.Extended[s3_constants.SeaweedFSPrefixObject]
	return (marked || oldEntry.RemoteEntry != nil) &&
		newEntry.RemoteEntry == nil && !newEntry.IsPrefixObject() && len(newEntry.Content) == 0
}

// DeleteRemovedPrefixObject deletes the remote object of the directory oldEntry if
// writing newEntry over it takes the object off.
func (f *Filer) DeleteRemovedPrefixObject(ctx context.Context, oldEntry, newEntry *Entry, isFromOtherCluster bool) error {
	if !f.removesRemotePrefixObject(oldEntry, newEntry, isFromOtherCluster) {
		return nil
	}
	return f.deletePrefixObjectFromRemote(ctx, oldEntry)
}

// NoteRemovedPrefixObject keeps lazy reads from importing the object that
// DeleteRemovedPrefixObject deletes. It comes before the event, which confirms it.
func (f *Filer) NoteRemovedPrefixObject(oldEntry, newEntry *Entry, isFromOtherCluster bool) {
	if f.removesRemotePrefixObject(oldEntry, newEntry, isFromOtherCluster) {
		// the event has the stamp of newEntry
		f.noteRemoteDeletion(newEntry.FullPath, false, cmp.Or(newEntry.CommitTsNs, f.LogFenceTsNs()))
	}
}

func (f *Filer) removesRemotePrefixObject(oldEntry, newEntry *Entry, isFromOtherCluster bool) bool {
	return oldEntry != nil && f.holdsRemotePrefixObject(oldEntry) && RemovesPrefixObject(&filer_pb.EventNotification{
		OldEntry: oldEntry.ToProtoEntry(), NewEntry: newEntry.ToProtoEntry(), IsFromOtherCluster: isFromOtherCluster,
	})
}

// holdsRemotePrefixObject reports a directory under a remote mount that holds an
// object. A mount directory has no key on its remote, nor on that of a mount around it.
func (f *Filer) holdsRemotePrefixObject(entry *Entry) bool {
	if f.RemoteStorage == nil || !entry.holdsPrefixObject() {
		return false
	}
	mountDir, remoteLoc := f.RemoteStorage.FindMountDirectory(entry.FullPath + "/")
	return remoteLoc != nil && mountDir != entry.FullPath
}

// dropRemoteObject leaves the directory entry with what the filer has of its
// object, which is nothing if only the remote had it.
func (entry *Entry) dropRemoteObject() {
	if entry.IsInRemoteOnly() && len(entry.Content) == 0 {
		entry.Extended = maps.Clone(entry.Extended)
		delete(entry.Extended, s3_constants.SeaweedFSPrefixObject)
		entry.FileSize, entry.Mime, entry.Md5 = 0, "", nil
	}
	entry.Remote = nil
}

// deletePrefixObjectFromRemote deletes the remote object at the key of a directory
// that holds one, and nothing below it. Unlike a file, such an entry is not
// uploaded again when it is written, so it can have an object without a stamp.
func (f *Filer) deletePrefixObjectFromRemote(ctx context.Context, entry *Entry) error {
	if !f.holdsRemotePrefixObject(entry) {
		return nil
	}
	client, objectLoc, err := f.remoteStorageObject(ctx, entry)
	if err != nil || client == nil {
		return err
	}
	if err := client.DeleteFile(objectLoc); err != nil && !errors.Is(err, remote_storage.ErrRemoteObjectNotFound) {
		return fmt.Errorf("delete remote file %s: %w", entry.FullPath, err)
	}
	return nil
}
