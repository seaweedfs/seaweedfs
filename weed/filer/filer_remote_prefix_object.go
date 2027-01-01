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
	return entry.keepsPrefixObject() || entry.IsDirectory() && entry.IsInRemoteOnly()
}

// keepsPrefixObject leaves out an object that only its remote stamp tells of.
func (entry *Entry) keepsPrefixObject() bool {
	_, marked := entry.Extended[s3_constants.SeaweedFSPrefixObject]
	return entry.IsDirectory() && (marked || len(entry.GetChunks()) > 0)
}

// takesPrefixObjectOff reports whether writing newEntry over oldEntry deletes the
// object of a directory that stays. The S3 gateway leaves the remote stamp of that
// object on newEntry, but not its size.
func takesPrefixObjectOff(oldEntry, newEntry *Entry) bool {
	if !oldEntry.holdsPrefixObject() || !newEntry.IsDirectory() || newEntry.keepsPrefixObject() {
		return false
	}
	return oldEntry.keepsPrefixObject() || !newEntry.IsInRemoteOnly() || newEntry.FileSize == 0
}

// RemovesPrefixObject reports whether a change from oldEntry to newEntry, nil for a
// delete, leaves no object at the key of the directory oldEntry was.
func RemovesPrefixObject(oldEntry, newEntry *filer_pb.Entry) bool {
	return HoldsPrefixObject(oldEntry) && !HoldsPrefixObject(newEntry)
}

// takeOffPrefixObject completes the write of newEntry, which takes the object off
// the directory oldEntry: the remote object goes first, as with a file.
func (f *Filer) takeOffPrefixObject(ctx context.Context, oldEntry, newEntry *Entry, isFromOtherCluster bool) error {
	if !isFromOtherCluster {
		if err := f.deletePrefixObjectFromRemote(ctx, oldEntry); err != nil {
			return err
		}
	}
	// the event has the stamp of newEntry
	f.noteRemoteDeletion(newEntry.FullPath, false, cmp.Or(newEntry.CommitTsNs, f.LogFenceTsNs()))
	newEntry.Remote, newEntry.FileSize = nil, 0
	return nil
}

// holdsRemotePrefixObject reports a directory under a remote mount, and not the
// mount directory, that holds an object.
func (f *Filer) holdsRemotePrefixObject(entry *Entry) bool {
	if f.RemoteStorage == nil || !entry.holdsPrefixObject() {
		return false
	}
	_, remoteLoc := f.RemoteStorage.FindMountDirectory(entry.FullPath)
	return remoteLoc != nil
}

// dropRemoteObject leaves the directory entry with what the filer has of its
// object, which is nothing if only the remote had it.
func (entry *Entry) dropRemoteObject() {
	if entry.IsInRemoteOnly() {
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
	if f.RemoteStorage == nil || !entry.holdsPrefixObject() {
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
