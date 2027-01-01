package filer

import (
	"context"
	"errors"
	"path"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// The write-back uploads every version of a key, stored at "k.versions/v_<id>",
// to the remote key "k". While there are versions, the object there is one of
// them, and its metadata is only on the version: it must not be taken for the
// entry at "k", the null version.

// IsVersionFile reports whether a file in a .versions folder is a version the
// S3 gateway stored. "k.versions/v_1" can also be an object of its own. Only the
// stamped id tells, since a client can choose a name that looks generated.
func IsVersionFile(name string, extended map[string][]byte) bool {
	return len(extended[s3_constants.ExtVersionIdKey]) > 0 && s3lifecycle.VersionIDOfFile(name, extended) != ""
}

const versionFilePrefix = "v_"

// versionsFolderOf returns the folder that holds the versions of the key at p,
// "" when p is no object key.
func versionsFolderOf(p util.FullPath) util.FullPath {
	if !strings.HasPrefix(string(p), s3_constants.DefaultBucketsPath+"/") {
		return ""
	}
	return p + s3_constants.VersionsFolder
}

// remoteObjectPath returns the path whose remote object holds the entry at p:
// for a version, its key.
func remoteObjectPath(p util.FullPath, extended map[string][]byte) util.FullPath {
	dir, name := p.DirAndName()
	key, found := strings.CutSuffix(dir, s3_constants.VersionsFolder)
	if !found || versionsFolderOf(util.FullPath(key)) == "" || !IsVersionFile(name, extended) {
		return p
	}
	return util.FullPath(strings.TrimSuffix(key, "/"))
}

// RemoteDeletionOwed reports a delete of p, or of a version of it, that the
// write-back is yet to take to the remote, whose object is then out of date.
func (f *Filer) RemoteDeletionOwed(ctx context.Context, p util.FullPath) bool {
	if f.RemoteStorage == nil || f.remoteTombstones == nil {
		return false
	}
	mountDir, remoteLoc := f.RemoteStorage.FindMountDirectory(p)
	return remoteLoc != nil && f.isRemoteDeletionRecorded(ctx, p, mountDir)
}

// HasVersions reports whether the filer holds a version of the key at p.
func (f *Filer) HasVersions(ctx context.Context, p util.FullPath) (found bool, err error) {
	folder := versionsFolderOf(p)
	if folder == "" {
		return false, nil
	}
	ctx = WithPrimaryRead(ctx)
	if _, err = f.Store.FindEntry(ctx, folder); errors.Is(err, filer_pb.ErrNotFound) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	startFrom := ""
	for {
		count := 0
		if _, err = f.Store.ListDirectoryPrefixedEntries(ctx, folder, startFrom, false, PaginationSize, versionFilePrefix, func(entry *Entry) (bool, error) {
			count++
			_, startFrom = path.Split(string(entry.FullPath))
			found = !entry.IsDirectory() && IsVersionFile(startFrom, entry.Extended)
			return !found, nil
		}); err != nil || found || count < PaginationSize {
			return found, err
		}
	}
}

// HasVersions is Filer.HasVersions for the clients of a filer.
func HasVersions(ctx context.Context, client filer_pb.SeaweedFilerClient, p util.FullPath) (found bool, err error) {
	folder := versionsFolderOf(p)
	if folder == "" {
		return false, nil
	}
	dir, name := folder.DirAndName()
	// Listing a folder that is not there can import it from the remote.
	if _, err = filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name, SkipRemoteFetch: true}); errors.Is(err, filer_pb.ErrNotFound) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	const pageSize = 16 // the first one is a version, but for a rare object of another key
	startFrom := ""
	for {
		count := 0
		if err = filer_pb.SeaweedList(ctx, client, string(folder), versionFilePrefix, func(entry *filer_pb.Entry, _ bool) error {
			count++
			startFrom = entry.Name
			found = found || !entry.IsDirectory && IsVersionFile(entry.Name, entry.Extended)
			return nil
		}, startFrom, false, pageSize); err != nil || found || count < pageSize {
			return found, err
		}
	}
}
