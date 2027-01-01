package filersink

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/sink"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_objectlock"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

var (
	_ sink.MetadataOnlyDeleter = (*FilerSink)(nil)
	_ sink.VersionedDeleter    = (*FilerSink)(nil)
)

// errGoneMeanwhile tells that the filer that took the delete does not have the
// entry a lookup has just found: it was deleted, or has not reached that filer.
var errGoneMeanwhile = errors.New("the entry is not on the filer that deletes it")

// DeleteEntry deletes whatever is at key, a folder with all it holds.
func (fs *FilerSink) DeleteEntry(key string, isDirectory, deleteIncludeChunks bool, signatures []int32) error {
	return fs.deleteEntry(key, nil, deleteIncludeChunks, false, signatures)
}

// DeleteEntryVersion deletes what the source deleted as oldEntry. What only the
// target has stays: the entries in a folder that was empty on the source or was
// a file there, and objects under an Object Lock that the source did not know.
func (fs *FilerSink) DeleteEntryVersion(key string, oldEntry *filer_pb.Entry, tsNs int64, deleteIncludeChunks bool, signatures []int32) error {
	return fs.deleteEntry(key, oldEntry, deleteIncludeChunks, false, signatures)
}

// DeleteEntryKeepingRemoteObject is a metadata-only DeleteEntryVersion.
func (fs *FilerSink) DeleteEntryKeepingRemoteObject(key string, oldEntry *filer_pb.Entry, deleteIncludeChunks bool, signatures []int32) error {
	return fs.deleteEntry(key, oldEntry, deleteIncludeChunks, true, signatures)
}

func (fs *FilerSink) deleteEntry(key string, oldEntry *filer_pb.Entry, deleteIncludeChunks, keepRemoteObject bool, signatures []int32) error {

	dir, name := util.FullPath(key).DirAndName()

	glog.V(4).Infof("delete entry: %v", key)
	request := &filer_pb.DeleteEntryRequest{
		Directory:            dir,
		Name:                 name,
		IsDeleteData:         deleteIncludeChunks,
		IsRecursive:          oldEntry == nil || oldEntry.IsDirectory && !filer.IsEmptyFolderDelete(oldEntry),
		IgnoreRecursiveError: true,
		IsFromOtherCluster:   true,
		Signatures:           signatures,
		// the folder that was empty on the source can be an object here
		KeepRemoteObject: keepRemoteObject || filer.IsEmptyFolderDelete(oldEntry) && !filer.HoldsPrefixObject(oldEntry),
	}
	changedMeanwhile := func(err error) bool {
		return errors.Is(err, errGoneMeanwhile) || len(request.ExpectedExtended) > 0 && status.Code(err) == codes.FailedPrecondition
	}
	err := util.RetryOnError("delete entry "+key, changedMeanwhile, func() error {
		return fs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
			var existing *filer_pb.Entry
			if oldEntry != nil {
				locking, err := fs.inObjectLockBucket(client, key)
				if err != nil {
					return err
				}
				if locking {
					var keep bool
					if existing, keep, err = keepsLocked(client, key, oldEntry, request.IsRecursive); err != nil {
						return err
					}
					if keep {
						glog.Warningf("keep %s, which the source deleted: here it is or holds an object under Object Lock", key)
						return nil
					}
					// A lock set on it from here on fails the delete, and the retry finds it.
					request.ExpectedExtended = s3_objectlock.ObjectLockState(cmp.Or(existing, oldEntry))
					// So does one set on what is in the folder. A lock of its own that is
					// still there was ended on the source, which the filer cannot know.
					request.RefuseObjectLocked = request.IsRecursive && !s3_objectlock.EntryHasActiveLock(existing, time.Now())
				}
			}
			resp, err := filer_pb.DoRemoveRequest(context.Background(), client, request)
			if !request.IsRecursive && filer.IsNonEmptyFolderError(err) {
				glog.V(0).Infof("keep %s, which the source deleted: here it is a folder that is not empty", key)
				return nil
			}
			if err == nil && resp == nil && existing != nil {
				return errGoneMeanwhile
			}
			return err
		})
	})
	if err != nil {
		glog.V(0).Infof("delete entry %s: %v", key, err)
		return fmt.Errorf("delete entry %s: %w", key, err)
	}
	return nil
}

// DeleteEntryLatest deletes the object at key and nothing else. A folder that
// holds none stays, as does the folder object "key/". A folder that holds it
// along with other keys loses only its data. What was written here after the
// delete stays too.
func (fs *FilerSink) DeleteEntryLatest(key string, tsNs int64, signatures []int32) error {
	dir, name := util.FullPath(key).DirAndName()

	glog.V(4).Infof("delete object: %v", key)
	deleteObject := func(client filer_pb.SeaweedFilerClient) error {
		existing, err := lookUp(client, key)
		if err != nil || existing == nil || existing.IsDirectory && !existing.IsPrefixObject() {
			return err
		}
		mtimeNs := getEntryMtimeNs(existing)
		// The copy of a version is not from here. Its mtime is by another clock than tsNs.
		versionId := string(existing.Extended[s3_constants.ExtVersionIdKey])
		if isCopy := versionId != "" && versionId != "null"; tsNs > 0 && mtimeNs > tsNs && !isCopy {
			glog.Warningf("keep %s, which the source deleted: here it was written after that", key)
			return nil
		}
		resp, err := filer_pb.DoRemoveRequest(context.Background(), client, &filer_pb.DeleteEntryRequest{
			Directory:            dir,
			Name:                 name,
			IsDeleteData:         true,
			IsFromOtherCluster:   true,
			Signatures:           signatures,
			IfNotModifiedAfterNs: mtimeNs, // the filer keeps one written since the lookup
		})
		if err == nil && resp == nil {
			return errGoneMeanwhile
		}
		if !existing.IsDirectory || !filer.IsNonEmptyFolderError(err) {
			return err
		}
		folder := proto.Clone(existing).(*filer_pb.Entry)
		folder.Chunks, folder.Content, folder.RemoteEntry, folder.WormEnforcedAtTsNs = nil, nil, nil, 0
		if folder.Attributes != nil {
			folder.Attributes.FileSize, folder.Attributes.Mime, folder.Attributes.Md5 = 0, "", nil
		}
		maps.DeleteFunc(folder.Extended, func(k string, _ []byte) bool { return !strings.HasPrefix(k, "xattr-") })
		_, err = client.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{
			Directory:          dir,
			Entry:              folder,
			IsFromOtherCluster: true,
			Signatures:         signatures,
			Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
				{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: existing},
			}},
		})
		return err
	}
	isGone := func(err error) bool { return errors.Is(err, errGoneMeanwhile) }
	if err := util.RetryOnError("delete object "+key, isGone, func() error { return fs.WithFilerClient(false, deleteObject) }); err != nil {
		glog.V(0).Infof("delete object %s: %v", key, err)
		return fmt.Errorf("delete object %s: %w", key, err)
	}
	return nil
}

// inObjectLockBucket reports whether key is, or is in, a bucket of the target
// that has Object Lock enabled.
func (fs *FilerSink) inObjectLockBucket(client filer_pb.SeaweedFilerClient, key string) (bool, error) {
	config, err := fs.targetConfiguration()
	if err != nil {
		return false, err
	}
	bucketPath, found := util.ExtractBucketPath(config.DirBuckets, key, false)
	if !found {
		return false, nil
	}
	bucket, err := lookUp(client, bucketPath)
	return s3_objectlock.IsObjectLockEnabled(bucket), err
}

// keepsLocked looks up what the target has at key, nil for nothing, and whether
// it stays when the source has deleted oldEntry.
func keepsLocked(client filer_pb.SeaweedFilerClient, key string, oldEntry *filer_pb.Entry, recursive bool) (existing *filer_pb.Entry, keep bool, err error) {
	if existing, err = lookUp(client, key); err != nil || existing == nil {
		return nil, false, err
	}
	if hasOwnLock(existing, oldEntry, time.Now()) {
		return existing, true, nil
	}
	if recursive && existing.IsDirectory {
		// the source's deletes of what it held in the folder came before this one
		keep, err = s3_objectlock.HasObjectsWithActiveLocks(context.Background(), client, key)
	}
	return existing, keep, err
}

// hasOwnLock reports whether existing is under an Object Lock that the source
// did not know when it deleted oldEntry. A copy of oldEntry can still have a
// lock that the source has ended (see keepStrongerObjectLock): oldEntry tells,
// since the attributes stay when a lock ends.
func hasOwnLock(existing, oldEntry *filer_pb.Entry, now time.Time) bool {
	lock := s3_objectlock.ObjectLockState(existing)
	if sameWrite(existing, oldEntry) {
		for attribute := range oldEntry.Extended {
			delete(lock, attribute)
		}
	}
	return s3_objectlock.EntryHasActiveLock(&filer_pb.Entry{Extended: lock}, now)
}

func lookUp(client filer_pb.SeaweedFilerClient, path string) (*filer_pb.Entry, error) {
	dir, name := util.FullPath(path).DirAndName()
	resp, err := filer_pb.LookupEntry(context.Background(), client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
	if isEntryNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("look up %s: %w", path, err)
	}
	return resp.Entry, nil
}
