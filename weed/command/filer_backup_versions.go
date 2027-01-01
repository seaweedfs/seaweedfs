package command

import (
	"cmp"
	"context"
	"errors"
	"math"
	"path"
	"regexp"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/sink"
	"github.com/seaweedfs/seaweedfs/weed/s3api"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/wildcard"
)

// s3VersionFlattener mirrors the current S3 view of versioned buckets into the
// sink: under each "<key>.versions" directory only the latest version is
// written to "<key>", so the destination always holds a plain restorable copy.
// Version files never reach the sink themselves — the latest-version pointer
// on the .versions directory decides what the flattened key holds.
type s3VersionFlattener struct {
	filerSource         filer_pb.FilerClient
	dataSink            sink.ReplicationSink
	bucketsPath         string
	sourcePath          string
	targetPath          string
	doDeleteFiles       bool
	excludePaths        []string
	reExcludeFileName   *regexp.Regexp
	excludeFileNames    []*wildcard.WildcardMatcher
	excludePathPatterns []*wildcard.WildcardMatcher
	flatLocks           [256]sync.Mutex
	isSettled           func(tsNs int64) bool // see skipForGood; nil for never
}

func isVersionsDirName(name string) bool {
	return strings.HasSuffix(name, s3_constants.VersionsFolder)
}

func insideVersionsDir(dir string) bool {
	return isVersionsDirName(path.Base(dir))
}

// keepsVersions reports whether dir is in a bucket with versions. Elsewhere, and
// for a bucket, a name that ends in ".versions" is only a name. A bucket deleted
// or made again since the event at tsNs counts: its keys are still to be retired.
func (f *s3VersionFlattener) keepsVersions(dir string, tsNs int64) (bool, error) {
	rel, found := strings.CutPrefix(dir, f.bucketsPath+"/")
	if !found {
		return false, nil
	}
	bucket, _, _ := strings.Cut(rel, "/")
	entry, _, _, err := filer_pb.GetEntry(context.Background(), f.filerSource, util.NewFullPath(f.bucketsPath, bucket))
	if errors.Is(err, filer_pb.ErrNotFound) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	_, hasObjectLock := s3api.LoadObjectLockConfigurationFromExtended(entry)
	return hasObjectLock || s3api.GetVersioningStatus(entry) != "" || tsNs/1e9 <= entry.GetAttributes().GetCrtime(), nil
}

// holdsVersion reports whether entry, in dir, is a version file, as on the S3 read
// path: one without a stamped id counts by its name. A bucket holds none.
func (f *s3VersionFlattener) holdsVersion(dir string, entry *filer_pb.Entry) bool {
	return insideVersionsDir(dir) && path.Dir(dir) != f.bucketsPath && s3api.VersionIdFromEntry(entry) != ""
}

// latestPointer is the version file a .versions directory names, if it does so
// with its version id, as on the S3 read path.
func latestPointer(dirEntry *filer_pb.Entry) string {
	if len(dirEntry.GetExtended()[s3_constants.ExtLatestVersionIdKey]) == 0 {
		return ""
	}
	return s3_constants.LatestVersionFileName(dirEntry.Extended)
}

// namesVersion reports whether the S3 gateway marked entry, a .versions directory
// or a version file, as such.
func namesVersion(entry *filer_pb.Entry) bool {
	return entry != nil && (latestPointer(entry) != "" || string(entry.Extended[s3_constants.ExtNullVersionIsLatestKey]) == "true" || isVersionFile(entry))
}

// lockFor serializes the handling of one event by the key the flattened mirror
// writes to: versions-related events lock their object key, everything else its
// own path, so a pointer update and a regular-path write to the same object
// cannot overlap. Both sides of the event are locked, since a rename or delete
// can retire one flattened key while writing another. Non-barrier dir updates
// run concurrently in the metadata processor, which would otherwise let an
// older flattened upload finish last.
func (f *s3VersionFlattener) lockFor(resp *filer_pb.SubscribeMetadataResponse) func() {
	oldKey, newKey := eventFlatKeys(resp)
	if oldKey == "" {
		oldKey = newKey
	}
	if newKey == "" {
		newKey = oldKey
	}
	if newKey == "" {
		oldKey, newKey = resp.Directory, resp.Directory
	}
	a := util.HashStringToLong(oldKey) & int64(len(f.flatLocks)-1)
	b := util.HashStringToLong(newKey) & int64(len(f.flatLocks)-1)
	if a == b {
		f.flatLocks[a].Lock()
		return f.flatLocks[a].Unlock
	}
	if b < a {
		a, b = b, a
	}
	f.flatLocks[a].Lock()
	f.flatLocks[b].Lock()
	return func() {
		f.flatLocks[b].Unlock()
		f.flatLocks[a].Unlock()
	}
}

func eventFlatKeys(resp *filer_pb.SubscribeMetadataResponse) (string, string) {
	message := resp.EventNotification
	return flatKeyOf(resp.Directory, message.OldEntry),
		flatKeyOf(filer_pb.MetadataEventTargetDirectory(resp), message.NewEntry)
}

func flatKeyOf(dir string, entry *filer_pb.Entry) string {
	if entry == nil {
		return ""
	}
	if insideVersionsDir(dir) && strings.HasPrefix(entry.Name, "v_") {
		return string(objectKeyOf(util.FullPath(dir)))
	}
	if entry.IsDirectory && isVersionsDirName(entry.Name) {
		return string(objectKeyOf(util.FullPath(dir).Child(entry.Name)))
	}
	return string(util.FullPath(dir).Child(entry.Name))
}

// process handles the versions-related part of one metadata event and reports
// whether the event was consumed. Version files under a .versions directory
// are dropped outright; create/update/delete of the .versions directory
// itself is mapped onto the flattened object key through its latest-version
// pointer. Anything else is left for the generic event path.
func (f *s3VersionFlattener) process(resp *filer_pb.SubscribeMetadataResponse) (bool, error) {
	message := resp.EventNotification
	if message == nil {
		return false, nil
	}
	targetDir := filer_pb.MetadataEventTargetDirectory(resp)
	// TsNs is the time of the delivery
	tsNs := cmp.Or(resp.MutationTsNs, resp.TsNs)
	bucketTsNs := tsNs
	// An entry without a mark can be an object of a bucket made in the same second,
	// so its time does not count.
	if !namesVersion(message.OldEntry) && !namesVersion(message.NewEntry) {
		bucketTsNs = math.MaxInt64
	}

	entry := message.NewEntry
	if entry == nil {
		entry = message.OldEntry
	}
	versionsDir := ""
	if f.holdsVersion(resp.Directory, entry) {
		versionsDir = resp.Directory
	} else if f.holdsVersion(targetDir, entry) {
		versionsDir = targetDir
	}
	if versionsDir != "" {
		if kept, err := f.keepsVersions(versionsDir, bucketTsNs); !kept {
			return err != nil, err
		}
		// A version file changed; while the pointer names another version the
		// flattened key cannot move, so re-resolve the pointer and refresh only
		// for its own version (e.g. a tag update), or when it names none.
		dirEntry, _, _, err := filer_pb.GetEntry(context.Background(), f.filerSource, util.FullPath(versionsDir))
		if err != nil {
			if errors.Is(err, filer_pb.ErrNotFound) {
				return true, nil
			}
			return true, err
		}
		if latestName := latestPointer(dirEntry); latestName != "" && latestName != entry.Name {
			return true, nil
		}
		_, err = f.applyLatest(util.FullPath(versionsDir), dirEntry, false, tsNs, message.Signatures)
		return true, err
	}

	oldVersionsDir := ""
	newVersionsDir := ""
	if message.OldEntry != nil && message.OldEntry.IsDirectory && isVersionsDirName(message.OldEntry.Name) {
		oldVersionsDir = string(util.FullPath(resp.Directory).Child(message.OldEntry.Name))
	}
	if message.NewEntry != nil && message.NewEntry.IsDirectory && isVersionsDirName(message.NewEntry.Name) {
		newVersionsDir = string(util.FullPath(targetDir).Child(message.NewEntry.Name))
	}
	if oldVersionsDir == "" && newVersionsDir == "" {
		return f.processRegularPath(resp, targetDir, message)
	}
	// a rename stays in its bucket
	if kept, err := f.keepsVersions(targetDir, bucketTsNs); !kept {
		return err != nil, err
	}

	if newVersionsDir != "" {
		_, err := f.applyLatest(util.FullPath(newVersionsDir), message.NewEntry, message.OldEntry == nil, tsNs, message.Signatures)
		if skipForGood(newVersionsDir, err, false) {
			// like a rename whose new name cannot be written, keep the old key
			return true, nil
		}
		if err != nil {
			return true, err
		}
	}
	// The versions directory is gone (deleted outright or renamed away):
	// only the null object can still be current.
	if oldVersionsDir != "" && oldVersionsDir != newVersionsDir {
		objectKey := objectKeyOf(util.FullPath(oldVersionsDir))
		if f.isExcludedObject(objectKey, util.FullPath(oldVersionsDir), message.OldEntry) {
			return true, nil
		}
		if err := f.waitRemoved(objectKey, util.FullPath(oldVersionsDir), message.OldEntry); err != nil {
			return true, err
		}
		if found, err := f.uploadNullObject(objectKey, tsNs, message.Signatures); found || err != nil {
			return true, err
		}
		if err := f.deleteObject(objectKey, tsNs, message.Signatures); err != nil {
			return true, err
		}
	}
	return true, nil
}

// waitRemoved waits until the removed versionsDir is gone, if the null object is
// there. The event of a folder precedes its removal, and when a parent goes with
// all below it, the null object goes at the same moment. If that takes too long,
// the object is taken for live.
func (f *s3VersionFlattener) waitRemoved(objectKey, versionsDir util.FullPath, removed *filer_pb.Entry) error {
	for range 100 {
		if object, err := f.nullObject(objectKey); object == nil {
			return err
		}
		entry, _, _, err := filer_pb.GetEntry(context.Background(), f.filerSource, versionsDir)
		if errors.Is(err, filer_pb.ErrNotFound) {
			return nil
		}
		if err != nil || entry.CommitTsNs != removed.CommitTsNs {
			return err
		}
		time.Sleep(50 * time.Millisecond)
	}
	return nil
}

// seed does for an entry of the initial snapshot what process does for an event:
// of the versions of a key only the one its pointer names reaches the sink.
func (f *s3VersionFlattener) seed(dir util.FullPath, entry *filer_pb.Entry) (bool, error) {
	isVersion := f.holdsVersion(string(dir), entry)
	if !isVersion && !(entry.IsDirectory && isVersionsDirName(entry.Name)) {
		if !entry.IsDirectory {
			return false, nil
		}
		return f.refreshIfVersioned(dir, entry, 0, nil)
	}
	if kept, err := f.keepsVersions(string(dir), math.MaxInt64); !kept {
		return err != nil, err
	}
	if isVersion {
		return true, nil
	}
	_, err := f.applyLatest(dir.Child(entry.Name), entry, false, 0, nil)
	return true, err
}

func objectKeyOf(versionsDir util.FullPath) util.FullPath {
	dir, name := versionsDir.DirAndName()
	return util.FullPath(dir).Child(strings.TrimSuffix(name, s3_constants.VersionsFolder))
}

// processRegularPath guards the generic event path for keys that carry a
// .versions directory: a regular-path entry (the null object, or its delete)
// can coexist with a pointer that names a live version, and only the pointer
// decides the flattened key — e.g. deleting the null object must not remove a
// flattened key whose current version is live. A rename touches two keys, so
// each side is resolved on its own; when exactly one side is versioned the
// other is handed to the generic path as a lone delete or create. Keys with
// no .versions sibling are left to the generic path entirely.
func (f *s3VersionFlattener) processRegularPath(resp *filer_pb.SubscribeMetadataResponse, targetDir string, message *filer_pb.EventNotification) (bool, error) {
	tsNs := cmp.Or(resp.MutationTsNs, resp.TsNs)
	settled := f.isSettled != nil && f.isSettled(resp.TsNs)
	oldHandled, err := f.refreshIfVersioned(util.FullPath(resp.Directory), message.OldEntry, tsNs, message.Signatures)
	if skipForGood(string(util.FullPath(resp.Directory).Child(message.OldEntry.GetName())), err, settled) {
		// only this key: the new one may still need a copy
		err = nil
	}
	if err != nil {
		return true, err
	}
	newHandled := oldHandled
	if !filer_pb.IsUpdate(resp) {
		newHandled, err = f.refreshIfVersioned(util.FullPath(targetDir), message.NewEntry, tsNs, message.Signatures)
		if skipForGood(string(util.FullPath(targetDir).Child(message.NewEntry.GetName())), err, false) {
			// like a rename whose new name cannot be written, keep the old key
			return true, nil
		}
		if err != nil {
			return true, err
		}
	}
	if !filer_pb.IsRename(resp) || oldHandled == newHandled {
		return oldHandled || newHandled, nil
	}
	if oldHandled {
		// The flattened old key keeps whatever its pointer still names; the
		// generic path only needs to create the moved entry.
		message.OldEntry = nil
	} else {
		// The flattened old key held the moved file; the generic path only
		// needs to delete it.
		message.NewEntry = nil
	}
	return false, nil
}

// refreshIfVersioned re-resolves the flattened key of dir/entry.Name when a
// .versions directory sits next to it, reporting whether entry is done with.
// The pointer decides what the flattened key holds, so a regular-path event
// only refreshes through it and never writes the flattened key directly. A
// folder shares its path on the sink with that key, and is mirrored only while
// no object is there. The folder object "k/" is another key than "k".
func (f *s3VersionFlattener) refreshIfVersioned(dir util.FullPath, entry *filer_pb.Entry, tsNs int64, signatures []int32) (bool, error) {
	isFolder := entry.GetIsDirectory() && !entry.IsPrefixObject()
	if entry == nil || isFolder && entry.IsDirectoryKeyObject() {
		return false, nil
	}
	versionsDir := dir.Child(entry.Name + s3_constants.VersionsFolder)
	dirEntry, _, _, err := filer_pb.GetEntry(context.Background(), f.filerSource, versionsDir)
	if err != nil {
		if errors.Is(err, filer_pb.ErrNotFound) {
			return false, nil
		}
		return true, err
	}
	if !dirEntry.IsDirectory {
		return false, nil // the object "k.versions"
	}
	if kept, err := f.keepsVersions(string(dir), math.MaxInt64); !kept {
		return err != nil, err
	}
	held, err := f.applyLatest(versionsDir, dirEntry, false, tsNs, signatures)
	return held || err != nil || !isFolder, err
}

// applyLatest writes the object a .versions pointer currently names to the
// flattened key: the latest version file, a delete marker (flat delete), or,
// when it names none, what uploadNullLatest finds. It reports whether the key
// may hold an object then.
func (f *s3VersionFlattener) applyLatest(versionsDir util.FullPath, dirEntry *filer_pb.Entry, isCreate bool, tsNs int64, signatures []int32) (bool, error) {
	objectKey := objectKeyOf(versionsDir)
	if f.isExcludedObject(objectKey, versionsDir, dirEntry) {
		return false, nil
	}

	extended := dirEntry.Extended
	latestName := latestPointer(dirEntry)
	switch {
	case len(extended[s3_constants.ExtLatestVersionFileNameKey]) > 0 && s3_constants.LatestVersionFileName(extended) == "" &&
		string(extended[s3_constants.ExtNullVersionIsLatestKey]) != "true":
		return f.uploadNewest(objectKey, versionsDir, tsNs, signatures) // no name of a file of the folder
	case latestName != "" && string(extended[s3_constants.ExtLatestVersionIsDeleteMarker]) == "true":
		file, _, _, err := filer_pb.GetEntry(context.Background(), f.filerSource, versionsDir.Child(latestName))
		if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
			return true, err
		}
		if file != nil && s3api.VersionIdFromEntry(file) == "" {
			return f.uploadNewest(objectKey, versionsDir, tsNs, signatures)
		}
		return false, f.deleteObject(objectKey, tsNs, signatures)
	case string(extended[s3_constants.ExtNullVersionIsLatestKey]) == "true":
		return f.uploadNullLatest(objectKey, versionsDir, tsNs, signatures)
	case latestName != "":
		return f.uploadLatest(objectKey, versionsDir.Child(latestName), tsNs, signatures)
	case isCreate:
		// A create event lands before the pointer is written.
		return true, nil
	default:
		return f.uploadNullLatest(objectKey, versionsDir, tsNs, signatures)
	}
}

// uploadNullLatest flattens the regular-path null object while the pointer
// names it, or no version at all. A ?versionId=null delete removes that object
// without touching the pointer, so on a miss the newest remaining version wins
// (or a flat delete when none survives) — the same rescan the S3 read path
// falls back to.
func (f *s3VersionFlattener) uploadNullLatest(objectKey, versionsDir util.FullPath, tsNs int64, signatures []int32) (bool, error) {
	if found, err := f.uploadNullObject(objectKey, tsNs, signatures); found || err != nil {
		return true, err
	}
	latestName, err := latestVersionFileName(context.Background(), f.filerSource, versionsDir)
	if err != nil {
		return true, err
	}
	if latestName == "" {
		return false, f.deleteObject(objectKey, tsNs, signatures)
	}
	return f.uploadLatest(objectKey, versionsDir.Child(latestName), tsNs, signatures)
}

// uploadNewest flattens what a read finds while the pointer names no version of
// the key: the null object or the newest version, whichever is newer.
func (f *s3VersionFlattener) uploadNewest(objectKey, versionsDir util.FullPath, tsNs int64, signatures []int32) (bool, error) {
	object, err := f.nullObject(objectKey)
	if err != nil {
		return true, err
	}
	latestName, err := latestVersionFileName(context.Background(), f.filerSource, versionsDir)
	if err != nil {
		return true, err
	}
	var latest *filer_pb.Entry
	if object != nil && latestName != "" {
		if latest, _, _, err = filer_pb.GetEntry(context.Background(), f.filerSource, versionsDir.Child(latestName)); err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
			return true, err
		}
	}
	switch {
	case object != nil && s3api.NullObjectWins(object, latest):
		return f.uploadLatest(objectKey, objectKey, tsNs, signatures)
	case latestName != "":
		return f.uploadLatest(objectKey, versionsDir.Child(latestName), tsNs, signatures)
	}
	return false, f.deleteObject(objectKey, tsNs, signatures)
}

// nullObject returns the object at the regular path, or nil. A folder is none,
// nor is the folder object "k/".
func (f *s3VersionFlattener) nullObject(objectKey util.FullPath) (*filer_pb.Entry, error) {
	entry, _, _, err := filer_pb.GetEntry(context.Background(), f.filerSource, objectKey)
	if errors.Is(err, filer_pb.ErrNotFound) || err == nil && entry.IsDirectory && !entry.IsPrefixObject() {
		return nil, nil
	}
	return entry, err
}

// uploadNullObject flattens the null object and reports whether there is one.
func (f *s3VersionFlattener) uploadNullObject(objectKey util.FullPath, tsNs int64, signatures []int32) (bool, error) {
	if object, err := f.nullObject(objectKey); object == nil {
		return false, err
	}
	return f.uploadLatest(objectKey, objectKey, tsNs, signatures)
}

// latestVersionFileName returns the name of the newest version file under
// versionsDir by version-id order — delete markers included, the upload
// resolves them to a flat delete — or "" when no version entry remains. A null
// delete marker has no time in its id, so its mtime is compared instead. It
// paginates: the filer caps one request at DirListingLimit, and old-format
// version names sort oldest-first, so a single page can miss the true latest.
func latestVersionFileName(ctx context.Context, filerClient filer_pb.FilerClient, versionsDir util.FullPath) (string, error) {
	var latest, nullMarker *filer_pb.Entry
	err := filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		startFrom := ""
		for {
			var lastName string
			var pageCount uint32
			if err := filer_pb.SeaweedList(ctx, client, string(versionsDir), "", func(entry *filer_pb.Entry, _ bool) error {
				pageCount++
				if entry == nil {
					return nil
				}
				lastName = entry.Name
				versionId := s3api.VersionIdFromEntry(entry)
				switch {
				case versionId == "":
				case versionId == "null":
					nullMarker = entry
				case latest == nil || s3api.CompareVersionIds(versionId, s3api.VersionIdFromEntry(latest)) < 0:
					latest = entry
				}
				return nil
			}, startFrom, false, filer.PaginationSize); err != nil {
				return err
			}
			if pageCount < filer.PaginationSize || lastName == "" {
				return nil
			}
			startFrom = lastName
		}
	})
	if s3api.SelectLatestVersionId([]*filer_pb.Entry{latest, nullMarker}) == "null" {
		latest = nullMarker
	}
	return latest.GetName(), err
}

func (f *s3VersionFlattener) uploadLatest(objectKey, sourceKey util.FullPath, tsNs int64, signatures []int32) (bool, error) {
	entry, _, _, err := filer_pb.GetEntry(context.Background(), f.filerSource, sourceKey)
	if err != nil {
		if errors.Is(err, filer_pb.ErrNotFound) {
			// The pointed-at version (or null object) is not readable yet or is
			// already gone again; its own event or a later pointer update
			// converges the flattened key.
			glog.V(1).Infof("flatten %s: source %s not found: %v", objectKey, sourceKey, err)
			return true, nil
		}
		return true, err
	}
	if sourceKey != objectKey && s3api.VersionIdFromEntry(entry) == "" {
		// The pointer names the object of another key.
		versionsDir, _ := sourceKey.DirAndName()
		return f.uploadNewest(objectKey, util.FullPath(versionsDir), tsNs, signatures)
	}
	if string(entry.Extended[s3_constants.ExtDeleteMarkerKey]) == "true" {
		return false, f.deleteObject(objectKey, tsNs, signatures)
	}
	entry = s3api.PrefixObjectSource(entry)
	if sourceKey != objectKey && len(entry.Extended[s3_constants.ExtVersionIdKey]) == 0 {
		// An old version has its id in the name only. The sink tells a copy by it.
		stamped := proto.Clone(entry).(*filer_pb.Entry)
		if stamped.Extended == nil {
			stamped.Extended = make(map[string][]byte)
		}
		stamped.Extended[s3_constants.ExtVersionIdKey] = []byte(s3api.VersionIdFromEntry(entry))
		entry = stamped
	}
	var mTime int64
	if entry.Attributes != nil {
		mTime = entry.Attributes.Mtime
	}
	return true, sink.CreateEntryLatest(f.dataSink, destKey(f.dataSink, f.targetPath, f.sourcePath, objectKey, mTime), entry, signatures)
}

// isExcludedObject applies the source scope and exclusion rules to the
// flattened object key — including its own name, so a file-name pattern that
// excludes "k" also excludes the flattened "k" even though the event names
// "k.versions". A name that comes out as "", "." or ".." is no object, but the
// folder or its parent.
func (f *s3VersionFlattener) isExcludedObject(objectKey, versionsDir util.FullPath, dirEntry *filer_pb.Entry) bool {
	dir, name := objectKey.DirAndName()
	return name == "" || objectKey.HasDotSegment() || !util.IsEqualOrUnder(dir, f.sourcePath) ||
		matchesExcludePath(string(objectKey), f.excludePaths) ||
		matchesExcludePath(string(versionsDir), f.excludePaths) ||
		isEntryExcluded(dir, dirEntry, f.reExcludeFileName, f.excludeFileNames, f.excludePathPatterns) ||
		isEntryExcluded(dir, &filer_pb.Entry{Name: name}, f.reExcludeFileName, f.excludeFileNames, f.excludePathPatterns)
}

// deleteObject deletes the flattened key, which holds nothing since the change at
// tsNs, 0 if that is not known.
func (f *s3VersionFlattener) deleteObject(objectKey util.FullPath, tsNs int64, signatures []int32) error {
	if !f.doDeleteFiles || f.dataSink.IsIncremental() {
		return nil
	}
	return sink.DeleteEntryLatest(f.dataSink, destKey(f.dataSink, f.targetPath, f.sourcePath, objectKey, 0), tsNs, signatures)
}
