package localsink

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/repl_util"
	"github.com/seaweedfs/seaweedfs/weed/replication/sink"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

var sourceLookupTimeout = 30 * time.Second

type LocalSink struct {
	Dir           string
	filerSource   *source.FilerSource
	isIncremental bool
}

func init() {
	sink.Sinks = append(sink.Sinks, &LocalSink{})
}

func (localsink *LocalSink) SetSourceFiler(s *source.FilerSource) {
	localsink.filerSource = s
}

func (localsink *LocalSink) GetName() string {
	return "local"
}

func (localsink *LocalSink) isMultiPartEntry(key string) bool {
	return strings.HasSuffix(key, ".part") && strings.Contains(key, "/"+s3_constants.MultipartUploadsFolder+"/")
}

func (localsink *LocalSink) isInsideDir(key string) (string, bool) {
	rel, err := filepath.Rel(filepath.Clean(localsink.Dir), filepath.Clean(key))
	if err == nil && filepath.IsLocal(rel) {
		return rel, true
	}
	glog.Warningf("local sink: skip %s outside %s", key, localsink.Dir)
	return "", false
}

// toShortPath shortens every name of rel that is too long for a file system.
func toShortPath(rel string) string {
	names := strings.Split(rel, string(filepath.Separator))
	for i, name := range names {
		names[i] = util.ToShortFileName(name)
	}
	return strings.Join(names, string(filepath.Separator))
}

// markNameTooLong marks a path that the file system refuses at any try.
func markNameTooLong(err error) error {
	if errors.Is(err, syscall.ENAMETOOLONG) {
		return fmt.Errorf("%w: %w", filer_pb.ErrEntryNameTooLong, err)
	}
	return err
}

// resolveInsideDir resolves symlinks in the parent of rel while it stays inside the sink directory.
func (localsink *LocalSink) resolveInsideDir(rel string) string {
	base, err := filepath.EvalSymlinks(localsink.Dir)
	if err != nil {
		return rel
	}
	dir, rest := filepath.Dir(rel), filepath.Base(rel)
	for dir != "." {
		if resolved, err := filepath.EvalSymlinks(filepath.Join(base, dir)); err == nil {
			if inside, err := filepath.Rel(base, resolved); err == nil && filepath.IsLocal(inside) {
				return filepath.Join(inside, rest)
			}
			return rel
		}
		dir, rest = filepath.Dir(dir), filepath.Join(filepath.Base(dir), rest)
	}
	return rel
}

func (localsink *LocalSink) initialize(dir string, isIncremental bool) error {
	localsink.Dir = dir
	localsink.isIncremental = isIncremental
	return nil
}

func (localsink *LocalSink) Initialize(configuration util.Configuration, prefix string) error {
	dir := configuration.GetString(prefix + "directory")
	isIncremental := configuration.GetBool(prefix + "is_incremental")
	glog.V(4).Infof("sink.local.directory: %v", dir)
	return localsink.initialize(dir, isIncremental)
}

func (localsink *LocalSink) GetSinkToDirectory() string {
	return localsink.Dir
}

func (localsink *LocalSink) GetDestinationIdentity() string {
	return localsink.Dir
}

func (localsink *LocalSink) IsIncremental() bool {
	return localsink.isIncremental
}

func (localsink *LocalSink) DeleteEntry(key string, isDirectory, deleteIncludeChunks bool, signatures []int32) error {
	return localsink.deleteEntry(key, nil, 0)
}

func (localsink *LocalSink) DeleteEntryVersion(key string, oldEntry *filer_pb.Entry, tsNs int64, deleteIncludeChunks bool, signatures []int32) error {
	return localsink.deleteEntry(key, oldEntry, tsNs)
}

func (localsink *LocalSink) deleteEntry(sourceKey string, oldEntry *filer_pb.Entry, tsNs int64) (err error) {
	key := sanitizeFsKey(sourceKey)
	if localsink.isMultiPartEntry(key) {
		return nil
	}
	rel, ok := localsink.isInsideDir(key)
	if !ok {
		return nil
	}
	rel = toShortPath(rel)
	glog.V(4).Infof("Delete Entry key: %s", key)
	root, err := os.OpenRoot(localsink.Dir)
	if err != nil {
		return localDeleteError(key, oldEntry, err)
	}
	defer root.Close()
	defer func() {
		if errors.Is(err, syscall.ENAMETOOLONG) {
			err = nil // it could not be written either
		}
	}()
	if replayed, err := localsink.replayedUnderLink(sourceKey, rel); err != nil || replayed {
		return err
	}
	rel = localsink.resolveInsideDir(rel)
	if oldEntry != nil {
		// ENOTDIR: a file has taken the folder's place since, so this delete is
		// delivered again if the source no longer has the path either
		info, statErr := root.Lstat(rel)
		if errors.Is(statErr, fs.ErrNotExist) ||
			errors.Is(statErr, syscall.ENOTDIR) && localsink.sourceGone(sourceKey) {
			return nil
		}
		// a file written where the folder was is newer than the folder's delete
		if statErr == nil && oldEntry.IsDirectory && !info.IsDir() {
			return nil
		}
		recreated, lookupErr := localsink.sourceRecreated(sourceKey, oldEntry, tsNs)
		if lookupErr != nil {
			return lookupErr
		}
		if recreated {
			glog.V(1).Infof("keep %s: the source recreated it after the deleted version", key)
			return nil
		}
	}
	return localDeleteError(key, oldEntry, root.Remove(rel))
}

// A failed file delete must reach the metadata processor before it advances
// the checkpoint. Keep unversioned cleanup and directory deletes best effort:
// a recursive delete may arrive as one event for a still-populated directory.
func localDeleteError(key string, oldEntry *filer_pb.Entry, err error) error {
	if err == nil || errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if oldEntry != nil && !oldEntry.IsDirectory {
		return fmt.Errorf("remove local backup file %s: %w", key, err)
	}
	glog.V(0).Infof("remove entry key %s: %s", key, err)
	return nil
}

// sourceRecreated reports whether the live source holds an entry of the same
// kind at key's source path committed after the delete at tsNs, the order the
// source's own replay keeps; an unstamped live entry, written by a filer that
// predates commit stamps, counts from its mtime. Without tsNs the deleted
// entry's commit stamp is the bound; when the deleted entry is unstamped too,
// a stamped live entry was written after it, and mtimes decide otherwise. An
// older live entry means the source store lags the delete event or will apply
// it next.
func (localsink *LocalSink) sourceRecreated(key string, oldEntry *filer_pb.Entry, tsNs int64) (bool, error) {
	sourcePath, ok := localsink.sourcePath(key)
	if !ok {
		return false, nil
	}
	return localsink.sourceNewer(sourcePath, oldEntry, tsNs)
}

func (localsink *LocalSink) sourceNewer(sourcePath util.FullPath, oldEntry *filer_pb.Entry, tsNs int64) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), sourceLookupTimeout)
	defer cancel()
	live, _, _, err := filer_pb.GetEntry(ctx, localsink.filerSource, sourcePath)
	if errors.Is(err, filer_pb.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("look up source %s: %w", sourcePath, err)
	}
	if live == nil || live.IsDirectory != oldEntry.IsDirectory {
		return false, nil
	}
	if tsNs <= 0 {
		tsNs = oldEntry.GetCommitTsNs()
	}
	liveTsNs := live.GetCommitTsNs()
	if tsNs > 0 {
		if liveTsNs == 0 {
			liveTsNs = mtimeNs(live)
		}
		return liveTsNs > tsNs, nil
	}
	if liveTsNs > 0 {
		return true, nil
	}
	return mtimeNs(live) > mtimeNs(oldEntry), nil
}

// sourceGone reports that the live source answers it has nothing at key.
func (localsink *LocalSink) sourceGone(key string) bool {
	sourcePath, ok := localsink.sourcePath(key)
	if !ok {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), sourceLookupTimeout)
	defer cancel()
	_, _, _, err := filer_pb.GetEntry(ctx, localsink.filerSource, sourcePath)
	return errors.Is(err, filer_pb.ErrNotFound)
}

// sourcePath maps a sink key back to the source path it replicates. Incremental
// keys carry a date directory and do not map back.
func (localsink *LocalSink) sourcePath(key string) (util.FullPath, bool) {
	if localsink.filerSource == nil || localsink.isIncremental {
		return "", false
	}
	// not filepath.IsLocal: on Windows it refuses the colons source names keep
	rel, err := filepath.Rel(filepath.Clean(localsink.Dir), filepath.Clean(key))
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", false
	}
	return util.FullPath(localsink.filerSource.Dir).Child(filepath.ToSlash(rel)), true
}

func mtimeNs(entry *filer_pb.Entry) int64 {
	return entry.GetAttributes().GetMtime()*int64(time.Second) + int64(entry.GetAttributes().GetMtimeNs())
}

func (localsink *LocalSink) CreateEntry(key string, entry *filer_pb.Entry, signatures []int32) error {
	return localsink.createEntry(key, entry, "", false)
}

// CreateEntryLatest writes what the caller resolved as current, possibly at
// another source path than the key's, as a flattened latest version is: a file
// in the way is then no sign of an outdated event.
func (localsink *LocalSink) CreateEntryLatest(key string, entry *filer_pb.Entry, signatures []int32) error {
	return localsink.createEntry(key, entry, "", true)
}

// DeleteEntryLatest does not ask the source: what it has at the key's own path
// is not what the key holds.
func (localsink *LocalSink) DeleteEntryLatest(key string, tsNs int64, signatures []int32) error {
	return localsink.deleteEntry(key, nil, 0)
}

func (localsink *LocalSink) CreateRenameTarget(key string, sourcePath util.FullPath, entry *filer_pb.Entry, signatures []int32) error {
	return localsink.createEntry(key, entry, sourcePath, false)
}

func (localsink *LocalSink) createEntry(sourceKey string, entry *filer_pb.Entry, renameSource util.FullPath, latest bool) (err error) {
	key := sanitizeFsKey(sourceKey)
	if entry.IsDirectory {
		return localsink.removeReplacedLink(sourceKey, key)
	}
	if localsink.isMultiPartEntry(key) {
		return nil
	}
	rel, ok := localsink.isInsideDir(key)
	if !ok {
		return nil
	}
	rel = toShortPath(rel)
	glog.V(4).Infof("Create Entry key: %s", key)

	if err := os.MkdirAll(localsink.Dir, 0755); err != nil {
		return err
	}
	root, err := os.OpenRoot(localsink.Dir)
	if err != nil {
		return err
	}
	defer root.Close()
	defer func() { err = markNameTooLong(err) }()

	if replayed, err := localsink.replayedUnderLink(sourceKey, rel); err != nil || replayed {
		return err
	}
	if err := localsink.removeDatedParentLink(root, rel); err != nil {
		return err
	}
	rel = localsink.resolveInsideDir(rel)
	dir := filepath.Dir(rel)
	if err := root.MkdirAll(dir, 0755); err != nil {
		// an event delivered again can name a path below what is a file by now
		if !latest && (errors.Is(err, fs.ErrExist) || errors.Is(err, syscall.ENOTDIR)) && localsink.sourceGone(sourceKey) {
			glog.V(0).Infof("skip %s, the source no longer has it: %v", key, err)
			return nil
		}
		if errors.Is(err, fs.ErrExist) || errors.Is(err, syscall.ENOTDIR) {
			return fmt.Errorf("%w: %w", filer_pb.ErrParentIsFile, err)
		}
		return err
	}

	mode := os.FileMode(entry.Attributes.FileMode)

	// A folder rename reaches the sink before the renames of its files, so the
	// emptied folders stay behind and can be where a file has to go now.
	if info, statErr := root.Lstat(rel); statErr == nil && info.IsDir() {
		removeEmptyFolders(root, rel)
	}

	// A redelivered rename may follow a successful write at the new name.
	// Only check existing targets, before resolving potentially stale chunks.
	// A newer live version may belong to a different incremental date.
	if renameSource != "" && !localsink.isIncremental && localsink.filerSource != nil {
		if info, statErr := root.Lstat(rel); statErr == nil && !info.IsDir() {
			if newer, err := localsink.sourceNewer(renameSource, entry, 0); err != nil || newer {
				return err
			}
		} else if statErr != nil && !errors.Is(statErr, fs.ErrNotExist) {
			return statErr
		}
	}

	// Write to a temp file in the same directory, then atomically rename
	// on success. This prevents leaving a truncated/empty file if
	// decryption or chunk copy fails.
	tmpName := filepath.Join(dir, fmt.Sprintf(".seaweedfs-tmp-%d", rand.Uint64()))

	if target := entry.Attributes.SymlinkTarget; mode&os.ModeSymlink != 0 && target != "" {
		err := root.Symlink(target, tmpName)
		if err == nil {
			return moveIntoPlace(root, tmpName, rel)
		}
		if !symlinkUnsupported(err) {
			return err
		}
		// a rename deletes the old name once the new one is written
		glog.Warningf("local sink: write symlink %s as a file: %v", key, err)
	}

	totalSize := filer.FileSize(entry)
	chunkViews, err := repl_util.ViewFromChunks(localsink.filerSource, entry.GetChunks(), int64(totalSize))
	if err != nil {
		return fmt.Errorf("resolve chunks of %s: %w", key, err)
	}

	tmpFile, err := root.OpenFile(tmpName, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer func() {
		// Clean up the temporary file on a failed or skipped copy.
		if tmpFile != nil {
			tmpFile.Close()
			root.Remove(tmpName)
		}
	}()

	// setuid, setgid and sticky are for the owner of the source, not of the copy
	if err := tmpFile.Chmod(mode.Perm()); err != nil {
		return err
	}

	writeFunc := func(data []byte) error {
		_, writeErr := tmpFile.Write(data)
		return writeErr
	}

	if len(entry.Content) > 0 {
		if err := repl_util.CopyInlineContent(entry, writeFunc); err != nil {
			return err
		}
	} else {
		if err := repl_util.CopyFromChunkViews(chunkViews, localsink.filerSource, writeFunc, entry); err != nil {
			return err
		}
		// The copier skips uncached remote data without failing the backup.
		// Discard the empty temporary file so it cannot replace a previous copy.
		if entry.IsInRemoteOnly() {
			return nil
		}
	}

	// Close before rename so the data is flushed
	if err := tmpFile.Close(); err != nil {
		return err
	}
	tmpFile = nil // prevent deferred cleanup

	// not worth failing the backup: some file systems refuse to set times
	mtime := time.Unix(entry.Attributes.Mtime, int64(entry.Attributes.MtimeNs))
	if err := root.Chtimes(tmpName, time.Time{}, mtime); err != nil {
		glog.Warningf("local sink: set modification time of %s: %v", key, err)
	}

	// Atomic rename into final destination
	return moveIntoPlace(root, tmpName, rel)
}

func moveIntoPlace(root *os.Root, tmpName, rel string) error {
	err := root.Rename(tmpName, rel)
	if err == nil {
		return nil
	}
	root.Remove(tmpName)
	if info, statErr := root.Lstat(rel); statErr == nil && info.IsDir() {
		return fmt.Errorf("%w: %w", filer_pb.ErrExistingIsDirectory, err)
	}
	return err
}

// removeReplacedLink removes a link the backup holds where the source now has a
// folder. A link the source replaced with a folder stays when deletes are off,
// and the folder's files would otherwise be written where the link points.
// Like any folder, it is made when its first file is written.
func (localsink *LocalSink) removeReplacedLink(sourceKey, key string) (err error) {
	rel, ok := localsink.isInsideDir(key)
	if !ok || rel == "." {
		return nil
	}
	rel = toShortPath(rel)
	root, err := os.OpenRoot(localsink.Dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer root.Close()
	defer func() { err = markNameTooLong(err) }()
	if replayed, err := localsink.replayedUnderLink(sourceKey, rel); err != nil || replayed {
		return err
	}
	rel = localsink.resolveInsideDir(rel)
	info, err := root.Lstat(rel)
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
		return nil
	}
	if err != nil || info.Mode()&fs.ModeSymlink == 0 {
		return err
	}
	if err := root.Remove(rel); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// replayedUnderLink reports an event under a parent the backup holds as a link
// where the source has no folder, or where the link points to the copy of
// another source entry. The source has no entries under a file or link, so the
// event is a replay of one from before that folder was replaced or removed; a
// folder made again in its place keeps the link until its own event, and
// following the link would change the files it points to.
func (localsink *LocalSink) replayedUnderLink(sourceKey, rel string) (bool, error) {
	if localsink.filerSource == nil || localsink.isIncremental {
		return false, nil
	}
	names := strings.Split(filepath.Dir(rel), string(filepath.Separator))
	sourceNames := names
	if sourceRel, err := filepath.Rel(filepath.Clean(localsink.Dir), filepath.Clean(sourceKey)); err == nil {
		if s := strings.Split(filepath.Dir(sourceRel), string(filepath.Separator)); len(s) == len(names) {
			sourceNames = s
		}
	}
	for i, name := range names {
		if name == "." {
			return false, nil
		}
		link := filepath.Join(append([]string{localsink.Dir}, names[:i+1]...)...)
		info, err := os.Lstat(link)
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if info.Mode()&fs.ModeSymlink == 0 {
			continue
		}
		sourcePath, ok := localsink.sourcePath(filepath.Join(append([]string{localsink.Dir}, sourceNames[:i+1]...)...))
		if !ok {
			return false, nil
		}
		live, err := localsink.sourceEntry(sourcePath)
		if err != nil {
			return false, err
		}
		if live == nil || !live.IsDirectory {
			glog.V(1).Infof("local sink: skip %s, the source has no folder %s", sourceKey, sourcePath)
			return true, nil
		}
		targetPath, ok := localsink.linkTargetSourcePath(link)
		if !ok {
			continue
		}
		if targetPath != "" {
			target, err := localsink.sourceEntry(targetPath)
			if err != nil {
				return false, err
			}
			if target == nil {
				continue
			}
		}
		glog.V(1).Infof("local sink: skip %s, the backup link %s points to the copy of a source entry", sourceKey, link)
		return true, nil
	}
	return false, nil
}

// linkTargetSourcePath maps the folder a backup link points to back to the
// source path it holds the copy of; an empty path is the source root. It is
// not ok for a link that does not resolve inside the sink directory.
func (localsink *LocalSink) linkTargetSourcePath(link string) (util.FullPath, bool) {
	base, err := filepath.EvalSymlinks(localsink.Dir)
	if err != nil {
		return "", false
	}
	resolved, err := filepath.EvalSymlinks(link)
	if err != nil {
		return "", false
	}
	inside, err := filepath.Rel(base, resolved)
	if err != nil || !filepath.IsLocal(inside) {
		return "", false
	}
	if inside == "." {
		return "", true
	}
	return localsink.sourcePath(filepath.Join(localsink.Dir, inside))
}

// removeDatedParentLink removes a link among the parents of an incremental
// write. Deletes are not applied there and each entry goes to the date of its
// own mtime, so a folder that replaced a link can get a file in the link's date
// folder, which would otherwise be written where the link points.
func (localsink *LocalSink) removeDatedParentLink(root *os.Root, rel string) error {
	if !localsink.isIncremental {
		return nil
	}
	names := strings.Split(filepath.Dir(rel), string(filepath.Separator))
	if names[0] == "." {
		return nil
	}
	for i := range names {
		parent := filepath.Join(names[:i+1]...)
		info, err := root.Lstat(parent)
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
			return nil
		}
		if err != nil {
			return err
		}
		if info.Mode()&fs.ModeSymlink == 0 {
			continue
		}
		if i == 0 {
			// the date folder itself
			return nil
		}
		if err := root.Remove(parent); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		return nil
	}
	return nil
}

func (localsink *LocalSink) sourceEntry(sourcePath util.FullPath) (*filer_pb.Entry, error) {
	ctx, cancel := context.WithTimeout(context.Background(), sourceLookupTimeout)
	defer cancel()
	live, _, _, err := filer_pb.GetEntry(ctx, localsink.filerSource, sourcePath)
	if errors.Is(err, filer_pb.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("look up source %s: %w", sourcePath, err)
	}
	return live, nil
}

// removeEmptyFolders removes path and the folders below it, as far as they
// hold no files.
func removeEmptyFolders(root *os.Root, path string) {
	dir, err := root.Open(path)
	if err != nil {
		return
	}
	entries, err := dir.ReadDir(-1)
	dir.Close()
	if err != nil {
		return
	}
	for _, entry := range entries {
		if entry.IsDir() {
			removeEmptyFolders(root, filepath.Join(path, entry.Name()))
		}
	}
	// fails unless nothing is left in it
	_ = root.Remove(path)
}

func (localsink *LocalSink) UpdateEntry(sourceKey string, oldEntry *filer_pb.Entry, newParentPath string, newEntry *filer_pb.Entry, deleteIncludeChunks bool, signatures []int32) (foundExistingEntry bool, err error) {
	key := sanitizeFsKey(sourceKey)
	if localsink.isMultiPartEntry(key) {
		return true, nil
	}
	if _, ok := localsink.isInsideDir(key); !ok {
		return true, nil
	}
	glog.V(4).Infof("Update Entry key: %s", key)
	// do delete and create
	_, statErr := os.Lstat(key)
	foundExistingEntry = !errors.Is(statErr, fs.ErrNotExist)
	err = localsink.CreateEntry(sourceKey, newEntry, signatures)
	return
}
