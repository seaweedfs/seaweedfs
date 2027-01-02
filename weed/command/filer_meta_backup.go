package command

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"reflect"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/abstract_sql"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/spf13/viper"
	"golang.org/x/time/rate"
	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

var (
	metaBackup FilerMetaBackupOptions
)

type FilerMetaBackupOptions struct {
	grpcDialOption    grpc.DialOption
	filerAddress      *string
	filerDirectory    *string
	includePrefixes   *string
	excludePrefixes   *string
	restart           *bool
	backupFilerConfig *string
	entriesPerSecond  *int

	pathFilter  *util.PathPrefixFilter
	store       filer.FilerStore
	clientId    int32
	clientEpoch int64
}

func init() {
	cmdFilerMetaBackup.Run = runFilerMetaBackup // break init cycle
	metaBackup.filerAddress = cmdFilerMetaBackup.Flag.String("filer", "localhost:8888", "filer hostname:port")
	metaBackup.filerDirectory = cmdFilerMetaBackup.Flag.String("filerDir", "/", "a folder on the filer")
	metaBackup.includePrefixes = cmdFilerMetaBackup.Flag.String("includePrefixes", "", "comma-separated path prefixes to include in backup (if set, only these paths are backed up)")
	metaBackup.excludePrefixes = cmdFilerMetaBackup.Flag.String("excludePrefixes", "", "comma-separated path prefixes to exclude from backup")
	metaBackup.restart = cmdFilerMetaBackup.Flag.Bool("restart", false, "copy the full metadata before async incremental backup")
	metaBackup.backupFilerConfig = cmdFilerMetaBackup.Flag.String("config", "", "path to filer.toml specifying backup filer store")
	metaBackup.entriesPerSecond = cmdFilerMetaBackup.Flag.Int("entriesPerSecond", 0, "limit how many entries per second the full metadata copy reads from the filer, 0 means unlimited")
	metaBackup.clientId = util.RandomInt32()
}

var cmdFilerMetaBackup = &Command{
	UsageLine: "filer.meta.backup [-filer=localhost:8888] [-filerDir=/] [-includePrefixes=...] [-excludePrefixes=...] [-restart] [-entriesPerSecond=0] -config=/path/to/backup_filer.toml",
	Short:     "continuously backup filer meta data changes to anther filer store specified in a backup_filer.toml",
	Long: `continuously backup filer meta data changes.
The backup writes to another filer store specified in a backup_filer.toml.

	weed filer.meta.backup -config=/path/to/backup_filer.toml -filer="localhost:8888"
	weed filer.meta.backup -config=/path/to/backup_filer.toml -filer="localhost:8888" -restart

The -includePrefixes and -excludePrefixes flags accept comma-separated path prefixes.
Paths must be absolute (start with '/'). Matching is at directory boundaries.
When both match, the deeper prefix wins.

An interrupted metadata copy continues from where it stopped. Use
-entriesPerSecond to lighten the load the copy puts on the filer.
  `,
}

func runFilerMetaBackup(cmd *Command, args []string) bool {

	*metaBackup.backupFilerConfig = util.ResolvePath(*metaBackup.backupFilerConfig)

	util.LoadSecurityConfiguration()
	metaBackup.grpcDialOption = security.LoadClientTLS(util.GetViper(), "grpc.client")

	// load backup_filer.toml
	v := viper.New()
	v.SetConfigFile(*metaBackup.backupFilerConfig)

	if err := v.ReadInConfig(); err != nil { // Handle errors reading the config file
		glog.Fatalf("Failed to load %s file: %v\nPlease use this command to generate the a %s.toml file\n"+
			"    weed scaffold -config=%s -output=.\n\n\n",
			*metaBackup.backupFilerConfig, err, "backup_filer", "filer")
	}

	if err := metaBackup.adoptSourceDigest(); err != nil {
		glog.Exitf("%v", err)
	}
	if err := metaBackup.initStore(v); err != nil {
		glog.V(0).Infof("init backup filer store: %v", err)
		return true
	}

	// Initialize path filter
	metaBackup.pathFilter = util.NewPathPrefixFilter(
		*metaBackup.includePrefixes,
		*metaBackup.excludePrefixes,
		func(format string, args ...interface{}) {
			glog.Warningf(format, args...)
		},
	)
	if metaBackup.pathFilter.HasFilters() {
		if len(metaBackup.pathFilter.GetIncludePrefixes()) > 0 {
			glog.V(0).Infof("including prefixes: %v", metaBackup.pathFilter.GetIncludePrefixes())
		}
		if len(metaBackup.pathFilter.GetExcludePrefixes()) > 0 {
			glog.V(0).Infof("excluding prefixes: %v", metaBackup.pathFilter.GetExcludePrefixes())
		}
	}

	walk := *metaBackup.restart
	if !walk {
		found, err := metaBackup.hasOffset()
		if err != nil {
			glog.Exitf("read metadata backup offset: %v", err)
		}
		walk = !found
	}

	if walk {
		if err := metaBackup.copyMetadata(metaBackup.traverseMetadata); err != nil {
			glog.Exitf("%v", err)
			return true
		}
	}

	for {
		startTime, err := metaBackup.getOffset()
		if err != nil {
			glog.Exitf("read metadata backup offset from %s: %v", *metaBackup.filerAddress, err)
		}
		if err := metaBackup.streamMetadataBackup(startTime); err != nil {
			glog.Errorf("filer meta backup from %s: %v", *metaBackup.filerAddress, err)
			time.Sleep(1747 * time.Millisecond)
		}
	}
}

// adoptSourceDigest makes this process hash with the source filer's digest
// before the backup store opens: the store's directory keys and its digest
// marker must match the filer's, or the copy cannot be opened as that filer's
// store.
func (metaBackup *FilerMetaBackupOptions) adoptSourceDigest() error {
	var digest string
	for {
		err := metaBackup.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) (err error) {
			digest, err = filer_pb.ReadFilerDigest(context.Background(), client)
			return err
		})
		if err == nil {
			break
		}
		glog.Warningf("read digest of filer %s: %v; retrying", *metaBackup.filerAddress, err)
		time.Sleep(1747 * time.Millisecond)
	}
	return util.AdoptFilerDigest(*metaBackup.filerAddress, digest)
}

func (metaBackup *FilerMetaBackupOptions) initStore(v *viper.Viper) error {
	// load configuration for default filer store
	hasDefaultStoreConfigured := false
	for _, store := range filer.Stores {
		if v.GetBool(store.GetName() + ".enabled") {
			store = reflect.New(reflect.ValueOf(store).Elem().Type()).Interface().(filer.FilerStore)
			if err := store.Initialize(v, store.GetName()+"."); err != nil {
				glog.Fatalf("failed to initialize store for %s: %+v", store.GetName(), err)
			}
			glog.V(0).Infof("configured filer store to %s", store.GetName())
			hasDefaultStoreConfigured = true
			metaBackup.store = filer.NewFilerStoreWrapper(store)
			break
		}
	}
	if !hasDefaultStoreConfigured {
		return fmt.Errorf("no filer store enabled in %s", v.ConfigFileUsed())
	}

	return nil
}

// shouldInclude checks if the given path should be included in backup
// based on the configured include/exclude path prefixes.
func (metaBackup *FilerMetaBackupOptions) shouldInclude(fullpath string) bool {
	return metaBackup.pathFilter.ShouldInclude(fullpath)
}

// copyMetadata walks the tree, then saves the offset the stream resumes from.
// A walk only inserts, so the stream has to replay every delete and rename
// since the first walk that did not finish: its start time stays in the store
// until a walk completes.
func (metaBackup *FilerMetaBackupOptions) copyMetadata(traverse func() error) error {
	startTime, err := metaBackup.walkStartTime()
	if err != nil {
		return err
	}
	glog.V(0).Infof("traversing metadata tree...")
	if err := traverse(); err != nil {
		return fmt.Errorf("traverse meta data: %w", err)
	}
	if err := metaBackup.setOffset(startTime); err != nil {
		return fmt.Errorf("set metadata backup offset: %w", err)
	}
	if err := metaBackup.store.KvDelete(context.Background(), MetaBackupWalkKey); err != nil {
		glog.Warningf("clear metadata walk start: %v", err)
	}
	if err := metaBackup.store.KvDelete(context.Background(), MetaBackupWalkPathKey); err != nil {
		glog.Warningf("clear metadata walk progress: %v", err)
	}
	glog.V(0).Infof("metadata copied up to %v", startTime)
	return nil
}

// walkStartTime is the start of an unfinished earlier walk, unless the stream
// has saved an offset past it since, or else now, saved as this walk's start.
func (metaBackup *FilerMetaBackupOptions) walkStartTime() (time.Time, error) {
	earlier, err := metaBackup.getTime(MetaBackupWalkKey)
	if err == nil {
		offset, offsetErr := metaBackup.getOffset()
		if offsetErr != nil && !errors.Is(offsetErr, filer.ErrKvNotFound) {
			return time.Time{}, fmt.Errorf("read metadata backup offset: %w", offsetErr)
		}
		if offsetErr != nil || !offset.After(earlier) {
			glog.V(0).Infof("an earlier metadata walk started at %v did not finish; streaming from then", earlier)
			return earlier, nil
		}
	} else if !errors.Is(err, filer.ErrKvNotFound) {
		return time.Time{}, fmt.Errorf("read metadata walk start: %w", err)
	}
	if err := metaBackup.store.KvDelete(context.Background(), MetaBackupWalkPathKey); err != nil && !errors.Is(err, filer.ErrKvNotFound) {
		return time.Time{}, fmt.Errorf("clear metadata walk progress: %w", err)
	}
	now := time.Now()
	if err := metaBackup.setTime(MetaBackupWalkKey, now); err != nil {
		return time.Time{}, fmt.Errorf("save metadata walk start: %w", err)
	}
	return now, nil
}

// traverseMetadata continues from the last path an unfinished walk saved.
func (metaBackup *FilerMetaBackupOptions) traverseMetadata() (err error) {
	ctx := context.Background()
	resumeAfter, err := metaBackup.store.KvGet(ctx, MetaBackupWalkPathKey)
	if err != nil && !errors.Is(err, filer.ErrKvNotFound) {
		return fmt.Errorf("read metadata walk progress: %w", err)
	}
	limiter := rate.NewLimiter(rate.Inf, 0)
	if *metaBackup.entriesPerSecond > 0 {
		limiter = rate.NewLimiter(rate.Limit(*metaBackup.entriesPerSecond), *metaBackup.entriesPerSecond)
	}
	if !metaBackup.pathFilter.ShouldWalk(string(util.NormalizePath(*metaBackup.filerDirectory))) {
		return nil
	}
	lastSaved := time.Now()
	return filer_pb.TraverseDfs(ctx, metaBackup, util.FullPath(*metaBackup.filerDirectory), metaBackup.resumeOutsideSkipped(util.FullPath(resumeAfter)), func(parentPath util.FullPath, entry *filer_pb.Entry) error {
		if err := limiter.Wait(ctx); err != nil {
			return err
		}
		fullpath := string(parentPath.Child(entry.Name))
		if !metaBackup.shouldInclude(fullpath) {
			if entry.IsDirectory && !metaBackup.pathFilter.ShouldWalk(fullpath) {
				return fs.SkipDir
			}
			return nil
		}

		println("+", fullpath)
		if err := metaBackup.insertEntry(ctx, filer.FromPbEntry(string(parentPath), entry)); err != nil {
			return fmt.Errorf("insert entry error: %w", err)
		}
		return nil
	}, func(walked util.FullPath) {
		if time.Since(lastSaved) < 3*time.Second {
			return
		}
		lastSaved = time.Now()
		if err := metaBackup.store.KvPut(ctx, MetaBackupWalkPathKey, []byte(walked)); err != nil {
			glog.Warningf("save metadata walk progress: %v", err)
		}
	})
}

// resumeOutsideSkipped moves a saved walk position out of a directory the path
// filter leaves out, which an earlier walk may have entered, so the resumed
// walk does not list it.
func (metaBackup *FilerMetaBackupOptions) resumeOutsideSkipped(resumeAfter util.FullPath) util.FullPath {
	dir := util.FullPath("/")
	parts := resumeAfter.Split()
	for _, name := range parts[:max(len(parts)-1, 0)] {
		dir = dir.Child(name)
		if !metaBackup.pathFilter.ShouldWalk(string(dir)) {
			return dir
		}
	}
	return resumeAfter
}

var (
	MetaBackupKey         = []byte("metaBackup")
	MetaBackupWalkKey     = []byte("metaBackupWalk")
	MetaBackupWalkPathKey = []byte("metaBackupWalkPath")
)

func (metaBackup *FilerMetaBackupOptions) streamMetadataBackup(startTime time.Time) error {

	glog.V(0).Infof("streaming from %v", startTime)

	store := metaBackup.store

	prefix := *metaBackup.filerDirectory
	if !strings.HasSuffix(prefix, "/") {
		prefix = prefix + "/"
	}

	eachEntryFunc := func(resp *filer_pb.SubscribeMetadataResponse) error {

		ctx := context.Background()
		message := resp.EventNotification

		if filer_pb.IsEmpty(resp) {
			return nil
		}

		// Compute exclusion for both old and new paths. A rename also carries
		// the side outside filerDir, which is not part of the backup.
		var oldPathExcluded, newPathExcluded bool
		var oldPath, newPath string
		newDir := filer_pb.MetadataEventTargetDirectory(resp)
		if message.OldEntry != nil {
			oldPath = string(util.FullPath(resp.Directory).Child(message.OldEntry.Name))
			oldPathExcluded = !strings.HasPrefix(oldPath, prefix) || !metaBackup.shouldInclude(oldPath)
		}
		if message.NewEntry != nil {
			newPath = string(util.FullPath(newDir).Child(message.NewEntry.Name))
			newPathExcluded = !strings.HasPrefix(newPath, prefix) || !metaBackup.shouldInclude(newPath)
		}

		if filer_pb.IsCreate(resp) {
			if newPathExcluded {
				return nil
			}
			println("+", newPath)
			entry := filer.FromPbEntry(newDir, message.NewEntry)
			return metaBackup.insertEntry(ctx, entry)
		} else if filer_pb.IsDelete(resp) {
			if message.OldEntry.IsDirectory && resp.Directory == bucketsDir {
				if err := metaBackup.deleteBucketTree(ctx, oldPath); err != nil {
					return err
				}
			}
			if oldPathExcluded {
				return nil
			}
			println("-", oldPath)
			return store.DeleteEntry(ctx, util.FullPath(resp.Directory).Child(message.OldEntry.Name))
		} else if filer_pb.IsUpdate(resp) {
			if newPathExcluded {
				return nil
			}
			println("~", newPath)
			entry := filer.FromPbEntry(newDir, message.NewEntry)
			return store.UpdateEntry(ctx, entry)
		} else {
			// renaming - handle all four combinations
			if !oldPathExcluded {
				println("-", oldPath)
				if err := store.DeleteEntry(ctx, util.FullPath(resp.Directory).Child(message.OldEntry.Name)); err != nil {
					return err
				}
			}
			if !newPathExcluded {
				println("+", newPath)
				return metaBackup.insertEntry(ctx, filer.FromPbEntry(newDir, message.NewEntry))
			}
			return nil
		}
	}

	processEventFnWithOffset := pb.AddOffsetFunc(eachEntryFunc, 3*time.Second, func(counter int64, lastTsNs int64) error {
		lastTime := time.Unix(0, lastTsNs)
		glog.V(0).Infof("meta backup %s progressed to %v %0.2f/sec", *metaBackup.filerAddress, lastTime, float64(counter)/float64(3))
		return metaBackup.setOffset(lastTime)
	})

	metaBackup.clientEpoch++

	metadataFollowOption := &pb.MetadataFollowOption{
		ClientName:             "meta_backup",
		ClientId:               metaBackup.clientId,
		ClientEpoch:            metaBackup.clientEpoch,
		SelfSignature:          0,
		PathPrefix:             prefix,
		AdditionalPathPrefixes: nil,
		DirectoriesToWatch:     []string{bucketsDir}, // a backup of a part of a bucket needs its delete
		StartTsNs:              startTime.UnixNano(),
		StopTsNs:               0,
		EventErrorType:         pb.RetryForeverOnError,
		FilerTokenSource:       security.FilerAdminToken,
	}

	return pb.FollowMetadata(pb.ServerAddress(*metaBackup.filerAddress), metaBackup.grpcDialOption, metadataFollowOption, processEventFnWithOffset)

}

// insertEntry leaves out an entry whose row key the backup store has given to
// another entry: the backup would never get past it.
func (metaBackup *FilerMetaBackupOptions) insertEntry(ctx context.Context, entry *filer.Entry) error {
	err := metaBackup.store.InsertEntry(ctx, entry)
	if errors.Is(err, abstract_sql.ErrRowOfAnotherDirectory) {
		glog.Errorf("%s is missing in the backup: %v", entry.FullPath, err)
		return nil
	}
	return err
}

// bucketsDir is where filer stores keep each directory apart.
const bucketsDir = "/buckets"

// deleteBucketTree removes what the backup holds of a deleted bucket. A store
// that keeps each bucket apart drops it whole, with no event for its contents.
// The children of any other directory have their own delete events, and one
// without such an event is still there: another filer wrote it just before the
// delete, which was then undone.
func (metaBackup *FilerMetaBackupOptions) deleteBucketTree(ctx context.Context, bucket string) error {
	within := func(path, dir string) bool { return strings.HasPrefix(path+"/", dir+"/") }
	backupRoot := strings.TrimSuffix(*metaBackup.filerDirectory, "/")
	top := bucket
	if within(backupRoot, bucket) {
		top = backupRoot
	}
	// an included directory is stored without its excluded parents
	for _, dir := range append([]string{top}, metaBackup.pathFilter.GetIncludePrefixes()...) {
		dir = strings.TrimSuffix(dir, "/")
		if !within(dir, bucket) || !within(dir, backupRoot) || !metaBackup.shouldInclude(dir) {
			continue
		}
		if err := deleteBackupTree(ctx, metaBackup.store, util.FullPath(dir)); err != nil {
			return err
		}
	}
	return nil
}

// deleteBackupTree removes a directory and all that is stored under it.
func deleteBackupTree(ctx context.Context, store filer.FilerStore, dir util.FullPath) error {
	lastFileName := ""
	for {
		var children []*filer.Entry
		_, err := store.ListDirectoryEntries(ctx, dir, lastFileName, false, filer.PaginationSize, func(entry *filer.Entry) (bool, error) {
			children = append(children, entry)
			return true, nil
		})
		if errors.Is(err, abstract_sql.ErrInvalidBucketName) {
			// a store with a table per bucket has none for this name
			return nil
		}
		if err != nil {
			return fmt.Errorf("list %s: %w", dir, err)
		}
		if len(children) == 0 {
			break
		}
		// after the listing: a store may have one connection
		for _, child := range children {
			lastFileName = child.Name()
			if child.IsDirectory() {
				if err := deleteBackupTree(ctx, store, child.FullPath); err != nil {
					return err
				}
			} else if len(child.HardLinkId) > 0 {
				// drops the name from its link record
				if err := store.DeleteEntry(ctx, child.FullPath); err != nil {
					return err
				}
			}
		}
	}
	if err := store.DeleteFolderChildren(ctx, dir); err != nil {
		return err
	}
	return store.DeleteEntry(ctx, dir)
}

func (metaBackup *FilerMetaBackupOptions) getOffset() (lastWriteTime time.Time, err error) {
	return metaBackup.getTime(MetaBackupKey)
}

// hasOffset reports whether an earlier run saved an offset. An error is not a
// no: a new walk would skip the deletes and renames since that offset.
func (metaBackup *FilerMetaBackupOptions) hasOffset() (bool, error) {
	_, err := metaBackup.getOffset()
	if errors.Is(err, filer.ErrKvNotFound) {
		return false, nil
	}
	return err == nil, err
}

func (metaBackup *FilerMetaBackupOptions) setOffset(lastWriteTime time.Time) error {
	return metaBackup.setTime(MetaBackupKey, lastWriteTime)
}

func (metaBackup *FilerMetaBackupOptions) getTime(key []byte) (time.Time, error) {
	value, err := metaBackup.store.KvGet(context.Background(), key)
	if err != nil {
		return time.Time{}, err
	}
	tsNs := util.BytesToUint64(value)

	return time.Unix(0, int64(tsNs)), nil
}

func (metaBackup *FilerMetaBackupOptions) setTime(key []byte, t time.Time) error {
	valueBuf := make([]byte, 8)
	util.Uint64toBytes(valueBuf, uint64(t.UnixNano()))
	return metaBackup.store.KvPut(context.Background(), key, valueBuf)
}

var _ = filer_pb.FilerClient(&FilerMetaBackupOptions{})

func (metaBackup *FilerMetaBackupOptions) WithFilerClient(streamingMode bool, fn func(filer_pb.SeaweedFilerClient) error) error {

	return pb.WithGrpcFilerClient(streamingMode, metaBackup.clientId, pb.ServerAddress(*metaBackup.filerAddress), metaBackup.grpcDialOption, security.FilerAdminToken, func(client filer_pb.SeaweedFilerClient) error {
		return fn(client)
	})

}

func (metaBackup *FilerMetaBackupOptions) AdjustedUrl(location *filer_pb.Location) string {
	return location.Url
}

func (metaBackup *FilerMetaBackupOptions) GetDataCenter() string {
	return ""
}
