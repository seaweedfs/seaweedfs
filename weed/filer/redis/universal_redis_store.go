package redis

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const (
	DIR_LIST_MARKER = "\x00"

	// how many children DeleteFolderChildren removes at a time
	childDeleteBatchSize = 1000
)

type UniversalRedisStore struct {
	// Client reads every key from its master: what a write is decided on must
	// not come from a replica that lags.
	Client redis.UniversalClient
	// replicaClient, when set, serves the reads that may see a replica that
	// is behind the master.
	replicaClient redis.UniversalClient
	recent        *filer.RecentWrites
}

// readClient is the client for a lookup or listing: the replicas when they
// are configured and ctx allows it (filer.WithReplicaRead), else the master.
func (store *UniversalRedisStore) readClient(ctx context.Context) redis.UniversalClient {
	if store.replicaClient != nil && filer.IsReplicaRead(ctx) {
		return store.replicaClient
	}
	return store.Client
}

// ReadsReplicas reports whether some reads may see a replica.
func (store *UniversalRedisStore) ReadsReplicas() bool {
	return store.replicaClient != nil
}

// NotePeerWrite tells the store that another filer has written the entry at
// path, before anyone hears of it from this one.
func (store *UniversalRedisStore) NotePeerWrite(path util.FullPath) {
	store.recent.Note(string(path))
}

// OverwritesAtOnce: Redis keeps no transaction here, the SET of an insert
// replaces the stored entry together with its expiry, and the insert lists the
// name whether or not it was listed before.
func (store *UniversalRedisStore) OverwritesAtOnce() bool {
	return true
}

var _ filer.OverwritingStore = (*UniversalRedisStore)(nil)

func (store *UniversalRedisStore) BeginTransaction(ctx context.Context) (context.Context, error) {
	return ctx, nil
}
func (store *UniversalRedisStore) CommitTransaction(ctx context.Context) error {
	return nil
}
func (store *UniversalRedisStore) RollbackTransaction(ctx context.Context) error {
	return nil
}

func (store *UniversalRedisStore) InsertEntry(ctx context.Context, entry *filer.Entry) (err error) {

	if err = store.doInsertEntry(ctx, entry); err != nil {
		return err
	}

	dir, name := entry.FullPath.DirAndName()
	if name != "" {
		_, err = store.Client.SAdd(ctx, genDirectoryListKey(dir), name).Result()
		if err != nil {
			return fmt.Errorf("persisting %s in parent dir: %v", entry.FullPath, err)
		}
	}

	return nil
}

func encodeEntry(entry *filer.Entry) ([]byte, error) {
	value, err := entry.EncodeAttributesAndChunks()
	if err != nil {
		return nil, fmt.Errorf("encoding %s %+v: %v", entry.FullPath, entry.Attr, err)
	}

	if len(entry.GetChunks()) > filer.CountEntryChunksForGzip {
		value = util.MaybeGzipData(value)
	}
	return value, nil
}

func (store *UniversalRedisStore) doInsertEntry(ctx context.Context, entry *filer.Entry) error {
	value, err := encodeEntry(entry)
	if err != nil {
		return err
	}

	key := string(entry.FullPath)
	store.recent.Note(key)
	defer store.recent.Note(key)
	_, err = store.Client.Set(ctx, key, value, time.Duration(entry.TtlSec)*time.Second).Result()

	if err != nil {
		return fmt.Errorf("persisting %s : %v", entry.FullPath, err)
	}
	return nil
}

func (store *UniversalRedisStore) UpdateEntry(ctx context.Context, entry *filer.Entry) (err error) {

	value, err := encodeEntry(entry)
	if err != nil {
		return err
	}
	// Set leaves out a TTL below zero, SetXX sends it and redis refuses the write
	ttl := time.Duration(max(entry.TtlSec, 0)) * time.Second
	key := string(entry.FullPath)
	store.recent.Note(key)
	defer store.recent.Note(key)
	updated, err := store.Client.SetXX(ctx, key, value, ttl).Result()
	if err != nil {
		return fmt.Errorf("persisting %s : %v", entry.FullPath, err)
	}
	if updated {
		return nil
	}
	if filer.IsUpdateOnly(ctx) {
		return filer_pb.ErrNotFound
	}

	// The value was deleted or expired since the caller read it, and its name may
	// have left the directory with it. Another update finds the value again and
	// leaves the name alone, so listing it must not depend on a retry. The value
	// is stored once doInsertEntry returns: a caller told otherwise would drop the
	// chunks it references, so a failed listing only goes on in the background.
	if err = store.doInsertEntry(ctx, entry); err != nil {
		return err
	}
	if dir, name := entry.DirAndName(); name != "" {
		store.restoreDirectoryListMember(ctx, util.FullPath(dir), name)
	}
	return nil
}

func (store *UniversalRedisStore) FindEntry(ctx context.Context, fullpath util.FullPath) (entry *filer.Entry, err error) {
	entry, _, err = store.findEntryWithValue(ctx, fullpath)
	return entry, err
}

// Keep the exact stored bytes, including any compression, for conditional expiry.
func (store *UniversalRedisStore) findEntryWithValue(ctx context.Context, fullpath util.FullPath) (*filer.Entry, string, error) {
	client := store.readClient(ctx)
	key := string(fullpath)
	asked := time.Now()
	if store.recent.Has(key, asked) {
		client = store.Client
	}
	data, err := client.Get(ctx, key).Result()
	// A replica is never the final word on a miss: it may lag, or not know its
	// master's slot is migrating and answer nil instead of ASK. Nor on a key
	// written while it was asked.
	if client != store.Client && (err != nil || store.recent.Has(key, asked)) {
		client = store.Client
		data, err = client.Get(ctx, key).Result()
	}
	filer.NoteAnsweredBy(ctx, client != store.Client)
	if err == redis.Nil {
		return nil, "", filer_pb.ErrNotFound
	}

	if err != nil {
		return nil, "", fmt.Errorf("get %s : %v", fullpath, err)
	}

	entry := &filer.Entry{
		FullPath: fullpath,
	}
	err = entry.DecodeAttributesAndChunks(util.MaybeDecompressData([]byte(data)))
	if err != nil {
		return entry, "", fmt.Errorf("decode %s : %v", entry.FullPath, err)
	}

	return entry, data, nil
}

func (store *UniversalRedisStore) DeleteEntry(ctx context.Context, fullpath util.FullPath) (err error) {

	key := string(fullpath)
	store.recent.Note(key)
	_, err = store.Client.Del(ctx, key).Result()
	store.recent.Note(key)

	if err != nil {
		return fmt.Errorf("delete %s : %v", fullpath, err)
	}
	return store.unlistDeleted(ctx, fullpath)
}

// unlistDeleted takes the name of the entry at fullpath, whose value is gone, out of its
// directory.
func (store *UniversalRedisStore) unlistDeleted(ctx context.Context, fullpath util.FullPath) (err error) {
	dir, name := fullpath.DirAndName()
	if name != "" {
		_, err = store.Client.SRem(ctx, genDirectoryListKey(dir), name).Result()
		// A create of this path may have run since the Del. It found the name still
		// listed and added none, so put the name back. The answer to the SRem does not
		// tell: one sent again removes nothing, and one that failed may have run.
		if exists, existsErr := store.existsOnMaster(ctx, string(fullpath)); existsErr != nil || exists != 0 {
			store.restoreDirectoryListMember(ctx, util.FullPath(dir), name)
		}
		if err != nil {
			return fmt.Errorf("delete %s in parent dir: %v", fullpath, err)
		}
	}

	return nil
}

func (store *UniversalRedisStore) DeleteFolderChildren(ctx context.Context, fullpath util.FullPath) (err error) {
	return store.deleteFolderChildren(ctx, fullpath, false)
}

// deleteFolderChildren is told whether the folder is hidden: no listing shows it.
func (store *UniversalRedisStore) deleteFolderChildren(ctx context.Context, fullpath util.FullPath, hidden bool) (err error) {

	dirListKey := genDirectoryListKey(string(fullpath))
	members, err := store.Client.SMembers(ctx, dirListKey).Result()
	if err != nil {
		return fmt.Errorf("delete folder %s : %v", fullpath, err)
	}

	// The list goes with its last name. Deleting it as a whole would also drop the
	// names of entries made since it was read.
	for names := range slices.Chunk(members, childDeleteBatchSize) {
		if err = store.deleteChildren(ctx, fullpath, names, hidden); err != nil {
			return fmt.Errorf("delete folder %s: %w", fullpath, err)
		}
	}

	return nil
}

// deleteChildren drops the entries of these names, and then the names. The list
// of a folder among them stays: the caller has emptied the folder, so what is
// listed there is new. Not so if the folder has no value: redis evicted it, or an
// overlapping delete took it, which looks the same. Then all below it goes, also
// what was made since.
func (store *UniversalRedisStore) deleteChildren(ctx context.Context, dirPath util.FullPath, names []string, hidden bool) error {
	keys, members := make([]string, len(names)), make([]interface{}, len(names))
	for i, name := range names {
		keys[i], members[i] = string(util.NewFullPath(string(dirPath), name)), name
	}
	for _, key := range keys {
		store.recent.Note(key)
	}
	dels := make([]*redis.IntCmd, len(keys))
	_, err := store.Client.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		for i, key := range keys {
			dels[i] = pipe.Del(ctx, key)
		}
		return nil
	})
	for _, key := range keys {
		store.recent.Note(key)
	}
	if err != nil {
		return err
	}
	// no listing shows a folder without a value, nor what is below it, so the caller
	// has emptied none of these
	var full []string
	for i, key := range keys {
		if hidden || dels[i].Val() == 0 {
			full = append(full, key)
		}
	}
	if err = store.emptyHiddenFolders(ctx, full); err != nil {
		return err
	}

	_, err = store.Client.SRem(ctx, genDirectoryListKey(string(dirPath)), members...).Result()
	// An entry created since the Del found its name still listed and added none, so
	// the name goes back, whatever the answer to the SRem (see DeleteEntry). So does
	// that of a folder which lists something.
	values, listings := make([]*redis.IntCmd, len(names)), make([]*redis.IntCmd, len(names))
	_, existsErr := store.Client.Pipelined(context.WithoutCancel(ctx), func(pipe redis.Pipeliner) error {
		for i, key := range keys {
			values[i], listings[i] = pipe.Exists(ctx, key), pipe.Exists(ctx, genDirectoryListKey(key))
		}
		return nil
	})
	var live []string
	for i, name := range names {
		if values[i].Err() != nil || listings[i].Err() != nil || values[i].Val()+listings[i].Val() != 0 {
			live = append(live, name)
		}
	}
	var restoreErr error
	if len(live) > 0 {
		restoreErr = store.restoreDirectoryListMember(ctx, dirPath, live...)
	}
	return errors.Join(err, existsErr, restoreErr)
}

// emptyHiddenFolders deletes all that is below the folders among paths.
func (store *UniversalRedisStore) emptyHiddenFolders(ctx context.Context, paths []string) error {
	if len(paths) == 0 {
		return nil
	}
	listings := make([]*redis.IntCmd, len(paths))
	if _, err := store.Client.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		for i, path := range paths {
			listings[i] = pipe.Exists(ctx, genDirectoryListKey(path))
		}
		return nil
	}); err != nil {
		return err
	}
	for i, path := range paths {
		if listings[i].Val() != 0 {
			if err := store.deleteFolderChildren(ctx, util.FullPath(path), true); err != nil {
				return err
			}
		}
	}
	return nil
}

func (store *UniversalRedisStore) ListDirectoryPrefixedEntries(ctx context.Context, dirPath util.FullPath, startFileName string, includeStartFile bool, limit int64, prefix string, eachEntryFunc filer.ListEachEntryFunc) (lastFileName string, err error) {
	return lastFileName, filer.ErrUnsupportedListDirectoryPrefixed
}

func (store *UniversalRedisStore) ListDirectoryEntries(ctx context.Context, dirPath util.FullPath, startFileName string, includeStartFile bool, limit int64, eachEntryFunc filer.ListEachEntryFunc) (lastFileName string, err error) {

	dirListKey := genDirectoryListKey(string(dirPath))
	members, err := store.Client.SMembers(ctx, dirListKey).Result()
	if err != nil && store.replicaClient != nil && filer.IsReplicaRead(ctx) {
		// a listing that may lag is still served while the master is unreachable
		members, err = store.replicaClient.SMembers(ctx, dirListKey).Result()
	}
	if err != nil {
		return lastFileName, fmt.Errorf("list %s : %v", dirPath, err)
	}

	// skip
	if startFileName != "" {
		var t []string
		for _, m := range members {
			if strings.Compare(m, startFileName) >= 0 {
				if m == startFileName {
					if includeStartFile {
						t = append(t, m)
					}
				} else {
					t = append(t, m)
				}
			}
		}
		members = t
	}

	// sort
	slices.SortFunc(members, func(a, b string) int {
		return strings.Compare(a, b)
	})

	var entry *filer.Entry
	var value string
	var count int64
	// fetch entry meta
	for _, fileName := range members {
		if count >= limit {
			break
		}
		path := util.NewFullPath(string(dirPath), fileName)
		entry, value, err = store.findEntryWithValue(ctx, path)
		lastFileName = fileName
		if err != nil {
			glog.V(0).InfofCtx(ctx, "list %s : %v", path, err)
			if err == filer_pb.ErrNotFound {
				store.removeOrphanedDirectoryListMember(ctx, dirPath, fileName)
				err = nil
				continue
			}
			break
		} else {
			if expiresAt, ok := entry.ExpiresAt(); ok && expiresAt.Before(time.Now()) {
				// The value and parent index can be on different Redis Cluster slots.
				// Only repair the index if the expired value is gone.
				cleanupCtx := context.WithoutCancel(ctx)
				if gone, deleteErr := store.deleteUnchanged(cleanupCtx, path, value); deleteErr != nil {
					glog.V(0).InfofCtx(ctx, "expire %s: %v", path, deleteErr)
				} else if gone {
					store.removeOrphanedDirectoryListMember(cleanupCtx, dirPath, fileName)
				}
				continue
			}

			count++
			resEachEntryFunc, resEachEntryFuncErr := eachEntryFunc(entry)
			if resEachEntryFuncErr != nil {
				err = fmt.Errorf("failed to process eachEntryFunc: %w", resEachEntryFuncErr)
				break
			}

			if !resEachEntryFunc {
				break
			}
		}
	}

	return lastFileName, err
}

// -1 if Redis already expired the key, 0 if a writer replaced it, 1 if deleted.
const deleteIfUnchangedScript = `
local v = redis.call('GET', KEYS[1])
if v == false then
	return -1
end
if v == ARGV[1] then
	return redis.call('DEL', KEYS[1])
end
return 0`

// deleteUnchanged deletes the value of the entry at path unless it is no longer
// value, and reports whether it is gone.
func (store *UniversalRedisStore) deleteUnchanged(ctx context.Context, path util.FullPath, value string) (gone bool, err error) {
	store.recent.Note(string(path))
	defer store.recent.Note(string(path))
	deleted, err := store.Client.Eval(ctx, deleteIfUnchangedScript, []string{string(path)}, value).Int()
	return err == nil && deleted != 0, err
}

// DeleteEntryIf implements filer.ComparingDeleteStore.
func (store *UniversalRedisStore) DeleteEntryIf(ctx context.Context, fullpath util.FullPath, condition func(entry *filer.Entry) bool) (gone bool, err error) {
	entry, value, err := store.findEntryWithValue(filer.WithPrimaryRead(ctx), fullpath)
	if err != nil && err != filer_pb.ErrNotFound {
		return false, err
	}
	if err == nil {
		if !condition(entry) {
			return false, nil
		}
		if gone, err = store.deleteUnchanged(ctx, fullpath, value); !gone {
			return false, err
		}
	}
	// Redis can have expired the value: its name still has to go. A listing takes out
	// one that stays.
	if err := store.unlistDeleted(ctx, fullpath); err != nil {
		glog.V(0).InfofCtx(ctx, "expire %s: %v", fullpath, err)
	}
	return true, nil
}

var _ filer.ComparingDeleteStore = (*UniversalRedisStore)(nil)

// RemoveExpiredLeftover removes the directory list member of an entry whose
// value redis expired; a lookup of that entry has nothing else to find it by.
func (store *UniversalRedisStore) RemoveExpiredLeftover(ctx context.Context, fullpath util.FullPath) (removed bool, err error) {
	dir, name := fullpath.DirAndName()
	if name == "" {
		return false, nil
	}
	// Most misses are of a name that was never written: no member, nothing to do.
	if member, err := store.Client.SIsMember(ctx, genDirectoryListKey(dir), name).Result(); err != nil || !member {
		return false, err
	}
	// The lookup may have missed on a lagging replica. The list of an entry the
	// master still holds is not touched, not even to be put back afterwards.
	if exists, err := store.existsOnMaster(ctx, string(fullpath)); err != nil || exists != 0 {
		return false, err
	}
	return store.removeOrphanedDirectoryListMember(ctx, util.FullPath(dir), name)
}

// removeOrphanedDirectoryListMember reports whether it removed the member for good.
func (store *UniversalRedisStore) removeOrphanedDirectoryListMember(ctx context.Context, dirPath util.FullPath, fileName string) (removed bool, err error) {
	// survive the listing request being canceled mid-repair
	ctx = context.WithoutCancel(ctx)

	dirListKey := genDirectoryListKey(string(dirPath))
	path := util.NewFullPath(string(dirPath), fileName)

	// nothing removed leaves nothing to put back
	if n, err := store.Client.SRem(ctx, dirListKey, fileName).Result(); err != nil || n == 0 {
		return false, err
	}

	// a value present again here belongs to a concurrent recreate whose SAdd raced our SRem
	exists, err := store.existsOnMaster(ctx, string(path))
	if err == nil && exists == 0 {
		// empty sets self-delete, so a present child index holds children a recursive delete still needs to reach
		children, childrenErr := store.existsOnMaster(ctx, genDirectoryListKey(string(path)))
		if childrenErr == nil && children == 0 {
			return true, nil
		}
	}

	return false, store.restoreDirectoryListMember(ctx, dirPath, fileName)
}

// restoreDirectoryListMember lists the names of live entries again. Nothing else
// does, so a failed restore goes on in the background until redis takes it or the
// store closes.
func (store *UniversalRedisStore) restoreDirectoryListMember(ctx context.Context, dirPath util.FullPath, fileNames ...string) error {
	ctx = context.WithoutCancel(ctx)
	dirListKey := genDirectoryListKey(string(dirPath))
	members := make([]interface{}, len(fileNames))
	for i, fileName := range fileNames {
		members[i] = fileName
	}
	what := string(util.NewFullPath(string(dirPath), fileNames[0]))
	if len(fileNames) > 1 {
		what = fmt.Sprintf("%s and %d more", what, len(fileNames)-1)
	}
	restore := func() error { return store.Client.SAdd(ctx, dirListKey, members...).Err() }
	if err := restore(); err != nil {
		glog.V(0).InfofCtx(ctx, "restore %s: %v", what, err)
		go util.RetryUntil("restore "+what, restore, func(err error) bool { return !errors.Is(err, redis.ErrClosed) })
		return fmt.Errorf("restore %s: %w", what, err)
	}
	return nil
}

// existsOnMaster checks the key's master: a lagging replica can misread a live
// value as absent.
func (store *UniversalRedisStore) existsOnMaster(ctx context.Context, key string) (int64, error) {
	return store.Client.Exists(ctx, key).Result()
}

func genDirectoryListKey(dir string) (dirList string) {
	return dir + DIR_LIST_MARKER
}

func (store *UniversalRedisStore) Shutdown() {
	if store.replicaClient != nil {
		store.replicaClient.Close()
	}
	store.Client.Close()
}
