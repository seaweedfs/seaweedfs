package redis3

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	redsync "github.com/go-redsync/redsync/v4"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const (
	DIR_LIST_MARKER = "\x00"
)

type UniversalRedis3Store struct {
	// Client reads every key from its master: what a write is decided on must
	// not come from a replica that lags.
	Client redis.UniversalClient
	// replicaClient, when set, serves the reads that may see a replica that
	// is behind the master.
	replicaClient redis.UniversalClient
	recent        *filer.RecentWrites
	redsync       *redsync.Redsync
	keyPrefix     string
}

// readClient is the client for a lookup or listing: the replicas when they
// are configured and ctx allows it (filer.WithReplicaRead), else the master.
func (store *UniversalRedis3Store) readClient(ctx context.Context) redis.UniversalClient {
	if store.replicaClient != nil && filer.IsReplicaRead(ctx) {
		return store.replicaClient
	}
	return store.Client
}

// ReadsReplicas reports whether some reads may see a replica.
func (store *UniversalRedis3Store) ReadsReplicas() bool {
	return store.replicaClient != nil
}

func (store *UniversalRedis3Store) getKey(key string) string {
	if store.keyPrefix == "" {
		return key
	}
	return store.keyPrefix + key
}

// checkUserPassword rejects a username with an empty password: go-redis only
// sends AUTH when a password is set, so the connection would silently run as
// the default user instead of the configured ACL user.
func checkUserPassword(username, password string) error {
	if username != "" && password == "" {
		return fmt.Errorf("username %q requires a password: with an empty password no AUTH is sent and the connection uses the default user", username)
	}
	return nil
}

// OverwritesAtOnce: Redis keeps no transaction here, the SET of an insert
// replaces the stored entry together with its expiry, and the insert lists the
// name whether or not it was listed before.
func (store *UniversalRedis3Store) OverwritesAtOnce() bool {
	return true
}

var _ filer.OverwritingStore = (*UniversalRedis3Store)(nil)
var _ filer.ExpiredLeftoverStore = (*UniversalRedis3Store)(nil)

func (store *UniversalRedis3Store) BeginTransaction(ctx context.Context) (context.Context, error) {
	return ctx, nil
}
func (store *UniversalRedis3Store) CommitTransaction(ctx context.Context) error {
	return nil
}
func (store *UniversalRedis3Store) RollbackTransaction(ctx context.Context) error {
	return nil
}

func (store *UniversalRedis3Store) InsertEntry(ctx context.Context, entry *filer.Entry) (err error) {

	dir, name := entry.FullPath.DirAndName()
	if name == "" {
		return store.doInsertEntry(ctx, entry)
	}

	// listed first: a value without a name would stay hidden from every listing
	if err = insertChild(ctx, store, store.getKey(genDirectoryListKey(dir)), name, func() error {
		return store.doInsertEntry(ctx, entry)
	}); err != nil {
		return fmt.Errorf("persisting %s in parent dir: %v", entry.FullPath, err)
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

func (store *UniversalRedis3Store) doInsertEntry(ctx context.Context, entry *filer.Entry) error {
	value, err := encodeEntry(entry)
	if err != nil {
		return err
	}

	key := store.getKey(string(entry.FullPath))
	store.recent.Note(key)
	defer store.recent.Note(key)
	if err = store.Client.Set(ctx, key, value, time.Duration(entry.TtlSec)*time.Second).Err(); err != nil {
		return fmt.Errorf("persisting %s : %v", entry.FullPath, err)
	}
	return nil
}

func (store *UniversalRedis3Store) UpdateEntry(ctx context.Context, entry *filer.Entry) (err error) {

	value, err := encodeEntry(entry)
	if err != nil {
		return err
	}
	// Set leaves out a TTL below zero, SetXX sends it and redis refuses the write
	ttl := time.Duration(max(entry.TtlSec, 0)) * time.Second
	key := store.getKey(string(entry.FullPath))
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

	// The value expired since the caller read it, and a lookup or listing may
	// have taken its name out of the directory since. The name is listed before
	// the value is written back, under the lock such a removal takes, so a failure
	// leaves the value missing and a retry lists the name again.
	dir, name := entry.FullPath.DirAndName()
	if name == "" {
		return store.doInsertEntry(ctx, entry)
	}
	return insertChild(ctx, store, store.getKey(genDirectoryListKey(dir)), name, func() error {
		return store.doInsertEntry(ctx, entry)
	})
}

func (store *UniversalRedis3Store) FindEntry(ctx context.Context, fullpath util.FullPath) (entry *filer.Entry, err error) {

	client := store.readClient(ctx)
	key := store.getKey(string(fullpath))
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
		return nil, filer_pb.ErrNotFound
	}

	if err != nil {
		return nil, fmt.Errorf("get %s : %v", fullpath, err)
	}

	entry = &filer.Entry{
		FullPath: fullpath,
	}
	err = entry.DecodeAttributesAndChunks(util.MaybeDecompressData([]byte(data)))
	if err != nil {
		return entry, fmt.Errorf("decode %s : %v", entry.FullPath, err)
	}

	return entry, nil
}

func (store *UniversalRedis3Store) DeleteEntry(ctx context.Context, fullpath util.FullPath) (err error) {

	// The child listing is dropped by DeleteFolderChildren, together with the
	// children it describes. Dropping it here would also discard an entry that
	// arrived after the caller judged this directory empty, and nothing else
	// records that the entry is there.
	key := store.getKey(string(fullpath))
	store.recent.Note(key)
	_, err = store.Client.Del(ctx, key).Result()
	store.recent.Note(key)
	if err != nil {
		return fmt.Errorf("delete %s : %v", fullpath, err)
	}

	dir, name := fullpath.DirAndName()

	if name != "" {
		// A create of this path may have run since the Del and listed the name
		// already, so a value present under the lock keeps its name. So does a
		// failed check: the value is gone, and a listing drops a name without one.
		recreated := func() (bool, error) {
			exists, err := store.existsOnMaster(ctx, store.getKey(string(fullpath)))
			return err != nil || exists != 0, nil
		}
		if err = removeChild(ctx, store, store.getKey(genDirectoryListKey(dir)), name, recreated); err != nil {
			return fmt.Errorf("DeleteEntry %s in parent dir: %v", fullpath, err)
		}
	}

	return nil
}

func (store *UniversalRedis3Store) DeleteFolderChildren(ctx context.Context, fullpath util.FullPath) (err error) {

	dirListKey := store.getKey(genDirectoryListKey(string(fullpath)))
	if err = removeChildren(ctx, store, dirListKey, func(name string) error {
		path := util.NewFullPath(string(fullpath), name)
		key := store.getKey(string(path))
		store.recent.Note(key)
		_, err = store.Client.Del(ctx, key).Result()
		store.recent.Note(key)
		if err != nil {
			return fmt.Errorf("DeleteFolderChildren %s in parent dir: %v", fullpath, err)
		}
		// not efficient, but need to remove if it is a directory
		store.Client.Del(ctx, store.getKey(genDirectoryListKey(string(path))))
		return nil
	}); err != nil {
		return err
	}

	return nil
}

func (store *UniversalRedis3Store) ListDirectoryPrefixedEntries(ctx context.Context, dirPath util.FullPath, startFileName string, includeStartFile bool, limit int64, prefix string, eachEntryFunc filer.ListEachEntryFunc) (lastFileName string, err error) {
	return lastFileName, filer.ErrUnsupportedListDirectoryPrefixed
}

func (store *UniversalRedis3Store) ListDirectoryEntries(ctx context.Context, dirPath util.FullPath, startFileName string, includeStartFile bool, limit int64, eachEntryFunc filer.ListEachEntryFunc) (lastFileName string, err error) {

	dirListKey := store.getKey(genDirectoryListKey(string(dirPath)))
	counter := int64(0)

	// removing a name restructures the list being walked, so wait for the walk to end
	var orphans []string
	defer func() {
		for _, fileName := range orphans {
			store.removeOrphanedDirectoryListMember(ctx, dirPath, fileName)
		}
	}()

	var visitErr error
	err = listChildren(ctx, store, dirListKey, startFileName, func(fileName string) bool {
		if startFileName != "" {
			if !includeStartFile && startFileName == fileName {
				return true
			}
		}

		path := util.NewFullPath(string(dirPath), fileName)
		entry, err := store.FindEntry(ctx, path)
		lastFileName = fileName
		if err != nil {
			glog.V(0).InfofCtx(ctx, "list %s : %v", path, err)
			if err == filer_pb.ErrNotFound {
				orphans = append(orphans, fileName)
				return true
			}
			visitErr = err
			return false
		} else {
			if isLogicallyExpired(entry) {
				// survive the listing request being canceled mid-delete
				if gone, err := store.deleteValueIf(context.WithoutCancel(ctx), path, isLogicallyExpired); err != nil {
					glog.V(0).InfofCtx(ctx, "expire %s: %v", path, err)
				} else if gone {
					orphans = append(orphans, fileName)
				}
				return true
			}
			counter++

			resEachEntryFunc, resEachEntryFuncErr := eachEntryFunc(entry)
			if resEachEntryFuncErr != nil {
				glog.V(0).InfofCtx(ctx, "failed to process eachEntryFunc for entry %q: %v", fileName, resEachEntryFuncErr)
				visitErr = fmt.Errorf("failed to process eachEntryFunc for dir %q, entry %q: %w", dirPath, fileName, resEachEntryFuncErr)
				return false
			}

			if !resEachEntryFunc {
				return false
			}

			if counter >= limit {
				return false
			}
		}
		return true
	})

	if visitErr != nil {
		return lastFileName, visitErr
	}

	return lastFileName, err
}

// RemoveExpiredLeftover removes the directory list member of an entry whose
// value redis expired; a lookup of that entry has nothing else to find it by.
func (store *UniversalRedis3Store) RemoveExpiredLeftover(ctx context.Context, fullpath util.FullPath) (removed bool, err error) {
	dir, name := fullpath.DirAndName()
	if name == "" {
		return false, nil
	}
	// Most misses are of a name that was never written: no member, nothing to do.
	if listed, err := hasChild(ctx, store, store.getKey(genDirectoryListKey(dir)), name); err != nil || !listed {
		return false, err
	}
	return store.removeOrphanedDirectoryListMember(ctx, util.FullPath(dir), name)
}

// removeOrphanedDirectoryListMember reports whether it removed the member.
func (store *UniversalRedis3Store) removeOrphanedDirectoryListMember(ctx context.Context, dirPath util.FullPath, fileName string) (removed bool, err error) {
	// survive the listing request being canceled mid-repair
	ctx = context.WithoutCancel(ctx)
	path := util.NewFullPath(string(dirPath), fileName)

	// InsertEntry writes the value under the list's lock, so a value absent
	// under the lock belongs to no insert in progress.
	err = removeChild(ctx, store, store.getKey(genDirectoryListKey(string(dirPath))), fileName, func() (bool, error) {
		exists, err := store.existsOnMaster(ctx, store.getKey(string(path)))
		if err != nil || exists != 0 {
			return true, err
		}
		// an expired directory may still list children a recursive delete needs to reach
		children, err := store.existsOnMaster(ctx, store.getKey(genDirectoryListKey(string(path))))
		removed = err == nil && children == 0
		return !removed, err
	})
	if err != nil {
		glog.V(0).InfofCtx(ctx, "remove orphaned %s in %s: %v", fileName, dirPath, err)
		return false, err
	}
	return removed, nil
}

// existsOnMaster checks the key's master: a lagging replica can misread a live
// value as absent.
func (store *UniversalRedis3Store) existsOnMaster(ctx context.Context, key string) (int64, error) {
	return store.Client.Exists(ctx, key).Result()
}

func isLogicallyExpired(entry *filer.Entry) bool {
	expiresAt, ok := entry.ExpiresAt()
	return ok && expiresAt.Before(time.Now())
}

// deletes the value only when it still holds exactly the bytes the expiry decision was made on;
// -1: already gone, 0: changed under us, 1: deleted
const deleteIfUnchangedScript = `
local v = redis.call('GET', KEYS[1])
if v == false then
	return -1
end
if v == ARGV[1] then
	return redis.call('DEL', KEYS[1])
end
return 0`

// deleteValueIf deletes the value of the entry at path if condition accepts it,
// unless it is written again meanwhile, and reports whether the value is gone. Its
// name stays listed.
func (store *UniversalRedis3Store) deleteValueIf(ctx context.Context, path util.FullPath, condition func(entry *filer.Entry) bool) (gone bool, err error) {
	valueKey := store.getKey(string(path))
	data, err := store.Client.Get(ctx, valueKey).Bytes()
	if err == redis.Nil {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("get %s : %v", path, err)
	}
	entry := &filer.Entry{FullPath: path}
	if err = entry.DecodeAttributesAndChunks(util.MaybeDecompressData(data)); err != nil {
		return false, fmt.Errorf("decode %s : %v", path, err)
	}
	if !condition(entry) {
		return false, nil
	}
	store.recent.Note(valueKey)
	defer store.recent.Note(valueKey)
	deleted, err := store.Client.Eval(ctx, deleteIfUnchangedScript, []string{valueKey}, data).Int()
	if err != nil {
		return false, fmt.Errorf("delete %s : %v", path, err)
	}
	return deleted != 0, nil
}

// DeleteEntryIf implements filer.ComparingDeleteStore.
func (store *UniversalRedis3Store) DeleteEntryIf(ctx context.Context, fullpath util.FullPath, condition func(entry *filer.Entry) bool) (gone bool, err error) {
	if gone, err = store.deleteValueIf(ctx, fullpath, condition); gone {
		dir, name := fullpath.DirAndName()
		store.removeOrphanedDirectoryListMember(ctx, util.FullPath(dir), name)
	}
	return gone, err
}

var _ filer.ComparingDeleteStore = (*UniversalRedis3Store)(nil)

func genDirectoryListKey(dir string) (dirList string) {
	return dir + DIR_LIST_MARKER
}

func (store *UniversalRedis3Store) Shutdown() {
	if store.replicaClient != nil {
		store.replicaClient.Close()
	}
	store.Client.Close()
}

// NotePeerWrite tells the store that another filer has written the entry at
// path, before anyone hears of it from this one.
func (store *UniversalRedis3Store) NotePeerWrite(path util.FullPath) {
	store.recent.Note(store.getKey(string(path)))
}
