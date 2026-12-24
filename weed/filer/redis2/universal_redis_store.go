package redis2

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const (
	DIR_LIST_MARKER = "\x00"

	// a listing whose callback stops early reads at most one batch more than
	// it uses, and no single pipeline grows with the listing limit
	listFetchBatchSize = 128
)

type UniversalRedis2Store struct {
	// Client reads every key from its master: what a write is decided on must
	// not come from a replica that lags.
	Client redis.UniversalClient
	// replicaClient, when set, serves the reads that may see a replica that
	// is behind the master.
	replicaClient           redis.UniversalClient
	recent                  *filer.RecentWrites
	keyPrefix               string
	superLargeDirectoryHash map[string]bool
}

// readClient is the client for a lookup or listing: the replicas when they
// are configured and ctx allows it (filer.WithReplicaRead), else the master.
func (store *UniversalRedis2Store) readClient(ctx context.Context) redis.UniversalClient {
	if store.replicaClient != nil && filer.IsReplicaRead(ctx) {
		return store.replicaClient
	}
	return store.Client
}

// ReadsReplicas reports whether some reads may see a replica.
func (store *UniversalRedis2Store) ReadsReplicas() bool {
	return store.replicaClient != nil
}

// NotePeerWrite tells the store that another filer has written the entry at
// path, before anyone hears of it from this one.
func (store *UniversalRedis2Store) NotePeerWrite(path util.FullPath) {
	store.recent.Note(store.getKey(string(path)))
}

func (store *UniversalRedis2Store) isSuperLargeDirectory(dir string) (isSuperLargeDirectory bool) {
	_, isSuperLargeDirectory = store.superLargeDirectoryHash[dir]
	return
}

func (store *UniversalRedis2Store) loadSuperLargeDirectories(superLargeDirectories []string) {
	// set directory hash
	store.superLargeDirectoryHash = make(map[string]bool)
	for _, dir := range superLargeDirectories {
		store.superLargeDirectoryHash[dir] = true
	}
}

func (store *UniversalRedis2Store) getKey(key string) string {
	if store.keyPrefix == "" {
		return key
	}
	return store.keyPrefix + key
}

// OverwritesAtOnce: Redis keeps no transaction here, the SET of an insert
// replaces the stored entry together with its expiry, and the insert lists the
// name whether or not it was listed before.
func (store *UniversalRedis2Store) OverwritesAtOnce() bool {
	return true
}

var _ filer.OverwritingStore = (*UniversalRedis2Store)(nil)

func (store *UniversalRedis2Store) BeginTransaction(ctx context.Context) (context.Context, error) {
	return ctx, nil
}
func (store *UniversalRedis2Store) CommitTransaction(ctx context.Context) error {
	return nil
}
func (store *UniversalRedis2Store) RollbackTransaction(ctx context.Context) error {
	return nil
}

func (store *UniversalRedis2Store) InsertEntry(ctx context.Context, entry *filer.Entry) (err error) {

	if err = store.doInsertEntry(ctx, entry); err != nil {
		return err
	}

	dir, name := entry.FullPath.DirAndName()
	if store.isSuperLargeDirectory(dir) {
		return nil
	}

	if name != "" {
		if err = store.Client.ZAddNX(ctx, store.getKey(genDirectoryListKey(dir)), redis.Z{Score: 0, Member: name}).Err(); err != nil {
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

func (store *UniversalRedis2Store) doInsertEntry(ctx context.Context, entry *filer.Entry) error {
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

func (store *UniversalRedis2Store) UpdateEntry(ctx context.Context, entry *filer.Entry) (err error) {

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

	// The value was deleted or expired since the caller read it, and its name may
	// have left the directory with it. Another update finds the value again and
	// leaves the name alone, so listing it must not depend on a retry. The value
	// is stored once doInsertEntry returns: a caller told otherwise would drop the
	// chunks it references, so a failed listing only goes on in the background.
	if err = store.doInsertEntry(ctx, entry); err != nil {
		return err
	}
	if dir, name := entry.DirAndName(); name != "" && !store.isSuperLargeDirectory(dir) {
		store.restoreDirectoryListMember(ctx, util.FullPath(dir), name)
	}
	return nil
}

func (store *UniversalRedis2Store) FindEntry(ctx context.Context, fullpath util.FullPath) (entry *filer.Entry, err error) {

	client := store.readClient(ctx)
	key := store.getKey(string(fullpath))
	if store.recent.Has(key) {
		client = store.Client
	}
	get := client.Get(ctx, key)
	// A replica is never the final word on a miss: it may lag, or not know its
	// master's slot is migrating and answer nil instead of ASK. Nor on a key
	// written while it was asked.
	if client != store.Client && (get.Err() != nil || store.recent.Has(key)) {
		client = store.Client
		get = client.Get(ctx, key)
	}
	filer.NoteAnsweredBy(ctx, client != store.Client)
	return decodeEntry(fullpath, get)
}

func decodeEntry(fullpath util.FullPath, get *redis.StringCmd) (entry *filer.Entry, err error) {

	data, err := get.Result()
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

func (store *UniversalRedis2Store) DeleteEntry(ctx context.Context, fullpath util.FullPath) (err error) {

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
	if store.isSuperLargeDirectory(dir) {
		return nil
	}
	if name != "" {
		_, err = store.Client.ZRem(ctx, store.getKey(genDirectoryListKey(dir)), name).Result()
		// A create of this path may have run since the Del. It found the name still
		// listed and added none, so put the name back. The answer to the ZRem does not
		// tell: one sent again removes nothing, and one that failed may have run.
		if exists, existsErr := store.existsOnMaster(ctx, store.getKey(string(fullpath))); existsErr != nil || exists != 0 {
			store.restoreDirectoryListMember(ctx, util.FullPath(dir), name)
		}
		if err != nil {
			return fmt.Errorf("DeleteEntry %s in parent dir: %v", fullpath, err)
		}
	}

	return nil
}

func (store *UniversalRedis2Store) DeleteFolderChildren(ctx context.Context, fullpath util.FullPath) (err error) {

	if store.isSuperLargeDirectory(string(fullpath)) {
		return nil
	}

	dirListKey := store.getKey(genDirectoryListKey(string(fullpath)))
	members, err := store.Client.ZRangeByLex(ctx, dirListKey, &redis.ZRangeBy{
		Min: "-",
		Max: "+",
	}).Result()
	if err != nil {
		return fmt.Errorf("DeleteFolderChildren %s : %v", fullpath, err)
	}

	for _, fileName := range members {
		path := util.NewFullPath(string(fullpath), fileName)
		key := store.getKey(string(path))
		store.recent.Note(key)
		_, err = store.Client.Del(ctx, key).Result()
		store.recent.Note(key)
		if err != nil {
			return fmt.Errorf("DeleteFolderChildren %s in parent dir: %v", fullpath, err)
		}
		// not efficient, but need to remove if it is a directory
		store.Client.Del(ctx, store.getKey(genDirectoryListKey(string(path))))
	}

	if _, err = store.Client.Del(ctx, dirListKey).Result(); err != nil {
		return fmt.Errorf("DeleteFolderChildren %s list: %v", fullpath, err)
	}

	return nil
}

func (store *UniversalRedis2Store) ListDirectoryPrefixedEntries(ctx context.Context, dirPath util.FullPath, startFileName string, includeStartFile bool, limit int64, prefix string, eachEntryFunc filer.ListEachEntryFunc) (lastFileName string, err error) {
	return lastFileName, filer.ErrUnsupportedListDirectoryPrefixed
}

func (store *UniversalRedis2Store) ListDirectoryEntries(ctx context.Context, dirPath util.FullPath, startFileName string, includeStartFile bool, limit int64, eachEntryFunc filer.ListEachEntryFunc) (lastFileName string, err error) {

	dirListKey := store.getKey(genDirectoryListKey(string(dirPath)))

	min := "-"
	if startFileName != "" {
		if includeStartFile {
			min = "[" + startFileName
		} else {
			min = "(" + startFileName
		}
	}

	var count int64
	for count < limit {
		pageLimit := limit - count
		page := &redis.ZRangeBy{
			Min:    min,
			Max:    "+",
			Offset: 0,
			Count:  pageLimit,
		}
		members, err := store.Client.ZRangeByLex(ctx, dirListKey, page).Result()
		if err != nil && store.replicaClient != nil && filer.IsReplicaRead(ctx) {
			// a listing that may lag is still served while the master is unreachable
			members, err = store.replicaClient.ZRangeByLex(ctx, dirListKey, page).Result()
		}
		if err != nil {
			return lastFileName, fmt.Errorf("list %s : %v", dirPath, err)
		}

		// fetch entry meta
		var gets []*redis.StringCmd
		for i, fileName := range members {
			if i%listFetchBatchSize == 0 {
				gets = store.getEntries(ctx, dirPath, members[i:])
			}
			path := util.NewFullPath(string(dirPath), fileName)
			entry, err := decodeEntry(path, gets[i%listFetchBatchSize])
			lastFileName = fileName
			if err != nil {
				glog.V(0).InfofCtx(ctx, "list %s : %v", path, err)
				if err == filer_pb.ErrNotFound {
					store.removeOrphanedDirectoryListMember(ctx, dirPath, fileName)
					continue
				}
				return lastFileName, err
			}
			if isLogicallyExpired(entry) {
				store.deleteExpiredEntry(ctx, dirPath, path, fileName)
				continue
			}

			count++
			resEachEntryFunc, resEachEntryFuncErr := eachEntryFunc(entry)
			if resEachEntryFuncErr != nil {
				return lastFileName, fmt.Errorf("failed to process eachEntryFunc: %w", resEachEntryFuncErr)
			}
			if !resEachEntryFunc {
				return lastFileName, nil
			}
		}

		if int64(len(members)) < pageLimit {
			break
		}
		min = "(" + lastFileName
	}

	return lastFileName, nil
}

// getEntries pipelines the GETs for up to listFetchBatchSize of members. Each
// command keeps its own error, so a missing value still reads as redis.Nil and
// fails only that member. Which are read from a replica is decided as in
// FindEntry.
func (store *UniversalRedis2Store) getEntries(ctx context.Context, dirPath util.FullPath, members []string) []*redis.StringCmd {
	if len(members) > listFetchBatchSize {
		members = members[:listFetchBatchSize]
	}
	keys := make([]string, len(members))
	for i, fileName := range members {
		keys[i] = store.getKey(string(util.NewFullPath(string(dirPath), fileName)))
	}
	gets := make([]*redis.StringCmd, len(keys))
	client := store.readClient(ctx)
	var first, onMaster []int
	for i, key := range keys {
		if client != store.Client && store.recent.Has(key) {
			onMaster = append(onMaster, i)
		} else {
			first = append(first, i)
		}
	}
	pipelineGets(ctx, client, keys, first, gets)
	if client == store.Client {
		filer.NoteAnsweredBy(ctx, false)
		return gets
	}
	answered := len(first)
	for _, i := range first {
		if gets[i].Err() != nil || store.recent.Has(keys[i]) {
			onMaster = append(onMaster, i)
			answered--
		}
	}
	pipelineGets(ctx, store.Client, keys, onMaster, gets)
	if answered > 0 {
		filer.NoteAnsweredBy(ctx, true)
	}
	if len(onMaster) > 0 {
		filer.NoteAnsweredBy(ctx, false)
	}
	return gets
}

func pipelineGets(ctx context.Context, client redis.UniversalClient, keys []string, which []int, gets []*redis.StringCmd) {
	if len(which) == 0 {
		return
	}
	client.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		for _, i := range which {
			gets[i] = pipe.Get(ctx, keys[i])
		}
		return nil
	})
}

// RemoveExpiredLeftover removes the directory list member of an entry whose
// value redis expired; a lookup of that entry has nothing else to find it by.
func (store *UniversalRedis2Store) RemoveExpiredLeftover(ctx context.Context, fullpath util.FullPath) (removed bool, err error) {
	dir, name := fullpath.DirAndName()
	if name == "" {
		return false, nil
	}
	// Most misses are of a name that was never written: no member, nothing to do.
	if err := store.Client.ZScore(ctx, store.getKey(genDirectoryListKey(dir)), name).Err(); err != nil {
		if err == redis.Nil {
			return false, nil
		}
		return false, err
	}
	// The lookup may have missed on a lagging replica. The list of an entry the
	// master still holds is not touched, not even to be put back afterwards.
	if exists, err := store.existsOnMaster(ctx, store.getKey(string(fullpath))); err != nil || exists != 0 {
		return false, err
	}
	return store.removeOrphanedDirectoryListMember(ctx, util.FullPath(dir), name)
}

// removeOrphanedDirectoryListMember reports whether it removed the member for good.
func (store *UniversalRedis2Store) removeOrphanedDirectoryListMember(ctx context.Context, dirPath util.FullPath, fileName string) (removed bool, err error) {
	// a directory converted to super large after accumulating members still has a legacy index
	if store.isSuperLargeDirectory(string(dirPath)) {
		return false, nil
	}

	// survive the listing request being canceled mid-repair
	ctx = context.WithoutCancel(ctx)

	dirListKey := store.getKey(genDirectoryListKey(string(dirPath)))
	path := util.NewFullPath(string(dirPath), fileName)

	// nothing removed leaves nothing to put back
	if n, err := store.Client.ZRem(ctx, dirListKey, fileName).Result(); err != nil || n == 0 {
		return false, err
	}

	// InsertEntry writes the value before adding the member, so a value present
	// again here may belong to an insert that found the member still in place
	// and whose ZAddNX was therefore a no-op.
	exists, err := store.existsOnMaster(ctx, store.getKey(string(path)))
	if err == nil && exists == 0 {
		// an evicted directory may still have a live child index; empty zsets self-delete,
		// so a present index holds children a recursive delete still needs to reach
		children, childrenErr := store.existsOnMaster(ctx, store.getKey(genDirectoryListKey(string(path))))
		if childrenErr == nil && children == 0 {
			return true, nil
		}
	}

	return false, store.restoreDirectoryListMember(ctx, dirPath, fileName)
}

// restoreDirectoryListMember lists the name of a live entry again. Nothing else
// does, so a failed restore goes on in the background until redis takes it or the
// store closes.
func (store *UniversalRedis2Store) restoreDirectoryListMember(ctx context.Context, dirPath util.FullPath, fileName string) error {
	ctx = context.WithoutCancel(ctx)
	dirListKey := store.getKey(genDirectoryListKey(string(dirPath)))
	path := util.NewFullPath(string(dirPath), fileName)
	restore := func() error { return store.Client.ZAddNX(ctx, dirListKey, redis.Z{Score: 0, Member: fileName}).Err() }
	if err := restore(); err != nil {
		glog.V(0).InfofCtx(ctx, "restore %s in %s: %v", fileName, dirPath, err)
		go util.RetryUntil("restore "+string(path), restore, func(err error) bool { return !errors.Is(err, redis.ErrClosed) })
		return fmt.Errorf("restore %s in %s: %w", fileName, dirPath, err)
	}
	return nil
}

const (
	existsScript     = `return redis.call('EXISTS', KEYS[1])`
	existsScriptSHA1 = "36470718001cbf79c047c6e440069970b40bb3b4"
)

// runScript runs a Lua script by its digest with EVALSHA and falls back to EVAL
// when Redis does not have it cached, as redis.Script.Run does. The digest is a
// constant pinned by TestScriptDigests rather than computed in Go, so no SHA-1
// runs here or at package init (GODEBUG=fips140=only panics on SHA-1), and
// there is no SCRIPT LOAD and no lock.
func runScript(ctx context.Context, c redis.Scripter, src, sha1Hex string, keys []string, args ...interface{}) *redis.Cmd {
	r := c.EvalSha(ctx, sha1Hex, keys, args...)
	if err := r.Err(); errors.Is(err, redis.ErrNoScript) || redis.HasErrorPrefix(err, "NOSCRIPT") {
		return c.Eval(ctx, src, keys, args...)
	}
	return r
}

// replica-routed clients (useReadOnly, routeByLatency) would run a plain EXISTS on a lagging
// replica and misread a live value as absent, turning the repair destructive; a script always
// runs on the key's master
func (store *UniversalRedis2Store) existsOnMaster(ctx context.Context, key string) (int64, error) {
	return runScript(ctx, store.Client, existsScript, existsScriptSHA1, []string{key}).Int64()
}

// isLogicallyExpired applies the filer's own rule, since a listing removes what it finds expired.
func isLogicallyExpired(entry *filer.Entry) bool {
	expiresAt, ok := entry.ExpiresAt()
	return ok && expiresAt.Before(time.Now())
}

// deletes the value only when it still holds exactly the bytes the expiry decision was made on;
// single-key, so it runs on all transports where a multi-key script would be CROSSSLOT.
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

const deleteIfUnchangedScriptSHA1 = "0d3bc8239b52ed42ffa708b9250dcc75f5d17694"

func (store *UniversalRedis2Store) deleteExpiredEntry(ctx context.Context, dirPath util.FullPath, path util.FullPath, fileName string) {
	// survive the listing request being canceled mid-delete
	ctx = context.WithoutCancel(ctx)
	valueKey := store.getKey(string(path))

	// re-read so the delete can be conditioned on exactly the bytes checked
	data, err := store.Client.Get(ctx, valueKey).Bytes()
	if err == redis.Nil {
		store.removeOrphanedDirectoryListMember(ctx, dirPath, fileName)
		return
	}
	if err != nil {
		return
	}

	entry := &filer.Entry{FullPath: path}
	if err := entry.DecodeAttributesAndChunks(util.MaybeDecompressData(data)); err != nil {
		return
	}
	if !isLogicallyExpired(entry) {
		// a concurrent insert recreated it
		return
	}

	// 0 means a concurrent recreate changed the value: keep it. -1 means the redis
	// TTL won after the re-read: the member still needs the not-found repair.
	store.recent.Note(valueKey)
	deleted, err := runScript(ctx, store.Client, deleteIfUnchangedScript, deleteIfUnchangedScriptSHA1, []string{valueKey}, data).Int()
	store.recent.Note(valueKey)
	if err != nil || deleted == 0 {
		return
	}
	store.removeOrphanedDirectoryListMember(ctx, dirPath, fileName)
}

func genDirectoryListKey(dir string) (dirList string) {
	return dir + DIR_LIST_MARKER
}

func (store *UniversalRedis2Store) Shutdown() {
	if store.replicaClient != nil {
		store.replicaClient.Close()
	}
	store.Client.Close()
}
