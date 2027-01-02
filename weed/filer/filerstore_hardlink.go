package filer

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// handleUpdateToHardLinks saves the shared record of entry, a file a write is
// about to store, and returns the hard link of the name at entry's path when
// the write replaces that name with another file. The caller drops that link
// once the write has gone through (dropLink), not before. The name is looked
// up with findCtx, unless existingKnown says a caller already read it and hands
// it down as existing. names is for the caller to record before it stores entry
// (recordLinkNames). old is the file the store has at the path, as far as known.
//
// The caller's read is trusted only where the write has nothing to work out
// from it: an entry with no hard link replacing a row with no hard link drops
// no link and joins no record. A link another filer stores at the name after
// the caller's read stays counted, as it did when the path was read just before
// a write it is not atomic with. Where a link is at stake the path is read
// again, and for two reasons:
//
//   - entry has a hard link: changeLinkRecord may run its change again after
//     the store refused a commit, and each run must judge the name as the store
//     holds it by then;
//   - the row read by the caller has one: it is about to be dropped, and a
//     caller's read reaches further back than the write. Another filer that
//     replaced the same name in between already dropped that link, and dropping
//     it twice deletes the record under the file's remaining names.
func (fsw *FilerStoreWrapper) handleUpdateToHardLinks(ctx, findCtx context.Context, entry *Entry, existing *Entry, existingKnown bool) (old *Entry, replaced HardLinkId, names *linkNames, err error) {

	if entry.IsDirectory() {
		return existing, nil, nil, nil
	}

	var existingEntry *Entry
	var found bool
	if existingKnown && len(entry.HardLinkId) == 0 &&
		(existing == nil || len(existing.HardLinkId) == 0) {
		existingEntry, found = existing, existing != nil
	} else {
		// check what is existing entry
		// glog.V(4).Infof("handleUpdateToHardLinks FindEntry %s", entry.FullPath)
		actualStore := fsw.getActualStore(entry.FullPath)
		var findErr error
		if existingEntry, findErr = actualStore.FindEntry(findCtx, entry.FullPath); findErr != nil {
			if findErr != filer_pb.ErrNotFound {
				return nil, nil, nil, fmt.Errorf("update existing entry %s: %w", entry.FullPath, findErr)
			}
			existingEntry = nil
		} else {
			found = existingEntry != nil
		}
	}
	// the name at entry's path is one of the file's names already
	held := found && bytes.Equal(existingEntry.HardLinkId, entry.HardLinkId)
	counted := found && len(existingEntry.HardLinkId) > 0
	if counted {
		if counted, err = fsw.countsName(ctx, existingEntry); err != nil {
			return nil, nil, nil, err
		}
		held = held && counted
	}

	if len(entry.HardLinkId) > 0 {
		// handle hard links
		glog.V(4).InfofCtx(ctx, "handleUpdateToHardLinks %s HardLinkId %x counter=%d chunks=%d",
			entry.FullPath, entry.HardLinkId, entry.HardLinkCounter, len(entry.GetChunks()))
		var saveErr error
		if names, saveErr = fsw.saveHardLink(ctx, entry, !held); saveErr != nil {
			return nil, nil, nil, fmt.Errorf("setHardLink %d: %w", entry.HardLinkId, saveErr)
		}
	}

	// the old hard link, dropped after the write
	if counted && !held {
		return existingEntry, existingEntry.HardLinkId, names, nil
	}
	return existingEntry, nil, names, nil
}

// countsName tells whether row, a name as the store has it, is counted among the
// names of its hard link. A directory is not. Older filers stored the link's id on
// directories that hold an object: it was counted only where a file became one.
func (fsw *FilerStoreWrapper) countsName(ctx context.Context, row *Entry) (bool, error) {
	if len(row.HardLinkId) == 0 || !row.IsDirectory() {
		return len(row.HardLinkId) > 0, nil
	}
	if !fsw.countsLinks {
		return false, nil
	}
	paths, err := fsw.readLinkPaths(WithKvPath(ctx, row.FullPath), row.HardLinkId)
	return slices.Contains(paths, string(row.FullPath)), err
}

// countsNameAt is countsName for the hard-linked name at p. A lookup shows it with
// the file's mode, so the row is read. One that is gone was counted.
func (fsw *FilerStoreWrapper) countsNameAt(ctx context.Context, p util.FullPath) (bool, error) {
	row, err := fsw.getActualStore(p).FindEntry(ctx, p)
	if errors.Is(err, filer_pb.ErrNotFound) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("read the hard link of %s: %w", p, err)
	}
	return fsw.countsName(ctx, row)
}

// writeWithHardLink saves entry's shared record, if it has one, and stores
// entry with write. When the write put another file at entry's path, it takes
// the name off the hard link that it had before, and drops the row of its inode.
//
// A filer's own store looks the name up, counts it, saves the record, records
// the name and stores it as one change of the record (changeLinkRecord):
// another filer that deletes the name in between would otherwise leave it
// stored and not counted. A caller that has read the path itself hands the
// entry it found down, and the write keeps to that one read.
func (fsw *FilerStoreWrapper) writeWithHardLink(ctx context.Context, entry *Entry, existing *Entry, existingKnown bool, write func(context.Context, *Entry) error) error {
	if err := CheckFirstLinksHeld(ctx); err != nil {
		return err
	}
	var old *Entry
	var replaced HardLinkId
	// A name in a path-specific store is outside the record's transaction: a
	// change run again would find the name its first run stored and count it
	// as one the file already had. It is stored once the count is settled.
	// Two filers that store the same such name at the same moment both find
	// it absent and both count it: the count is one too high from then on,
	// and the file's record and chunks outlive its last name.
	together := fsw.getActualStore(entry.FullPath) == fsw.defaultStore
	var names *linkNames
	storeName := func(ctx context.Context) error {
		if err := CheckFirstLinksHeld(ctx); err != nil {
			return err
		}
		return write(ctx, entry)
	}
	var store func(context.Context) error
	if !together {
		store = func(ctx context.Context) error {
			return fsw.storeCountedName(ctx, entry, names, false, storeName)
		}
	}
	if err := fsw.changeLinkRecord(ctx, entry, func(txCtx context.Context) error {
		// A store of the same kind would read the name through the
		// default store's transaction, from the default store.
		findCtx := txCtx
		if !together {
			findCtx = ctx
		}
		var err error
		if old, replaced, names, err = fsw.handleUpdateToHardLinks(txCtx, findCtx, entry, existing, existingKnown); err != nil {
			return err
		}
		if old == nil && IsUpdateOnly(txCtx) {
			if old, err = fsw.findUpdated(findCtx, entry); err != nil {
				return err
			}
		}
		if err = fsw.putInodeRow(txCtx, entry, old); err != nil {
			return err
		}
		if err = fsw.recordLinkNames(txCtx, names); err != nil || !together {
			return err
		}
		return fsw.storeCountedName(txCtx, entry, names, true, storeName)
	}, store); err != nil {
		return err
	}
	fsw.dropLink(ctx, entry.FullPath, replaced)
	if old != nil && old.Inode != entry.Inode && len(old.HardLinkId) == 0 {
		fsw.dropInodeRow(ctx, old)
	}
	return nil
}

// findUpdated returns what the store has for entry, of which an update, or a create over
// a file, found nothing stored. One that is gone fails with ErrNotFound, also on a store
// that cannot tell: its inode row can lead to the new name by now and has to stay, and
// its chunks can belong to that.
func (fsw *FilerStoreWrapper) findUpdated(ctx context.Context, entry *Entry) (*Entry, error) {
	if !entry.IsDirectory() {
		return nil, filer_pb.ErrNotFound
	}
	if !entry.Indexed {
		return nil, nil
	}
	return fsw.getActualStore(entry.FullPath).FindEntry(ctx, entry.FullPath) // an update does not read a directory
}

// saveHardLink saves the shared record of entry, whose name joins the file's
// names with this write or is one of them already. A filer's own store
// (countsLinks) first raises entry's count to the names it counts itself
// (countLink); the caller is inside changeLinkRecord, and records the names
// it gets back before it stores the name.
func (fsw *FilerStoreWrapper) saveHardLink(ctx context.Context, entry *Entry, joins bool) (names *linkNames, err error) {
	if fsw.countsLinks {
		// Before the names: a store may refuse a commit only over a key that was
		// read and written, and a write that adds no name does not write the names.
		if _, err = fsw.KvGet(ctx, entry.HardLinkId); err != nil && !errors.Is(err, ErrKvNotFound) {
			return nil, err
		}
		if names, err = fsw.countLink(ctx, entry, joins); err != nil {
			return nil, err
		}
		if err = fsw.keepLinkedFile(ctx, entry); err != nil {
			return nil, err
		}
	}
	if err = CheckLinkHeld(ctx, entry.HardLinkId); err != nil {
		return nil, err
	}
	return names, fsw.setHardLink(ctx, entry)
}

type movedLinkKey struct{}

// WithMovedLink marks the context of the write that stores the entry renamed
// from oldPath under its new name. The name brings its hard link along: it is
// not counted as a new one, as the delete of its old name (OP "MV") does not
// count it off.
func WithMovedLink(ctx context.Context, oldPath util.FullPath) context.Context {
	return context.WithValue(ctx, movedLinkKey{}, oldPath)
}

type linkCountReadKey struct{}

// WithLinkCountRead marks the context of a write of a hard-linked file with the
// count that a filer on this store, not a client, read before the write.
func WithLinkCountRead(ctx context.Context, count int32) context.Context {
	return context.WithValue(ctx, linkCountReadKey{}, count)
}

type addedLinkKey struct{}

// WithAddedLink marks the context of the write that stores another name for a
// hard-linked file, which changes the file as little as a rename does. With
// mustExist it fails with ErrPreconditionFailed once the file's last name is
// gone, and its chunks with it.
func WithAddedLink(ctx context.Context, mustExist bool) context.Context {
	return context.WithValue(ctx, addedLinkKey{}, mustExist)
}

// keepLinkedFile gives entry, a name added to a hard-linked file or moved, the
// file as its record has it, inside the change of the record. Whoever sends the
// name read the file earlier, and stored as sent, that would undo what another
// client has written through another name since.
func (fsw *FilerStoreWrapper) keepLinkedFile(ctx context.Context, entry *Entry) error {
	moved := ctx.Value(movedLinkKey{}) != nil
	mustExist, added := ctx.Value(addedLinkKey{}).(bool)
	if !moved && !added {
		return nil
	}
	if moved && entry.Remote != nil {
		return nil // the rename may have moved the remote object too
	}
	value, err := fsw.KvGet(ctx, entry.HardLinkId)
	if errors.Is(err, ErrKvNotFound) {
		if mustExist {
			return fmt.Errorf("%w: hard link %x of %s has no name left", filer_pb.ErrPreconditionFailed, entry.HardLinkId, entry.FullPath)
		}
		return nil
	}
	if err != nil {
		return err
	}
	sent := *entry
	if err = entry.DecodeAttributesAndChunks(value); err != nil {
		return err
	}
	// the name takes the file's lock mark, which may be newer than a rename's check
	if err = CheckLockMark(ctx, entry, nil); err != nil {
		*entry = sent // the caller releases the create's own commit stamp
		return err
	}
	entry.HardLinkCounter, entry.CommitTsNs = sent.HardLinkCounter, sent.CommitTsNs
	if entry.Ctime = entry.CtimeOrMtime(); entry.Ctime.Before(sent.Ctime) {
		entry.Ctime = sent.Ctime
	}
	if entry.Inode == 0 {
		entry.Inode = sent.Inode
	}
	return nil
}

// linkNames is the number of names a filer's own store counts for a
// hard-linked file, kept next to the file's shared record under LinkNamesKey.
//
// The count in the record is the clients': each works it out from the entry
// it last read, one more for the name it is about to make, and its write
// replaces the whole record. Two mounts that each add a name to a file with
// two both send three, and one that only changes the mode sends the count it
// had before another added a name. The record then counted fewer names than
// the file had, the delete of the last counted one deleted the record and
// the chunks (lastLinkDropped), and the names left over read chunks that
// were gone.
//
// So the filer counts as well: one more for each name stored that did not
// hold the link before, one less for each deleted. The record gets whichever
// is higher, the count a client sends, less the names that went since that
// count was read (uncountGoneNames), or the names counted here. It is never
// lower than what the client alone would have left, which still has the name
// of a link in the making in it while only the source's update has arrived,
// and never lower than the names the file has.
//
// Beside the count, under a key of their own, are the paths of up to
// maxLinkPaths names. They do not make the count: a write or a rename that ends
// halfway leaves a path there without its name, or a name without its path. They
// are looked up before the file is given up (linkedPaths).
type linkNames struct {
	id       HardLinkId
	count    int32    // the names once the write is stored
	paths    []string // the paths recorded with them
	joined   bool     // the write adds one
	recorded int32    // the names recorded now; -1: none
	relisted bool     // paths differ from those recorded now
	oldPath  string   // the path a rename took out of paths
}

// maxLinkPaths bounds a value that each new name of a file writes again.
const maxLinkPaths = 64

// LinkNamesKey does not start with the random link id, which may start as a
// directory's entry keys do in a store keyed by path (etcd, leveldb) and be
// listed there. The prefix is short: the id stays in the first 8 bytes that
// SQL and Cassandra split off as the key's directory.
func LinkNamesKey(hardLinkId HardLinkId) []byte {
	return append([]byte("names."), hardLinkId...)
}

// LinkPathsKey is not the names' own key: filers from before the paths take a
// value there that is more than the count for none.
func LinkPathsKey(hardLinkId HardLinkId) []byte {
	return append([]byte("paths."), hardLinkId...)
}

// LinkKeys returns the keys kept for a hard-linked file, its record first.
func LinkKeys(hardLinkId HardLinkId) [][]byte {
	return [][]byte{hardLinkId, LinkNamesKey(hardLinkId), LinkPathsKey(hardLinkId)}
}

// LinkRecordKey returns the key of the shared record that the record at key
// belongs to or is.
func LinkRecordKey(key []byte) []byte {
	if IsHardLinkId(key) {
		return key
	}
	if record, found := bytes.CutPrefix(key, []byte("names.")); found {
		return record
	}
	return bytes.TrimPrefix(key, []byte("paths."))
}

// readLinkAhead reads all that is kept for a hard-linked file with one request, in the
// transaction of ctx, which looks each of it up next. Without an answer the lookups ask for
// themselves. It is for a store whose transactions keep what they have read.
func (fsw *FilerStoreWrapper) readLinkAhead(ctx context.Context, hardLinkId HardLinkId) {
	if _, ok := fsw.defaultStore.(PrefetchingStore); !ok || !fsw.countsLinks {
		return
	}
	prefetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), prefetchTimeout)
	defer cancel()
	if _, err := fsw.defaultStore.KvBatchGet(prefetchCtx, LinkKeys(hardLinkId)); err != nil {
		glog.V(1).InfofCtx(ctx, "read hard link %x ahead: %v", hardLinkId, err)
	}
}

// readLinkNames reads the names counted for hardLinkId; known is false where
// none were counted yet (a record from before the filer counted).
func (fsw *FilerStoreWrapper) readLinkNames(ctx context.Context, hardLinkId HardLinkId) (count int32, known bool, err error) {
	value, err := fsw.KvGet(ctx, LinkNamesKey(hardLinkId))
	if errors.Is(err, ErrKvNotFound) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	if len(value) != 4 {
		return 0, false, nil
	}
	return int32(util.BytesToUint32(value)), true, nil
}

func (fsw *FilerStoreWrapper) writeLinkNames(ctx context.Context, hardLinkId HardLinkId, count int32) error {
	if err := CheckLinkHeld(ctx, hardLinkId); err != nil {
		return err
	}
	value := make([]byte, 4)
	util.Uint32toBytes(value, uint32(count))
	return fsw.KvPut(ctx, LinkNamesKey(hardLinkId), value)
}

// readLinkPaths reads the paths recorded for hardLinkId.
func (fsw *FilerStoreWrapper) readLinkPaths(ctx context.Context, hardLinkId HardLinkId) (paths []string, err error) {
	value, err := fsw.KvGet(ctx, LinkPathsKey(hardLinkId))
	if err != nil && !errors.Is(err, ErrKvNotFound) {
		return nil, err
	}
	return DecodeLinkPaths(value), nil
}

// EncodeLinkPaths returns the value of LinkPathsKey: each path after its length.
func EncodeLinkPaths(paths []string) (value []byte) {
	for _, path := range paths {
		value = append(binary.AppendUvarint(value, uint64(len(path))), path...)
	}
	return value
}

// DecodeLinkPaths returns the paths in a value of LinkPathsKey.
func DecodeLinkPaths(value []byte) (paths []string) {
	for len(value) > 0 {
		size, n := binary.Uvarint(value)
		if n <= 0 || size > uint64(len(value)-n) {
			break
		}
		paths = append(paths, string(value[n:n+int(size)]))
		value = value[n+int(size):]
	}
	return paths
}

func (fsw *FilerStoreWrapper) writeLinkPaths(ctx context.Context, hardLinkId HardLinkId, paths []string) error {
	if err := CheckLinkHeld(ctx, hardLinkId); err != nil {
		return err
	}
	if len(paths) == 0 {
		return fsw.KvDelete(ctx, LinkPathsKey(hardLinkId))
	}
	return fsw.KvPut(ctx, LinkPathsKey(hardLinkId), EncodeLinkPaths(paths))
}

// linkedPaths returns those of paths that hold the hard link in the store. A
// path-specific store is read with outerCtx, outside the transaction of ctx; a
// name there counts as linked when outerCtx is in a transaction itself.
func (fsw *FilerStoreWrapper) linkedPaths(ctx, outerCtx context.Context, hardLinkId HardLinkId, paths []string) (linked []string, err error) {
	for _, path := range paths {
		store, findCtx := fsw.getActualStore(util.FullPath(path)), ctx
		if store != fsw.defaultStore {
			if outerCtx.Value(storeTransactionKey{}) != nil {
				linked = append(linked, path)
				continue
			}
			findCtx = outerCtx
		}
		entry, err := store.FindEntry(findCtx, util.FullPath(path))
		if errors.Is(err, filer_pb.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("look for hard link %x at %s: %w", hardLinkId, path, err)
		}
		if bytes.Equal(entry.HardLinkId, hardLinkId) {
			linked = append(linked, path)
		}
	}
	return linked, nil
}

// countLink raises entry's link count to the names the file has once this
// write is stored, and returns them for recordLinkNames. The caller is inside
// changeLinkRecord.
func (fsw *FilerStoreWrapper) countLink(ctx context.Context, entry *Entry, joins bool) (*linkNames, error) {
	oldPath, moved := ctx.Value(movedLinkKey{}).(util.FullPath)
	names := &linkNames{id: entry.HardLinkId, joined: joins && !moved, recorded: -1}
	if joins && moved {
		counted, err := fsw.countsNameAt(ctx, oldPath)
		if err != nil {
			return nil, err
		}
		names.joined = !counted
	}
	count, known, err := fsw.readLinkNames(ctx, entry.HardLinkId)
	if err != nil {
		return nil, err
	}
	if names.paths, err = fsw.readLinkPaths(ctx, entry.HardLinkId); err != nil {
		return nil, err
	}
	if known {
		names.count, names.recorded = count, count
	} else if value, err := fsw.KvGet(ctx, entry.HardLinkId); err == nil {
		// A record from before the filer counted: its count stands in, and is
		// recorded now. Read again after a write the store refused, the record
		// would have that write's count in it.
		shared := &Entry{}
		if err = shared.DecodeAttributesAndChunks(value); err != nil {
			return nil, err
		}
		names.count, names.recorded = shared.HardLinkCounter, shared.HardLinkCounter
		if err = fsw.writeLinkNames(ctx, entry.HardLinkId, names.recorded); err != nil {
			return nil, err
		}
	} else if !errors.Is(err, ErrKvNotFound) {
		return nil, err
	}
	if names.joined {
		names.count++
	}
	if at := slices.Index(names.paths, string(oldPath)); moved && at >= 0 {
		names.paths, names.relisted, names.oldPath = slices.Delete(names.paths, at, at+1), true, string(oldPath)
	}
	if len(names.paths) < maxLinkPaths && !slices.Contains(names.paths, string(entry.FullPath)) {
		names.paths, names.relisted = append(names.paths, string(entry.FullPath)), true
	}
	if names.count < 1 {
		names.count = 1 // the name being written
	}
	if entry.HardLinkCounter > names.count {
		if err = fsw.uncountGoneNames(ctx, entry, names); err != nil {
			return nil, err
		}
	}
	if entry.HardLinkCounter < names.count {
		entry.HardLinkCounter = names.count
	}
	return names, nil
}

// uncountGoneNames takes off entry's count, which is more than the names
// counted, those that went after the count was read: the locks of a write are
// not those of the file's other names. What the client added to the count it
// read stays, the name of a link in the making.
func (fsw *FilerStoreWrapper) uncountGoneNames(ctx context.Context, entry *Entry, names *linkNames) error {
	read, known := ctx.Value(linkCountReadKey{}).(int32)
	if names.oldPath != "" {
		// The filer sends the count it read. A rename that was cut off before
		// may have left a name uncounted, whose path is not recorded either.
		read, known = entry.HardLinkCounter, true
	}
	if !known {
		return nil
	}
	value, err := fsw.KvGet(ctx, entry.HardLinkId)
	if errors.Is(err, ErrKvNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	shared := &Entry{}
	if err = shared.DecodeAttributesAndChunks(value); err != nil {
		return err
	}
	if gone := read - shared.HardLinkCounter; gone > 0 {
		entry.HardLinkCounter -= gone
	}
	return nil
}

// recordLinkNames records the names counted for a hard link, inside the
// change of the record that counted them and before the name that was counted
// is stored. storeCountedName takes the name off them again when the store
// does not take it, so a write the store refused counts once when it is sent
// again.
//
// Where one of the two fails halfway on a store without transactions, the
// names recorded are one above the names stored, and the file is leaked.
// Recorded after the name, they were left one below: sent again, the write
// found its name stored and did not count it, and a count below the names is
// what deletes a file under one of them.
func (fsw *FilerStoreWrapper) recordLinkNames(ctx context.Context, names *linkNames) error {
	if names == nil {
		return nil
	}
	if names.relisted {
		if err := fsw.writeLinkPaths(ctx, names.id, names.paths); err != nil {
			return err
		}
	}
	if names.recorded == names.count {
		return nil
	}
	return fsw.writeLinkNames(ctx, names.id, names.count)
}

// CountLinkName counts entry's name once more among its file's names while the
// store still holds it: a rename stored the moved name without counting it
// (WithMovedLink) and could not delete this one.
func (fsw *FilerStoreWrapper) CountLinkName(ctx context.Context, entry *Entry) error {
	if !fsw.countsLinks || len(entry.HardLinkId) == 0 || entry.IsDirectory() {
		return nil
	}
	ctx = WithKvPath(ctx, entry.FullPath)
	return fsw.lockLinkRecord(ctx, entry.HardLinkId, func(txCtx context.Context) error {
		if !fsw.nameStoredAnyway(ctx, entry) {
			return nil
		}
		value, err := fsw.KvGet(txCtx, entry.HardLinkId)
		if errors.Is(err, ErrKvNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		shared := &Entry{FullPath: entry.FullPath}
		if err = shared.DecodeAttributesAndChunks(value); err != nil {
			return err
		}
		shared.HardLinkId = entry.HardLinkId
		names, err := fsw.countLink(txCtx, shared, true)
		if err != nil {
			return err
		}
		if err = fsw.recordLinkNames(txCtx, names); err != nil {
			return err
		}
		return fsw.setHardLink(txCtx, shared)
	}, nil)
}

// storeCountedName stores, with write, entry's name, which recordLinkNames
// has counted. A name the store does not take is counted off again, from what
// is recorded by then: a caller past the change that counted (inChange false,
// under the record's lock still) may find another filer has changed it.
func (fsw *FilerStoreWrapper) storeCountedName(ctx context.Context, entry *Entry, names *linkNames, inChange bool, write func(context.Context) error) error {
	err := write(ctx)
	if err == nil || names == nil || names.recorded == names.count && !names.relisted || fsw.nameStoredAnyway(ctx, entry) {
		return err
	}
	uncount := func(ctx context.Context) error {
		count, known, readErr := fsw.readLinkNames(ctx, names.id)
		if readErr != nil || !known {
			return readErr
		}
		added := names.count
		if names.recorded > 0 {
			added -= names.recorded
		}
		if count -= added; count <= 0 && names.recorded < 0 {
			if err := CheckLinkHeld(ctx, names.id); err != nil {
				return err
			}
			return fsw.KvDelete(ctx, LinkNamesKey(names.id)) // none were recorded before
		}
		if count < 0 {
			count = 0
		}
		return fsw.writeLinkNames(ctx, names.id, count)
	}
	unrecord := func(ctx context.Context) error {
		if names.recorded != names.count {
			if err := uncount(ctx); err != nil {
				return err
			}
		}
		if !names.relisted {
			return nil
		}
		paths, err := fsw.readLinkPaths(ctx, names.id)
		if err != nil {
			return err
		}
		paths = slices.DeleteFunc(paths, func(path string) bool { return path == string(entry.FullPath) })
		if names.oldPath != "" && !slices.Contains(paths, names.oldPath) {
			paths = append(paths, names.oldPath)
		}
		return fsw.writeLinkPaths(ctx, names.id, paths)
	}
	var unrecordErr error
	if inChange {
		unrecordErr = unrecord(ctx)
	} else {
		unrecordErr = fsw.commitLinkRecord(ctx, names.id, unrecord)
	}
	if unrecordErr != nil {
		glog.ErrorfCtx(ctx, "hard link %x counts a name that was not stored: %v", names.id, unrecordErr)
	}
	return err
}

// nameStoredAnyway tells whether a write that returned an error stored
// entry's name all the same, as one whose deadline passed after the store
// took it does. Where that cannot be told, the name stays counted.
func (fsw *FilerStoreWrapper) nameStoredAnyway(ctx context.Context, entry *Entry) bool {
	stored, err := fsw.getActualStore(entry.FullPath).FindEntry(ctx, entry.FullPath)
	if errors.Is(err, filer_pb.ErrNotFound) {
		return false
	}
	return err != nil || bytes.Equal(stored.HardLinkId, entry.HardLinkId)
}

// changeLinkRecord runs change, which reads the shared record of entry's hard
// link and writes it back, so that no other change of the record comes
// between the two. Entries without a hard link, and stores that take the
// count as it is sent, just run it. store, if any, stores a name the record's
// transaction does not hold once change is saved, before this filer changes
// the record again: the next change finds the name.
//
// On this filer the record's lock sees to that. Another filer on the same
// store is kept out by a transaction, where the store refuses to commit one
// over a change made since it began (ConflictRefusingStore); change then runs
// again, with the entry the client sent. A caller that has a transaction open
// already leaves the refusal to it. On other stores the filers share a lock
// (HoldLink), except inside a transaction of a SQL store that did not take it
// before: a rename of a directory does not for the names in it.
func (fsw *FilerStoreWrapper) changeLinkRecord(ctx context.Context, entry *Entry, change, store func(ctx context.Context) error) error {
	if len(entry.HardLinkId) > 0 {
		ctx = WithKvPath(ctx, entry.FullPath)
	}
	if !fsw.countsLinks || len(entry.HardLinkId) == 0 || entry.IsDirectory() {
		if err := change(ctx); err != nil || store == nil {
			return err
		}
		return store(ctx)
	}
	sent := *entry
	return fsw.lockLinkRecord(ctx, entry.HardLinkId, func(ctx context.Context) error {
		*entry = sent
		return change(ctx)
	}, store)
}

func (fsw *FilerStoreWrapper) lockLinkRecord(ctx context.Context, hardLinkId HardLinkId, change, store func(ctx context.Context) error) error {
	// A real transaction keeps its connection until it commits, and the
	// holder of the lock may be waiting for one (as for lockDirectoryCreate):
	// inside one the lock is not taken, and the change is as safe from the
	// others as the store's transactions make it.
	if !fsw.inIsolatedTransaction(ctx) {
		var release func()
		var err error
		if ctx, release, err = fsw.holdLink(ctx, hardLinkId); err != nil {
			return fmt.Errorf("lock hard link %x: %w", hardLinkId, err)
		}
		defer release()
		defer fsw.holdLinkRecord(hardLinkId)()
	}
	if err := fsw.commitLinkRecord(ctx, hardLinkId, change); err != nil || store == nil {
		return err
	}
	return store(ctx)
}

// holdLinkRecord takes this filer's lock of hardLinkId's record and returns
// its release. A change of the record inside a transaction of a store that
// isolates them does not take it (lockLinkRecord), so the owner of such a
// transaction may hold it around the whole transaction.
func (fsw *FilerStoreWrapper) holdLinkRecord(hardLinkId HardLinkId) (release func()) {
	id := string(hardLinkId)
	lock := fsw.linkLocks.AcquireLock("holdLinkRecord", id, util.ExclusiveLock)
	return func() { fsw.linkLocks.ReleaseLock(id, lock) }
}

// commitLinkRecord runs change in a transaction of its own where the store
// refuses conflicting commits, and again while it does; the caller holds the
// record's lock.
func (fsw *FilerStoreWrapper) commitLinkRecord(ctx context.Context, hardLinkId HardLinkId, change func(ctx context.Context) error) error {
	refusing, ok := fsw.defaultStore.(ConflictRefusingStore)
	if !ok || !refusing.RefusesConflictingCommits() {
		return change(ctx)
	}
	if ctx.Value(storeTransactionKey{}) != nil {
		fsw.readLinkAhead(ctx, hardLinkId)
		return change(ctx)
	}
	for attempt := 1; ; attempt++ {
		txCtx, err := fsw.BeginTransaction(ctx)
		if err != nil {
			return err
		}
		fsw.readLinkAhead(txCtx, hardLinkId)
		if err = change(txCtx); err != nil {
			fsw.RollbackTransaction(txCtx)
			return err
		}
		if err = fsw.CommitTransaction(txCtx); err == nil {
			return nil
		}
		fsw.RollbackTransaction(txCtx)
		if !errors.Is(err, ErrTransactionConflict) || attempt == ConflictAttempts {
			return err
		}
		glog.V(1).InfofCtx(ctx, "hard link %x: changing its record again (%d of %d): %v", hardLinkId, attempt+1, ConflictAttempts, err)
		fsw.contendedLinks.note(hardLinkId)
		WaitAfterConflict(attempt)
	}
}

// dropLink takes the name at p off its file's hard link once the store no
// longer holds the name: deleted, or replaced by a write of another file.
//
// Never before. A delete or write the store refuses (a TiKV write conflict,
// a database timeout) then leaves the name with its link and the count right,
// so it can run again. Taken off first, the count stayed one short of the names
// left, each run again took one more off, and at zero the file's record and
// chunks were deleted while another name still read them.
//
// When it fails the count stays one too high: the file's record and chunks
// outlive its last name, leaked rather than lost.
func (fsw *FilerStoreWrapper) dropLink(ctx context.Context, p util.FullPath, hardLinkId HardLinkId) {
	if len(hardLinkId) == 0 {
		return
	}
	glog.V(4).InfofCtx(ctx, "DeleteHardLink %s HardLinkId %x", p, hardLinkId)
	if err := fsw.DeleteHardLink(WithKvPath(ctx, p), p, hardLinkId); err != nil {
		glog.ErrorfCtx(ctx, "%s is gone but hard link %x still counts it: %v", p, hardLinkId, err)
	}
}

func (fsw *FilerStoreWrapper) setHardLink(ctx context.Context, entry *Entry) error {
	if len(entry.HardLinkId) == 0 {
		return nil
	}
	key := entry.HardLinkId

	newBlob, encodeErr := entry.EncodeAttributesAndChunks()
	if encodeErr != nil {
		return encodeErr
	}

	glog.V(4).InfofCtx(ctx, "setHardLink KvPut %s HardLinkId %x nlink:%d blobLen=%d",
		entry.FullPath, entry.HardLinkId, entry.HardLinkCounter, len(newBlob))

	return fsw.KvPut(ctx, key, newBlob)
}

// errHardLinkUnread reports that the store failed to read a hard link record.
// The row of a name keeps the file as this name last wrote it. It answers for a
// record that is gone or damaged, not for one that was not read: the file may
// have moved on through another name.
var errHardLinkUnread = errors.New("read the hard link record")

func (fsw *FilerStoreWrapper) maybeReadHardLink(ctx context.Context, entry *Entry) error {
	if len(entry.HardLinkId) == 0 {
		return nil
	}
	key := entry.HardLinkId

	glog.V(1).InfofCtx(ctx, "maybeReadHardLink %s HardLinkId %x", entry.FullPath, entry.HardLinkId)

	if ctx.Value(storeTransactionKey{}) != nil { // which is there to write the name
		fsw.readLinkAhead(ctx, key)
	}
	value, err := fsw.KvGet(WithKvPath(ctx, entry.FullPath), key)
	if err != nil {
		if errors.Is(err, ErrKvNotFound) {
			glog.V(4).InfofCtx(ctx, "maybeReadHardLink %s HardLinkId %x: not found", entry.FullPath, entry.HardLinkId)
		} else {
			glog.ErrorfCtx(ctx, "read %s HardLinkId %x: %v", entry.FullPath, entry.HardLinkId, err)
			err = fmt.Errorf("%w of %s: %w", errHardLinkUnread, entry.FullPath, err)
		}
		return err
	}

	if err = entry.DecodeAttributesAndChunks(value); err != nil {
		glog.ErrorfCtx(ctx, "decode %s HardLinkId %x: %v", entry.FullPath, entry.HardLinkId, err)
		return err
	}

	glog.V(1).InfofCtx(ctx, "maybeReadHardLink %s HardLinkId %x nlink:%d chunks=%d",
		entry.FullPath, entry.HardLinkId, entry.HardLinkCounter, len(entry.GetChunks()))

	return nil
}

// hardLinkBatchSize is how many entries of a listing wait for their hard link
// records at most, and so how many records are read together at most. The
// entries that wait are held in memory, chunk lists and all.
const hardLinkBatchSize = 256

// hardLinkListing hands the entries of one store listing on to the listing's
// caller, each with its hard link read as maybeReadHardLink reads it.
//
// Read as each entry arrives, that is a round trip to the store for every
// hard-linked name, made one after the other while the store iterates: a
// directory of hard-linked files lists many times slower than one of plain
// files. Instead the entries from the first hard-linked one on wait, up to
// hardLinkBatchSize of them, and their records are read together with
// KvBatchGet. Every store's listing hands over an *Entry of its own for each
// name, so the entries can wait. The caller gets them in the order the store
// lists them.
type hardLinkListing struct {
	fsw    *FilerStoreWrapper
	ctx    context.Context
	each   ListEachEntryFunc
	held   []*Entry // waiting for their records; the first has a hard link
	last   string   // the name of the last entry handed on
	byPath bool     // last holds the full path instead
	ended  bool     // each ended the listing or failed
	passed bool     // each ended it at an entry with others waiting behind
}

func (fsw *FilerStoreWrapper) newHardLinkListing(ctx context.Context, eachEntryFunc ListEachEntryFunc) *hardLinkListing {
	return &hardLinkListing{fsw: fsw, ctx: ctx, each: eachEntryFunc}
}

// add takes the next entry of the store's listing.
func (l *hardLinkListing) add(entry *Entry) (bool, error) {
	if len(l.held) == 0 && len(entry.HardLinkId) == 0 {
		return l.handOn(entry)
	}
	l.held = append(l.held, entry)
	if len(l.held) < hardLinkBatchSize {
		return true, nil
	}
	return l.release()
}

// release reads the records of the entries that wait and hands the entries on.
func (l *hardLinkListing) release() (bool, error) {
	held := l.held
	l.held = nil
	keys := make([][]byte, 0, len(held))
	asked := make(map[string]struct{}, len(held))
	for _, entry := range held {
		if len(entry.HardLinkId) == 0 {
			continue
		}
		// a directory may hold several names of one file
		if _, found := asked[string(entry.HardLinkId)]; !found {
			asked[string(entry.HardLinkId)] = struct{}{}
			keys = append(keys, entry.HardLinkId)
		}
	}
	records, batchErr := l.fsw.KvBatchGet(WithKvPath(l.ctx, held[0].FullPath), keys)
	if batchErr != nil {
		glog.ErrorfCtx(l.ctx, "read %d hard link records together: %v", len(keys), batchErr)
	}
	for i, entry := range held {
		if len(entry.HardLinkId) != 0 {
			if batchErr != nil {
				// one at a time
				if err := l.fsw.maybeReadHardLink(l.ctx, entry); errors.Is(err, errHardLinkUnread) {
					l.ended = true
					return false, err
				}
			} else if record, found := records[string(entry.HardLinkId)]; found {
				if err := entry.DecodeAttributesAndChunks(record); err != nil {
					glog.ErrorfCtx(l.ctx, "decode %s HardLinkId %x: %v", entry.FullPath, entry.HardLinkId, err)
				}
			}
		}
		if more, err := l.handOn(entry); err != nil || !more {
			l.passed = err == nil && i < len(held)-1
			return more, err
		}
	}
	return true, nil
}

func (l *hardLinkListing) handOn(entry *Entry) (bool, error) {
	filer_pb.AfterEntryDeserialization(entry.GetChunks())
	more, err := l.each(entry)
	if err != nil {
		l.ended = true
		return more, err
	}
	l.last = entry.Name()
	if l.byPath {
		l.last = string(entry.FullPath)
	}
	l.ended = !more
	return more, nil
}

// finish takes what the store's listing returned, hands on the entries that
// still wait, and returns what the listing returns to its caller.
//
// The store may have gone past the entry its caller ended the listing at,
// with entries that waited behind it. The last name listed is then the one
// the caller ended at, and a listing that continues from there has them. An
// error the store ran into past that entry is not the caller's either: handed
// each entry as it arrived, the caller would have stopped the store before.
func (l *hardLinkListing) finish(lastFileName string, err error) (string, error) {
	if !l.ended && len(l.held) > 0 {
		// The store handed these over and went on, to the end of its listing
		// or to an error. Where the caller ends the listing among them, or
		// fails, that is how the listing ends.
		more, eachErr := l.release()
		if eachErr != nil {
			return lastFileName, eachErr
		}
		if !more {
			return l.last, nil
		}
		return lastFileName, err
	}
	if l.ended && (err == nil || l.passed) {
		return l.last, nil
	}
	return lastFileName, err
}

// DeleteHardLink takes the name at p, which the store no longer holds, off
// hardLinkId.
func (fsw *FilerStoreWrapper) DeleteHardLink(ctx context.Context, p util.FullPath, hardLinkId HardLinkId) error {
	if !fsw.countsLinks {
		return fsw.deleteHardLink(ctx, ctx, p, hardLinkId)
	}
	return fsw.lockLinkRecord(ctx, hardLinkId, func(txCtx context.Context) error {
		return fsw.deleteHardLink(txCtx, ctx, p, hardLinkId)
	}, nil)
}

func (fsw *FilerStoreWrapper) deleteHardLink(ctx, outerCtx context.Context, p util.FullPath, hardLinkId HardLinkId) error {
	key := hardLinkId
	glog.V(4).InfofCtx(ctx, "DeleteHardLink HardLinkId %x", key)
	value, err := fsw.KvGet(ctx, key)
	if err == ErrKvNotFound {
		glog.V(4).InfofCtx(ctx, "DeleteHardLink HardLinkId %x: already gone", key)
		return nil
	}
	if err != nil {
		return err
	}

	entry := &Entry{}
	if err = entry.DecodeAttributesAndChunks(value); err != nil {
		return err
	}

	entry.HardLinkCounter--
	names, counted := int32(0), false
	var paths []string
	recorded := 0
	if fsw.countsLinks {
		if names, counted, err = fsw.readLinkNames(ctx, hardLinkId); err != nil {
			return err
		}
		if paths, err = fsw.readLinkPaths(ctx, hardLinkId); err != nil {
			return err
		}
		recorded = len(paths)
		paths = slices.DeleteFunc(paths, func(path string) bool { return path == string(p) })
		if len(paths) < recorded && fsw.getActualStore(p) == fsw.defaultStore {
			// a rename may have brought the link back to p since
			again, err := fsw.linkedPaths(ctx, outerCtx, hardLinkId, []string{string(p)})
			if err != nil {
				// kept unread: the paths are looked up again before the record goes
				glog.WarningfCtx(ctx, "hard link %x keeps the path %s: %v", hardLinkId, p, err)
				again = []string{string(p)}
			}
			paths = append(paths, again...)
		}
		if names--; counted && entry.HardLinkCounter < names {
			// the names counted here outlast a count a client left too low
			entry.HardLinkCounter = names
		}
	}
	if entry.HardLinkCounter <= 0 {
		// a count that is too low must not take the file from a name
		if paths, err = fsw.linkedPaths(ctx, outerCtx, hardLinkId, paths); err != nil {
			return err
		}
		if len(paths) > 0 {
			glog.WarningfCtx(ctx, "hard link %x counts no name but has %d: %v", hardLinkId, len(paths), paths)
			names = int32(len(paths))
			entry.HardLinkCounter = names
		}
	}
	if err = CheckLinkHeld(ctx, hardLinkId); err != nil {
		return err
	}
	if entry.HardLinkCounter <= 0 {
		glog.V(4).InfofCtx(ctx, "DeleteHardLink KvDelete HardLinkId %x counter reached %d",
			key, entry.HardLinkCounter)
		if recorded > 0 {
			if err = fsw.KvDelete(ctx, LinkPathsKey(hardLinkId)); err != nil {
				return err
			}
		}
		if counted {
			if err = fsw.KvDelete(ctx, LinkNamesKey(hardLinkId)); err != nil {
				return err
			}
		}
		if err = fsw.KvDelete(ctx, key); err == nil {
			entry.FullPath, entry.HardLinkId = p, hardLinkId
			fsw.dropInodeRow(ctx, entry)
		}
		return err
	}
	if len(paths) != recorded {
		if err = fsw.writeLinkPaths(ctx, hardLinkId, paths); err != nil {
			return err
		}
	}
	if counted {
		if names < 0 {
			names = 0
		}
		if err = fsw.writeLinkNames(ctx, hardLinkId, names); err != nil {
			return err
		}
	}

	// POSIX: update ctime when nlink changes (a hard link was removed).
	entry.Attr.Ctime = time.Now().UTC()

	newBlob, encodeErr := entry.EncodeAttributesAndChunks()
	if encodeErr != nil {
		return encodeErr
	}

	glog.V(4).InfofCtx(ctx, "DeleteHardLink KvPut HardLinkId %x counter decremented to %d",
		key, entry.HardLinkCounter)
	return fsw.KvPut(ctx, key, newBlob)

}
