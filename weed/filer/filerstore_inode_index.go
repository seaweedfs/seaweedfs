package filer

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// InodeRowStore is implemented by a store that keeps the rows of a bucket's
// files with the bucket, so that they go when it is dropped.
type InodeRowStore interface {
	// InodeRowBase returns the bucket directory whose store holds the entry at
	// path, and the rows used under WithKvPath(path), or "".
	InodeRowBase(path util.FullPath) string
}

// InodeRowKey ends with the lowest byte of the number and has the next ones in
// front: files numbered in a row then spread over the stores that place a key
// by its last byte, by its first 8, or in order.
func InodeRowKey(inode uint64) []byte {
	return binary.LittleEndian.AppendUint64([]byte("i."), bits.RotateLeft64(inode, -8))
}

func IsInodeRowKey(key []byte) bool {
	return len(key) == 10 && key[0] == 'i' && key[1] == '.'
}

// inodeRowPlace returns the context that reaches the rows of the entries that
// are stored with the one at path, and the directory their paths start from.
func (fsw *FilerStoreWrapper) inodeRowPlace(ctx context.Context, path util.FullPath) (rowCtx context.Context, base string) {
	if store, ok := fsw.defaultStore.(InodeRowStore); ok && fsw.getActualStore(path) == fsw.defaultStore {
		base = store.InodeRowBase(path)
	}
	if base == "" {
		path = ""
	}
	return WithKvPath(ctx, path), base
}

// putInodeRow stores the row of entry, which is about to be written over
// existing, if known. Written after the entry, a crash between the two would
// leave the entry indexed without a row.
func (fsw *FilerStoreWrapper) putInodeRow(ctx context.Context, entry, existing *Entry) error {
	if !fsw.countsLinks || !entry.Indexed || entry.Inode == 0 {
		return nil
	}
	if existing != nil && existing.Indexed && existing.Inode == entry.Inode && bytes.Equal(existing.HardLinkId, entry.HardLinkId) {
		return nil
	}
	ctx, base := fsw.inodeRowPlace(ctx, entry.FullPath)
	row := &filer_pb.InodeRow{HardLinkId: entry.HardLinkId}
	if len(entry.HardLinkId) == 0 {
		row.Path = []byte(entry.FullPath[len(base):])
	}
	value, err := proto.Marshal(row)
	if err != nil {
		return err
	}
	if err = fsw.KvPut(ctx, InodeRowKey(entry.Inode), value); err != nil {
		return fmt.Errorf("index inode %d of %s: %w", entry.Inode, entry.FullPath, err)
	}
	return nil
}

// dropInodeRow removes the row of entry, which the store no longer has at its
// path, unless the row leads elsewhere by now. One left behind does no harm:
// whoever follows a row compares the number of the entry it finds.
func (fsw *FilerStoreWrapper) dropInodeRow(ctx context.Context, entry *Entry) {
	if !fsw.countsLinks || entry == nil || !entry.Indexed {
		return
	}
	ctx, base := fsw.inodeRowPlace(ctx, entry.FullPath)
	key := InodeRowKey(entry.Inode)
	row, err := fsw.readInodeRow(ctx, key)
	if err == nil && row != nil && bytes.Equal(row.HardLinkId, entry.HardLinkId) &&
		(len(row.HardLinkId) > 0 || base+string(row.Path) == string(entry.FullPath)) {
		err = fsw.KvDelete(ctx, key)
	}
	if err != nil {
		glog.WarningfCtx(ctx, "remove inode %d of %s from the index: %v", entry.Inode, entry.FullPath, err)
	}
}

// DropInodeRows removes the rows of entries that DeleteFolderChildren deleted.
func (fsw *FilerStoreWrapper) DropInodeRows(ctx context.Context, entries []*Entry) {
	for _, entry := range entries {
		fsw.dropInodeRow(ctx, entry)
	}
}

func (fsw *FilerStoreWrapper) readInodeRow(ctx context.Context, key []byte) (*filer_pb.InodeRow, error) {
	value, err := fsw.KvGet(ctx, key)
	if errors.Is(err, ErrKvNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	row := &filer_pb.InodeRow{}
	return row, proto.Unmarshal(value, row)
}

// inodePaths returns where the file with the number may be: the rows next to
// the entries below dir come first, then those outside the buckets.
func (fsw *FilerStoreWrapper) inodePaths(ctx context.Context, inode uint64, dir util.FullPath) (paths []util.FullPath, err error) {
	below := util.FullPath(strings.TrimSuffix(string(dir), "/") + "/")
	for _, place := range []util.FullPath{below, "/"} {
		rowCtx, base := fsw.inodeRowPlace(ctx, place)
		if place != below && len(paths) > 0 {
			break
		}
		row, err := fsw.readInodeRow(rowCtx, InodeRowKey(inode))
		if err != nil {
			return nil, err
		}
		if row != nil && len(row.HardLinkId) == 0 {
			paths = append(paths, util.FullPath(base+string(row.Path)))
		} else if row != nil {
			_, names, _, err := fsw.readLinkNames(WithKvPath(ctx, below), row.HardLinkId)
			if err != nil {
				return nil, err
			}
			for _, name := range names {
				paths = append(paths, util.FullPath(name))
			}
		}
		if base == "" {
			break
		}
	}
	return paths, nil
}

// FindEntryByInode returns the indexed entry below dir that has the number.
func (f *Filer) FindEntryByInode(ctx context.Context, inode uint64, dir util.FullPath) (*Entry, error) {
	paths, err := f.Store.(*FilerStoreWrapper).inodePaths(ctx, inode, dir)
	if err != nil {
		return nil, err
	}
	for _, path := range paths {
		if !path.IsUnder(dir) {
			continue
		}
		entry, err := f.FindEntryWithoutRemoteFetch(ctx, path)
		if errors.Is(err, filer_pb.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if entry.ShownInode() == inode {
			return entry, nil
		}
	}
	return nil, filer_pb.ErrNotFound
}
