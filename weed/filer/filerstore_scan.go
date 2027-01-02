package filer

import (
	"context"

	"golang.org/x/sync/errgroup"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// ScanDirsAtOnce is how many directories ScanDirectories reads at the same time.
const ScanDirsAtOnce = 16

// ScanDirectories calls scan for dir and then for the directories that it returns, several
// at the same time, until there are no more.
func ScanDirectories(ctx context.Context, dir util.FullPath, scan func(ctx context.Context, dir util.FullPath) (dirs []util.FullPath, err error)) error {
	all, ctx := errgroup.WithContext(ctx)
	all.SetLimit(ScanDirsAtOnce)
	var scanFrom func(dir util.FullPath) error
	scanFrom = func(dir util.FullPath) error {
		below, err := scan(ctx, dir)
		if err != nil {
			return err
		}
		for _, sub := range below {
			if all.TryGo(func() error { return scanFrom(sub) }) {
				continue
			}
			if err := scanFrom(sub); err != nil {
				return err
			}
		}
		return nil
	}
	all.Go(func() error { return scanFrom(dir) })
	return all.Wait()
}

// ScanSnapshot is EntryScanner.ScanEntries for a store that gives no path with an entry, and
// whose reads with ctx see one snapshot: it walks the directories from dirPath down.
func ScanSnapshot(ctx context.Context, store FilerStore, dirPath util.FullPath, fn func(ctx context.Context, entry *Entry) error) error {
	if dirPath != "/" {
		root, err := store.FindEntry(ctx, dirPath)
		if err == nil {
			err = fn(ctx, root)
		} else if err == filer_pb.ErrNotFound { // there can be entries below it even so
			err = nil
		}
		if err != nil {
			return err
		}
	}
	return ScanDirectories(ctx, dirPath, func(ctx context.Context, dir util.FullPath) (dirs []util.FullPath, err error) {
		for last, more := "", true; more; {
			// fn can wait for a slow reader, and is not to hold up the store meanwhile
			page := make([]*Entry, 0, 16)
			if last, err = store.ListDirectoryEntries(ctx, dir, last, false, PaginationSize, func(entry *Entry) (bool, error) {
				page = append(page, entry)
				return true, ctx.Err()
			}); err != nil {
				return nil, err
			}
			for _, entry := range page {
				if entry.IsDirectory() {
					dirs = append(dirs, entry.FullPath)
				}
				if err := fn(ctx, entry); err != nil {
					return nil, err
				}
			}
			more = len(page) == PaginationSize
		}
		return dirs, nil
	})
}
