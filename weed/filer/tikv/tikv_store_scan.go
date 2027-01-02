//go:build tikv

package tikv

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/tikv/client-go/v2/oracle"
	"golang.org/x/sync/errgroup"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

var _ filer.EntryScanner = (*TikvStore)(nil)

// scanDirsAtOnce is how many directories a scan reads at the same time.
const scanDirsAtOnce = 16

// scanClaimTtl is for how long PD holds the garbage collection back for a scan that does
// not renew its claim, as its filer is gone.
const scanClaimTtl = 10 * time.Minute

var scanClaimRenewal = scanClaimTtl / 3

type scanTsKey struct{}

// readTs is the time as of which a read outside of a transaction sees the store: when the
// scan that it is part of began, or the newest.
func readTs(ctx context.Context) uint64 {
	if ts, ok := ctx.Value(scanTsKey{}).(uint64); ok {
		return ts
	}
	return math.MaxUint64
}

// ScanEntries implements filer.EntryScanner. A key has the hash of the directory and not its
// path, so this walks the directories below dirPath, but reads each of them as of the time
// when the scan began. A rename committed meanwhile shows up under exactly one of its names.
//
// The garbage collection of TiKV drops what was replaced before its safe point. An entry
// that changed since the scan began would be missing then, as if it had been deleted, so the
// scan fails if the safe point has passed that time.
func (store *TikvStore) ScanEntries(ctx context.Context, dirPath util.FullPath, fn func(ctx context.Context, entry *filer.Entry) error) error {
	ts, err := store.client.CurrentTimestamp(oracle.GlobalTxnScope)
	if err != nil {
		return fmt.Errorf("scan %s: get a timestamp: %w", dirPath, err)
	}
	defer store.holdGarbageCollection(ctx, ts)()

	scanCtx := context.WithValue(ctx, scanTsKey{}, ts)
	if dirPath != "/" {
		root, err := store.FindEntry(scanCtx, dirPath)
		if err == nil {
			err = fn(scanCtx, root)
		} else if err == filer_pb.ErrNotFound { // there can be entries below it even so
			err = nil
		}
		if err != nil {
			return fmt.Errorf("scan %s: %w", dirPath, err)
		}
	}

	dirs, dirsCtx := errgroup.WithContext(scanCtx)
	dirs.SetLimit(scanDirsAtOnce)
	var scanBelow func(dir util.FullPath) error
	scanBelow = func(dir util.FullPath) error {
		below, err := store.scanDirectory(dirsCtx, dir, ts, fn)
		if err != nil {
			return err
		}
		for _, sub := range below {
			if dirs.TryGo(func() error { return scanBelow(sub) }) {
				continue
			}
			if err := scanBelow(sub); err != nil {
				return err
			}
		}
		return nil
	}
	dirs.Go(func() error { return scanBelow(dirPath) })
	if err := dirs.Wait(); err != nil {
		return fmt.Errorf("scan %s: %w", dirPath, err)
	}

	// it only ever goes up: 0 asks for what it is
	safePoint, err := store.client.GetPDClient().UpdateGCSafePoint(ctx, 0)
	if err != nil {
		return fmt.Errorf("scan %s: get the safe point of the garbage collection: %w", dirPath, err)
	}
	if safePoint > ts {
		return fmt.Errorf("scan %s: it began at %v, and the garbage collection of TiKV has passed that with the safe point %v: run it again, or let TiKV keep replaced versions for longer",
			dirPath, oracle.GetTimeFromTS(ts), oracle.GetTimeFromTS(safePoint))
	}
	return nil
}

// scanDirectory calls fn for each entry of dir as of ts, and returns the directories.
func (store *TikvStore) scanDirectory(ctx context.Context, dir util.FullPath, ts uint64, fn func(ctx context.Context, entry *filer.Entry) error) (dirs []util.FullPath, err error) {
	snapshot := store.client.GetSnapshot(ts)
	snapshot.SetNotFillCache(true)
	prefix := store.genDirectoryKeyPrefix(dir, "")
	iter, err := snapshot.Iter(prefix, prefixEnd(prefix))
	if err != nil {
		return nil, fmt.Errorf("list %s: %w", dir, err)
	}
	defer iter.Close()
	for iter.Valid() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if name := store.getNameFromKey(iter.Key()); name != "" {
			entry := &filer.Entry{FullPath: util.NewFullPath(string(dir), name)}
			if err := entry.DecodeAttributesAndChunks(util.MaybeDecompressData(iter.Value())); err != nil {
				return nil, fmt.Errorf("decode %s: %w", entry.FullPath, err)
			}
			if entry.IsDirectory() {
				dirs = append(dirs, entry.FullPath)
			}
			if err := fn(ctx, entry); err != nil {
				return nil, err
			}
		}
		if err := iter.Next(); err != nil {
			return nil, fmt.Errorf("list %s: %w", dir, err)
		}
	}
	return dirs, nil
}

// holdGarbageCollection asks PD to keep what the store held at ts until release is called.
// The garbage collection of TiDB goes by that. One that does not is found out when the scan
// ends, so a PD that refuses is no reason to fail.
func (store *TikvStore) holdGarbageCollection(ctx context.Context, ts uint64) (release func()) {
	ctx = context.WithoutCancel(ctx)
	claim := func(ttl time.Duration) {
		if _, err := store.client.GetPDClient().UpdateServiceGCSafePoint(ctx, fmt.Sprintf("seaweedfs-scan-%d", ts), int64(ttl.Seconds()), ts); err != nil {
			glog.WarningfCtx(ctx, "hold the garbage collection of TiKV back at %v for a scan: %v", oracle.GetTimeFromTS(ts), err)
		}
	}
	claim(scanClaimTtl)
	done := make(chan struct{})
	var renewing sync.WaitGroup
	renewing.Go(func() {
		renew := time.NewTicker(scanClaimRenewal)
		defer renew.Stop()
		for {
			select {
			case <-renew.C:
				claim(scanClaimTtl)
			case <-done:
				return
			}
		}
	})
	return func() {
		close(done)
		renewing.Wait()
		claim(0)
	}
}
