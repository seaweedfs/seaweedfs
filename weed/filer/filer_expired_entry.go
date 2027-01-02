package filer

import (
	"bytes"
	"context"
	"errors"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// deleteExpiredEntry removes an entry a listing found expired. The row is
// re-read under the lock writers take, so a replacement written after the
// listing read the row is kept; a contended path is left to a later listing.
func (f *Filer) deleteExpiredEntry(ctx context.Context, p util.FullPath) error {
	if lt := f.EntryLockTable; lt != nil {
		lock, acquired := lt.TryAcquireLock("deleteExpiredEntry", p, util.ExclusiveLock)
		if !acquired {
			return nil
		}
		defer lt.ReleaseLock(p, lock)
	}
	current, err := f.Store.FindEntry(ctx, p)
	if err != nil {
		if errors.Is(err, filer_pb.ErrNotFound) {
			return nil
		}
		return err
	}
	if !current.IsExpireS3Enabled() {
		_, _, err = f.deleteIfExpired(ctx, current)
		return err
	}
	// Its remote delete and event would outlive a refused commit, so it is
	// removed outside a transaction.
	if ctx.Value(storeTransactionKey{}) != nil {
		return nil
	}
	_, err = f.deleteIfS3Expired(ctx, current)
	return err
}

// deleteIfS3Expired is deleteIfExpired for read, a row under S3 expiration.
func (f *Filer) deleteIfS3Expired(ctx context.Context, read *Entry) (gone bool, err error) {
	if !listingExpired(read) {
		return false, nil
	}
	if read.Remote != nil || f.IsUnderRemoteMount(read.FullPath) {
		// The remote object goes first, and nothing brings that back.
		return f.deleteRemoteIfS3Expired(ctx, read)
	}
	deleted, gone, err := f.deleteIfExpired(ctx, read)
	if deleted != nil {
		f.NotifyUpdateEvent(ctx, deleteEventEntry(ctx, deleted), nil, true, false, nil)
	}
	return gone, err
}

func (f *Filer) deleteRemoteIfS3Expired(ctx context.Context, current *Entry) (gone bool, err error) {
	ctx, current, release, err := f.Store.(*FilerStoreWrapper).holdLinkOfName(ctx, current.FullPath, current)
	if err != nil {
		return false, err
	}
	defer release()
	if current == nil {
		return true, nil
	}
	if !current.IsExpireS3Enabled() || !listingExpired(current) {
		return false, nil
	}
	if err := f.doDeleteEntryMetaAndData(ctx, current, true, false, nil); err != nil {
		return false, err
	}
	return true, nil
}

// deleteIfExpired removes the row of read, a file that has expired, and returns it as it
// was by then. gone is whether the store then holds nothing at its path. Another writer can
// store the file again at the same time, through this filer or another one: nothing locks
// the path for a lookup. What it stored is kept by a store that can tell. That is one that
// compares what it deletes (ComparingDeleteStore), or one that looks the row up and deletes
// it in a transaction, and either locks the row until the commit (WithLockedRead) or
// refuses a conflicting commit.
func (f *Filer) deleteIfExpired(ctx context.Context, read *Entry) (deleted *Entry, gone bool, err error) {
	p := read.FullPath
	expired := func(current *Entry) bool {
		return listingExpired(current) && current.IsExpireS3Enabled() == read.IsExpireS3Enabled() && bytes.Equal(current.HardLinkId, read.HardLinkId)
	}
	fsw := f.Store.(*FilerStoreWrapper)
	refuses := fsw.refusesConflictingCommits(ctx, p)
	if ctx.Value(storeTransactionKey{}) != nil || len(read.HardLinkId) > 0 && !refuses {
		// The transaction decides, or the lock of the hard link, which whoever
		// stores another file at one of its names takes too.
		return f.deleteRowIf(ctx, p, expired)
	}
	if store := fsw.comparingDeleteStore(p); store != nil {
		defer deleteRequests.begin(fsw.defaultStore).end()
		gone, err = store.DeleteEntryIf(context.WithoutCancel(ctx), p, func(current *Entry) bool {
			deleted = current
			return expired(current)
		})
		if !gone {
			return nil, false, err
		}
		fsw.dropInodeRow(ctx, deleted)
		return deleted, true, err
	}
	if !refuses && !fsw.transactionCovers(p) {
		return f.deleteRowIf(ctx, p, expired)
	}
	txCtx, err := f.BeginTransaction(ctx)
	if err != nil {
		return nil, false, err
	}
	if deleted, gone, err = f.deleteRowIf(WithLockedRead(txCtx), p, expired); err == nil {
		err = f.CommitTransaction(txCtx)
	}
	if err != nil {
		f.RollbackTransaction(txCtx)
		if errors.Is(err, ErrTransactionConflict) {
			err = nil
		}
		return nil, false, err
	}
	return deleted, gone, nil
}

// deleteRowIf removes p's row if condition accepts it, and returns it. gone is whether the
// store then holds nothing at p.
func (f *Filer) deleteRowIf(ctx context.Context, p util.FullPath, condition func(current *Entry) bool) (deleted *Entry, gone bool, err error) {
	current, err := f.Store.FindEntry(ctx, p)
	if err != nil {
		if errors.Is(err, filer_pb.ErrNotFound) {
			return nil, true, nil
		}
		return nil, false, err
	}
	ctx, current, release, err := f.Store.(*FilerStoreWrapper).holdLinkOfName(ctx, p, current)
	if err != nil {
		return nil, false, err
	}
	defer release()
	if current == nil {
		return nil, true, nil
	}
	if !condition(current) {
		return nil, false, nil
	}
	if err := f.Store.DeleteOneEntry(ctx, current); err != nil {
		return nil, false, err
	}
	return current, true, nil
}

// RemoveExpiredLeftover is for a lookup that found nothing at p under a
// filer.conf TTL rule. On a store whose rows expire on their own it removes
// what such a row left behind. The directory this may leave empty stays:
// removing one safely takes the empty folder cleaner's checks, which
// DeleteEmptyParentDirectories does not make.
func (f *Filer) RemoveExpiredLeftover(ctx context.Context, p util.FullPath) {
	fsw, ok := f.Store.(*FilerStoreWrapper)
	if !ok {
		return
	}
	store := fsw.expiredLeftoverStore(p)
	if store == nil || f.FilerConf == nil || f.FilerConf.MatchStorageRule(string(p)).GetTtl() == "" {
		return
	}
	if _, err := store.RemoveExpiredLeftover(ctx, p); err != nil {
		glog.V(1).InfofCtx(ctx, "remove what expired at %s: %v", p, err)
	}
}
