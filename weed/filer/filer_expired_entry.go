package filer

import (
	"context"
	"errors"
	"time"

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
		_, err = f.deleteIfExpired(ctx, p)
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

// deleteIfS3Expired is deleteIfExpired for current, a row under S3 expiration.
func (f *Filer) deleteIfS3Expired(ctx context.Context, current *Entry) (gone bool, err error) {
	ctx, current, release, err := f.Store.(*FilerStoreWrapper).holdLinkOfName(ctx, current.FullPath, current)
	if err != nil {
		return false, err
	}
	defer release()
	if current == nil {
		return true, nil
	}
	if !current.IsExpireS3Enabled() || current.IsDirectory() || current.TtlSec <= 0 ||
		current.IsS3Versioning() || !current.GetS3ExpireTime().Before(time.Now()) {
		return false, nil
	}
	if err := f.doDeleteEntryMetaAndData(ctx, current, true, false, nil); err != nil {
		return false, err
	}
	return true, nil
}

// deleteIfExpired removes p's row if its TTL has passed, and reports whether
// the store then holds nothing at p. On a store that refuses conflicting
// commits the re-read and the delete share a transaction, so a replacement
// written through another filer is kept.
func (f *Filer) deleteIfExpired(ctx context.Context, p util.FullPath) (gone bool, err error) {
	if !f.RefusesConflictingCommits(ctx, p) || ctx.Value(storeTransactionKey{}) != nil {
		return f.deleteRowIfExpired(ctx, p)
	}
	txCtx, err := f.BeginTransaction(ctx)
	if err != nil {
		return false, err
	}
	if gone, err = f.deleteRowIfExpired(txCtx, p); err == nil {
		err = f.CommitTransaction(txCtx)
	}
	if err != nil {
		f.RollbackTransaction(txCtx)
		if errors.Is(err, ErrTransactionConflict) {
			return false, nil
		}
		return false, err
	}
	return gone, nil
}

func (f *Filer) deleteRowIfExpired(ctx context.Context, p util.FullPath) (gone bool, err error) {
	current, err := f.Store.FindEntry(ctx, p)
	if err != nil {
		if errors.Is(err, filer_pb.ErrNotFound) {
			return true, nil
		}
		return false, err
	}
	ctx, current, release, err := f.Store.(*FilerStoreWrapper).holdLinkOfName(ctx, p, current)
	if err != nil {
		return false, err
	}
	defer release()
	if current == nil {
		return true, nil
	}
	if current.IsDirectory() || current.TtlSec <= 0 || current.IsExpireS3Enabled() || !current.Crtime.Add(time.Duration(current.TtlSec)*time.Second).Before(time.Now()) {
		return false, nil
	}
	if err := f.Store.DeleteOneEntry(ctx, current); err != nil {
		return false, err
	}
	return true, nil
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
