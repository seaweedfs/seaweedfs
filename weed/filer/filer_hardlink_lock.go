package filer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// SetLinkLock has this filer take lock, which the filers on one store share,
// around each change of a hard-linked file. Its own locks do not keep them out,
// and only a store that refuses conflicting commits does. The lock is a lease:
// held says whether it still is.
func (f *Filer) SetLinkLock(lock LinkLock) {
	f.Store.(*FilerStoreWrapper).linkLock = lock
}

type LinkLock func(ctx context.Context, hardLinkId HardLinkId) (release func(), held func() bool, err error)

type heldLinksKey struct{}

type heldLink struct {
	id   string
	held func() bool
}

// HoldsLink reports whether ctx comes from a HoldLink of hardLinkId.
func HoldsLink(ctx context.Context, hardLinkId HardLinkId) bool {
	return heldLinkOf(ctx, hardLinkId) != nil
}

func heldLinkOf(ctx context.Context, hardLinkId HardLinkId) *heldLink {
	links, _ := ctx.Value(heldLinksKey{}).([]heldLink)
	if i := slices.IndexFunc(links, func(link heldLink) bool { return link.id == string(hardLinkId) }); i >= 0 {
		return &links[i]
	}
	return nil
}

// WithHeldLinksOf has ctx hold what from holds.
func WithHeldLinksOf(ctx, from context.Context) context.Context {
	return context.WithValue(ctx, heldLinksKey{}, from.Value(heldLinksKey{}))
}

// CheckLinkHeld fails once the lease of a file's lock has run out: another
// filer may have changed its record since this one read it.
func CheckLinkHeld(ctx context.Context, hardLinkId HardLinkId) error {
	if link := heldLinkOf(ctx, hardLinkId); link != nil && !link.held() {
		return fmt.Errorf("the lock of hard link %x was lost", hardLinkId)
	}
	return nil
}

// CheckFirstLinksHeld is CheckLinkHeld for the locks of files by path
// (FirstLinkLock, FirstLinksLock): a file may have got its first hard link, or
// have been renamed, since it was read.
func CheckFirstLinksHeld(ctx context.Context) error {
	links, _ := ctx.Value(heldLinksKey{}).([]heldLink)
	for _, link := range links {
		if !IsHardLinkId([]byte(link.id)) && !link.held() {
			return fmt.Errorf("the lock of %s was lost", link.id)
		}
	}
	return nil
}

// FirstLinkLock is what HoldLink takes for the file at p that has no hard link:
// its first one, and a rename that moves or replaces the file, keep each other
// out. A rename would store the file without the link, next to a name that has it.
// The slash at the end keeps any path from looking like a link id (IsHardLinkId).
func FirstLinkLock(p util.FullPath) HardLinkId {
	return HardLinkId("file " + string(p) + "/")
}

// FirstLinksLock is FirstLinkLock for all files in dir, for a rename of the
// directory. A first link takes both, and this one before the other. Either is
// taken before the lock of a hard-linked file.
func FirstLinksLock(dir util.FullPath) HardLinkId {
	return HardLinkId("dir " + string(dir) + "/")
}

// secondLinkWait bounds the wait for a file while another is held: whoever
// holds the one may wait for the other.
const secondLinkWait = 10 * time.Second

// HoldLink keeps the other filers on this store from changing a hard-linked
// file until release. What is done with the returned context does not take the
// lock again. Not inside a transaction of a store that isolates them, whose
// connection the holder may be waiting for: take it before.
func (f *Filer) HoldLink(ctx context.Context, hardLinkId HardLinkId) (held context.Context, release func(), err error) {
	return f.Store.(*FilerStoreWrapper).holdLink(ctx, hardLinkId)
}

// HoldLinkOfName is HoldLink for the file that current, the row read at p, is a
// name of. It returns the row as it is by then, nil if it is gone: what decides
// whether to delete it is checked on that one.
func (f *Filer) HoldLinkOfName(ctx context.Context, p util.FullPath, current *Entry) (held context.Context, row *Entry, release func(), err error) {
	return f.Store.(*FilerStoreWrapper).holdLinkOfName(ctx, p, current)
}

func (fsw *FilerStoreWrapper) holdLink(ctx context.Context, hardLinkId HardLinkId) (context.Context, func(), error) {
	if len(hardLinkId) == 0 || HoldsLink(ctx, hardLinkId) {
		return ctx, func() {}, nil
	}
	others, _ := ctx.Value(heldLinksKey{}).([]heldLink)
	release, held := func() {}, func() bool { return true }
	if fsw.sharesLinkLock(ctx) {
		lockCtx := ctx
		if slices.ContainsFunc(others, func(link heldLink) bool { return IsHardLinkId([]byte(link.id)) }) {
			var cancel context.CancelFunc
			lockCtx, cancel = context.WithTimeout(ctx, secondLinkWait)
			defer cancel()
		}
		var err error
		if release, held, err = fsw.linkLock(lockCtx, hardLinkId); err != nil {
			return ctx, func() {}, err
		}
	}
	return context.WithValue(ctx, heldLinksKey{}, append(slices.Clone(others), heldLink{string(hardLinkId), held})), release, nil
}

// sharesLinkLock reports whether holdLink takes the lock that filers share.
func (fsw *FilerStoreWrapper) sharesLinkLock(ctx context.Context) bool {
	refusing, _ := fsw.defaultStore.(ConflictRefusingStore)
	return fsw.linkLock != nil && !fsw.inIsolatedTransaction(ctx) && (refusing == nil || !refusing.RefusesConflictingCommits())
}

// holdLinkOfName holds the file that current, the row a write is about to
// delete or replace, is a name of, and returns the row as it is by then.
// Without the lock, a filer that has it could move the name or store it again
// without counting it, while the write that took the row away counts it off.
func (fsw *FilerStoreWrapper) holdLinkOfName(ctx context.Context, p util.FullPath, current *Entry) (context.Context, *Entry, func(), error) {
	for {
		if current == nil || len(current.HardLinkId) == 0 || !fsw.countsLinks || !fsw.sharesLinkLock(ctx) || HoldsLink(ctx, current.HardLinkId) {
			return ctx, current, func() {}, nil
		}
		held, release, err := fsw.holdLink(ctx, current.HardLinkId)
		if err != nil {
			return ctx, nil, func() {}, fmt.Errorf("lock hard link %x: %w", current.HardLinkId, err)
		}
		found, err := fsw.FindEntry(held, p)
		if errors.Is(err, filer_pb.ErrNotFound) {
			found, err = nil, nil
		}
		if err == nil && found != nil && bytes.Equal(found.HardLinkId, current.HardLinkId) {
			return held, found, release, nil
		}
		release()
		if err != nil {
			return ctx, nil, func() {}, err
		}
		current = found
	}
}

// holdReplacedLink is holdLinkOfName for the row that a write of entry, which
// has no hard link, is about to replace. One that has a link is written with
// the locks of both files held (lockLinksAt).
func (fsw *FilerStoreWrapper) holdReplacedLink(ctx context.Context, entry, existing *Entry, existingKnown bool) (context.Context, *Entry, bool, func(), error) {
	if len(entry.HardLinkId) > 0 || entry.IsDirectory() || !fsw.countsLinks || !fsw.sharesLinkLock(ctx) {
		return ctx, existing, existingKnown, func() {}, nil
	}
	if !existingKnown {
		var err error
		if existing, err = fsw.FindEntry(ctx, entry.FullPath); err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
			return ctx, nil, false, func() {}, fmt.Errorf("update existing entry %s: %w", entry.FullPath, err)
		} else if err != nil {
			existing = nil
		}
	}
	ctx, existing, release, err := fsw.holdLinkOfName(ctx, entry.FullPath, existing)
	return ctx, existing, true, release, err
}

func (fsw *FilerStoreWrapper) inIsolatedTransaction(ctx context.Context) bool {
	isolating, _ := fsw.defaultStore.(IsolatingTransactionStore)
	return ctx.Value(storeTransactionKey{}) != nil && isolating != nil && isolating.IsolatesTransactions()
}
