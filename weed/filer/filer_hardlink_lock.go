package filer

import (
	"context"
	"fmt"
	"slices"
	"time"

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

// FirstLinkLock is what HoldLink takes for the file at p that has no hard link:
// its first one, and a rename that moves or replaces the file, keep each other
// out. A rename would store the file without the link, next to a name that has it.
func FirstLinkLock(p util.FullPath) HardLinkId {
	return HardLinkId("file " + string(p))
}

// FirstLinksLock is FirstLinkLock for all files in dir, for a rename of the
// directory. A first link takes both, and this one before the other. Either is
// taken before the lock of a hard-linked file.
func FirstLinksLock(dir util.FullPath) HardLinkId {
	return HardLinkId("dir " + string(dir))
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

func (fsw *FilerStoreWrapper) holdLink(ctx context.Context, hardLinkId HardLinkId) (context.Context, func(), error) {
	if len(hardLinkId) == 0 || HoldsLink(ctx, hardLinkId) {
		return ctx, func() {}, nil
	}
	others, _ := ctx.Value(heldLinksKey{}).([]heldLink)
	release, held := func() {}, func() bool { return true }
	refusing, _ := fsw.defaultStore.(ConflictRefusingStore)
	if fsw.linkLock != nil && !fsw.inIsolatedTransaction(ctx) && (refusing == nil || !refusing.RefusesConflictingCommits()) {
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

func (fsw *FilerStoreWrapper) inIsolatedTransaction(ctx context.Context) bool {
	isolating, _ := fsw.defaultStore.(IsolatingTransactionStore)
	return ctx.Value(storeTransactionKey{}) != nil && isolating != nil && isolating.IsolatesTransactions()
}
