package filer

import (
	"context"
	"slices"
	"time"
)

// SetLinkLock has this filer take lock, which the filers on one store share,
// around each change of a hard-linked file. Its own locks do not keep them out,
// and only a store that refuses conflicting commits does.
func (f *Filer) SetLinkLock(lock func(ctx context.Context, hardLinkId HardLinkId) (release func(), err error)) {
	f.Store.(*FilerStoreWrapper).linkLock = lock
}

type heldLinksKey struct{}

// HoldsLink reports whether ctx comes from a HoldLink of hardLinkId.
func HoldsLink(ctx context.Context, hardLinkId HardLinkId) bool {
	held, _ := ctx.Value(heldLinksKey{}).([]string)
	return slices.Contains(held, string(hardLinkId))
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
	others, _ := ctx.Value(heldLinksKey{}).([]string)
	if len(hardLinkId) == 0 || slices.Contains(others, string(hardLinkId)) {
		return ctx, func() {}, nil
	}
	release := func() {}
	refusing, _ := fsw.defaultStore.(ConflictRefusingStore)
	if fsw.linkLock != nil && !fsw.inIsolatedTransaction(ctx) && (refusing == nil || !refusing.RefusesConflictingCommits()) {
		lockCtx := ctx
		if len(others) > 0 {
			var cancel context.CancelFunc
			lockCtx, cancel = context.WithTimeout(ctx, secondLinkWait)
			defer cancel()
		}
		var err error
		if release, err = fsw.linkLock(lockCtx, hardLinkId); err != nil {
			return ctx, func() {}, err
		}
	}
	return context.WithValue(ctx, heldLinksKey{}, append(slices.Clone(others), string(hardLinkId))), release, nil
}

func (fsw *FilerStoreWrapper) inIsolatedTransaction(ctx context.Context) bool {
	isolating, _ := fsw.defaultStore.(IsolatingTransactionStore)
	return ctx.Value(storeTransactionKey{}) != nil && isolating != nil && isolating.IsolatesTransactions()
}
