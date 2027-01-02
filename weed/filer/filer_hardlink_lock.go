package filer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"maps"
	"slices"
	"sync"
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
// (FirstLinkLock): a file may have got its first hard link, or have been
// renamed, since it was read.
func CheckFirstLinksHeld(ctx context.Context) error {
	links, _ := ctx.Value(heldLinksKey{}).([]heldLink)
	for _, link := range links {
		if !IsHardLinkId([]byte(link.id)) && !link.held() {
			return fmt.Errorf("the lock of %q was lost", link.id)
		}
	}
	return nil
}

// FirstLinkLocks is how many locks the files of a folder share: enough that
// first links in one folder seldom meet, and few enough for a rename of the
// folder to take them all.
const FirstLinkLocks = 64

// FirstLinkLock is what HoldLink takes for the file at p that has no hard link:
// its first one, and a rename that moves or replaces the file, keep each other
// out. A rename would store the file without the link, next to a name that has it.
// It is taken before the lock of a hard-linked file, and several are taken in
// the order of their ids, which has a folder before those in it.
func FirstLinkLock(p util.FullPath) HardLinkId {
	dir, name := p.DirAndName()
	return firstLinkLock(util.FullPath(dir), crc32.ChecksumIEEE([]byte(name))%FirstLinkLocks)
}

// The slash at the end keeps any path from looking like a link id (IsHardLinkId).
func firstLinkLock(dir util.FullPath, n uint32) HardLinkId {
	return HardLinkId(fmt.Sprintf("files %s\x00%02x/", dir, n))
}

// AllFirstLinkLocks returns the locks of all files that dir may have.
func AllFirstLinkLocks(dir util.FullPath) (ids []HardLinkId) {
	for n := range uint32(FirstLinkLocks) {
		ids = append(ids, firstLinkLock(dir, n))
	}
	return ids
}

// secondLinkWait bounds the wait for a file while another is held: whoever
// holds the one may wait for the other.
const secondLinkWait = 10 * time.Second

// BoundSecondLinkWait is ctx for the wait for a file's lock, which ends in time
// if ctx holds another file by its link id. The locks of files by path come
// before those, and in one order.
func BoundSecondLinkWait(ctx context.Context) (context.Context, context.CancelFunc) {
	others, _ := ctx.Value(heldLinksKey{}).([]heldLink)
	if slices.ContainsFunc(others, func(link heldLink) bool { return IsHardLinkId([]byte(link.id)) }) {
		return context.WithTimeout(ctx, secondLinkWait)
	}
	return ctx, func() {}
}

// HoldLink keeps the other filers on this store from changing a hard-linked
// file until release. What is done with the returned context does not take the
// lock again. Not inside a transaction of a store that isolates them, whose
// connection the holder may be waiting for: take it before.
func (f *Filer) HoldLink(ctx context.Context, hardLinkId HardLinkId) (held context.Context, release func(), err error) {
	return f.Store.(*FilerStoreWrapper).holdLink(ctx, hardLinkId)
}

// SharesLinkLock reports whether HoldLink takes a lock that filers share.
func (f *Filer) SharesLinkLock(ctx context.Context) bool {
	return f.Store.(*FilerStoreWrapper).sharesLinkLock(ctx, nil)
}

// LocksBeforeTransaction reports whether a transaction of the store keeps
// HoldLink from taking that lock, so that it is taken before.
func (f *Filer) LocksBeforeTransaction() bool {
	return f.Store.(*FilerStoreWrapper).transactionCovers()
}

// firstLinksWait bounds the wait for locks that are taken at the same time.
const firstLinksWait = time.Second

// HoldFirstLinks is HoldLink for several FirstLinkLocks. It takes them at the
// same time. If that takes long it lets go of them and takes them in order:
// another may hold one and wait for the next.
func (f *Filer) HoldFirstLinks(ctx context.Context, ids []HardLinkId) (held context.Context, release func(), err error) {
	ids = slices.Clone(ids)
	slices.SortFunc(ids, func(a, b HardLinkId) int { return bytes.Compare(a, b) })
	ids = slices.CompactFunc(ids, func(a, b HardLinkId) bool { return bytes.Equal(a, b) })
	waitCtx, cancel := context.WithTimeout(ctx, firstLinksWait)
	defer cancel()
	contexts, releases, errs := make([]context.Context, len(ids)), make([]func(), len(ids)), make([]error, len(ids))
	release = func() {
		var wg sync.WaitGroup
		for _, releaseOne := range releases {
			wg.Go(releaseOne)
		}
		wg.Wait()
	}
	var wg sync.WaitGroup
	for i, id := range ids {
		wg.Go(func() { contexts[i], releases[i], errs[i] = f.HoldLink(waitCtx, id) })
	}
	wg.Wait()
	if err = errors.Join(errs...); err == nil {
		links, _ := ctx.Value(heldLinksKey{}).([]heldLink)
		links = slices.Clone(links)
		for i, id := range ids {
			links = append(links, *heldLinkOf(contexts[i], id))
		}
		return context.WithValue(ctx, heldLinksKey{}, links), release, nil
	}
	release()
	outOfOrder := slices.ContainsFunc(ids, func(id HardLinkId) bool { return HoldsLink(ctx, id) })
	if waitCtx.Err() == nil || outOfOrder {
		return ctx, func() {}, err
	}
	held = ctx
	for i, id := range ids {
		releases[i] = func() {}
		if held, releases[i], err = f.HoldLink(held, id); err != nil {
			release()
			return ctx, func() {}, err
		}
	}
	return held, release, nil
}

// HoldLinkOfName is HoldLink for the file that current, looked up at p, is a
// name of. It returns what a lookup finds by then, nil if that is nothing: what
// decides whether to write or delete it is checked on that one. A row that
// expired during the wait is removed, and its link counted off.
func (f *Filer) HoldLinkOfName(ctx context.Context, p util.FullPath, current *Entry) (held context.Context, row *Entry, release func(), err error) {
	if current == nil || len(current.HardLinkId) == 0 {
		return ctx, current, func() {}, nil
	}
	held, row, release, err = f.Store.(*FilerStoreWrapper).holdLinkOfName(ctx, p, current)
	if err != nil || row == nil || !listingExpired(row) {
		return held, row, release, err
	}
	if row, err = f.FindEntryWithoutRemoteFetch(held, p); err == nil {
		return held, row, release, nil
	}
	if errors.Is(err, filer_pb.ErrNotFound) {
		return held, nil, release, nil
	}
	release()
	return ctx, nil, func() {}, err
}

func (fsw *FilerStoreWrapper) holdLink(ctx context.Context, hardLinkId HardLinkId) (context.Context, func(), error) {
	if len(hardLinkId) == 0 || HoldsLink(ctx, hardLinkId) {
		return ctx, func() {}, nil
	}
	others, _ := ctx.Value(heldLinksKey{}).([]heldLink)
	release, held := func() {}, func() bool { return true }
	if fsw.sharesLinkLock(ctx, hardLinkId) {
		lockCtx, cancel := BoundSecondLinkWait(ctx)
		defer cancel()
		var err error
		if release, held, err = fsw.linkLock(lockCtx, hardLinkId); err != nil {
			return ctx, func() {}, err
		}
	}
	return context.WithValue(ctx, heldLinksKey{}, append(slices.Clone(others), heldLink{string(hardLinkId), held})), release, nil
}

// sharesLinkLock reports whether holdLink takes the lock that filers share. Where the
// store refuses conflicting commits, it does so only for a file that is contended.
func (fsw *FilerStoreWrapper) sharesLinkLock(ctx context.Context, hardLinkId HardLinkId) bool {
	if fsw.linkLock == nil || fsw.inIsolatedTransaction(ctx) {
		return false
	}
	if refusing, _ := fsw.defaultStore.(ConflictRefusingStore); refusing == nil || !refusing.RefusesConflictingCommits() {
		return true
	}
	// Inside a transaction it would be let go before the commit, which decides anyway.
	return ctx.Value(storeTransactionKey{}) == nil && fsw.contendedLinks.has(hardLinkId)
}

// contendedLinks holds the hard links whose record another filer changed at the same time
// not long ago, so that the store refused one of the commits. Each refusal has that filer
// start over, and with TiKV also wait for the locks of the other transaction, which takes
// longer than the lock of all filers.
type contendedLinks struct {
	mu    sync.Mutex
	until map[string]time.Time
	prune int // at this size the ones that are over go
}

// linkContention is for how long the filers take the lock after a refused commit.
const linkContention = 10 * time.Second

func (c *contendedLinks) note(hardLinkId HardLinkId) {
	if len(hardLinkId) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	if c.until == nil {
		c.until = make(map[string]time.Time)
	}
	if len(c.until) >= c.prune {
		maps.DeleteFunc(c.until, func(_ string, until time.Time) bool { return now.After(until) })
		c.prune = 2*len(c.until) + 100
	}
	c.until[string(hardLinkId)] = now.Add(linkContention)
}

func (c *contendedLinks) has(hardLinkId HardLinkId) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	until, noted := c.until[string(hardLinkId)]
	return noted && time.Now().Before(until)
}

// NoteLinkConflict has the writes of a hard-linked file take the lock that filers share
// for a while: the store has just refused the commit of one.
func (f *Filer) NoteLinkConflict(hardLinkId HardLinkId) {
	f.Store.(*FilerStoreWrapper).contendedLinks.note(hardLinkId)
}

// holdLinkOfName holds the file that current, the row a write is about to
// delete or replace, is a name of, and returns the row as it is by then.
// Without the lock, a filer that has it could move the name or store it again
// without counting it, while the write that took the row away counts it off.
func (fsw *FilerStoreWrapper) holdLinkOfName(ctx context.Context, p util.FullPath, current *Entry) (context.Context, *Entry, func(), error) {
	for {
		if current == nil || len(current.HardLinkId) == 0 || !fsw.countsLinks || !fsw.sharesLinkLock(ctx, current.HardLinkId) || HoldsLink(ctx, current.HardLinkId) {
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
// the locks of both files held (lockWrittenLink).
func (fsw *FilerStoreWrapper) holdReplacedLink(ctx context.Context, entry, existing *Entry, existingKnown bool) (context.Context, *Entry, bool, func(), error) {
	if len(entry.HardLinkId) > 0 || entry.IsDirectory() || !fsw.countsLinks || !fsw.sharesLinkLock(ctx, nil) {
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
