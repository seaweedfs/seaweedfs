package weed_server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// writeOwner returns the filer that serializes writes to key, or "" when this
// filer is the serialization point — because it owns the key, or because there
// is no ring and every filer applies locally.
//
// A ring change hands a key to its new owner before that owner has rebuilt the
// locks the prior owner still holds, so the prior owner keeps the key until the
// cooling-off window closes.
func (fs *FilerServer) writeOwner(key string) pb.ServerAddress {
	if fs.filer.Dlm == nil {
		return ""
	}
	if owner := fs.bucketOwner(util.FullPath(strings.TrimPrefix(key, s3_constants.ObjectWriteRouteKeyPrefix))); owner != "" {
		if owner.Equals(fs.option.Host) {
			return ""
		}
		return owner
	}
	owner := fs.filer.Dlm.LockRing.WriteOwner(key)
	if owner == fs.option.Host {
		return ""
	}
	return owner
}

// ownerKeepsOwnStore reports whether key's write owner is another filer that
// is not known to run on this filer's store, or to have run on it before it
// left: a write sent to an owner that is gone fails.
func (fs *FilerServer) ownerKeepsOwnStore(key string) bool {
	owner := fs.writeOwner(key)
	if owner == "" {
		return false
	}
	return fs.filer.MetaAggregator == nil || !fs.filer.MetaAggregator.RanOnThisStore(owner)
}

// takesAppends reports whether owner, another filer that is the write owner of
// the entry at fullpath, makes the appends to it, and whether it runs on this
// filer's store. One that keeps its own store does: it has every append before
// this one. One on this store does as well: conditional updates of the entry go
// there, and an append stored from here at the same moment would undo one of
// them, or be undone by it. But one that has left cannot, one of a version that
// places a resent append twice is not asked to, and neither is one for an entry
// that a path-specific store keeps: peers compare the default store only.
func (fs *FilerServer) takesAppends(owner pb.ServerAddress, fullpath util.FullPath) (takes, sharesStore bool) {
	ma := fs.filer.MetaAggregator
	if ma == nil || !ma.RanOnThisStore(owner) {
		return true, false
	}
	return fs.filer.DefaultStoreHolds(fullpath) && ma.PeerHasCapability(owner, filer_pb.CapabilityAppendResend), true
}

// appendsAtOwner reports whether the write owner of the entry at fullpath is
// another filer that makes the appends to it.
func (fs *FilerServer) appendsAtOwner(fullpath util.FullPath) bool {
	owner := fs.writeOwner(entryRouteKey(fullpath))
	if owner == "" {
		return false
	}
	takes, _ := fs.takesAppends(owner, fullpath)
	return takes
}

// deletesAtOwner reports whether the delete of a file goes to the filer on this
// store that is its write owner. A link of the file is made there: a delete from
// here could read the file before it got the link, and delete the chunks that
// its new name has.
func (fs *FilerServer) deletesAtOwner(ctx context.Context, fullpath util.FullPath) bool {
	return fs.ownerSharesStore(fullpath) && scopeAllowsMethod(ctx, filer_pb.SeaweedFiler_DeleteEntry_FullMethodName)
}

// ownerSharesStore reports whether the write owner of the entry at fullpath is
// another filer on this store.
func (fs *FilerServer) ownerSharesStore(fullpath util.FullPath) bool {
	owner, ma := fs.writeOwner(entryRouteKey(fullpath)), fs.filer.MetaAggregator
	return owner != "" && ma != nil && ma.SharesStore(owner) && fs.filer.DefaultStoreHolds(fullpath)
}

// linkablesAtOwner has a plain write of fullpath with the returned context fail
// with ErrReplacesLinkable where it has to go to the write owner: it deletes
// chunks of a file that may get its first hard link there meanwhile, and the
// new name has them. A delete goes there as well (deletesAtOwner).
func (fs *FilerServer) linkablesAtOwner(ctx context.Context, fullpath util.FullPath, method string) context.Context {
	if !fs.ownerSharesStore(fullpath) || fs.filer.RefusesConflictingCommits(ctx, fullpath) || !scopeAllowsMethod(ctx, method) {
		return ctx
	}
	return filer.WithLinkableRefused(ctx)
}

// createEntryOverLinkable is filer.CreateEntry for a caller that has authorized
// the entry and holds its path until unlock. The write goes to the write owner
// of the path if it has to (linkablesAtOwner), without this filer's lock. It
// then fails with ErrPreconditionFailed if existing, an entry that the caller
// has checked, is no longer what the path has. unlocked reports that the entry
// was sent on or stored after the caller's lock was released: a rename can hide
// an entry stored in spite of err.
func (fs *FilerServer) createEntryOverLinkable(ctx context.Context, unlock func(), entry, existing *filer.Entry, exclusive, skipParents bool, maxFilenameLength uint32) (unlocked bool, err error) {
	create := func(ctx context.Context) error {
		if existing != nil {
			ctx = filer.WithReplacedRequired(ctx)
		}
		return fs.filer.CreateEntry(ctx, entry, existing, exclusive, false, nil, skipParents, maxFilenameLength)
	}
	if !fs.ownerSharesStore(entry.FullPath) {
		return false, create(ctx)
	}
	if err = create(filer.WithLinkableRefused(ctx)); !errors.Is(err, filer.ErrReplacesLinkable) {
		return false, err
	}
	unlock()
	var condition *filer_pb.WriteCondition
	if existing != nil {
		condition = &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: existing.ToProtoEntry()}}}
	}
	dir, _ := entry.DirAndName()
	key := entryRouteKey(entry.FullPath)
	answered := fs.noteSentWrite(entry.FullPath)
	ctx = context.WithoutCancel(ctx) // or the owner could still make the write after this returns
	forwarded, err := fs.forwardToWriteOwner(ctx, key, func(owner pb.ServerAddress) error {
		req := &filer_pb.CreateEntryRequest{
			Directory: dir, Entry: entry.ToProtoEntry(), SkipCheckParentDirectory: skipParents, Fsync: filer.SyncWrite(ctx), Condition: condition,
		}
		fs.moveCreate(req, owner)
		return fs.callWriteOwner(ctx, false, key, owner, func(client filer_pb.SeaweedFilerClient) error {
			return filer_pb.CreateEntry(fs.peerContext(ctx), client, req)
		})
	})
	answered(err)
	if forwarded {
		return true, err
	}
	if existing != nil {
		return true, filer_pb.ErrPreconditionFailed // checked before the lock was released
	}
	relock, _, err := fs.lockEntryWrite("CreateEntry", entry.FullPath)
	if err != nil {
		return false, err
	}
	defer relock()
	// A directory above can be gone since the path was released, without a wait.
	if err = fs.checkBucketStillThere(ctx, entry.FullPath); err != nil {
		return false, err
	}
	skipParents = false
	return true, create(ctx)
}

// forwardDeleteEntry sends the delete to its write owner. handled=false means
// this filer is the owner and applies it.
func (fs *FilerServer) forwardDeleteEntry(ctx context.Context, req *filer_pb.DeleteEntryRequest, fullpath util.FullPath) (*filer_pb.DeleteEntryResponse, bool, error) {
	var ownerResp *filer_pb.DeleteEntryResponse
	key := entryRouteKey(fullpath)
	handled, err := fs.forwardToWriteOwner(ctx, key, func(owner pb.ServerAddress) error {
		glog.V(2).InfofCtx(ctx, "DeleteEntry %s: forwarding to owner %s", fullpath, owner)
		req.IsMoved = true
		return fs.callWriteOwner(ctx, false, key, owner, func(client filer_pb.SeaweedFilerClient) error {
			forwarded, e := client.DeleteEntry(fs.withCallerAuthContext(ctx), req)
			if e != nil {
				return e
			}
			fs.awaitOwnerEvents(ctx, owner, forwardedWriteTsNs(forwarded.GetMetadataEvent(), 0))
			ownerResp = forwarded
			return nil
		})
	})
	if err != nil {
		return &filer_pb.DeleteEntryResponse{}, handled, err
	}
	return ownerResp, handled, nil
}

// errAppendHere has this filer make an append itself: the write owner does not
// take it.
var errAppendHere = errors.New("the append is made on this filer")

// forwardAppendToEntry sends the append to its write owner. The cluster lock
// orders appenders, but a filer on its own store may not have replayed the
// previous holder's append yet, and would write the entry back without it; and
// it does not order an append and a conditional update of the entry, which the
// owner's path lock does. handled=false means this filer applies it: it is the
// owner, the owner does not take appends, or it refused this one as not its own
// and this filer's ring now gives the entry here.
func (fs *FilerServer) forwardAppendToEntry(ctx context.Context, req *filer_pb.AppendToEntryRequest, fullpath util.FullPath) (*filer_pb.AppendToEntryResponse, bool, error) {
	var ownerResp *filer_pb.AppendToEntryResponse
	key := entryRouteKey(fullpath)
	handled, err := fs.forwardToWriteOwner(ctx, key, func(owner pb.ServerAddress) error {
		// Asked for each attempt: the ring may have changed since the last one.
		takes, sharesStore := fs.takesAppends(owner, fullpath)
		if !takes {
			return errAppendHere
		}
		if !sharesStore {
			if err := fs.checkAppendConditionsHere(ctx, req, fullpath); err != nil {
				return err
			}
		}
		glog.V(2).InfofCtx(ctx, "AppendToEntry %s: forwarding to owner %s", key, owner)
		req.IsMoved = true
		return fs.callWriteOwner(ctx, false, key, owner, func(client filer_pb.SeaweedFilerClient) error {
			forwarded, e := appendOnOwner(fs.withCallerAuthContext(ctx), client, req, sharesStore)
			if e != nil {
				return e
			}
			fs.awaitOwnerEvents(ctx, owner, forwarded.GetLogTsNs())
			ownerResp = forwarded
			return nil
		})
	})
	if errors.Is(err, errAppendHere) || filer_pb.IsNotWriteOwner(err) && ctx.Err() == nil && !fs.appendsAtOwner(fullpath) {
		return nil, false, nil
	}
	if err != nil {
		return nil, handled, err
	}
	return ownerResp, handled, nil
}

// appendOnOwner sends the append to the owner. For an owner on another store,
// this filer has found the append's conditions met on its own copy, and a plain
// create applies on the filer that takes it, so an owner that refuses them may
// not have replayed that create yet: a refused condition stores nothing, so it
// is sent again while notWriteOwnerRetrySlack has not passed. That bounds when
// an attempt starts; each attempt runs under the caller's context. An owner on
// this filer's store has every create at once: its refusal is the answer.
func appendOnOwner(ctx context.Context, client filer_pb.SeaweedFilerClient, req *filer_pb.AppendToEntryRequest, sharesStore bool) (*filer_pb.AppendToEntryResponse, error) {
	conditions := !sharesStore && (req.GetMustExist() || req.GetExpectedInode() != 0)
	deadline := time.Now().Add(notWriteOwnerRetrySlack)
	for wait := notWriteOwnerRetryWait; ; wait = min(2*wait, 10*notWriteOwnerRetryWait) {
		resp, err := client.AppendToEntry(ctx, req)
		if c := status.Code(err); !conditions || c != codes.NotFound && c != codes.FailedPrecondition || time.Now().Add(wait).After(deadline) {
			return resp, err
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return resp, err
		case <-timer.C:
		}
	}
}

// ringPeerSharesStore reports whether another member of the lock ring is known
// to run on this filer's store.
func (fs *FilerServer) ringPeerSharesStore() bool {
	ma := fs.filer.MetaAggregator
	if fs.filer.Dlm == nil || ma == nil {
		return false
	}
	for _, member := range fs.filer.Dlm.LockRing.Ring.GetServers() {
		if !member.Equals(fs.option.Host) && ma.SharesStore(member) {
			return true
		}
	}
	return false
}

// renameRoutePath returns the path whose write owner applies a rename: its
// source or, byTarget, its target.
//
// A rename that must not replace its target (fail_if_target_exists) checks the
// target and moves onto it under this filer's path locks. Filers on one store
// each have their own, so two of them could both find the target absent and
// both move onto it, the second replacing what the first moved. Such a rename
// goes to the target's write owner, where exclusive creates of that name
// already go (CreateEntry, by the same key), and one filer's lock decides.
//
// A store that refuses conflicting commits decides by itself: both renames
// write the target in their transactions, the later commit is refused, and
// that rename runs again and finds the target. It stays on the filer that
// received it.
//
// So does a rename between filers that keep their own stores: the target's
// owner may not have replayed the source yet. Filers share a store when the
// metadata aggregator has seen a member of the lock ring with this filer's
// store signature, which is the default store's: it has to hold both paths.
func (fs *FilerServer) renameRoutePath(ctx context.Context, failIfTargetExists bool, oldPath, newPath util.FullPath) (routePath util.FullPath, byTarget bool) {
	if !failIfTargetExists || newPath == oldPath || fs.filer.RefusesConflictingCommits(ctx, newPath) {
		return oldPath, false
	}
	if !fs.ringPeerSharesStore() || !fs.filer.DefaultStoreHolds(oldPath) || !fs.filer.DefaultStoreHolds(newPath) {
		return oldPath, false
	}
	return newPath, true
}

// forwardAtomicRenameEntry sends the rename to the write owner of routePath,
// its source or its target (renameRoutePath). handled=false means this filer
// is the owner and applies it.
func (fs *FilerServer) forwardAtomicRenameEntry(ctx context.Context, req *filer_pb.AtomicRenameEntryRequest, routePath util.FullPath) (*filer_pb.AtomicRenameEntryResponse, bool, error) {
	oldPath := util.FullPath(filepath.ToSlash(req.OldDirectory)).Child(req.OldName)
	newPath := util.FullPath(filepath.ToSlash(req.NewDirectory)).Child(req.NewName)
	key := entryRouteKey(routePath)
	handled, err := fs.forwardToWriteOwner(ctx, key, func(owner pb.ServerAddress) error {
		if err := fs.checkTargetOwner(oldPath, routePath, owner); err != nil {
			return err
		}
		// The source's owner checks the target against its own store, which
		// may not have replayed one this filer already has. The target's owner
		// reads this store, and a lookup here could remove an expired target
		// outside its lock.
		if req.FailIfTargetExists && routePath == oldPath && newPath != oldPath {
			if _, findErr := fs.filer.FindEntry(ctx, newPath); findErr == nil {
				return fmt.Errorf("%s: %w", newPath, filer_pb.ErrEntryAlreadyExists)
			} else if findErr != filer_pb.ErrNotFound {
				return findErr
			}
		}
		glog.V(2).InfofCtx(ctx, "AtomicRenameEntry %s: forwarding to %s, owner of %s", oldPath, owner, routePath)
		req.IsMoved = true
		return fs.callWriteOwner(ctx, false, key, owner, func(client filer_pb.SeaweedFilerClient) error {
			forwarded, e := client.AtomicRenameEntry(fs.withCallerAuthContext(ctx), req)
			if e != nil {
				return e
			}
			fs.awaitOwnerEvents(ctx, owner, forwarded.TsNs)
			return nil
		})
	})
	if errors.Is(err, errTargetOwnerUnfit) {
		// an earlier owner may have refused it after it was marked
		req.IsMoved = false
		return nil, false, nil
	}
	if err != nil {
		return nil, handled, err
	}
	return &filer_pb.AtomicRenameEntryResponse{}, handled, nil
}

// forwardStreamRenameEntry sends the rename to the write owner of routePath,
// its source or its target (renameRoutePath), and relays the owner's
// responses. handled=false means this filer is the owner and applies it.
func (fs *FilerServer) forwardStreamRenameEntry(req *filer_pb.StreamRenameEntryRequest, stream filer_pb.SeaweedFiler_StreamRenameEntryServer, routePath util.FullPath) (bool, error) {
	ctx := stream.Context()
	oldPath := util.FullPath(filepath.ToSlash(req.OldDirectory)).Child(req.OldName)
	key := entryRouteKey(routePath)
	handled, err := fs.forwardToWriteOwner(ctx, key, func(owner pb.ServerAddress) error {
		if err := fs.checkTargetOwner(oldPath, routePath, owner); err != nil {
			return err
		}
		glog.V(2).InfofCtx(ctx, "StreamRenameEntry %s/%s: forwarding to %s, owner of %s", req.OldDirectory, req.OldName, owner, routePath)
		return fs.callWriteOwner(ctx, true, key, owner, func(client filer_pb.SeaweedFilerClient) error {
			return fs.relayStreamRenameEntry(ctx, req, stream, owner, client)
		})
	})
	if errors.Is(err, errTargetOwnerUnfit) {
		req.IsMoved = false
		return false, nil
	}
	return handled, err
}

// errTargetOwnerUnfit stops a rename routed by its target at an owner not known
// to run on this filer's store, which may not have the source, or not known to
// take a rename as the target's owner.
var errTargetOwnerUnfit = errors.New("the target's write owner is not known to share this filer's store and to take renames by their target")

// checkTargetOwner refuses owner for a rename routed by its target (routePath
// is not oldPath) unless owner is known to run on this filer's store and to
// take such a rename. While filers are upgraded one by one, an older one may
// own the target: it refuses a rename whose source is not its own, and may
// replace the target of one whose source is. forwardToWriteOwner picks the
// owner again after a refusal, so every owner it picks is checked, and on a
// refusal the rename is made here.
func (fs *FilerServer) checkTargetOwner(oldPath, routePath util.FullPath, owner pb.ServerAddress) error {
	if routePath == oldPath {
		return nil
	}
	if ma := fs.filer.MetaAggregator; ma == nil || !ma.SharesStore(owner) || !ma.PeerHasCapability(owner, filer_pb.CapabilityRenameByTarget) {
		return errTargetOwnerUnfit
	}
	return nil
}

// relayStreamRenameEntry has target, which client calls, apply the rename and
// relays its responses.
func (fs *FilerServer) relayStreamRenameEntry(ctx context.Context, req *filer_pb.StreamRenameEntryRequest, stream filer_pb.SeaweedFiler_StreamRenameEntryServer, target pb.ServerAddress, client filer_pb.SeaweedFilerClient) error {
	req.IsMoved = true
	forwarded, err := client.StreamRenameEntry(fs.withCallerAuthContext(ctx), req)
	if err != nil {
		return err
	}
	var lastEventTsNs int64
	for {
		resp, recvErr := forwarded.Recv()
		if recvErr == io.EOF {
			fs.awaitOwnerEvents(ctx, target, lastEventTsNs)
			return nil
		}
		if recvErr != nil {
			return recvErr
		}
		if resp.EventNotification == nil {
			lastEventTsNs = resp.TsNs
			continue
		}
		if sendErr := stream.Send(resp); sendErr != nil {
			return sendErr
		}
	}
}

// ownerEventsCatchUpCap bounds how long a forwarded write waits for this
// filer to replay the owner's events; past it the write is answered anyway.
const ownerEventsCatchUpCap = 5 * time.Second

// ownerEventsPollInterval re-checks the owner's watermark, which can rise
// without lifting the low watermark that wakes the wait, or reappear when
// the owner's stream reconnects.
const ownerEventsPollInterval = 10 * time.Millisecond

// awaitOwnerEvents waits until this filer has replayed the owner's metadata
// log through tsNs. A forwarded write lands on the owner only, and a
// follow-up request this filer handles itself, the caller's next lookup or an
// unlink of a name it owns, would otherwise find the entry missing or stale.
func (fs *FilerServer) awaitOwnerEvents(ctx context.Context, owner pb.ServerAddress, tsNs int64) {
	ma := fs.filer.MetaAggregator
	if ma == nil || tsNs <= 0 || ma.SharesStore(owner) || ma.IsUnproven(owner) {
		return
	}
	deadline := time.NewTimer(ownerEventsCatchUpCap)
	defer deadline.Stop()
	poll := time.NewTicker(ownerEventsPollInterval)
	defer poll.Stop()
	for {
		advanced := ma.DeliveryWatermarkAdvancedChan()
		if ma.PeerDeliveredThrough(owner, tsNs) {
			return
		}
		select {
		case <-advanced:
		case <-poll.C:
		case <-ctx.Done():
			return
		case <-deadline.C:
			glog.WarningfCtx(ctx, "%s not replayed through %d after %v, answering the forwarded write anyway", owner, tsNs, ownerEventsCatchUpCap)
			return
		}
	}
}

// awaitForwarderEvents is checkForwardedWrite for a create, which waits here for
// the changes it builds on: the client made the directory or freed the name at the
// filer that passed it on, and this one may still have to replay that.
// outdated reports whether the create would not go through as things are here;
// it is the answer once all that the filers with other stores changed arrived.
func (fs *FilerServer) awaitForwarderEvents(ctx context.Context, key string, outdated func() bool) error {
	if err := fs.checkForwardedWrite(ctx, key); err != nil {
		return err
	}
	ma := fs.filer.MetaAggregator
	if ma == nil || fs.filer.Dlm == nil || ma.PeerOnOtherStore() == "" || !outdated() {
		return nil
	}
	peers := slices.DeleteFunc(slices.Clone(fs.filer.Dlm.LockRing.GetSnapshot()), ma.SharesStore)
	waitCtx, cancel := context.WithTimeout(ctx, ownerEventsCatchUpCap)
	defer cancel()
	arrived := make(chan error, 1)
	go func() { arrived <- fs.awaitEventsOf(waitCtx, peers) }()
	for waiting := true; waiting && outdated(); {
		select {
		case err := <-arrived:
			if err != nil {
				glog.WarningfCtx(ctx, "applying a forwarded create without all changes of other filers: %v", err)
			}
			waiting = false
		case <-time.After(ownerEventsPollInterval):
		}
	}
	// the key may have another owner by now
	return fs.checkForwardedWrite(ctx, key)
}

// storedEntry returns what this filer's store has at path. Unlike a lookup it
// leaves an expired entry there: the caller does not hold the path, and the
// delete could take what another create has just put in its place.
func (fs *FilerServer) storedEntry(ctx context.Context, path util.FullPath) (*filer.Entry, error) {
	if path == "/" {
		return filer.Root, nil
	}
	entry, err := fs.filer.Store.FindEntry(ctx, path)
	if err != nil {
		return nil, err
	}
	if expiresAt, ok := entry.ExpiresAt(); ok && expiresAt.Before(time.Now()) {
		return nil, filer_pb.ErrNotFound
	}
	return entry, nil
}

// lacksEntry reports whether this filer's store has nothing at path.
func (fs *FilerServer) lacksEntry(ctx context.Context, path util.FullPath) bool {
	_, err := fs.storedEntry(ctx, path)
	return errors.Is(err, filer_pb.ErrNotFound)
}

// forwardedWriteTsNs is the owner's log position a forwarded write's answer
// reflects: its event, or the fence of a write that logged none.
func forwardedWriteTsNs(event *filer_pb.SubscribeMetadataResponse, logTsNs int64) int64 {
	return max(event.GetTsNs(), logTsNs)
}

// forwardToWriteOwner sends the request to key's write owner so a single filer's
// per-path lock arbitrates every writer of that key. handled=false means this
// filer is the owner and the caller should apply the request locally.
//
// An unreachable owner fails the request; it is never re-sent to another filer.
// gRPC reports a response lost in transit as Unavailable, indistinguishable from
// one the owner never saw, so a retry elsewhere could re-apply what the owner
// already committed — and an owner unreachable from here may be partitioned
// rather than down, still serving the key to everyone else. The ring hands the
// key on when the cooling-off window closes, so the outage is bounded.
//
// Until a connection to the owner is up nothing was sent, and the request goes
// to whomever the ring names by then rather than wait for a filer that has left
// (callWriteOwner).
//
// An owner that refuses the forward as not its own applied nothing: the two
// rings disagree. They converge once a ring update reaches the lagging filer or
// a cooling-off window closes, so the forward is re-routed by this filer's ring
// until shortly after its latest window ends, then the refusal surfaces. It
// also surfaces once this filer's ring names itself: a caller may have checked
// the entry before routing, and that check is stale after the wait. An owner
// that does not know this filer yet (unknownToOwner) counts as one that refuses.
func (fs *FilerServer) forwardToWriteOwner(ctx context.Context, key string, send func(owner pb.ServerAddress) error) (handled bool, err error) {
	var firstRefusal time.Time
	for wait := notWriteOwnerRetryWait; ; wait = min(2*wait, 10*notWriteOwnerRetryWait) {
		owner := fs.writeOwner(key)
		if owner == "" {
			return err != nil, err
		}
		if err = send(owner); err == nil {
			return true, nil
		}
		glog.V(1).InfofCtx(ctx, "route %s to owner %s: %v", key, owner, err)
		if errors.Is(err, errOwnerNotReached) {
			// surfaces if this filer is the owner now: the caller's checks are as
			// stale as after a refusal
			err = notWriteOwnerError(key, fs.option.Host)
			continue
		}
		if unknownToOwner(err) {
			err = notWriteOwnerError(key, owner)
		}
		if !filer_pb.IsNotWriteOwner(err) {
			return true, err
		}
		if firstRefusal.IsZero() {
			firstRefusal = time.Now()
		}
		deadline := firstRefusal.Add(notWriteOwnerRetrySlack)
		if end := fs.filer.Dlm.LockRing.PriorOwnerWindowEnd().Add(notWriteOwnerRetrySlack); end.After(deadline) {
			deadline = end
		}
		if limit := firstRefusal.Add(notWriteOwnerRetryLimit); deadline.After(limit) {
			deadline = limit
		}
		if time.Now().Add(wait).After(deadline) {
			return true, err
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return true, err
		case <-timer.C:
		}
	}
}

// errOwnerNotReached ends a forward that was not sent: the ring named another
// filer before there was a connection to the owner.
var errOwnerNotReached = errors.New("the write owner changed before it was reached")

// callWriteOwner is pb.WithFilerClient for a call that forwardToWriteOwner makes
// to owner. gRPC tries for 20 seconds to connect to a filer whose host is gone.
// This stops with errOwnerNotReached once key has another write owner, or if the
// connection is closed for the failure of another call.
func (fs *FilerServer) callWriteOwner(ctx context.Context, streamingMode bool, key string, owner pb.ServerAddress, fn func(client filer_pb.SeaweedFilerClient) error) error {
	return pb.WithGrpcClient(context.Background(), streamingMode, 0, func(conn *grpc.ClientConn) error {
		if !pb.AwaitGrpcConnection(ctx, conn, func() bool { return fs.writeOwner(key) == owner }) {
			return errOwnerNotReached
		}
		return fn(filer_pb.NewSeaweedFilerClient(security.WithFilerClientAuth(conn, nil)))
	}, owner.ToGrpcAddress(), false, fs.grpcDialOption)
}

// moveCreate marks req as passed on to owner. An owner that is not known to look
// for the directory of a create is to check the parents, whatever the client
// asked for: the client goes by what another filer told it.
func (fs *FilerServer) moveCreate(req *filer_pb.CreateEntryRequest, owner pb.ServerAddress) {
	req.IsMoved = true
	if ma := fs.filer.MetaAggregator; ma == nil || !ma.PeerHasCapability(owner, filer_pb.CapabilityCreateChecksDirectory) {
		req.SkipCheckParentDirectory = false
	}
}

var (
	notWriteOwnerRetryWait  = 50 * time.Millisecond
	notWriteOwnerRetrySlack = time.Second
	notWriteOwnerRetryLimit = 15 * time.Second
)

// entryRouteKey is the ring key for an entry's writes. It shares the S3
// gateway's namespace so an object's ObjectTransaction and its CreateEntry
// resolve to the same owner, and land on that filer's one per-path lock.
func entryRouteKey(fullpath util.FullPath) string {
	return s3_constants.ObjectWriteRouteKeyPrefix + string(fullpath)
}

// movedFromPeer reports whether an is_moved marker arrived on a connection
// from a ring member, i.e. it marks a genuine forwarded hop.
func (fs *FilerServer) movedFromPeer(ctx context.Context, isMoved bool) bool {
	if !isMoved || fs.filer.Dlm == nil {
		return false
	}
	p, ok := peer.FromContext(ctx)
	if !ok {
		return false
	}
	peerHost, _, err := net.SplitHostPort(p.Addr.String())
	if err != nil {
		return false
	}
	peerIP := net.ParseIP(peerHost)
	if peerIP == nil {
		return false
	}
	for _, ip := range fs.ringMemberIPs(ctx) {
		if ip.Equal(peerIP) {
			return true
		}
	}
	return false
}

// ringPeerIPs caches resolved member addresses of one ring membership. A
// member's hostname may re-resolve under the same ring address, so the cache
// expires rather than trusting the resolution forever.
type ringPeerIPs struct {
	members string
	ips     []net.IP
	expires time.Time
}

const ringPeerIPTTL = 5 * time.Minute

// ringMemberIPs returns the ring members' addresses as IPs. Members can
// advertise hostnames, so resolution is cached per membership to keep DNS off
// each forwarded request; a failed lookup is not cached, so a DNS blip does
// not keep rejecting genuine forwards until the next ring change.
func (fs *FilerServer) ringMemberIPs(ctx context.Context) []net.IP {
	members := fs.filer.Dlm.LockRing.GetSnapshot()
	var sb strings.Builder
	for _, member := range members {
		sb.WriteString(string(member))
		sb.WriteByte(' ')
	}
	key := sb.String()
	if cached := fs.ringPeerIPs.Load(); cached != nil && cached.members == key && time.Now().Before(cached.expires) {
		return cached.ips
	}
	resolved, _, _ := fs.ringResolveGroup.Do(key, func() (any, error) {
		if cached := fs.ringPeerIPs.Load(); cached != nil && cached.members == key && time.Now().Before(cached.expires) {
			return cached.ips, nil
		}
		// Shared by every caller waiting on this key: the lookups outlive the
		// first request's cancellation, and run in parallel so one slow member
		// cannot starve the rest of the shared deadline.
		var ips []net.IP
		var hosts []string
		for _, member := range members {
			host, _, err := net.SplitHostPort(string(member))
			if err != nil {
				continue
			}
			if ip := net.ParseIP(host); ip != nil {
				ips = append(ips, ip)
				continue
			}
			hosts = append(hosts, host)
		}
		var wg sync.WaitGroup
		var mu sync.Mutex
		failed := false
		for _, host := range hosts {
			wg.Add(1)
			go func(host string) {
				defer wg.Done()
				lookupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
				defer cancel()
				found, err := net.DefaultResolver.LookupIP(lookupCtx, "ip", host)
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					failed = true
					return
				}
				ips = append(ips, found...)
			}(host)
		}
		wg.Wait()
		if !failed {
			fs.ringPeerIPs.Store(&ringPeerIPs{members: key, ips: ips, expires: time.Now().Add(ringPeerIPTTL)})
		}
		return ips, nil
	})
	return resolved.([]net.IP)
}

// checkMovedMarker refuses a request whose is_moved marker did not arrive from
// a ring member while this filer is not the key's owner. The marker is
// caller-controlled: applying it would evaluate a conditional mutation under a
// non-owner's lock, and re-forwarding a claimed hop can cycle while rings
// disagree — so an unverifiable marker on a non-owner is refused instead.
// PermissionDenied keeps the refusal distinct from a write condition's
// FailedPrecondition, which callers use to detect a stale stamp.
// owner=="" means this filer is the serialization point and the request can
// be applied locally.
func (fs *FilerServer) checkMovedMarker(ctx context.Context, isMoved bool, owner pb.ServerAddress) error {
	if !isMoved || owner == "" || owner == fs.option.Host || fs.movedFromPeer(ctx, isMoved) {
		return nil
	}
	return status.Errorf(codes.PermissionDenied, movedMarkerRefusal+"; the key's owner is %s", owner)
}

// movedMarkerRefusal starts the message of checkMovedMarker's refusal.
const movedMarkerRefusal = "is_moved not sent by a ring member"

// unknownToOwner reports whether err is checkMovedMarker's refusal of a request
// that this filer passed on: the owner does not have this filer in its ring. One
// that starts while the filers move to a new master has an incomplete ring for a
// second or two. The owner takes the marker for a client's then, but the client
// did not set it, so the refusal is no verdict on its request.
func unknownToOwner(err error) bool {
	st, ok := util.ServerStatus(err)
	return ok && st.Code() == codes.PermissionDenied && strings.HasPrefix(st.Message(), movedMarkerRefusal)
}

// checkForwardedWrite admits a routed write that arrived with is_moved only on
// the key's write owner in this filer's own ring. While two rings disagree, a
// forward applied here would be checked under a second filer's lock, and
// re-forwarding it could cycle, so it is refused. The refusal is Unavailable
// with a NOT_WRITE_OWNER reason, telling the sender nothing was applied.
func (fs *FilerServer) checkForwardedWrite(ctx context.Context, key string) error {
	owner := fs.writeOwner(key)
	if err := fs.checkMovedMarker(ctx, true, owner); err != nil {
		return err
	}
	if owner == "" {
		return nil
	}
	return notWriteOwnerError(key, owner)
}

func notWriteOwnerError(key string, owner pb.ServerAddress) error {
	st := status.Newf(codes.Unavailable, filer_pb.NotWriteOwnerMessage+"%s: %s is", key, owner)
	withReason, err := st.WithDetails(&errdetails.ErrorInfo{Reason: filer_pb.NotWriteOwnerReason, Domain: "seaweedfs"})
	if err != nil {
		return st.Err()
	}
	return withReason.Err()
}
