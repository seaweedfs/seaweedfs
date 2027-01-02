package weed_server

import (
	"context"
	"errors"
	"fmt"

	"github.com/seaweedfs/seaweedfs/weed/cluster/lock_manager"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// underNamedLock applies a write that names a lock on the lock's primary,
// inside the lock's critical section, so the holder cannot change between
// the check and the store write. apply gets a context naming the lock for
// the lock-required marks (filer.CheckLockMark); paths are the entries the
// write changes. Another filer hands the write to forward once; a forwarded
// write reaching a filer that is not the primary, or one whose token does not
// hold the lock, is refused with ErrLockNotHeld.
func (fs *FilerServer) underNamedLock(ctx context.Context, op, lockName, lockToken string, isMoved bool, paths []util.FullPath, apply func(context.Context) error, forward func(primary pb.ServerAddress) error) error {
	if lockName == "" {
		return lockNotHeld(lockName, errors.New("lock_token without lock_name"))
	}
	if fs.filer.Dlm == nil {
		return lockNotHeld(lockName, lock_manager.NoLockServerError)
	}
	var applyErr error
	movedTo, lockErr := fs.filer.Dlm.WithLock(lockName, lockToken, func() {
		// A handoff moves only lock state, so the write must read the store
		// every other primary of this lock would read.
		if applyErr = fs.checkLockPeersShareStore(); applyErr != nil {
			return
		}
		// Peers compare the default store's signature only.
		for _, p := range paths {
			if !fs.filer.DefaultStoreHolds(p) {
				applyErr = fmt.Errorf("%w: %s is kept in a path-specific store", filer_pb.ErrStoreNotShared, p)
				return
			}
		}
		applyErr = apply(filer.WithHeldLock(ctx, lockName))
	})
	if errors.Is(lockErr, lock_manager.LockHandoffPending) || errors.Is(lockErr, lock_manager.NoLockServerError) {
		// the lease is moving between primaries, or the ring is empty: not a
		// verdict on the token
		return filer_pb.LockUnsettledError("lock %s: %v", lockName, lockErr)
	}
	if lockErr != nil {
		return lockNotHeld(lockName, lockErr)
	}
	if movedTo == "" {
		return applyErr
	}
	for _, p := range paths {
		if fs.bucketOwner(p) != "" {
			return fmt.Errorf("%w: %s has a filer of its own, and lock %s is with %s", filer_pb.ErrStoreNotShared, p, lockName, movedTo)
		}
	}
	if isMoved {
		// the two filers' rings disagree; the sender retries once they agree
		return filer_pb.LockUnsettledError("lock %s: not the lock's primary, %s is", lockName, movedTo)
	}
	if scopeKeepOnly(ctx) {
		return status.Errorf(codes.PermissionDenied, "filer: scoped %s cannot be forwarded to the lock's primary", op)
	}
	glog.V(2).InfofCtx(ctx, "%s %v: forwarding to lock %s primary %s", op, paths, lockName, movedTo)
	return forward(movedTo)
}

func lockNotHeld(lockName string, reason error) error {
	return fmt.Errorf("%w: %s: %v", filer_pb.ErrLockNotHeld, lockName, reason)
}

// checkLockPeersShareStore refuses with ErrStoreNotShared unless the master
// has sent this filer its lock ring and its filer group's members, and the
// metadata aggregator has seen every ring member and every listed filer run
// on this filer's store. A peer not yet connected counts as another store; a
// filer is alone only once the master has said so.
func (fs *FilerServer) checkLockPeersShareStore() error {
	ring := fs.filer.Dlm.LockRing
	if ring.Version() == 0 {
		return fmt.Errorf("%w: no lock ring from the master yet", filer_pb.ErrStoreNotShared)
	}
	ma := fs.filer.MetaAggregator
	if ma == nil {
		return fmt.Errorf("%w: no filer list from the master yet", filer_pb.ErrStoreNotShared)
	}
	// A ring change is not over while its callback waits for this key's
	// gate, so the members come from the hash ring, which has its own lock.
	for _, member := range ring.Ring.GetServers() {
		if !member.Equals(fs.option.Host) && !ma.SharesStore(member) {
			return fmt.Errorf("%w: lock ring peer %s is not known to share this filer's store", filer_pb.ErrStoreNotShared, member)
		}
	}
	if peer := ma.PeerOnOtherStore(); peer != "" {
		return fmt.Errorf("%w: peer filer %s is not known to share this filer's store", filer_pb.ErrStoreNotShared, peer)
	}
	return nil
}

// isLockRefusal reports whether err refuses a write for its lock, and with
// which code.
func isLockRefusal(err error) (filer_pb.FilerError, bool) {
	code := filerErrorCode(err)
	return code, code == filer_pb.FilerError_LOCK_NOT_HELD || code == filer_pb.FilerError_STORE_NOT_SHARED
}

// lockRefusalStatus turns a write refused for its lock into a FailedPrecondition
// status naming the FilerError as its reason, for RPCs whose responses carry no
// error code (see filer_pb.FilerErrorFromStatus). Other errors pass through.
func lockRefusalStatus(err error) error {
	code, refused := isLockRefusal(err)
	if !refused {
		return err
	}
	st := status.New(codes.FailedPrecondition, err.Error())
	if withReason, detailErr := st.WithDetails(&errdetails.ErrorInfo{Reason: code.String(), Domain: "seaweedfs"}); detailErr == nil {
		return withReason.Err()
	}
	return st.Err()
}

func (fs *FilerServer) createEntryUnderLock(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	var resp *filer_pb.CreateEntryResponse
	err := fs.underNamedLock(ctx, "CreateEntry", req.LockName, req.LockToken, req.IsMoved, []util.FullPath{util.NewFullPath(req.Directory, req.GetEntry().GetName())}, func(ctx context.Context) (err error) {
		resp, err = fs.applyCreateEntry(ctx, req, req.OExcl || conditionIsSet(req.Condition))
		return err
	}, func(primary pb.ServerAddress) error {
		fs.moveCreate(req, primary)
		return pb.WithFilerClient(false, 0, primary, fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
			forwarded, e := client.CreateEntry(fs.withCallerAuthContext(ctx), req)
			if e != nil {
				return e
			}
			fs.awaitOwnerEvents(ctx, primary, forwardedWriteTsNs(forwarded.GetMetadataEvent(), forwarded.GetLogTsNs()))
			resp = forwarded
			return nil
		})
	})
	if code, refused := isLockRefusal(err); refused {
		return &filer_pb.CreateEntryResponse{Error: err.Error(), ErrorCode: code}, nil
	}
	if err != nil {
		if resp == nil {
			resp = &filer_pb.CreateEntryResponse{}
		}
		return resp, err
	}
	return resp, nil
}

func (fs *FilerServer) updateEntryUnderLock(ctx context.Context, req *filer_pb.UpdateEntryRequest, fullpath string) (*filer_pb.UpdateEntryResponse, error) {
	var resp *filer_pb.UpdateEntryResponse
	err := fs.underNamedLock(ctx, "UpdateEntry", req.LockName, req.LockToken, req.IsMoved, []util.FullPath{util.FullPath(fullpath)}, func(ctx context.Context) (err error) {
		resp, err = fs.updateEntry(ctx, req, fullpath, func(ctx context.Context, fullpath string, existing *filer.Entry, entry *filer_pb.Entry) (chunks, garbage []*filer_pb.FileChunk, err error) {
			return fs.cleanupChunks(ctx, fullpath, existing, existing, entry, "")
		})
		return err
	}, func(primary pb.ServerAddress) error {
		req.IsMoved = true
		return pb.WithFilerClient(false, 0, primary, fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
			forwarded, e := client.UpdateEntry(fs.withCallerAuthContext(ctx), req)
			if e != nil {
				return e
			}
			fs.awaitOwnerEvents(ctx, primary, forwardedWriteTsNs(forwarded.GetMetadataEvent(), forwarded.GetLogTsNs()))
			resp = forwarded
			return nil
		})
	})
	if err != nil {
		return &filer_pb.UpdateEntryResponse{}, lockRefusalStatus(err)
	}
	return resp, nil
}

func (fs *FilerServer) deleteEntryUnderLock(ctx context.Context, req *filer_pb.DeleteEntryRequest, fullpath util.FullPath) (*filer_pb.DeleteEntryResponse, error) {
	var resp *filer_pb.DeleteEntryResponse
	err := fs.underNamedLock(ctx, "DeleteEntry", req.LockName, req.LockToken, req.IsMoved, []util.FullPath{fullpath}, func(ctx context.Context) (err error) {
		resp, err = fs.applyDeleteEntry(ctx, req, fullpath)
		return err
	}, func(primary pb.ServerAddress) error {
		req.IsMoved = true
		return pb.WithFilerClient(false, 0, primary, fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
			forwarded, e := client.DeleteEntry(fs.withCallerAuthContext(ctx), req)
			if e != nil {
				return e
			}
			fs.awaitOwnerEvents(ctx, primary, forwardedWriteTsNs(forwarded.GetMetadataEvent(), 0))
			resp = forwarded
			return nil
		})
	})
	if err != nil {
		return &filer_pb.DeleteEntryResponse{}, lockRefusalStatus(err)
	}
	return resp, nil
}

func (fs *FilerServer) atomicRenameEntryUnderLock(ctx context.Context, req *filer_pb.AtomicRenameEntryRequest, oldPath, newPath util.FullPath) (*filer_pb.AtomicRenameEntryResponse, error) {
	var resp *filer_pb.AtomicRenameEntryResponse
	err := fs.underNamedLock(ctx, "AtomicRenameEntry", req.LockName, req.LockToken, req.IsMoved, []util.FullPath{oldPath, newPath}, func(ctx context.Context) (err error) {
		resp, err = fs.atomicRenameEntry(ctx, req, false, nil)
		return err
	}, func(primary pb.ServerAddress) error {
		req.IsMoved = true
		return pb.WithFilerClient(false, 0, primary, fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
			forwarded, e := client.AtomicRenameEntry(fs.withCallerAuthContext(ctx), req)
			if e != nil {
				return e
			}
			fs.awaitOwnerEvents(ctx, primary, forwarded.TsNs)
			resp = &filer_pb.AtomicRenameEntryResponse{}
			return nil
		})
	})
	if err != nil {
		return nil, lockRefusalStatus(err)
	}
	return resp, nil
}

func (fs *FilerServer) streamRenameEntryUnderLock(req *filer_pb.StreamRenameEntryRequest, stream filer_pb.SeaweedFiler_StreamRenameEntryServer, oldPath, newPath util.FullPath) error {
	ctx := stream.Context()
	err := fs.underNamedLock(ctx, "StreamRenameEntry", req.LockName, req.LockToken, req.IsMoved, []util.FullPath{oldPath, newPath}, func(ctx context.Context) error {
		return fs.streamRenameEntry(ctx, req, stream, false)
	}, func(primary pb.ServerAddress) error {
		return pb.WithFilerClient(true, 0, primary, fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
			return fs.relayStreamRenameEntry(ctx, req, stream, primary, client)
		})
	})
	return lockRefusalStatus(err)
}
