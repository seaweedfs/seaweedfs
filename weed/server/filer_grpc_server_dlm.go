package weed_server

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster/lock_manager"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// DistributedLock is a grpc handler to handle FilerServer's LockRequest
func (fs *FilerServer) DistributedLock(ctx context.Context, req *filer_pb.LockRequest) (resp *filer_pb.LockResponse, err error) {

	glog.V(4).Infof("FILER LOCK: Received DistributedLock request - name=%s owner=%s renewToken=%s secondsToLock=%d isMoved=%v",
		req.Name, req.Owner, req.RenewToken, req.SecondsToLock, req.IsMoved)

	resp = &filer_pb.LockResponse{}

	var movedTo pb.ServerAddress
	var generation int64
	resp.LockOwner, resp.RenewToken, generation, movedTo, err = fs.filer.Dlm.LockWaiting(ctx, req.Name,
		time.Duration(req.SecondsToLock)*time.Second, req.RenewToken, req.Owner, time.Duration(req.WaitMs)*time.Millisecond)
	resp.Generation = generation
	glog.V(4).Infof("FILER LOCK: LockWithTimeout result - name=%s lockOwner=%s renewToken=%s movedTo=%s err=%v",
		req.Name, resp.LockOwner, resp.RenewToken, movedTo, err)
	glog.V(4).Infof("lock %s %v %v %v, isMoved=%v %v", req.Name, req.SecondsToLock, req.RenewToken, req.Owner, req.IsMoved, movedTo)
	if mErr := fs.checkMovedMarker(ctx, req.IsMoved, movedTo); mErr != nil {
		err = mErr
	} else if !req.IsMoved && movedTo != "" && movedTo != fs.option.Host {
		glog.V(3).Infof("FILER LOCK: Forwarding to correct filer - from=%s to=%s", fs.option.Host, movedTo)
		err = pb.WithFilerClient(false, 0, movedTo, fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
			forwardCtx := fs.withCallerAuthContext(ctx)
			secondResp, err := client.DistributedLock(forwardCtx, &filer_pb.LockRequest{
				Name:          req.Name,
				SecondsToLock: req.SecondsToLock,
				RenewToken:    req.RenewToken,
				IsMoved:       true,
				Owner:         req.Owner,
				WaitMs:        req.WaitMs,
			})
			if err == nil {
				resp.RenewToken = secondResp.RenewToken
				resp.LockOwner = secondResp.LockOwner
				resp.Error = secondResp.Error
				resp.Generation = secondResp.Generation
				if forwardedLockAcquired(secondResp) {
					glog.V(3).Infof("FILER LOCK: Forwarded lock acquired - name=%s renewToken=%s", req.Name, resp.RenewToken)
				}
			} else {
				glog.V(0).Infof("FILER LOCK: Forward failed - name=%s err=%v", req.Name, err)
			}
			return err
		})
		if err != nil {
			// Not a verdict: the filer that comes next on the ring has a copy of the lease.
			resp.RenewToken = req.RenewToken
		}
	}

	if err != nil {
		resp.Error = fmt.Sprintf("%v", err)
		if errors.Is(err, lock_manager.LockHandoffPending) {
			// Not a verdict: the holder keeps its token to renew at the new primary.
			resp.RenewToken = req.RenewToken
		}
		if !strings.Contains(resp.Error, "lock already owned") {
			glog.V(0).Infof("FILER LOCK: Error - name=%s error=%s", req.Name, resp.Error)
		}
	}
	if movedTo != "" {
		resp.LockHostMovedTo = string(movedTo)
	}

	glog.V(4).Infof("FILER LOCK: Returning response - name=%s renewToken=%s lockOwner=%s error=%s movedTo=%s",
		req.Name, resp.RenewToken, resp.LockOwner, resp.Error, resp.LockHostMovedTo)

	return resp, nil
}

func forwardedLockAcquired(resp *filer_pb.LockResponse) bool {
	return resp != nil && resp.Error == "" && resp.RenewToken != ""
}

// Unlock is a grpc handler to handle FilerServer's UnlockRequest
func (fs *FilerServer) DistributedUnlock(ctx context.Context, req *filer_pb.UnlockRequest) (resp *filer_pb.UnlockResponse, err error) {

	resp = &filer_pb.UnlockResponse{}

	var movedTo pb.ServerAddress
	movedTo, err = fs.filer.Dlm.Unlock(req.Name, req.RenewToken)

	if mErr := fs.checkMovedMarker(ctx, req.IsMoved, movedTo); mErr != nil {
		err = mErr
	} else if !req.IsMoved && movedTo != "" {
		err = pb.WithFilerClient(false, 0, movedTo, fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
			forwardCtx := fs.withCallerAuthContext(ctx)
			secondResp, err := client.DistributedUnlock(forwardCtx, &filer_pb.UnlockRequest{
				Name:       req.Name,
				RenewToken: req.RenewToken,
				IsMoved:    true,
			})
			if err != nil {
				return err
			}
			resp.Error = secondResp.Error
			return nil
		})
	}

	if err != nil {
		resp.Error = fmt.Sprintf("%v", err)
	}
	if movedTo != "" {
		resp.MovedTo = string(movedTo)
	}

	return resp, nil

}

func (fs *FilerServer) FindLockOwner(ctx context.Context, req *filer_pb.FindLockOwnerRequest) (*filer_pb.FindLockOwnerResponse, error) {
	owner, movedTo, err := fs.filer.Dlm.FindLockOwner(req.Name)
	if mErr := fs.checkMovedMarker(ctx, req.IsMoved, movedTo); mErr != nil {
		return nil, mErr
	}
	if !req.IsMoved && movedTo != "" {
		err = pb.WithFilerClient(false, 0, movedTo, fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
			secondResp, err := client.FindLockOwner(fs.withCallerAuthContext(ctx), &filer_pb.FindLockOwnerRequest{
				Name:    req.Name,
				IsMoved: true,
			})
			if err != nil {
				return err
			}
			owner = secondResp.Owner
			return nil
		})
		if err != nil {
			return nil, err
		}
	}

	if owner == "" {
		glog.V(0).Infof("find lock %s moved to %v: %v", req.Name, movedTo, err)
		return nil, status.Error(codes.NotFound, fmt.Sprintf("lock %s not found", req.Name))
	}
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	return &filer_pb.FindLockOwnerResponse{
		Owner: owner,
	}, nil
}

// TransferLocks is a grpc handler to handle FilerServer's TransferLocksRequest.
// Preserves generation/seq and re-replicates to this node's backup.
func (fs *FilerServer) TransferLocks(ctx context.Context, req *filer_pb.TransferLocksRequest) (*filer_pb.TransferLocksResponse, error) {

	for _, lock := range req.Locks {
		fs.filer.Dlm.InsertLock(lock.Name, lock.ExpiredAtNs, lock.RenewToken, lock.PrevRenewToken, lock.Owner, lock.Generation, lock.Seq)
	}

	return &filer_pb.TransferLocksResponse{}, nil

}

// ReplicateLock handles lock replication from a primary to this backup node.
// Uses seq for causal ordering — rejects stale mutations.
func (fs *FilerServer) ReplicateLock(ctx context.Context, req *filer_pb.ReplicateLockRequest) (*filer_pb.ReplicateLockResponse, error) {
	if req.IsUnlock {
		fs.filer.Dlm.RemoveBackupLockIfSeq(req.Name, req.Generation, req.Seq, req.RenewToken, req.ExpiredAtNs)
		glog.V(4).Infof("FILER REPLICATE: removed backup lock %s generation=%d seq=%d", req.Name, req.Generation, req.Seq)
	} else {
		fs.filer.Dlm.InsertBackupLock(req.Name, req.ExpiredAtNs, req.RenewToken, req.PrevRenewToken, req.Owner, req.Generation, req.Seq)
		glog.V(4).Infof("FILER REPLICATE: inserted backup lock %s owner=%s generation=%d seq=%d", req.Name, req.Owner, req.Generation, req.Seq)
	}
	return &filer_pb.ReplicateLockResponse{}, nil
}

// OnDlmChangeSnapshot is called when the lock ring topology changes.
// It handles:
// 1. Promoting backup locks to primary when this node becomes the new primary
// 2. Re-replicating to the new backup
// 3. Transferring locks that no longer belong here
func (fs *FilerServer) OnDlmChangeSnapshot(snapshot []pb.ServerAddress) {
	if slices.Contains(snapshot, fs.option.Host) {
		fs.resetLockRingClock()
	}
	locks := fs.filer.Dlm.AllLocks()
	if len(locks) == 0 {
		return
	}

	for _, lock := range locks {
		primary, _ := fs.filer.Dlm.LockRing.GetPrimaryAndBackup(lock.Key)

		if primary == fs.option.Host {
			if lock.IsBackup {
				// We held this as backup, now we're primary → promote
				fs.filer.Dlm.PromoteLock(lock.Key)
				glog.V(0).Infof("DLM: promoted backup lock %s to primary", lock.Key)
			}
			// Replicate to (possibly new) backup
			fs.filer.Dlm.ReplicateLock(lock)
		} else {
			// AllLocks only identifies candidate keys. Take a fresh snapshot
			// and exclude local mutations until handoff and demotion complete.
			err := fs.filer.Dlm.TransferLockToOwner(lock.Key)
			if err != nil {
				glog.Errorf("DLM: failed to transfer lock %s to %s: %v", lock.Key, primary, err)
			}
		}
	}
}

// SetupDlmReplication sets up the replication callback for the DLM.
// Called during filer server initialization.
func (fs *FilerServer) SetupDlmReplication() {
	fs.dlmHandoffCtx, fs.dlmHandoffCancel = context.WithCancel(context.Background())
	fs.filer.Dlm.RetryTransferFn = fs.retryDlmHandoff
	fs.filer.Dlm.TransferFn = func(server pb.ServerAddress, lock *lock_manager.Lock) error {
		ctx, cancel := context.WithTimeout(fs.dlmHandoffCtx, 5*time.Second)
		defer cancel()
		err := pb.WithFilerClient(false, 0, server, fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
			_, err := client.TransferLocks(fs.peerContext(ctx), &filer_pb.TransferLocksRequest{Locks: []*filer_pb.Lock{{
				Name: lock.Key, RenewToken: lock.Token, PrevRenewToken: lock.PrevToken,
				ExpiredAtNs: lock.ExpiredAtNs, Owner: lock.Owner, Generation: lock.Generation, Seq: lock.Seq,
			}}})
			return err
		})
		return err
	}
	fs.filer.Dlm.ReplicateFn = func(server pb.ServerAddress, key string, expiredAtNs int64, token string, prevToken string, owner string, generation int64, seq int64, isUnlock bool) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		err := pb.WithFilerClient(false, 0, server, fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
			_, err := client.ReplicateLock(fs.peerContext(ctx), &filer_pb.ReplicateLockRequest{
				Name:           key,
				RenewToken:     token,
				PrevRenewToken: prevToken,
				ExpiredAtNs:    expiredAtNs,
				Owner:          owner,
				Generation:     generation,
				Seq:            seq,
				IsUnlock:       isUnlock,
			})
			return err
		})
		if err != nil {
			glog.Warningf("DLM: failed to replicate lock %s to %s: %v", key, server, err)
		}
	}
}

// retryDlmHandoff deduplicates retries per key. A request arriving while a
// worker is completing marks it dirty, so a new failure cannot lose its retry.
func (fs *FilerServer) retryDlmHandoff(key string) {
	fs.dlmHandoffMu.Lock()
	defer fs.dlmHandoffMu.Unlock()
	if fs.dlmHandoffCtx.Err() != nil {
		return
	}
	if fs.dlmHandoffRetries == nil {
		fs.dlmHandoffRetries = make(map[string]bool)
	}
	_, running := fs.dlmHandoffRetries[key]
	fs.dlmHandoffRetries[key] = true
	if running {
		return
	}
	go func() {
		delay := 200 * time.Millisecond
		for {
			select {
			case <-fs.dlmHandoffCtx.Done():
				fs.dlmHandoffMu.Lock()
				delete(fs.dlmHandoffRetries, key)
				fs.dlmHandoffMu.Unlock()
				return
			case <-time.After(delay):
			}
			fs.dlmHandoffMu.Lock()
			fs.dlmHandoffRetries[key] = false
			fs.dlmHandoffMu.Unlock()
			err := fs.filer.Dlm.TransferLockToOwner(key)
			fs.dlmHandoffMu.Lock()
			again := err != nil || fs.dlmHandoffRetries[key]
			if !again {
				delete(fs.dlmHandoffRetries, key)
			}
			fs.dlmHandoffMu.Unlock()
			if !again {
				return
			}
			if err != nil {
				delay = min(2*delay, 5*time.Second)
			}
		}
	}()
}
