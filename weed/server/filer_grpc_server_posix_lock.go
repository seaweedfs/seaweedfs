package weed_server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer/posixlock"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// posixLockSessionTTL is how long a mount's lease survives without a
	// keepalive before its locks are reaped; posixLockSweepInterval is how often
	// each filer checks. The mount renews well within the TTL.
	posixLockSessionTTL    = 15 * time.Second
	posixLockSweepInterval = 5 * time.Second
	// posixCoolingProbeTimeout bounds the dual-read probe to the prior owner so a
	// slow peer can't stall a non-blocking lock call during the cooling window.
	posixCoolingProbeTimeout = 2 * time.Second
	// posixLockWarmup is how long after a (re)start the owner defers would-be
	// grants while mounts re-assert their held locks, so it does not double-grant
	// a lock its fresh, still-empty state has not yet rebuilt. Must exceed the
	// mount keepalive interval and stay below the TTL.
	posixLockWarmup = 10 * time.Second
)

// startPosixLockSweeper periodically reaps the locks of leased sessions (mounts)
// that stopped sending keepalives. Sessions that never renew are never reaped, so
// this is inert until mounts run with -posixLock.
func (fs *FilerServer) startPosixLockSweeper() {
	fs.posixLockReadyAt.Store(time.Now().UnixNano())
	fs.posixLockSweeperStop = make(chan struct{})
	go func() {
		ticker := time.NewTicker(posixLockSweepInterval)
		defer ticker.Stop()
		for {
			select {
			case <-fs.posixLockSweeperStop:
				return
			case <-ticker.C:
				if reaped := fs.posixLocks.ReapExpired(posixLockSessionTTL); len(reaped) > 0 {
					glog.V(2).Infof("posix lock: reaped %d expired session(s): %v", len(reaped), reaped)
				}
			}
		}
	}()
}

// PosixLock applies one advisory lock operation against the in-memory lock table
// of the inode's owner filer. The owner is resolved from req.Key on the same
// ring the gateway and DLM use; a non-owner filer forwards the request one hop
// (is_moved bounds it), so the owner's table stays the single authority even when
// the caller's ring view is stale. Blocking (SetLkw) is the caller's job — this
// is strictly non-blocking try/release/query.
func (fs *FilerServer) PosixLock(ctx context.Context, req *filer_pb.PosixLockRequest) (*filer_pb.PosixLockResponse, error) {
	if req.Key == "" {
		return &filer_pb.PosixLockResponse{}, fmt.Errorf("key is required")
	}
	if req.Lock == nil {
		return &filer_pb.PosixLockResponse{}, fmt.Errorf("lock is required")
	}

	if fs.filer.Dlm != nil {
		if owner := fs.filer.Dlm.LockRing.GetPrimary(req.Key); owner != "" && owner != fs.option.Host {
			if err := fs.checkMovedMarker(ctx, req.IsMoved, owner); err != nil {
				return &filer_pb.PosixLockResponse{}, err
			}
			if req.IsMoved && scopeKeepOnly(ctx) {
				// Only the owner's table decides a scoped lock. A moved
				// marker here comes from a ring that disagrees with this
				// one, or from a client at a ring member's address; granting
				// it from this table could overlap the owner's locks. The
				// sender retries once the rings agree.
				return &filer_pb.PosixLockResponse{}, filer_pb.LockUnsettledError("posix lock %s: not the owner, %s is", req.Key, owner)
			}
			if !req.IsMoved {
				forwarded := &filer_pb.PosixLockRequest{
					Key:         req.Key,
					IsMoved:     true,
					Op:          req.Op,
					Lock:        req.Lock,
					Locks:       req.Locks,
					Leased:      req.Leased,
					Round:       req.Round,
					ChangedTsNs: req.ChangedTsNs,
				}
				glog.V(4).InfofCtx(ctx, "PosixLock %s op=%v: forwarding to owner %s", req.Key, req.Op, owner)
				var resp *filer_pb.PosixLockResponse
				err := pb.WithFilerClient(false, 0, owner, fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
					var e error
					resp, e = client.PosixLock(fs.withCallerAuthContext(ctx), forwarded)
					return e
				})
				if unknownToOwner(err) {
					err = filer_pb.LockUnsettledError("posix lock %s: its owner %s does not know this filer yet", req.Key, owner)
				}
				if err != nil {
					return &filer_pb.PosixLockResponse{}, err
				}
				return resp, nil
			}
		}
	}

	principal, lease := posixLockAuthority(ctx)
	if principal != "" {
		if err := checkScopedPosixLockRanges(req); err != nil {
			return &filer_pb.PosixLockResponse{}, err
		}
	}
	if principal == "" && req.Leased {
		lease = posixlock.Lease{TTL: posixLockSessionTTL, Round: req.Round}
	}
	lk := posixRangeFromPb(req.Lock)
	lk.Principal = principal
	session := lk.Session()

	if req.Leased && callerGaveUp(ctx) {
		return &filer_pb.PosixLockResponse{}, status.Errorf(codes.DeadlineExceeded, "posix lock %s: %v came too late", req.Key, req.Op)
	}

	// Before the lock is free: its next holder asks for the change.
	if req.ChangedTsNs > 0 {
		fs.posixLocks.NoteChange(req.Key, session, req.ChangedTsNs)
	}

	resp := &filer_pb.PosixLockResponse{}
	switch req.Op {
	case filer_pb.PosixLockOp_TRY_LOCK:
		// A fresh owner's state may be incomplete (post-restart warm-up, or a ring
		// change whose previous owner can't be reached): report a known conflict,
		// else defer the grant so the client retries rather than risk a
		// double-grant. A deferred grant becomes EAGAIN for non-blocking SetLk and
		// a retry for the blocking SetLkw poll — never a spurious grant.
		if !req.CoolingProbe {
			if c, deferGrant := fs.posixCoolingOrWarmup(ctx, req.Key, lk); c != nil {
				resp.HasConflict = true
				resp.Conflict = c
				break
			} else if deferGrant {
				break
			}
		}
		if c, granted, err := fs.posixLocks.TryLock(req.Key, lk, lease); err != nil {
			// The token expired while the request waited: a grant would end at once.
			return &filer_pb.PosixLockResponse{}, status.Error(codes.Unauthenticated, err.Error())
		} else if granted {
			resp.Granted = true
			resp.AfterTsNs = fs.posixLocks.ChangedByOthers(req.Key, session)
		} else {
			resp.HasConflict = true
			resp.Conflict = posixRangeToPb(c)
		}
	case filer_pb.PosixLockOp_UNLOCK:
		fs.posixLocks.Unlock(req.Key, lk)
	case filer_pb.PosixLockOp_GET_LK:
		// A query is best-effort: report a known conflict but never defer.
		if !req.CoolingProbe {
			if c, _ := fs.posixCoolingOrWarmup(ctx, req.Key, lk); c != nil {
				resp.HasConflict = true
				resp.Conflict = c
				break
			}
		}
		if c, found := fs.posixLocks.GetLk(req.Key, lk); found {
			resp.HasConflict = true
			resp.Conflict = posixRangeToPb(c)
		}
	case filer_pb.PosixLockOp_RELEASE_POSIX_OWNER:
		fs.posixLocks.ReleasePosixOwner(req.Key, session, lk.Owner)
	case filer_pb.PosixLockOp_RELEASE_FLOCK_OWNER:
		fs.posixLocks.ReleaseFlockOwner(req.Key, session, lk.Owner)
	case filer_pb.PosixLockOp_KEEP_ALIVE:
		// A re-assertion carries the mount's held locks on this key so the owner
		// can rebuild its in-memory state after an ownership change or restart; a
		// bare keepalive just renews the lease. A lock another session now holds
		// is reported back as a conflict, so the mount learns it lost it.
		if len(req.Locks) > 0 {
			held := make([]posixlock.Range, 0, len(req.Locks))
			for _, l := range req.Locks {
				held = append(held, posixRangeFromPb(l))
			}
			if conflicts := fs.posixLocks.Reassert(req.Key, session, held, lease); len(conflicts) > 0 {
				glog.Warningf("posix reassert %s sid %d: %d lock(s) lost to another session", req.Key, lk.Sid, len(conflicts))
				resp.HasConflict = true
				resp.Conflict = posixRangeToPb(conflicts[0])
			}
		} else {
			fs.posixLocks.Renew(req.Key, session, lease)
		}
	default:
		return &filer_pb.PosixLockResponse{}, fmt.Errorf("unknown posix lock op %v", req.Op)
	}
	return resp, nil
}

// callerGaveUp reports whether the caller of ctx does not wait for the answer any
// more. A mount with leases tries an unlock again then, and may have got a new lock
// in the meantime, which the late call would take away.
func callerGaveUp(ctx context.Context) bool {
	deadline, limited := ctx.Deadline()
	return ctx.Err() != nil || limited && !time.Now().Before(deadline)
}

// posixLockAuthority derives who a PosixLock request acts for. A request the
// scope interceptor admitted for a scoped token acts for that token's verified
// id (jti): it controls only the locks it took, whatever sid or owner it names,
// and each of its leases ends no later than the token's expiry plus the
// verifier's clock leeway. Its leases are held under a fingerprint of its
// grants, so one keepalive renews every lock the session took under the same
// grants, but not those a token reusing the id took under other grants. Any other
// request, tokenless or carrying an unscoped token, acts in the unscoped
// namespace, which never matches a scoped lock.
func posixLockAuthority(ctx context.Context) (principal string, lease posixlock.Lease) {
	authority, _ := ctx.Value(scopeWriteAuthorityKey{}).(*scopeWriteAuthority)
	if authority == nil || authority.sc == nil {
		return "", posixlock.Lease{}
	}
	sc := authority.sc
	return sc.id, posixlock.Lease{TTL: posixLockSessionTTL, NotAfter: sc.exp.Add(sc.leeway), Grant: scopeGrantFingerprint(sc.grants)}
}

// scopeGrantFingerprint digests a token's verified grants, independent of
// their order or repetition. Tokens with equal fingerprints may lock exactly
// the same keys, which is what lets a keepalive under one renew the locks
// taken under the other.
func scopeGrantFingerprint(grants []scopeGrant) string {
	entries := make([]string, 0, len(grants))
	for _, g := range grants {
		// Quoting keeps every entry on one line, so the joined list is unambiguous.
		entries = append(entries, strconv.FormatBool(g.readWrite)+" "+strconv.Quote(g.path))
	}
	slices.Sort(entries)
	sum := sha256.Sum256([]byte(strings.Join(slices.Compact(entries), "\n")))
	return hex.EncodeToString(sum[:])
}

// checkScopedPosixLockRanges refuses a scoped request whose lock, or any
// re-asserted lock, is not a well-formed read or write range, before any state
// changes.
func checkScopedPosixLockRanges(req *filer_pb.PosixLockRequest) error {
	valid := func(l *filer_pb.PosixLockRange) bool {
		return (l.GetType() == posixlock.Read || l.GetType() == posixlock.Write) && l.GetStart() <= l.GetEnd()
	}
	if req.Op == filer_pb.PosixLockOp_TRY_LOCK && !valid(req.Lock) {
		return status.Error(codes.InvalidArgument, "malformed lock range")
	}
	if req.Op == filer_pb.PosixLockOp_KEEP_ALIVE {
		for _, l := range req.Locks {
			if !valid(l) {
				return status.Error(codes.InvalidArgument, "malformed re-asserted lock range")
			}
		}
	}
	return nil
}

// posixWarmingUp reports whether this filer is still within posixLockWarmup of
// when it began serving POSIX locks. The zero readyAt (e.g. in tests) is never
// warming up.
func (fs *FilerServer) posixWarmingUp() bool {
	readyAt := fs.posixLockReadyAt.Load()
	return readyAt != 0 && time.Since(time.Unix(0, readyAt)) < posixLockWarmup
}

// posixCoolingOrWarmup decides whether a fresh owner can trust its local state
// for key before granting. It returns a known blocking lock (conflict != nil),
// or asks the caller to defer the grant (deferGrant) when the state may be
// incomplete and no conflict can be confirmed. It returns (nil, false) when the
// owner is authoritative and should consult its local table.
//
//   - Warm-up: just after a (re)start the owner is still rebuilding from
//     re-assertions, so only a locally-visible conflict is trustworthy; a
//     would-be grant is deferred.
//   - Ring change (cooling window): the previous owner may still hold a lock this
//     owner hasn't rebuilt. Ask it (marked cooling_probe so it answers locally
//     without recursing), under a short deadline so a slow peer can't stall the
//     non-blocking lock path. If it is unreachable — typically because it
//     crashed, which caused the change — we cannot confirm, so we defer rather
//     than risk a double-grant; re-assertion rebuilds this owner before the
//     window ends.
func (fs *FilerServer) posixCoolingOrWarmup(ctx context.Context, key string, lk posixlock.Range) (conflict *filer_pb.PosixLockRange, deferGrant bool) {
	if fs.posixWarmingUp() {
		if c, found := fs.posixLocks.GetLk(key, lk); found {
			return posixRangeToPb(c), false
		}
		return nil, true
	}
	if fs.filer.Dlm == nil {
		return nil, false
	}
	prior := fs.filer.Dlm.LockRing.PriorOwner(key)
	if prior == "" || prior == fs.option.Host {
		return nil, false
	}
	probeCtx, cancel := context.WithTimeout(ctx, posixCoolingProbeTimeout)
	defer cancel()
	var resp *filer_pb.PosixLockResponse
	err := pb.WithFilerClient(false, 0, prior, fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
		var e error
		resp, e = client.PosixLock(fs.peerContext(probeCtx), &filer_pb.PosixLockRequest{
			Key:          key,
			IsMoved:      true,
			CoolingProbe: true,
			Op:           filer_pb.PosixLockOp_GET_LK,
			Lock:         posixRangeToPb(lk),
		})
		return e
	})
	if err != nil {
		// Cannot confirm — defer rather than risk a double-grant (the prior owner
		// likely crashed; re-assertion rebuilds this owner before the window ends).
		glog.V(2).InfofCtx(ctx, "posix cooling probe %s -> %s: %v (deferring)", key, prior, err)
		return nil, true
	}
	if resp.GetHasConflict() {
		return resp.GetConflict(), false
	}
	return nil, false
}

func posixRangeFromPb(l *filer_pb.PosixLockRange) posixlock.Range {
	return posixlock.Range{
		Start:   l.GetStart(),
		End:     l.GetEnd(),
		Type:    l.GetType(),
		Sid:     l.GetSid(),
		Owner:   l.GetOwner(),
		Pid:     l.GetPid(),
		IsFlock: l.GetIsFlock(),
	}
}

func posixRangeToPb(r posixlock.Range) *filer_pb.PosixLockRange {
	return &filer_pb.PosixLockRange{
		Start:   r.Start,
		End:     r.End,
		Type:    r.Type,
		Sid:     r.Sid,
		Owner:   r.Owner,
		Pid:     r.Pid,
		IsFlock: r.IsFlock,
	}
}
