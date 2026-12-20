package weed_server

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/stats"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/server/constants"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func (vs *VolumeServer) GetMaster(ctx context.Context) pb.ServerAddress {
	return vs.getCurrentMaster()
}

// lookupRaftLeaderMaster resolves the raft leader for topology mutations via
// GetMasterConfiguration on configured peers. It does not update currentMaster;
// the heartbeat loop owns that field and reconnects when the stream reports a
// different leader than the connected peer.
func (vs *VolumeServer) lookupRaftLeaderMaster(ctx context.Context) (pb.ServerAddress, error) {
	return vs.lookupRaftLeaderMasterAmong(ctx, vs.SeedMasterNodes)
}

func (vs *VolumeServer) lookupRaftLeaderMasterAmong(ctx context.Context, masters []pb.ServerAddress) (pb.ServerAddress, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	leader, err := operation.LookupRaftLeaderMaster(ctx, masters, vs.grpcDialOption)
	if err != nil {
		if isContextDoneErr(err) {
			glog.V(1).Infof("volume server %s:%d: raft leader lookup: %v", vs.store.Ip, vs.store.Port, err)
		} else {
			glog.V(0).Infof("volume server %s:%d: raft leader lookup: %v", vs.store.Ip, vs.store.Port, err)
		}
		return "", err
	}
	current := vs.getCurrentMaster()
	if !leader.Equals(current) {
		glog.V(1).Infof("volume server %s:%d: raft leader %v (heartbeat peer %v)", vs.store.Ip, vs.store.Port, leader, current)
	}
	return leader, nil
}

// refreshLeaderFromPeers publishes the leader the configured masters report,
// so lookups stop going to a master the heartbeat just lost while the loop
// retries, and returns it so the loop can dial it next. Without an answer
// within timeout no leader is published: the lost master is dead or no longer
// leader, and a follower answers lookups from its own cache rather than
// refusing them, so failing fast is the safer answer.
//
// The lost master is asked last. Each peer gets up to 5s, so when the lost
// master is unreachable rather than refusing connections (a partition or a
// powered-off host) asking it first spends the whole timeout and the live
// peers that know the new leader are never asked.
func (vs *VolumeServer) refreshLeaderFromPeers(lost pb.ServerAddress, timeout time.Duration) pb.ServerAddress {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	leader, err := vs.lookupRaftLeaderMasterAmong(ctx, mastersAskingLast(vs.SeedMasterNodes, lost))
	if err != nil {
		vs.setCurrentMaster("")
		return ""
	}
	vs.setCurrentMaster(leader)
	return leader
}

// silentMasterSkip is how long the heartbeat loop asks the other masters for
// the leader instead of dialing a master it left because it stopped
// answering: one master silence period. Until they elect a new leader the
// followers still name the stopped one, and their election timeout (10s by
// default) started when they last heard from it, before this server noticed.
var silentMasterSkip = 3 * constants.MasterPulsePeriod

// leftSilentMaster starts the skip of master, which a heartbeat stream just
// left because it stopped answering. Each such master keeps its own skip, so
// one more going silent does not end the skip of an earlier one; skips that
// are over are dropped.
func (vs *VolumeServer) leftSilentMaster(master pb.ServerAddress) {
	now := time.Now()
	for m, until := range vs.silentMasters {
		if !now.Before(until) {
			delete(vs.silentMasters, m)
		}
	}
	if vs.silentMasters == nil {
		vs.silentMasters = make(map[string]time.Time)
	}
	vs.silentMasters[master.ToHttpAddress()] = now.Add(silentMasterSkip)
}

// skippedSilentMasters returns the masters heartbeat streams left because
// they stopped answering whose skips last, while some other master remains
// to ask, or nil.
func (vs *VolumeServer) skippedSilentMasters() []pb.ServerAddress {
	now := time.Now()
	var skipped []pb.ServerAddress
	for m, until := range vs.silentMasters {
		if now.Before(until) {
			skipped = append(skipped, pb.ServerAddress(m))
		}
	}
	if len(skipped) == 0 || len(mastersOtherThan(vs.SeedMasterNodes, skipped)) == 0 {
		return nil
	}
	return skipped
}

// skipsSilentMaster reports whether target is one of them.
func (vs *VolumeServer) skipsSilentMaster(target pb.ServerAddress) bool {
	return slices.ContainsFunc(vs.skippedSilentMasters(), target.Equals)
}

// skippingSilentMasters reports whether the skip of any master left for
// silence lasts, whether or not every master is skipped, so that none is.
func (vs *VolumeServer) skippingSilentMasters() bool {
	now := time.Now()
	for _, until := range vs.silentMasters {
		if now.Before(until) {
			return true
		}
	}
	return false
}

// askAboutSilentMaster stands in for a heartbeat to a master a stream just
// left because it stopped answering: dialing it again would only wait out
// another timeout. It returns the leader the other masters name, for the loop
// to dial next; while they still name a silent one, or none, it gives them a
// second.
func (vs *VolumeServer) askAboutSilentMaster() pb.ServerAddress {
	if leader := vs.leaderOtherThan("", vs.pulsePeriod); leader != "" {
		return leader
	}
	time.Sleep(time.Second)
	return ""
}

// leaderOtherThan asks the masters that are not skipped who leads, last
// last, passing over answers that name a master skipped by the time they
// come, and publishes and returns the first other leader named. The skips are
// checked as each answer comes, since one can run out during the lookup,
// leaving that master eligible and the others skipped again. Each master gets
// its share of what is left of timeout, so one that takes the call and never
// answers does not keep the rest unasked. Without a leader it publishes none,
// as refreshLeaderFromPeers does without an answer.
func (vs *VolumeServer) leaderOtherThan(last pb.ServerAddress, timeout time.Duration) pb.ServerAddress {
	peers := mastersAskingLast(mastersOtherThan(vs.SeedMasterNodes, vs.skippedSilentMasters()), last)
	deadline := time.Now().Add(timeout)
	for i, peer := range peers {
		left := time.Until(deadline)
		if left <= 0 {
			break
		}
		// A master asked because every master was skipped is skipped again
		// once another's skip runs out: asking it would only use up the
		// time left.
		if vs.skipsSilentMaster(peer) {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), left/time.Duration(len(peers)-i))
		leader, err := operation.LookupRaftLeaderMaster(ctx, []pb.ServerAddress{peer}, vs.grpcDialOption)
		cancel()
		if err == nil && !vs.skipsSilentMaster(leader) {
			vs.setCurrentMaster(leader)
			return leader
		}
	}
	vs.setCurrentMaster("")
	return ""
}

// mastersOtherThan returns masters without the entries equal to one excluded.
func mastersOtherThan(masters, excluded []pb.ServerAddress) []pb.ServerAddress {
	var others []pb.ServerAddress
	for _, m := range masters {
		if !slices.ContainsFunc(excluded, m.Equals) {
			others = append(others, m)
		}
	}
	return others
}

// mastersAskingLast returns masters with every entry equal to last moved to
// the end, keeping the order of the rest.
func mastersAskingLast(masters []pb.ServerAddress, last pb.ServerAddress) []pb.ServerAddress {
	ordered := make([]pb.ServerAddress, 0, len(masters))
	var tail []pb.ServerAddress
	for _, m := range masters {
		if last != "" && m.Equals(last) {
			tail = append(tail, m)
			continue
		}
		ordered = append(ordered, m)
	}
	return append(ordered, tail...)
}

func isContextDoneErr(err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if st, ok := status.FromError(err); ok {
		return st.Code() == codes.Canceled || st.Code() == codes.DeadlineExceeded
	}
	return false
}

// getCurrentMaster returns vs.currentMaster under a read lock so callers
// (e.g. Ping admission) do not race with the heartbeat goroutine that
// rewrites it on leader changes.
func (vs *VolumeServer) getCurrentMaster() pb.ServerAddress {
	vs.currentMasterLock.RLock()
	defer vs.currentMasterLock.RUnlock()
	return vs.currentMaster
}

// setCurrentMaster updates vs.currentMaster under a write lock. The
// heartbeat goroutine calls this only with a master known to be the leader:
// one that answered a heartbeat as leader, or the one a follower named, on
// the heartbeat stream or, after the stream failed, in its configuration.
// After a failed stream with no leader named, it is cleared to "".
func (vs *VolumeServer) setCurrentMaster(master pb.ServerAddress) {
	vs.currentMasterLock.Lock()
	vs.currentMaster = master
	vs.currentMasterLock.Unlock()
}

func (vs *VolumeServer) checkWithMaster() (err error) {
	for {
		for _, master := range vs.SeedMasterNodes {
			err = operation.WithMasterServerClient(context.Background(), false, master, vs.grpcDialOption, func(masterClient master_pb.SeaweedClient) error {
				resp, err := masterClient.GetMasterConfiguration(context.Background(), &master_pb.GetMasterConfigurationRequest{})
				if err != nil {
					return fmt.Errorf("get master %s configuration: %v", master, err)
				}
				vs.metricsAddress, vs.metricsIntervalSec = resp.MetricsAddress, int(resp.MetricsIntervalSeconds)
				backend.LoadFromPbStorageBackends(resp.StorageBackends)
				return nil
			})
			if err == nil {
				return
			} else {
				glog.V(0).Infof("checkWithMaster %s: %v", master, err)
			}
		}
		time.Sleep(1790 * time.Millisecond)
	}
}

func (vs *VolumeServer) heartbeat() {

	glog.V(0).Infof("Volume server start with seed master nodes: %v", vs.SeedMasterNodes)
	vs.store.SetDataCenter(vs.dataCenter)
	vs.store.SetRack(vs.rack)

	if len(vs.SeedMasterNodes) == 0 {
		glog.Warningf("Volume server has no master nodes to heartbeat to; heartbeats disabled")
		return
	}

	grpcDialOption := security.LoadClientTLS(util.GetViper(), "grpc.volume")

	var newLeader pb.ServerAddress
	duplicateRetryCount := 0
	for vs.isHeartbeating {
		triedHints := make(map[string]bool)
		for _, master := range vs.SeedMasterNodes {
			// Named leaders are tried on top of the seed scan rather than in
			// the next seed's place: a peer that keeps naming a dead leader
			// would otherwise eat that seed's slot on every pass and starve
			// it. A fresh name is followed right away — the pending seed may
			// be the master the stream just lost — and a name already dialed
			// this pass is not dialed again.
			for hints := 0; newLeader != "" && !newLeader.Equals(master) && !triedHints[newLeader.ToHttpAddress()] && hints < len(vs.SeedMasterNodes); hints++ {
				// the new leader may actually is the same master
				// need to wait a bit before adding itself
				time.Sleep(3 * time.Second)
				triedHints[newLeader.ToHttpAddress()] = true
				newLeader, duplicateRetryCount = vs.heartbeatOnce(newLeader, grpcDialOption, duplicateRetryCount)
				if !vs.isHeartbeating {
					break
				}
			}
			if !vs.isHeartbeating {
				break
			}
			if newLeader.Equals(master) {
				// the seed dial covers a hint that names the seed itself
				newLeader = ""
			}
			triedHints[master.ToHttpAddress()] = true
			named, retryCount := vs.heartbeatOnce(master, grpcDialOption, duplicateRetryCount)
			duplicateRetryCount = retryCount
			// A hint the cap left untried stays pending: the seed's answer
			// replaces it only once it was dialed, so a stale name cannot
			// keep a live leader from ever being tried.
			if named != "" && (newLeader == "" || triedHints[newLeader.ToHttpAddress()]) {
				newLeader = named
			}
			if !vs.isHeartbeating {
				break
			}
		}
	}
}

// heartbeatOnce makes one heartbeat attempt on target and returns the leader
// the stream or the peer refresh named — "" when neither did — with the
// running duplicate-UUID retry count.
func (vs *VolumeServer) heartbeatOnce(target pb.ServerAddress, grpcDialOption grpc.DialOption, duplicateRetryCount int) (named pb.ServerAddress, retryCount int) {
	if vs.skipsSilentMaster(target) {
		return vs.askAboutSilentMaster(), duplicateRetryCount
	}
	newLeader, err := vs.doHeartbeatWithRetry(target, grpcDialOption, vs.pulsePeriod, duplicateRetryCount)
	if err == nil {
		// Successful connection, reset retry count
		return newLeader, 0
	}

	glog.V(0).Infof("heartbeat to %s error: %v", target, err)
	if errors.Is(err, errMasterSilent) {
		// Followers that have not seen the election yet still name it.
		vs.leftSilentMaster(target)
		// Lookups stop going to it now, not only once the lookup below has
		// had the answers, which can take a whole pulse; also when every
		// master is skipped, so that none is and the lookup asks it too.
		if vs.getCurrentMaster().Equals(target) {
			vs.setCurrentMaster("")
		}
		if vs.skipsSilentMaster(target) {
			glog.V(0).Infof("heartbeat asks the other masters for the leader instead of %s for %v", target, silentMasterSkip)
		}
	}

	var leader pb.ServerAddress
	retryCount = duplicateRetryCount
	// Check if this is a duplicate UUID retry error
	if strings.Contains(err.Error(), "duplicate UUIDs detected, retrying connection") {
		retryCount++
		retryDelay := time.Duration(1<<(retryCount-1)) * 2 * time.Second // exponential backoff: 2s, 4s, 8s
		glog.V(0).Infof("Waiting %v before retrying due to duplicate UUID detection...", retryDelay)
		time.Sleep(retryDelay)
	} else {
		// Regular error, reset duplicate retry count
		retryCount = 0
		// The lookup spends part of the retry delay rather than
		// adding to it.
		retryAt := time.Now().Add(vs.pulsePeriod)
		lostRecently := time.Since(time.Unix(0, vs.leaderLostAt.Load())) < vs.pulsePeriod
		if vs.skippingSilentMasters() {
			// Asked at all, a master that stopped answering would hold the
			// lookup until it times out, and the others' answers can still
			// name it, whichever master this stream was to. With every
			// master skipped all are asked, but a skip running out during
			// the lookup makes the others skipped again.
			leader = vs.leaderOtherThan(target, vs.pulsePeriod)
		} else {
			leader = vs.refreshLeaderFromPeers(target, vs.pulsePeriod)
		}
		wait := time.Until(retryAt)
		if wait > time.Second && (vs.getCurrentMaster() != "" || !vs.confirmedLeaderOnce.Load() || lostRecently) {
			// A leader just named by the refresh usually accepts the
			// next stream right away, an unregistered server has
			// nothing else to do, and a master that just dropped the
			// stream is usually back within a second, so reconnect
			// promptly. Otherwise keep the pulse backoff.
			wait = time.Second
		}
		time.Sleep(wait)
	}

	stats.VolumeServerMasterDisconnections.WithLabelValues(target.String()).Inc()
	if leader != "" && !leader.Equals(target) {
		// Dial the leader the other masters just named rather than
		// the next seed, which can be the master this stream just
		// lost: an unreachable master holds each dial for the gRPC
		// connect timeout before the loop moves on.
		return leader, retryCount
	}
	return "", retryCount
}

func (vs *VolumeServer) StopHeartbeat() (isAlreadyStopping bool) {
	if !vs.isHeartbeating {
		return true
	}
	vs.isHeartbeating = false
	close(vs.stopChan)
	return false
}

// errMasterSilent ends a heartbeat stream whose master stopped answering.
var errMasterSilent = errors.New("master stopped answering heartbeats")

// heartbeatCollectLimit is how long a heartbeat held up by a slow disk still
// counts as a live server. Past it the server goes silent, so the master drops
// one whose disk answers nothing.
const heartbeatCollectLimit = 2 * time.Minute

// collectKeptAlive runs collect, which waits on volume and disk locks, and
// calls keepalive every period until it returns or limit has passed: the
// master drops a server it has not heard from for three pulses. A keepalive
// returns the state it told, and the heartbeat carries none older.
func collectKeptAlive(period, limit time.Duration, keepalive func() (*volume_server_pb.VolumeServerState, error), collect func() *master_pb.Heartbeat) (*master_pb.Heartbeat, error) {
	collected := make(chan *master_pb.Heartbeat, 1)
	go func() { collected <- collect() }()
	ticker := time.NewTicker(period)
	defer ticker.Stop()
	expired := time.NewTimer(limit)
	defer expired.Stop()
	ticks := ticker.C
	var told *volume_server_pb.VolumeServerState
	var err error
	for {
		select {
		case heartbeat := <-collected:
			if state := heartbeat.GetState(); state != nil && told.GetVersion() > state.GetVersion() {
				heartbeat.State = told
			}
			return heartbeat, err
		case <-ticks:
			var state *volume_server_pb.VolumeServerState
			if state, err = keepalive(); err != nil {
				ticks = nil
			} else if state != nil {
				told = state
			}
		case <-expired.C:
			glog.Warningf("heartbeat still being collected after %v, going silent until it is", limit)
			ticks = nil
		}
	}
}

func (vs *VolumeServer) doHeartbeatWithRetry(masterAddress pb.ServerAddress, grpcDialOption grpc.DialOption, sleepInterval time.Duration, duplicateRetryCount int) (newLeader pb.ServerAddress, err error) {

	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)

	grpcConnection, err := pb.GrpcDial(ctx, masterAddress.ToGrpcAddress(), false, grpcDialOption)
	if err != nil {
		return "", fmt.Errorf("fail to dial %s : %v", masterAddress, err)
	}
	defer grpcConnection.Close()

	client := master_pb.NewSeaweedClient(grpcConnection)
	stream, err := client.SendHeartbeat(ctx)
	if err != nil {
		glog.V(0).Infof("SendHeartbeat to %s: %v", masterAddress, err)
		return "", err
	}
	glog.V(0).Infof("Heartbeat to: %v", masterAddress)

	// A master that stops answering without closing the connection (a stopped
	// process, a hung host) would hold the stream until gRPC keepalive gives
	// up on the connection, more than a minute later. Any master answers the
	// first heartbeat before it applies the volume list that heartbeat
	// carries, so the answer is timed from when that heartbeat goes out;
	// after that the stream is timed only while the master pulses it
	// (pulse_period_ms), and only while waiting for a message, not while
	// handling one.
	var silenceTimeout atomic.Int64
	silenceTimeout.Store(int64(3 * sleepInterval))
	silence := time.AfterFunc(time.Hour, func() {
		cancel(fmt.Errorf("%w: no answer from %s for %v", errMasterSilent, masterAddress, time.Duration(silenceTimeout.Load())))
	})
	silence.Stop() // armed below, before the first heartbeat goes out
	defer silence.Stop()
	defer func() {
		// Either side of the stream can be the one to fail first.
		if cause := context.Cause(ctx); err != nil && errors.Is(cause, errMasterSilent) {
			err = cause
		}
	}()

	doneChan := make(chan error, 1)
	// The receiver asks for a fresh heartbeat here rather than sending it,
	// since a gRPC stream allows only one sender at a time.
	resendChan := make(chan struct{}, 1)

	var registered, redirected atomic.Bool
	recvDone := make(chan struct{})
	defer func() {
		cancel(nil)
		<-recvDone
		if registered.Load() {
			vs.leaderLostAt.Store(time.Now().UnixNano())
		}
	}()

	go func() {
		defer close(recvDone)
		var timeout time.Duration // set once the master says it pulses
		for {
			if timeout > 0 {
				silence.Reset(timeout)
			}
			in, err := stream.Recv()
			silence.Stop()
			if err != nil {
				doneChan <- err
				return
			}
			if period := in.GetPulsePeriodMs(); period > 0 {
				timeout = 3 * time.Duration(period) * time.Millisecond
				silenceTimeout.Store(int64(timeout))
			}
			// A reply names the leader or comes from it, so it settles where
			// lookups go before anything else on the reply is handled: a
			// follower reply carries no other fields, and a leader stays the
			// lookup target even when it rejects this registration.
			if in.GetLeader() != "" {
				// Only a follower names the leader. Publish the named leader right
				// away, so lookups stop landing on this follower while the loop
				// reconnects.
				leader := pb.ServerAddress(in.GetLeader())
				if !masterAddress.Equals(leader) {
					redirected.Store(true)
					glog.V(0).Infof("Volume Server found a new master newLeader: %v instead of %v", leader, masterAddress)
					// A follower that has not seen the election yet can still
					// name the master just left for silence; the loop asks
					// about that one instead of dialing it, so lookups must
					// not go there either.
					if !vs.skipsSilentMaster(leader) {
						vs.setCurrentMaster(leader)
					}
					newLeader = leader
					doneChan <- nil
					return
				}
			} else if !registered.Load() {
				// The leader answers every new heartbeat stream without naming a
				// leader, so this peer is the one lookups should go to.
				registered.Store(true)
				vs.confirmedLeaderOnce.Store(true)
				vs.setCurrentMaster(masterAddress)
			}
			if len(in.DuplicatedUuids) > 0 {
				var duplicateDir []string
				for _, loc := range vs.store.Locations {
					for _, uuid := range in.DuplicatedUuids {
						if uuid == loc.DirectoryUuid {
							duplicateDir = append(duplicateDir, loc.Directory)
						}
					}
				}

				// Implement retry logic for potential race conditions
				const maxRetries = 3
				if duplicateRetryCount < maxRetries {
					retryDelay := time.Duration(1<<duplicateRetryCount) * 2 * time.Second // exponential backoff: 2s, 4s, 8s
					glog.Errorf("Master reported duplicate volume directories: %v (retry %d/%d)", duplicateDir, duplicateRetryCount+1, maxRetries)
					glog.Errorf("This might be due to a race condition during reconnection. Waiting %v before retrying...", retryDelay)

					// Return error to trigger retry with increased count
					doneChan <- fmt.Errorf("duplicate UUIDs detected, retrying connection (attempt %d/%d)", duplicateRetryCount+1, maxRetries)
					return
				} else {
					// After max retries, this is likely a real duplicate
					glog.Errorf("Shut down Volume Server due to persistent duplicate volume directories after %d retries: %v", maxRetries, duplicateDir)
					glog.Errorf("Please check if another volume server is using the same directory")
					os.Exit(1)
				}
			}
			vs.store.UpdateMaxVolumeIdSeen(needle.VolumeId(in.MaxVolumeId))
			vs.store.UpdateLastSeenTopologyId(in.TopologyId)
			volumeOptsChanged := false
			if vs.store.GetPreallocate() != in.GetPreallocate() {
				vs.store.SetPreallocate(in.GetPreallocate())
				volumeOptsChanged = true
			}
			if in.GetVolumeSizeLimit() != 0 && vs.store.GetVolumeSizeLimit() != in.GetVolumeSizeLimit() {
				vs.store.SetVolumeSizeLimit(in.GetVolumeSizeLimit())
				volumeOptsChanged = true
			}
			if volumeOptsChanged {
				if vs.store.MaybeAdjustVolumeMax() {
					select {
					case resendChan <- struct{}{}:
					default:
					}
				}
			}
			if in.GetVolumeDigestSupported() {
				vs.store.AcceptVolumeChanges()
			}
			if in.GetResendFullVolumeList() {
				glog.V(0).Infof("master %s asked for the full volume list", masterAddress)
				vs.store.RequestFullVolumeList()
			}
		}
	}()

	// This master may know nothing about this server, and has not yet said
	// whether it understands digests, so start from the whole list.
	vs.store.ResetVolumeReporting()

	heartbeat := vs.store.CollectHeartbeat()
	// Collecting can take a while on a large store, and is not the master's
	// silence. Armed before the heartbeat goes out, so before any answer.
	silence.Reset(3 * sleepInterval)
	if err = stream.Send(heartbeat); err != nil {
		glog.V(0).Infof("Volume Server Failed to talk with master %s: %v", masterAddress, err)
		return "", err
	}

	dataCenter := vs.store.GetDataCenter()
	rack := vs.store.GetRack()
	ip := vs.store.Ip
	port := uint32(vs.store.Port)
	sendCollected := func(collect func() *master_pb.Heartbeat) error {
		heartbeat, err := collectKeptAlive(sleepInterval, heartbeatCollectLimit, func() (*volume_server_pb.VolumeServerState, error) {
			// A master that named another leader can win the election next, and
			// must not register the server from a heartbeat without its id or
			// gRPC port.
			if !registered.Load() || redirected.Load() {
				return nil, nil
			}
			state := vs.store.State.TryProto()
			return state, stream.Send(&master_pb.Heartbeat{
				Ip:         ip,
				Port:       port,
				DataCenter: dataCenter,
				Rack:       rack,
				State:      state,
			})
		}, collect)
		if err != nil {
			return err
		}
		return stream.Send(heartbeat)
	}
	if err = sendCollected(vs.store.CollectErasureCodingHeartbeat); err != nil {
		glog.V(0).Infof("Volume Server Failed to talk with master %s: %v", masterAddress, err)
		return "", err
	}

	volumeTickChan := time.NewTicker(sleepInterval)
	defer volumeTickChan.Stop()
	ecShardTickChan := time.NewTicker(17 * sleepInterval)
	defer ecShardTickChan.Stop()
	sendDeletedVolumes := func(first *master_pb.VolumeShortInformationMessage) error {
		volumes := util.DrainChannel(vs.store.DeletedVolumesChan, first)
		deltaBeat := &master_pb.Heartbeat{
			Ip:             ip,
			Port:           port,
			DataCenter:     dataCenter,
			Rack:           rack,
			DeletedVolumes: volumes,
		}
		for _, v := range volumes {
			glog.V(0).Infof("volume server %s:%d deletes volume %d", vs.store.Ip, vs.store.Port, v.Id)
		}
		if err := stream.Send(deltaBeat); err != nil {
			glog.V(0).Infof("Volume Server Failed to update to master %s: %v", masterAddress, err)
			return err
		}
		return nil
	}
	for {
		select {
		case stateMessage := <-vs.store.StateUpdateChan:
			stateBeat := &master_pb.Heartbeat{
				Ip:         ip,
				Port:       port,
				DataCenter: dataCenter,
				Rack:       rack,
				State:      stateMessage,
			}
			glog.V(0).Infof("volume server %s:%d updates state to %v", vs.store.Ip, vs.store.Port, stateMessage)
			if err = stream.Send(stateBeat); err != nil {
				glog.V(0).Infof("Volume Server Failed to update state to master %s: %v", masterAddress, err)
				return "", err
			}
		case first := <-vs.store.NewVolumesChan:
			volumes := util.DrainChannel(vs.store.NewVolumesChan, first)
			// The master removes by volume id, so the removal of a replaced volume,
			// queued before its replacement, must not arrive after it.
			select {
			case deleted := <-vs.store.DeletedVolumesChan:
				if err = sendDeletedVolumes(deleted); err != nil {
					return "", err
				}
			default:
			}
			volumes = vs.store.DropUnreportedVolumes(volumes)
			if len(volumes) == 0 {
				continue
			}
			deltaBeat := &master_pb.Heartbeat{
				Ip:         ip,
				Port:       port,
				DataCenter: dataCenter,
				Rack:       rack,
				NewVolumes: volumes,
			}
			for _, v := range volumes {
				glog.V(0).Infof("volume server %s:%d adds volume %d", vs.store.Ip, vs.store.Port, v.Id)
			}
			if err = stream.Send(deltaBeat); err != nil {
				glog.V(0).Infof("Volume Server Failed to update to master %s: %v", masterAddress, err)
				return "", err
			}
		case first := <-vs.store.NewEcShardsChan:
			shards := util.DrainChannel(vs.store.NewEcShardsChan, first)
			deltaBeat := &master_pb.Heartbeat{
				Ip:          ip,
				Port:        port,
				DataCenter:  dataCenter,
				Rack:        rack,
				NewEcShards: shards,
			}
			for _, s := range shards {
				si := erasure_coding.ShardsInfoFromVolumeEcShardInformationMessage(s)
				glog.V(0).Infof("volume server %s:%d adds ec shards to %d [%s]", vs.store.Ip, vs.store.Port, s.Id, si.String())
			}
			if err = stream.Send(deltaBeat); err != nil {
				glog.V(0).Infof("Volume Server Failed to update to master %s: %v", masterAddress, err)
				return "", err
			}
		case first := <-vs.store.DeletedVolumesChan:
			if err = sendDeletedVolumes(first); err != nil {
				return "", err
			}
		case first := <-vs.store.DeletedEcShardsChan:
			shards := util.DrainChannel(vs.store.DeletedEcShardsChan, first)
			deltaBeat := &master_pb.Heartbeat{
				Ip:              ip,
				Port:            port,
				DataCenter:      dataCenter,
				Rack:            rack,
				DeletedEcShards: shards,
			}
			for _, s := range shards {
				glog.V(0).Infof("volume server %s:%d deletes ec shard %d:%s", vs.store.Ip, vs.store.Port, s.Id,
					erasure_coding.ShardsInfoFromVolumeEcShardInformationMessage(s).String())
			}
			if err = stream.Send(deltaBeat); err != nil {
				glog.V(0).Infof("Volume Server Failed to update to master %s: %v", masterAddress, err)
				return "", err
			}
		case <-resendChan:
			if err = sendCollected(vs.store.CollectHeartbeat); err != nil {
				glog.V(0).Infof("Volume Server Failed to talk with master %s: %v", masterAddress, err)
				return "", err
			}
		case <-volumeTickChan.C:
			glog.V(4).Infof("volume server %s:%d heartbeat", vs.store.Ip, vs.store.Port)
			if err = sendCollected(func() *master_pb.Heartbeat {
				vs.store.MaybeAdjustVolumeMax()
				return vs.store.CollectHeartbeat()
			}); err != nil {
				glog.V(0).Infof("Volume Server Failed to talk with master %s: %v", masterAddress, err)
				return "", err
			}
		case <-ecShardTickChan.C:
			glog.V(4).Infof("volume server %s:%d ec heartbeat", vs.store.Ip, vs.store.Port)
			if vs.ecShardCheckRunning.CompareAndSwap(false, true) {
				go func() {
					defer vs.ecShardCheckRunning.Store(false)
					vs.store.CheckMountedEcShards()
				}()
			}
			if err = sendCollected(vs.store.CollectErasureCodingHeartbeat); err != nil {
				glog.V(0).Infof("Volume Server Failed to talk with master %s: %v", masterAddress, err)
				return "", err
			}
		case err = <-doneChan:
			return
		case <-vs.stopChan:
			var volumeMessages []*master_pb.VolumeInformationMessage
			emptyBeat := &master_pb.Heartbeat{
				Ip:           ip,
				Port:         port,
				PublicUrl:    vs.store.PublicUrl,
				MaxFileKey:   uint64(0),
				DataCenter:   dataCenter,
				Rack:         rack,
				Volumes:      volumeMessages,
				HasNoVolumes: len(volumeMessages) == 0,
			}
			glog.V(1).Infof("volume server %s:%d stops and deletes all volumes", vs.store.Ip, vs.store.Port)
			if err = stream.Send(emptyBeat); err != nil {
				glog.V(0).Infof("Volume Server Failed to update to master %s: %v", masterAddress, err)
				return "", err
			}
			return
		}
	}
}
