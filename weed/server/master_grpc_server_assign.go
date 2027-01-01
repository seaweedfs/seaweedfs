package weed_server

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/stats"

	"github.com/seaweedfs/raft"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/topology"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

func (ms *MasterServer) StreamAssign(server master_pb.Seaweed_StreamAssignServer) error {
	for {
		req, err := server.Recv()
		if err != nil {
			glog.Errorf("StreamAssign failed to receive: %v", err)
			return err
		}
		resp, err := ms.Assign(server.Context(), req)
		if err != nil {
			// Return transient errors (warmup, growth-in-progress shed) as in-band
			// error responses instead of killing the stream, so pooled connections
			// survive.
			if st, ok := status.FromError(err); ok && (st.Code() == codes.Unavailable || st.Code() == codes.ResourceExhausted) {
				glog.V(1).Infof("StreamAssign transient error: %v", err)
				resp = &master_pb.AssignResponse{Error: st.Message()}
			} else {
				glog.Errorf("StreamAssign failed to assign: %v", err)
				return err
			}
		}
		if err = server.Send(resp); err != nil {
			glog.Errorf("StreamAssign failed to send: %v", err)
			return err
		}
	}
}
func (ms *MasterServer) Assign(ctx context.Context, req *master_pb.AssignRequest) (*master_pb.AssignResponse, error) {

	if !ms.Topo.IsLeader() {
		return nil, notLeaderError()
	}

	if req.Count == 0 {
		req.Count = 1
	}

	if req.Replication == "" {
		req.Replication = ms.option.DefaultReplicaPlacement
	}
	replicaPlacement, err := super_block.NewReplicaPlacementFromString(req.Replication)
	if err != nil {
		return nil, err
	}
	ttl, err := needle.ReadTTL(req.Ttl)
	if err != nil {
		return nil, err
	}

	if ms.Topo.IsWarmingUp() {
		return nil, warmingUpError(ms.Topo.RemainingWarmupDuration())
	}
	diskType := types.ToDiskType(req.DiskType)

	ver := needle.GetCurrentVersion()
	option := &topology.VolumeGrowOption{
		Collection:         req.Collection,
		ReplicaPlacement:   replicaPlacement,
		Ttl:                ttl,
		DiskType:           diskType,
		Preallocate:        ms.preallocateSize,
		DataCenter:         req.DataCenter,
		Rack:               req.Rack,
		DataNode:           req.DataNode,
		MemoryMapMaxSizeMb: req.MemoryMapMaxSizeMb,
		Version:            uint32(ver),
	}

	if err := ms.checkPlacementExists(option); err != nil {
		if remaining := ms.Topo.RemainingWarmupWindow(); remaining > 0 {
			return nil, warmingUpError(remaining)
		}
		return nil, err
	}

	vl := ms.Topo.GetVolumeLayout(option.Collection, option.ReplicaPlacement, option.Ttl, option.DiskType)
	if req.DiskType == "" {
		if writable, _ := vl.GetWritableVolumeCount(); writable == 0 {
			if hddVl := ms.Topo.GetVolumeLayout(option.Collection, option.ReplicaPlacement, option.Ttl, types.ToDiskType(types.HddType)); hddVl != nil {
				if writable, _ := hddVl.GetWritableVolumeCount(); writable > 0 {
					option.DiskType = types.ToDiskType(types.HddType)
					vl = hddVl
				}
			}
		}
	}
	vl.SetLastGrowCount(req.WritableVolumeCount)

	var (
		lastErr              error
		maxTimeout           = time.Second * 10
		startTime            = time.Now()
		initiatedGrow        bool
		repickedAfterGrow    bool
		recheckedBlocker     bool
		unservedLayoutLogged bool
	)

	for time.Now().Sub(startTime) < maxTimeout {
		fid, count, dnList, shouldGrow, err := ms.Topo.PickForWrite(req.Count, option, vl, req.ExpectedDataSize)
		if shouldGrow && !initiatedGrow && !ms.option.VolumeGrowthDisabled && vl.AddGrowRequestIfAbsent() {
			initiatedGrow = true
			if err != nil && ms.Topo.AvailableSpaceFor(option) <= 0 && ms.Topo.CapacityFor(option) > 0 {
				err = fmt.Errorf("%s and no free volumes left for %s", err.Error(), option.String())
			}
			ms.queueGrowRequest(vl, &topology.VolumeGrowRequest{
				Option: option,
				Count:  req.WritableVolumeCount,
				Reason: "grpc assign",
			}, err == nil)
		}
		if err != nil {
			glog.V(1).Infof("assign %v %v: %v", req, option.String(), err)
			stats.MasterPickForWriteErrorCounter.Inc()
			lastErr = err
			if (req.DataCenter != "" || req.Rack != "") && strings.Contains(err.Error(), topology.NoWritableVolumes) {
				// Fail fast only when no growth can produce a writable volume in
				// the requested location; a location with a pending or just-
				// concluded grow gets the same wait/shed path as an
				// unconstrained assign, so its client retry can re-trigger
				// growth.
				growBlocker := err
				growthInFlight := !ms.option.VolumeGrowthDisabled && (initiatedGrow || vl.HasGrowRequest())
				if growthInFlight {
					growBlocker = ms.Topo.GrowthBlocker(option)
					if growBlocker != nil && ms.Topo.CanGrowDegraded(option) {
						growBlocker = nil
					}
				}
				if growBlocker != nil {
					if unserved := ms.unservedLayoutError(err, req, option); unserved != nil {
						assignUnservedLayoutWarning.Do(option.String(), unserved)
						return nil, ms.warmingUpOr(unserved)
					}
					// The blocker's slot counts can predate an in-flight grow's
					// delivery by a heartbeat: a volume minted on the last slot
					// still registers writable a moment later. Give a pending
					// grow one repick before surfacing the placement error.
					if growthInFlight && !recheckedBlocker {
						recheckedBlocker = true
						select {
						case <-ctx.Done():
							return nil, ctx.Err()
						case <-time.After(200 * time.Millisecond):
						}
						continue
					}
					// No growth can help, but none is needed for a volume in
					// this location that only waits for a missing copy.
					if waiting := ms.waitingForCopyMessage(vl, option); waiting != "" {
						return nil, ms.warmingUpOr(status.Error(codes.ResourceExhausted, waiting))
					}
					glog.V(0).Infof("assign %v %v: %v", req, option.String(), err)
					return nil, ms.warmingUpOr(growBlocker)
				}
			}
			if shouldGrow {
				if ms.Topo.AvailableSpaceFor(option) <= 0 {
					// Fail fast whenever any capacity is registered: full for
					// this medium, or a medium no volume server serves — a
					// state a heartbeat won't change, so a retryable shed
					// would loop until the client's deadline. Shed retryably
					// only while nothing at all has registered, a just-started
					// cluster whose volume servers have not heartbeated, so
					// the first write rides out the startup window instead of
					// failing outright, or while volumes only wait for a
					// missing copy (see waitingForCopyMessage).
					if ms.Topo.CapacityForAnyDisk() > 0 {
						// Wrapped here, not beside the "no free volumes left"
						// wrap above, so followers and growth-disabled
						// masters name the unserved medium too — the
						// initiator block is skipped for both.
						if unserved := ms.unservedLayoutError(err, req, option); unserved != nil {
							lastErr = unserved
							assignUnservedLayoutWarning.Do(option.String(), lastErr)
							unservedLayoutLogged = true
						} else if waiting := ms.waitingForCopyMessage(vl, option); waiting != "" {
							return nil, ms.warmingUpOr(status.Error(codes.ResourceExhausted, waiting))
						}
						break // surface the real error, not a retryable shed (but see warmingUpOr)
					}
					return nil, status.Errorf(codes.ResourceExhausted, "no volume server capacity registered yet for %s", option.String())
				}
				// Only the initiator waits, and only while the growth it triggered
				// is still pending: followers shed fast so a herd doesn't pin a
				// goroutine each, and an initiator whose growth concluded without
				// yielding a writable volume sheds so client retries re-trigger
				// growth instead of looping it here. ResourceExhausted, not
				// Unavailable: clients retry it (assign_file_id.go) without
				// invalidating the shared master connection.
				if initiatedGrow != vl.HasGrowRequest() {
					// The failed pick above may predate the growth concluding, so
					// re-pick once before shedding: growth registers its volumes
					// before clearing the flag, and shedding here would bounce the
					// client off a volume that just landed.
					if initiatedGrow && !repickedAfterGrow {
						repickedAfterGrow = true
						continue
					}
					if initiatedGrow {
						if full := ms.fullDespiteFreeSlots(vl, option); full != nil {
							lastErr = full
							break // picks once more before it surfaces this
						}
					}
					return nil, status.Errorf(codes.ResourceExhausted, "no writable volumes for %s, volume growth in progress", option.String())
				}
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(200 * time.Millisecond):
			}
			continue
		}
		dn := dnList.Head()
		if dn == nil {
			continue
		}
		return assignResponse(fid, count, req.Count, dnList, ms.guard), nil
	}
	// The last in-loop pick can predate the growth it triggered concluding:
	// growth registers its volumes before clearing the pending flag, so pick
	// once more before shedding.
	if fid, count, dnList, _, err := ms.Topo.PickForWrite(req.Count, option, vl, req.ExpectedDataSize); err == nil {
		if dnList.Head() != nil {
			return assignResponse(fid, count, req.Count, dnList, ms.guard), nil
		}
	}
	// The initiator timed out with its growth still pending: shed retryably
	// rather than failing the write that growth is about to satisfy.
	if initiatedGrow && vl.HasGrowRequest() && ms.Topo.AvailableSpaceFor(option) > 0 {
		return nil, status.Errorf(codes.ResourceExhausted, "no writable volumes for %s, volume growth in progress", option.String())
	}
	if lastErr != nil && !unservedLayoutLogged {
		// The unserved-layout branch already logged this once per option via
		// assignUnservedLayoutWarning; repeating it here would flood the log
		// on every retry of a state a retry cannot change.
		glog.V(0).Infof("assign %v %v: %v", req, option.String(), lastErr)
	}
	return nil, ms.warmingUpOr(lastErr)
}

// queueGrowRequest hands a grow request to the growth loop. An assign that
// already has its file id does not wait for room in the queue: it drops the
// request and the layout's claim, so a later assign asks again. The request
// gets its own copy of the option, which the assign goes on picking with.
func (ms *MasterServer) queueGrowRequest(vl *topology.VolumeLayout, req *topology.VolumeGrowRequest, picked bool) {
	option := *req.Option
	req.Option = &option
	if !picked {
		ms.volumeGrowthRequestChan <- req
		return
	}
	select {
	case ms.volumeGrowthRequestChan <- req:
	default:
		vl.DoneGrowRequest()
	}
}

// warmingUpOr returns err, or the warming-up error while the warm-up window
// lasts. A warm-up that ended early waited only for the servers the previous
// leader knew to hold volumes, so until the window ends a lack of room or of
// a placement may only mean that a server holding nothing has not reported
// yet, and the client should retry.
func (ms *MasterServer) warmingUpOr(err error) error {
	if err == nil {
		return nil
	}
	if remaining := ms.Topo.RemainingWarmupWindow(); remaining > 0 {
		return warmingUpError(remaining)
	}
	return err
}

// fullDespiteFreeSlots returns why no volume can grow although slots are free:
// none is where the copies of a volume may go, as with all of them on one rack
// for "010". For an assign whose growth has just failed that is a full cluster,
// and a client told to retry would do so until its deadline. The assign picks
// once more before it says so, for a volume that another growth made meanwhile.
// Nil if a retry may succeed: a volume waits for a missing copy, a volume server
// may be restarting, or a volume can grow with fewer copies.
func (ms *MasterServer) fullDespiteFreeSlots(vl *topology.VolumeLayout, option *topology.VolumeGrowOption) error {
	if ms.Topo.MayMissServers() || vl.CountVolumesMissingCopies(option) > 0 || ms.Topo.CanGrowDegraded(option) {
		return nil
	}
	return ms.Topo.GrowthBlocker(option)
}

// waitingForCopyMessage refuses an assign that found no writable volume and
// no room to grow one while volumes of its layout are unwritable only for
// lack of a copy: a volume server that holds one is gone, typically being
// restarted, and its next heartbeat makes them writable again. That is not a
// full cluster, so the refusal is sent as retryable (ResourceExhausted, 503
// over HTTP) and clients retry within their own deadline, as they do while a
// volume grows. Empty when no volume is in that state. The layout is walked
// only here, once nothing is writable and nothing can grow.
//
// Also empty for an assign bound to a location while the layout can still
// take the write elsewhere: a filer's default data center is sent with a
// fallback without it, and retrying the bound request would spend the retry
// budget the two share.
func (ms *MasterServer) waitingForCopyMessage(vl *topology.VolumeLayout, option *topology.VolumeGrowOption) string {
	if option.DataCenter != "" || option.Rack != "" || option.DataNode != "" {
		if writable, _ := vl.GetWritableVolumeCount(); writable > 0 || ms.Topo.AvailableSpaceFor(option) > 0 {
			return ""
		}
	}
	waiting := vl.CountVolumesMissingCopies(option)
	if waiting == 0 {
		return ""
	}
	return fmt.Sprintf("no writable volumes for %s, %d volumes are waiting for a missing copy", option.String(), waiting)
}

// lastFileId returns the last of count file ids that start at fid.
func lastFileId(fid string, count uint64) string {
	if count <= 1 {
		return fid
	}
	return fid + "_" + strconv.FormatUint(count-1, 10)
}

// assignResponse signs for the count that was asked for: a sequencer that grants
// one id at a time answers with less, and clients use the others all the same.
func assignResponse(fid string, count, requestedCount uint64, dnList *topology.VolumeLocationList, guard *security.Guard) *master_pb.AssignResponse {
	var replicas []*master_pb.Location
	for _, r := range dnList.Rest() {
		replicas = append(replicas, &master_pb.Location{
			Url:        r.Url(),
			PublicUrl:  r.PublicUrl,
			GrpcPort:   uint32(r.GrpcPort),
			DataCenter: r.GetDataCenterId(),
		})
	}
	dn := dnList.Head()
	return &master_pb.AssignResponse{
		Fid: fid,
		Location: &master_pb.Location{
			Url:        dn.Url(),
			PublicUrl:  dn.PublicUrl,
			GrpcPort:   uint32(dn.GrpcPort),
			DataCenter: dn.GetDataCenterId(),
		},
		Count:    count,
		Auth:     string(security.GenJwtForVolumeServer(guard.SigningKey(), guard.ExpiresAfterSec(), lastFileId(fid, requestedCount))),
		Replicas: replicas,
	}
}

// describeDiskLayout names the disk layout an assign targets. The empty disk
// type is the legacy unlabeled layout on servers that were never started with
// -disk; naming it "hdd" sends operators looking for servers that were never
// labeled.
//
// Pass the original request disk type, not the canonicalized option.DiskType:
// ToDiskType folds both "" and "hdd" into HardDriveType, so only the request
// string can tell an unlabeled request from an explicit hdd one.
func describeDiskLayout(reqDiskType string) string {
	if reqDiskType == "" {
		return "default (unlabeled)"
	}
	return fmt.Sprintf("%q", strings.ToLower(reqDiskType))
}

// unservedLayoutError names the disk layout of option when volume servers
// have registered capacity but none for that layout, and is nil otherwise. The
// empty disk type is the legacy unlabeled layout; naming it "hdd" would send
// operators looking for servers that were never labeled.
func (ms *MasterServer) unservedLayoutError(err error, req *master_pb.AssignRequest, option *topology.VolumeGrowOption) error {
	if ms.Topo.CapacityForAnyDisk() <= 0 || ms.Topo.CapacityFor(option) > 0 {
		return nil
	}
	return fmt.Errorf("%s and no volume server carries the %s disk layout for %s%s", err.Error(), describeDiskLayout(req.DiskType), option.String(), unservedLayoutHint(req.DiskType))
}

// unservedLayoutHint tells how to serve a write that carries no disk type once
// every volume server disk is labeled.
func unservedLayoutHint(reqDiskType string) string {
	if reqDiskType != "" {
		return ""
	}
	return "; writes without a disk type need a volume server disk started with -disk=hdd or no -disk, or a default disk type on the writer (filer -disk, fs.configure -disk, mount -disk)"
}

// assignUnservedLayoutWarning logs a repeated assign failure at most once per
// option per interval instead of once per write attempt: a layout no volume
// server serves is a state a retry cannot change, so repeating it only buries
// the actionable first warning.
//
// The remembered set is bounded and expires: option keys embed
// request-derived fields (collection, disk type), so an unbounded, permanent
// dedupe map would let a client grow master memory at will and would also
// suppress the warning if the same option goes unserved again after the
// topology recovers.
const (
	unservedLayoutWarnInterval = time.Hour
	unservedLayoutWarnMaxKeys  = 1024
)

type unservedLayoutWarning struct {
	mu   sync.Mutex
	now  func() time.Time
	last map[string]time.Time
}

var assignUnservedLayoutWarning = &unservedLayoutWarning{
	now:  time.Now,
	last: make(map[string]time.Time),
}

func (w *unservedLayoutWarning) Do(optionKey string, lastErr error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	now := w.now()
	if t, ok := w.last[optionKey]; ok && now.Sub(t) < unservedLayoutWarnInterval {
		return
	}
	if len(w.last) >= unservedLayoutWarnMaxKeys {
		// Client-driven keys must never grow the map without bound; a full
		// reset trades a burst of repeated warnings for bounded memory.
		w.last = make(map[string]time.Time)
	}
	w.last[optionKey] = now
	glog.Warningf("assign requests for %s will keep failing until a volume server registers that disk layout or clients change their assignment disk type: %v", optionKey, lastErr)
}

// checkPlacementExists reports a data center, rack or data node an assign
// names that the topology does not know. Within the warm-up window, even after
// the warm-up ended early, its servers may only not have reported yet, so the
// callers answer that with the warm-up error, which clients retry.
func (ms *MasterServer) checkPlacementExists(option *topology.VolumeGrowOption) error {
	if !ms.Topo.DataCenterExists(option.DataCenter) {
		return fmt.Errorf("data center %v not found in topology", option.DataCenter)
	}
	if !ms.Topo.RackExists(option.DataCenter, option.Rack) {
		return fmt.Errorf("rack %v not found in topology", option.Rack)
	}
	if !ms.Topo.DataNodeExists(option.DataCenter, option.Rack, option.DataNode) {
		return fmt.Errorf("data node %v not found in topology", option.DataNode)
	}
	return nil
}

func notLeaderError() error {
	st := status.New(codes.Unavailable, raft.NotLeaderError.Error())
	withReason, err := st.WithDetails(&errdetails.ErrorInfo{Reason: "NOT_LEADER", Domain: "seaweedfs"})
	if err != nil {
		return st.Err()
	}
	return withReason.Err()
}

// warmingUpError carries the remaining warm-up as a RetryInfo detail, the gRPC
// counterpart of the HTTP handlers' Retry-After.
func warmingUpError(remaining time.Duration) error {
	st := status.New(codes.Unavailable, "master is warming up, topology is still loading")
	if remaining <= 0 {
		return st.Err()
	}
	withHint, err := st.WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(remaining)})
	if err != nil {
		return st.Err()
	}
	return withHint.Err()
}
