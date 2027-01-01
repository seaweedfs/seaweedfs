package weed_server

import (
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/topology"
)

func (ms *MasterServer) lookupVolumeId(vids []string, collection string) (volumeLocations map[string]operation.LookupResult) {
	volumeLocations = make(map[string]operation.LookupResult)
	for _, vid := range vids {
		commaSep := strings.Index(vid, ",")
		if commaSep > 0 {
			vid = vid[0:commaSep]
		}
		if _, ok := volumeLocations[vid]; ok {
			continue
		}
		volumeLocations[vid] = ms.findVolumeLocation(collection, vid)
	}
	return
}

// If "fileId" is provided, this returns the fileId location and a JWT to update or delete the file.
// With "cm=true" the JWT also allows storing the file as a chunk manifest.
// If "volumeId" is provided, this only returns the volumeId location
func (ms *MasterServer) dirLookupHandler(w http.ResponseWriter, r *http.Request) {
	vid := r.FormValue("volumeId")
	if vid != "" {
		// backward compatible
		commaSep := strings.Index(vid, ",")
		if commaSep > 0 {
			vid = vid[0:commaSep]
		}
	}
	fileId := r.FormValue("fileId")
	if fileId != "" {
		commaSep := strings.Index(fileId, ",")
		if commaSep > 0 {
			vid = fileId[0:commaSep]
		}
	}
	collection := r.FormValue("collection") // optional, but can be faster if too many collections
	location := ms.findVolumeLocation(collection, vid)
	httpStatus := http.StatusOK
	if location.Error != "" || location.Locations == nil {
		if location.NotFound && ms.Topo.IsLeader() && ms.Topo.InWarmupWindow() {
			httpStatus = http.StatusServiceUnavailable
			remaining := ms.Topo.RemainingWarmupWindow()
			if remaining < time.Second {
				remaining = time.Second
			}
			w.Header().Set("Retry-After", fmt.Sprintf("%d", int(math.Ceil(remaining.Seconds()))))
			location.Error = "service warming up, please retry"
		} else {
			httpStatus = http.StatusNotFound
		}
	} else {
		forRead := r.FormValue("read")
		isRead := forRead == "yes"
		isChunkManifest, _ := strconv.ParseBool(r.FormValue("cm"))
		ms.maybeAddJwtAuthorization(w, fileId, !isRead, isChunkManifest)
	}
	writeJsonQuiet(w, r, httpStatus, location)
}

// findVolumeLocation finds the volume location from master topo if it is leader,
// or from master client if not leader
func (ms *MasterServer) findVolumeLocation(collection, vid string) operation.LookupResult {
	var locations []operation.Location
	var err error
	if ms.Topo.IsLeader() {
		volumeId, newVolumeIdErr := needle.NewVolumeId(vid)
		if newVolumeIdErr != nil {
			err = fmt.Errorf("unknown volume id %s", vid)
		} else {
			machines := ms.Topo.Lookup(collection, volumeId)
			if len(machines) == 0 {
				// a collection with normal volumes answers for those only
				if shards, found := ms.Topo.LookupEcShards(volumeId); found {
					for _, nodes := range shards.Locations {
						machines = append(machines, nodes...)
					}
				}
			}
			// a write placed in a collection being deleted is lost, while
			// deleting a needle there costs nothing
			fenced := len(machines) > 0 && ms.Topo.IsVolumeFenced(volumeId)
			for _, loc := range machines {
				location := topologyLocation(loc, volumeId)
				if fenced && !location.ReadOnly {
					location.ReadOnly, location.ReadOnlyCanDelete = true, true
				}
				locations = append(locations, location)
			}
		}
	} else {
		machines, getVidLocationsErr := ms.MasterClient.GetVidLocations(vid)
		for _, loc := range machines {
			locations = append(locations, operation.Location{
				Url:               loc.Url,
				PublicUrl:         loc.PublicUrl,
				DataCenter:        loc.DataCenter,
				GrpcPort:          loc.GrpcPort,
				DataInRemote:      loc.DataInRemote,
				ReadOnly:          loc.ReadOnly,
				ReadOnlyCanDelete: loc.ReadOnlyCanDelete,
			})
		}
		err = getVidLocationsErr
	}
	notFound := false
	if len(locations) == 0 && err == nil {
		err = fmt.Errorf("volume id %s not found", vid)
		notFound = true
	}
	ret := operation.LookupResult{
		VolumeOrFileId: vid,
		Locations:      locations,
		NotFound:       notFound,
	}
	if err != nil {
		ret.Error = err.Error()
	}
	return ret
}

// topologyLocation describes one node holding vid. A node that answers for an
// EC volume holds shards rather than a volume record, so an absent record means
// the read is local, never that the node should be left out of the answer.
func topologyLocation(dn *topology.DataNode, vid needle.VolumeId) operation.Location {
	dataInRemote, readOnly, readOnlyCanDelete := false, false, false
	if volInfo, lookupErr := dn.GetVolumesById(vid); lookupErr == nil {
		dataInRemote = volInfo.IsRemote()
		readOnly = volInfo.ReadOnly
		readOnlyCanDelete = volInfo.ReadOnlyCanDelete
	}
	return operation.Location{
		Url:               dn.Url(),
		PublicUrl:         dn.PublicUrl,
		DataCenter:        dn.GetDataCenterId(),
		GrpcPort:          dn.GrpcPort,
		DataInRemote:      dataInRemote,
		ReadOnly:          readOnly,
		ReadOnlyCanDelete: readOnlyCanDelete,
	}
}

func (ms *MasterServer) dirAssignHandler(w http.ResponseWriter, r *http.Request) {
	if ms.Topo.IsLeader() && ms.Topo.IsWarmingUp() {
		writeWarmingUp(w, r, ms.Topo.RemainingWarmupDuration())
		return
	}
	stats.AssignRequest()
	requestedCount, e := strconv.ParseUint(r.FormValue("count"), 10, 64)
	if e != nil || requestedCount == 0 {
		requestedCount = 1
	}

	writableVolumeCount, e := strconv.ParseUint(r.FormValue("writableVolumeCount"), 10, 32)
	if e != nil {
		writableVolumeCount = 0
	}

	expectedDataSize, e := strconv.ParseUint(r.FormValue("dataSize"), 10, 64)
	if e != nil {
		expectedDataSize = 0
	}

	option, err := ms.getVolumeGrowOption(r)
	if err != nil {
		writeJsonQuiet(w, r, http.StatusNotAcceptable, operation.AssignResult{Error: err.Error()})
		return
	}

	vl := ms.Topo.GetVolumeLayout(option.Collection, option.ReplicaPlacement, option.Ttl, option.DiskType)

	var (
		lastErr           error
		maxTimeout        = time.Second * 10
		startTime         = time.Now()
		initiatedGrow     bool
		repickedAfterGrow bool
	)

	if err := ms.checkPlacementExists(option); err != nil {
		if remaining := ms.Topo.RemainingWarmupWindow(); remaining > 0 {
			writeWarmingUp(w, r, remaining)
			return
		}
		writeJsonQuiet(w, r, http.StatusBadRequest, operation.AssignResult{Error: err.Error()})
		return
	}

	// As in gRPC Assign: the periodic growth scan keeps this layout topped up
	// to the writableVolumeCount clients ask for. 0 (not sent) is ignored.
	vl.SetLastGrowCount(uint32(writableVolumeCount))

	for time.Since(startTime) < maxTimeout {
		fid, count, dnList, shouldGrow, err := ms.Topo.PickForWrite(requestedCount, option, vl, expectedDataSize)
		if shouldGrow && !initiatedGrow && !ms.option.VolumeGrowthDisabled && vl.AddGrowRequestIfAbsent() {
			initiatedGrow = true
			glog.V(0).Infof("dirAssign volume growth %v from %v", option.String(), r.RemoteAddr)
			if err != nil && ms.Topo.AvailableSpaceFor(option) <= 0 {
				err = fmt.Errorf("%s and no free volumes left for %s", err.Error(), option.String())
			}
			ms.queueGrowRequest(vl, &topology.VolumeGrowRequest{
				Option: option,
				Count:  uint32(writableVolumeCount),
				Reason: "http assign",
			}, err == nil)
		}
		if err != nil {
			stats.MasterPickForWriteErrorCounter.Inc()
			lastErr = err
			if shouldGrow {
				if ms.Topo.AvailableSpaceFor(option) <= 0 {
					// See Assign: volumes that only wait for a missing copy are
					// back with their server's heartbeat, so stay retryable.
					if waiting := ms.waitingForCopyMessage(vl, option); waiting != "" {
						w.Header().Set("Retry-After", "1")
						writeJsonQuiet(w, r, http.StatusServiceUnavailable, operation.AssignResult{Error: waiting})
						return
					}
					break // out of space: surface the real error (406 below; 503 within the warm-up window)
				}
				// See Assign: only the initiator waits, and only while the
				// growth it triggered is still pending.
				if initiatedGrow != vl.HasGrowRequest() {
					// See Assign: re-pick once after the growth concludes before
					// shedding — the failed pick may predate the conclusion.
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
					w.Header().Set("Retry-After", "1")
					writeJsonQuiet(w, r, http.StatusServiceUnavailable, operation.AssignResult{
						Error: fmt.Sprintf("no writable volumes for %s, volume growth in progress", option.String()),
					})
					return
				}
			}
			select {
			case <-r.Context().Done():
				return // client gone
			case <-time.After(200 * time.Millisecond):
			}
			continue
		} else {
			ms.maybeAddJwtAuthorization(w, lastFileId(fid, requestedCount), true, false)
			dn := dnList.Head()
			if dn == nil {
				continue
			}
			writeJsonQuiet(w, r, http.StatusOK, operation.AssignResult{Fid: fid, Url: dn.Url(), PublicUrl: dn.PublicUrl, Count: count})
			return
		}
	}

	// The last in-loop pick can predate the growth it triggered concluding:
	// growth registers its volumes before clearing the pending flag, so pick
	// once more before shedding.
	if fid, count, dnList, _, err := ms.Topo.PickForWrite(requestedCount, option, vl, expectedDataSize); err == nil {
		if dn := dnList.Head(); dn != nil {
			ms.maybeAddJwtAuthorization(w, lastFileId(fid, requestedCount), true, false)
			writeJsonQuiet(w, r, http.StatusOK, operation.AssignResult{Fid: fid, Url: dn.Url(), PublicUrl: dn.PublicUrl, Count: count})
			return
		}
	}
	// See Assign: initiator that timed out with growth still pending stays retryable.
	if initiatedGrow && vl.HasGrowRequest() && ms.Topo.AvailableSpaceFor(option) > 0 {
		w.Header().Set("Retry-After", "1")
		writeJsonQuiet(w, r, http.StatusServiceUnavailable, operation.AssignResult{
			Error: fmt.Sprintf("no writable volumes for %s, volume growth in progress", option.String()),
		})
		return
	}
	if lastErr != nil {
		// See warmingUpOr.
		if remaining := ms.Topo.RemainingWarmupWindow(); remaining > 0 {
			writeWarmingUp(w, r, remaining)
			return
		}
		writeJsonQuiet(w, r, http.StatusNotAcceptable, operation.AssignResult{Error: lastErr.Error()})
	} else {
		writeJsonQuiet(w, r, http.StatusRequestTimeout, operation.AssignResult{Error: "request timeout"})
	}
}

// writeWarmingUp refuses an assign while the master warms up, with the
// remaining warm-up, at least a second, as Retry-After.
func writeWarmingUp(w http.ResponseWriter, r *http.Request, remaining time.Duration) {
	if remaining < time.Second {
		remaining = time.Second
	}
	w.Header().Set("Retry-After", fmt.Sprintf("%d", int(math.Ceil(remaining.Seconds()))))
	writeJsonQuiet(w, r, http.StatusServiceUnavailable, operation.AssignResult{
		Error: "master is warming up, topology is still loading",
	})
}

// writeJwt signs a JWT for writing fileId, also as a chunk manifest if asked.
func (ms *MasterServer) writeJwt(fileId string, isChunkManifest bool) security.EncodedJwt {
	if isChunkManifest {
		signingKey, _, expiresAfterSec := ms.guard.ChunkManifestKeys()
		return security.GenJwtForChunkManifest(signingKey, expiresAfterSec, fileId)
	}
	return security.GenJwtForVolumeServer(ms.guard.SigningKey(), ms.guard.ExpiresAfterSec(), fileId)
}

func (ms *MasterServer) maybeAddJwtAuthorization(w http.ResponseWriter, fileId string, isWrite, isChunkManifest bool) {
	if fileId == "" {
		return
	}
	var encodedJwt security.EncodedJwt
	if isWrite {
		encodedJwt = ms.writeJwt(fileId, isChunkManifest)
	} else {
		encodedJwt = security.GenJwtForVolumeServer(ms.guard.ReadSigningKey(), ms.guard.ReadExpiresAfterSec(), fileId)
	}
	if encodedJwt == "" {
		return
	}

	w.Header().Set("Authorization", security.BearerPrefix+string(encodedJwt))
}
