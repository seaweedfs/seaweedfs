package weed_server

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/util/mempressure"
)

var errMemoryPressure = errors.New("refused: container memory is near its limit, retry later")

// refuseUploadForMemoryPressure is refuseForMemoryPressure for a write. A
// primary-to-replica forward is let through: the primary has already written,
// and refusing here would only fail a write that is half done.
func (vs *VolumeServer) refuseUploadForMemoryPressure(w http.ResponseWriter, r *http.Request) bool {
	return !operation.IsReplicaForward(r.URL.Query()) && vs.refuseForMemoryPressure(w, r, "write")
}

// refuseForMemoryPressure answers 503 with Retry-After while the container is
// near its memory limit (-memoryRefusePercent), and reports whether it did.
// Only requests that carry data are passed through here: needle reads and
// client writes. Deletes, status and metrics are never refused. HEAD is let
// through as well: it reads no needle data.
//
// The body of a refused upload is not read; as with the upload budget, an
// HTTP/1 connection carrying one is closed rather than drained.
//
// A read waits up to memoryPressureReadWait for the pressure to lift before it
// is refused. A refused write costs its client one retry, but a refused read
// is often one chunk in the middle of a download that a gateway has already
// begun to send, and refusing it cuts that download short. A waiting read
// holds no needle data.
func (vs *VolumeServer) refuseForMemoryPressure(w http.ResponseWriter, r *http.Request, kind string) bool {
	if r.Method == http.MethodHead || !mempressure.Refusing() {
		return false
	}
	if kind == "read" && waitForMemoryPressureToLift(r.Context(), memoryPressureReadWait) {
		return false
	}
	mempressure.Refused("volumeServer", kind)
	w.Header().Set("Retry-After", mempressure.RetryAfterSeconds)
	if r.ProtoMajor == 1 && r.ContentLength != 0 {
		w.Header().Set("Connection", "close")
	}
	writeJsonError(w, r, http.StatusServiceUnavailable, errMemoryPressure)
	return true
}

// memoryPressureReadWait is how long a read waits for memory pressure to lift.
// Pressure caused by a burst of writes lifts within a few samples once new
// writes are refused and the garbage they left is collected.
var memoryPressureReadWait = 5 * time.Second

// waitForMemoryPressureToLift reports whether the monitor stopped refusing
// within wait. It gives up early when the request is cancelled.
func waitForMemoryPressureToLift(ctx context.Context, wait time.Duration) bool {
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	deadline := time.NewTimer(wait)
	defer deadline.Stop()
	for {
		select {
		case <-ctx.Done():
			return false
		case <-deadline.C:
			return !mempressure.Refusing()
		case <-tick.C:
			if !mempressure.Refusing() {
				return true
			}
		}
	}
}
