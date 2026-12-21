package weed_server

import (
	"context"
	"fmt"
	"net/http"
	"sync/atomic"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// Without a reservation, a read is admitted by looking at
// inFlightDownloadDataSize and counted only later, once the volume has found
// its needle. Reads arriving together all see the counter before any of them
// has added to it, so a burst of any size is admitted whatever
// -concurrentDownloadLimitMB says. The functions here close that gap for the
// common read, a GET of a needle in a local volume: its size is taken from the
// needle map first and reserved in the same critical section that admits it,
// as waitForUploadSlot does for writes.

// downloadReservation is what a reserved read holds in
// inFlightDownloadDataSize. Only the goroutine serving the read uses it.
type downloadReservation struct {
	size int64
}

type downloadReservationKey struct{}

func withDownloadReservation(ctx context.Context, reservation *downloadReservation) context.Context {
	return context.WithValue(ctx, downloadReservationKey{}, reservation)
}

// downloadReservationOf returns the reservation of a read whose size is
// already in inFlightDownloadDataSize, so GetOrHeadHandler must not count it
// again, or nil when the read reserved nothing.
func downloadReservationOf(ctx context.Context) *downloadReservation {
	reservation, _ := ctx.Value(downloadReservationKey{}).(*downloadReservation)
	return reservation
}

// chargeReservedRead grows a reservation to size, the needle map size of the
// record the read found. It is larger than what was reserved when the needle
// was rewritten with the same cookie after downloadSizeToReserve looked it
// up; the read serves the record it found, so it is counted at that size.
func (vs *VolumeServer) chargeReservedRead(reservation *downloadReservation, size int64) {
	if size <= reservation.size {
		return
	}
	vs.inFlightDownloadDataLimitCond.L.Lock()
	inFlight := atomic.AddInt64(&vs.inFlightDownloadDataSize, size-reservation.size)
	stats.VolumeServerInFlightDownloadSize.Set(float64(inFlight))
	vs.inFlightDownloadDataLimitCond.L.Unlock()
	reservation.size = size
}

// releaseReservedRead gives back what the reservation holds, once.
func (vs *VolumeServer) releaseReservedRead(reservation *downloadReservation) {
	if reservation.size == 0 {
		return
	}
	vs.releaseDownload(reservation.size)
	reservation.size = 0
}

// downloadSizeToReserve returns the needle size a GET will hold, when it can
// be known up front: a download limit is set and the needle is in a local
// volume. Everything else (HEAD, EC volumes, a volume this server does not
// hold, a missing needle, a malformed path) reports false and takes the
// unreserved path, which answers it as before.
func (vs *VolumeServer) downloadSizeToReserve(r *http.Request) (int64, bool) {
	if vs.concurrentDownloadLimit == 0 || r.Method != http.MethodGet {
		return 0, false
	}
	vid, fid, _, _, _ := parseURLPath(r.URL.Path)
	volumeId, err := needle.NewVolumeId(vid)
	if err != nil {
		return 0, false
	}
	n := new(needle.Needle)
	if err := n.ParsePath(fid); err != nil {
		return 0, false
	}
	v := vs.store.GetVolume(volumeId)
	if v == nil {
		return 0, false
	}
	size, found, err := v.LookupNeedle(n.Id)
	if err != nil || !found || size <= 0 {
		return 0, false
	}
	return int64(size), true
}

// reserveDownload adds size to inFlightDownloadDataSize once the budget
// admits it, and reports whether it did. Over budget it behaves as
// checkDownloadLimit does: the read is proxied to a replica when there is one,
// else it waits up to -inflightDownloadDataTimeout and is answered 429 (499
// when the client left). When it returns false the response is written and
// nothing is reserved.
func (vs *VolumeServer) reserveDownload(w http.ResponseWriter, r *http.Request, size int64) bool {
	limit := vs.concurrentDownloadLimit
	var inFlight int64
	admit := func() bool {
		inFlight = atomic.LoadInt64(&vs.inFlightDownloadDataSize)
		if !util.UploadAdmits(inFlight, size, limit) {
			return false
		}
		inFlight = atomic.AddInt64(&vs.inFlightDownloadDataSize, size)
		return true
	}

	vs.inFlightDownloadDataLimitCond.L.Lock()
	admitted := admit()
	stats.VolumeServerInFlightDownloadSize.Set(float64(inFlight))
	vs.inFlightDownloadDataLimitCond.L.Unlock()
	if admitted {
		return true
	}
	if !vs.readCookieMatches(r) {
		NotFound(w)
		return false
	}

	stats.VolumeServerHandlerCounter.WithLabelValues(stats.DownloadLimitCond).Inc()
	glog.V(4).Infof("request %s wait because inflight download data %d + %d > %d", r.URL.Path, inFlight, size, limit)
	if vs.tryProxyToReplica(w, r) {
		return false
	}

	// The deadline is set here, not through WaitUntil's timeout, which reads
	// 0 as no deadline: with -inflightDownloadDataTimeout=0 a read over budget
	// is refused at once, as waitForDownloadSlot does.
	ctx, cancel := context.WithTimeout(r.Context(), vs.inflightDownloadDataTimeout)
	defer cancel()
	vs.inFlightDownloadDataLimitCond.L.Lock()
	err := util.WaitUntil(ctx, vs.inFlightDownloadDataLimitCond, 0, admit)
	stats.VolumeServerInFlightDownloadSize.Set(float64(inFlight))
	vs.inFlightDownloadDataLimitCond.L.Unlock()
	if err == nil {
		return true
	}
	if r.Context().Err() != nil {
		glog.V(1).Infof("request %s cancelled from %s: %v", r.URL.Path, r.RemoteAddr, r.Context().Err())
		w.WriteHeader(util.HttpStatusCancelled)
		return false
	}
	glog.V(1).Infof("too many requests: request %s because inflight download data %d + %d > %d, and wait timeout", r.URL.Path, inFlight, size, limit)
	writeJsonError(w, r, http.StatusTooManyRequests,
		fmt.Errorf("request %s because inflight download data %d leaves no room under %d, and wait timeout", r.URL.Path, inFlight, limit))
	return false
}

// readCookieMatches reads the needle's header and reports whether r names it
// with its cookie. A read the budget refuses checks this first, so a request
// without the cookie is answered 404 as an admitted one is, and its status
// does not tell it that the needle exists or whether its size fits. The
// payload is not read, since it has no room in the budget. It reports false
// for a missing or expired needle, also a 404, and true for a request it cannot
// tell, a malformed path or a volume this server does not hold.
func (vs *VolumeServer) readCookieMatches(r *http.Request) bool {
	vid, fid, _, _, _ := parseURLPath(r.URL.Path)
	volumeId, err := needle.NewVolumeId(vid)
	if err != nil {
		return true
	}
	n := new(needle.Needle)
	if err := n.ParsePath(fid); err != nil {
		return true
	}
	v := vs.store.GetVolume(volumeId)
	if v == nil {
		return true
	}
	header, err := v.ReadNeedleHeader(n.Id, r.FormValue("readDeleted") == "true")
	if err != nil {
		return err != storage.ErrorNotFound && err != storage.ErrorDeleted
	}
	return header.Cookie == n.Cookie
}

// releaseDownload gives back what reserveDownload reserved and wakes the
// reads waiting for budget.
func (vs *VolumeServer) releaseDownload(size int64) {
	vs.inFlightDownloadDataLimitCond.L.Lock()
	inFlight := atomic.AddInt64(&vs.inFlightDownloadDataSize, -size)
	stats.VolumeServerInFlightDownloadSize.Set(float64(inFlight))
	vs.inFlightDownloadDataLimitCond.Broadcast()
	vs.inFlightDownloadDataLimitCond.L.Unlock()
}
