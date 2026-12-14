package mount

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/server/constants"
)

const (
	// Default quota check interval
	defaultQuotaCheckInterval = 61 * time.Second
	// Faster check interval when approaching quota (within 10%)
	fastQuotaCheckInterval = 5 * time.Second
	// Threshold for switching to fast check (90% of quota)
	quotaWarningThreshold = 0.9
	// The master keeps a volume server whose heartbeats are up to three
	// pulses late, then caches Statistics for 5s; add margin.
	sseStatisticsLag = 3*constants.VolumePulsePeriod + 10*time.Second
)

type ssePublication struct {
	at    time.Time
	bytes int64
}

// uncommittedBytes tracks bytes written locally but not yet reflected in filer statistics.
// This is used for real-time quota enforcement between periodic checks.
var uncommittedBytes int64

// AddUncommittedBytes adds bytes to the uncommitted write counter.
// Called when data is written to the mount.
func (wfs *WFS) AddUncommittedBytes(bytes int64) {
	if wfs.option.Quota > 0 {
		atomic.AddInt64(&uncommittedBytes, bytes)
	}
}

// SubtractUncommittedBytes subtracts bytes from the uncommitted counter.
// Called when data is flushed to filer or on quota refresh.
func (wfs *WFS) SubtractUncommittedBytes(bytes int64) {
	if wfs.option.Quota > 0 {
		current := atomic.AddInt64(&uncommittedBytes, -bytes)
		// Don't let it go negative
		if current < 0 {
			atomic.StoreInt64(&uncommittedBytes, 0)
		}
	}
}

// ResetUncommittedBytes resets the counter after a quota check syncs with filer.
func (wfs *WFS) ResetUncommittedBytes() {
	atomic.StoreInt64(&uncommittedBytes, 0)
}

// GetUncommittedBytes returns the current uncommitted byte count.
func (wfs *WFS) GetUncommittedBytes() int64 {
	return atomic.LoadInt64(&uncommittedBytes)
}

// IsOverQuotaWithUncommitted checks if quota is exceeded including uncommitted writes.
// This provides real-time quota enforcement between periodic checks.
func (wfs *WFS) IsOverQuotaWithUncommitted() bool {
	return wfs.isOverQuotaAfter(0)
}

// isOverQuotaAfter reports whether charging growth more bytes on top of the
// uncommitted writes would exceed the quota.
func (wfs *WFS) isOverQuotaAfter(growth uint64) bool {
	wfs.quotaMu.Lock()
	defer wfs.quotaMu.Unlock()
	return wfs.isOverQuotaAfterLocked(growth)
}

func (wfs *WFS) isOverQuotaAfterLocked(growth uint64) bool {
	if wfs.option.Quota <= 0 {
		return false
	}
	if wfs.IsOverQuota {
		return true
	}
	uncommitted := atomic.LoadInt64(&uncommittedBytes)
	_, usedSize := wfs.diskSizes()
	headroom := wfs.option.Quota - int64(usedSize) - uncommitted - wfs.ssePendingQuota - wfs.ssePublishedQuota
	return headroom < 0 || growth > uint64(headroom)
}

// Reserve before staging, across every open SSE handle on this mount. The
// periodic Filer statistics cannot include bytes that have not been published.
func (wfs *WFS) reserveSSEQuota(growth int64) bool {
	if wfs.option.Quota <= 0 {
		return true
	}
	wfs.quotaMu.Lock()
	defer wfs.quotaMu.Unlock()
	if wfs.isOverQuotaAfterLocked(uint64(growth)) {
		return false
	}
	wfs.ssePendingQuota += growth
	return true
}

func (wfs *WFS) settleSSEQuota(reserved, published int64) {
	if wfs.option.Quota <= 0 || reserved == 0 {
		return
	}
	wfs.quotaMu.Lock()
	defer wfs.quotaMu.Unlock()
	wfs.ssePendingQuota -= reserved
	if published <= 0 {
		return
	}
	wfs.ssePublishedQuota += published
	wfs.ssePublished = append(wfs.ssePublished, ssePublication{at: time.Now(), bytes: published})
}

func (wfs *WFS) loopCheckQuota() {

	// Skip quota checking if no quota is set
	if wfs.option.Quota <= 0 {
		return
	}

	// Check quota immediately on mount, don't wait for first interval
	wfs.checkQuotaOnce()

	for {
		// Adaptive interval: check more frequently when approaching quota
		interval := wfs.getQuotaCheckInterval()
		time.Sleep(interval)

		if wfs.option.Quota <= 0 {
			continue
		}

		wfs.checkQuotaOnce()
	}
}

// getQuotaCheckInterval returns the check interval based on current usage.
// Returns a shorter interval when approaching quota limit.
func (wfs *WFS) getQuotaCheckInterval() time.Duration {
	if wfs.option.Quota <= 0 {
		return defaultQuotaCheckInterval
	}

	_, usedSize := wfs.diskSizes()
	uncommitted := atomic.LoadInt64(&uncommittedBytes)
	wfs.quotaMu.Lock()
	totalUsed := int64(usedSize) + uncommitted + wfs.ssePublishedQuota
	wfs.quotaMu.Unlock()

	// If we're at 90% or more of quota, check more frequently
	if float64(totalUsed) >= float64(wfs.option.Quota)*quotaWarningThreshold {
		return fastQuotaCheckInterval
	}
	return defaultQuotaCheckInterval
}

func (wfs *WFS) checkQuotaOnce() {
	err := wfs.withFilerClient(context.Background(), false, wfs.filerRPCWait(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {

		request := &filer_pb.StatisticsRequest{
			Collection:  wfs.option.Collection,
			Replication: wfs.option.Replication,
			Ttl:         fmt.Sprintf("%ds", wfs.option.TtlSec),
			DiskType:    string(wfs.option.DiskType),
		}

		wfs.stats.Lock()
		quotaRefresh := wfs.stats.quotaRefresh
		wfs.stats.Unlock()
		requested := time.Now()
		resp, err := client.Statistics(ctx, request)
		if err != nil {
			glog.V(0).Infof("reading quota usage %v: %v", request, err)
			return err
		}
		glog.V(4).Infof("read quota usage: %+v", resp)

		// Install the snapshot and retire its charges atomically for reservations.
		wfs.quotaMu.Lock()
		defer wfs.quotaMu.Unlock()
		wfs.installQuotaStats(resp, requested, quotaRefresh)

		// Reset uncommitted counter since we now have fresh data from filer
		wfs.ResetUncommittedBytes()

		_, usedSize := wfs.diskSizes()
		isOverQuota := int64(usedSize) > wfs.option.Quota
		if isOverQuota && !wfs.IsOverQuota {
			glog.Warningf("Quota Exceeded! quota:%d used:%d", wfs.option.Quota, usedSize)
		} else if !isOverQuota && wfs.IsOverQuota {
			glog.Warningf("Within quota limit! quota:%d used:%d", wfs.option.Quota, usedSize)
		}
		wfs.IsOverQuota = isOverQuota

		return nil
	})

	if err != nil {
		glog.Warningf("read quota usage: %v", err)
	}
}

// Statistics has no publication watermark and can be served from cache. A
// reply retires the observed increase from charges published before it was
// requested, and every charge published sseStatisticsLag before that, which
// it reflects even when other deletes kept the usage from rising.
// Caller holds quotaMu. StatFs and quota polling use the same accounting.
func (wfs *WFS) installQuotaStats(resp *filer_pb.StatisticsResponse, requested time.Time, quotaRefresh uint64) {
	wfs.stats.Lock()
	defer wfs.stats.Unlock()
	// A newer snapshot may already have retired the charges this one predates.
	if wfs.stats.quotaRefresh == quotaRefresh {
		wfs.replaceStatsLocked(resp, requested)
	}
}

func (wfs *WFS) replaceStatsLocked(resp *filer_pb.StatisticsResponse, requested time.Time) {
	old, used := wfs.stats.UsedSize, resp.UsedSize
	if wfs.option.LogicalDiskUsage && resp.LogicalTotalSize > 0 {
		old, used = wfs.stats.LogicalUsedSize, resp.LogicalUsedSize
	}
	var increase int64
	if used > old {
		increase = int64(used - old)
	}
	wfs.retireSSEPublished(increase, requested)
	wfs.stats.quotaRefresh++
	wfs.stats.FileCount = resp.FileCount
	wfs.stats.UsedSize = resp.UsedSize
	wfs.stats.TotalSize = resp.TotalSize
	wfs.stats.LogicalUsedSize = resp.LogicalUsedSize
	wfs.stats.LogicalTotalSize = resp.LogicalTotalSize
}

func (wfs *WFS) retireSSEPublished(increase int64, requested time.Time) {
	reflected := requested.Add(-sseStatisticsLag)
	for len(wfs.ssePublished) > 0 && wfs.ssePublished[0].at.Before(requested) {
		p := &wfs.ssePublished[0]
		retire := min(p.bytes, increase)
		if p.at.Before(reflected) {
			retire = p.bytes
		}
		if retire == 0 {
			break
		}
		increase = max(increase-p.bytes, 0)
		p.bytes -= retire
		wfs.ssePublishedQuota -= retire
		if p.bytes > 0 {
			break
		}
		wfs.ssePublished = wfs.ssePublished[1:]
	}
	if len(wfs.ssePublished) == 0 {
		wfs.ssePublished = nil
	}
}
