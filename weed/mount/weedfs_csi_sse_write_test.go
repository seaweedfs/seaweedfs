package mount

import (
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/server/constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestCSISSES3QuotaPublishedDuringRefresh(t *testing.T) {
	f := &statsFiler{total: 1 << 30, release: make(chan struct{})}
	wfs := newPagingWFS(t, util.FullPath("/"), nil, 0)
	startFakeFiler(t, wfs, f)
	wfs.option.Quota = 4 << 20
	wfs.option.SSES3CSIWrite = true
	wfs.ResetUncommittedBytes()
	t.Cleanup(wfs.ResetUncommittedBytes)
	if !wfs.reserveSSEQuota(3 << 20) {
		t.Fatal("initial reservation failed")
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		wfs.checkQuotaOnce()
	}()
	waitUntil(t, "statistics snapshot", func() bool { return f.calls.Load() > 0 })
	wfs.settleSSEQuota(3<<20, 3<<20)
	close(f.release)
	<-done
	if wfs.reserveSSEQuota(2<<20) || !wfs.reserveSSEQuota(1<<20) {
		t.Fatal("late statistics must leave exactly 1 MiB available")
	}
	wfs.settleSSEQuota(1<<20, 0)
	// A later RPC may still return a cached, pre-publication snapshot.

	wfs.checkQuotaOnce()
	if wfs.isOverQuotaAfter(1<<20) || !wfs.isOverQuotaAfter(1<<20+1) {
		t.Error("stale sample dropped the charge")
	}

	// StatFs may see the new usage before the next quota RPC.
	f.used.Store(3 << 20)
	wfs.fetchStats(make(chan struct{}), wfs.stats.quotaRefresh)
	if wfs.isOverQuotaAfter(1<<20) || !wfs.isOverQuotaAfter(1<<20+1) {
		t.Error("statfs double charged the write")
	}
	wfs.checkQuotaOnce()
	if wfs.isOverQuotaAfter(1<<20) || !wfs.isOverQuotaAfter(1<<20+1) {
		t.Error("quota refresh double charged the write")
	}
	f.used.Store(0)
	wfs.checkQuotaOnce()
	if !wfs.reserveSSEQuota(4 << 20) {
		t.Fatal("next refresh did not retire the previous charge")
	}
}

// A statfs response may arrive after a newer quota snapshot has already
// retired local charges. It must not restore the older usage.
func TestCSISSES3QuotaIgnoresEarlierStatfs(t *testing.T) {
	wfs := newPagingWFS(t, util.FullPath("/"), nil, 0)
	startFakeFiler(t, wfs, &statsFiler{total: 1 << 30})
	wfs.option.Quota = 4 << 20
	wfs.option.SSES3CSIWrite = true
	wfs.stats.quotaRefresh = 1
	wfs.stats.UsedSize = 3 << 20
	wfs.fetchStats(make(chan struct{}), 0)
	if wfs.reserveSSEQuota(2 << 20) {
		t.Fatal("statfs overwrote a more recent quota snapshot")
	}
}

// A quota reply may arrive after a newer statfs snapshot has already retired
// local charges. It must not restore the older usage.
func TestCSISSES3QuotaIgnoresEarlierQuotaReply(t *testing.T) {
	f := &statsFiler{total: 1 << 30, release: make(chan struct{})}
	wfs := newPagingWFS(t, util.FullPath("/"), nil, 0)
	startFakeFiler(t, wfs, f)
	wfs.option.Quota = 4 << 20
	wfs.option.SSES3CSIWrite = true
	wfs.ResetUncommittedBytes()
	t.Cleanup(wfs.ResetUncommittedBytes)
	if !wfs.reserveSSEQuota(3 << 20) {
		t.Fatal("initial reservation failed")
	}
	wfs.settleSSEQuota(3<<20, 3<<20)
	done := make(chan struct{})
	go func() {
		defer close(done)
		wfs.checkQuotaOnce()
	}()
	waitUntil(t, "statistics snapshot", func() bool { return f.calls.Load() > 0 })
	wfs.quotaMu.Lock()
	wfs.stats.Lock()
	wfs.replaceStatsLocked(&filer_pb.StatisticsResponse{TotalSize: 1 << 30, UsedSize: 3 << 20}, time.Now())
	wfs.stats.Unlock()
	wfs.quotaMu.Unlock()
	close(f.release)
	<-done
	if wfs.reserveSSEQuota(2<<20) || !wfs.reserveSSEQuota(1<<20) {
		t.Fatal("an earlier quota reply restored the older usage")
	}
}

// A quota refresh discards the statfs reply in flight, so it installs every
// field that reply would have.
func TestCSISSES3QuotaRefreshInstallsFileCount(t *testing.T) {
	wfs := newPagingWFS(t, util.FullPath("/"), nil, 0)
	startFakeFiler(t, wfs, &statsFiler{total: 1 << 30, files: 7})
	wfs.option.Quota = 4 << 20
	wfs.checkQuotaOnce()
	if got := wfs.stats.FileCount; got != 7 {
		t.Fatalf("file count after a quota refresh = %d, want 7", got)
	}
}

func ageSSEPublished(wfs *WFS) {
	wfs.quotaMu.Lock()
	defer wfs.quotaMu.Unlock()
	for i := range wfs.ssePublished {
		wfs.ssePublished[i].at = wfs.ssePublished[i].at.Add(-sseStatisticsLag)
	}
}

// Deleting another file can keep the usage from rising across a publication.
func TestCSISSES3QuotaRetiresReflectedChargeWithoutGrowth(t *testing.T) {
	f := &statsFiler{total: 1 << 30}
	f.used.Store(3 << 20)
	wfs := newPagingWFS(t, util.FullPath("/"), nil, 0)
	startFakeFiler(t, wfs, f)
	wfs.option.Quota = 4 << 20
	wfs.option.SSES3CSIWrite = true
	wfs.ResetUncommittedBytes()
	t.Cleanup(wfs.ResetUncommittedBytes)
	wfs.checkQuotaOnce()
	if !wfs.reserveSSEQuota(1 << 20) {
		t.Fatal("initial reservation failed")
	}
	wfs.settleSSEQuota(1<<20, 1<<20)

	wfs.checkQuotaOnce()
	if !wfs.isOverQuotaAfter(1) {
		t.Fatal("a sample taken right after the publication retired its charge")
	}
	ageSSEPublished(wfs)
	for i := 0; i < 2; i++ {
		wfs.checkQuotaOnce()
		if wfs.isOverQuotaAfter(1<<20) || !wfs.isOverQuotaAfter(1<<20+1) {
			t.Fatalf("refresh %d: want exactly 1 MiB available", i)
		}
	}
}

// A volume server can heartbeat three pulses late and the master then serves
// that usage from its cache, so a reply that soon after the settle may not
// reflect the publication yet.
func TestCSISSES3QuotaKeepsChargeWithinHeartbeatDelay(t *testing.T) {
	f := &statsFiler{total: 1 << 30}
	f.used.Store(3 << 20)
	wfs := newPagingWFS(t, util.FullPath("/"), nil, 0)
	startFakeFiler(t, wfs, f)
	wfs.option.Quota = 4 << 20
	wfs.option.SSES3CSIWrite = true
	wfs.ResetUncommittedBytes()
	t.Cleanup(wfs.ResetUncommittedBytes)
	wfs.checkQuotaOnce()
	if !wfs.reserveSSEQuota(1 << 20) {
		t.Fatal("initial reservation failed")
	}
	wfs.settleSSEQuota(1<<20, 1<<20)
	wfs.quotaMu.Lock()
	wfs.ssePublished[0].at = wfs.ssePublished[0].at.Add(-3*constants.VolumePulsePeriod - time.Second)
	wfs.quotaMu.Unlock()
	wfs.checkQuotaOnce()
	if !wfs.isOverQuotaAfter(1) {
		t.Fatal("a reply within the heartbeat delay retired the charge")
	}
}

// A reply can already count a write that settled while it was in flight.
func TestCSISSES3QuotaRetiresChargeSettledDuringRefresh(t *testing.T) {
	f := &statsFiler{total: 1 << 30, release: make(chan struct{})}
	wfs := newPagingWFS(t, util.FullPath("/"), nil, 0)
	startFakeFiler(t, wfs, f)
	wfs.option.Quota = 4 << 20
	wfs.option.SSES3CSIWrite = true
	wfs.ResetUncommittedBytes()
	t.Cleanup(wfs.ResetUncommittedBytes)
	if !wfs.reserveSSEQuota(3 << 20) {
		t.Fatal("initial reservation failed")
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		wfs.checkQuotaOnce()
	}()
	waitUntil(t, "statistics snapshot", func() bool { return f.calls.Load() > 0 })
	wfs.settleSSEQuota(3<<20, 3<<20)
	f.used.Store(3 << 20)
	close(f.release)
	<-done

	ageSSEPublished(wfs)
	for i := 0; i < 2; i++ {
		wfs.checkQuotaOnce()
		if wfs.isOverQuotaAfter(1<<20) || !wfs.isOverQuotaAfter(1<<20+1) {
			t.Fatalf("refresh %d: want exactly 1 MiB available", i)
		}
	}
}
