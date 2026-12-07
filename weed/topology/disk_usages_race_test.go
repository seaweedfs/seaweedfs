package topology

import (
	"fmt"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// Heartbeat-style writes insert disk types and adjust counters atomically, so
// readers must hold the read lock over the usages map and snapshot counters.
func TestDiskUsageReadsAgainstConcurrentWrites(t *testing.T) {
	dn := NewDataNode("dn1")
	disk := dn.getOrCreateDiskWithLock("ssd0")
	parent := NewDataNode("parent")

	stop := make(chan struct{})
	// One read pass is awaited before the writes and one after, so the reader
	// cannot be starved into leaving the reads unexercised.
	passes := make(chan struct{}, 2)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			dn.ToInfo()
			disk.ToMap()
			dn.diskUsages.GetMaxVolumeCount()
			dn.diskUsages.negative()
			parent.LinkChildNode(dn)
			parent.UnlinkChildNode(dn.Id())
			if i < 2 {
				passes <- struct{}{}
			}
		}
	}()

	<-passes

	const writes = 2000
	for i := 0; i < writes; i++ {
		if i%2 == 0 {
			dt := types.DiskType(fmt.Sprintf("hdd%d", i%4))
			dn.UpAdjustDiskUsageDelta(dt, &DiskUsageCounts{volumeCount: 1, maxVolumeCount: 1})
		} else {
			disk.UpAdjustDiskUsageDelta(types.DiskType("ssd0"), &DiskUsageCounts{volumeCount: 1, maxVolumeCount: 1})
		}
	}
	<-passes
	close(stop)
	wg.Wait()

	info := dn.ToInfo()
	if info.Volumes != writes || info.Max != writes {
		t.Fatalf("after %d writes: Volumes=%d Max=%d, want %d/%d", writes, info.Volumes, info.Max, writes, writes)
	}
	if got := disk.ToMap().(map[string]interface{})["Volumes"]; got != int64(writes/2) {
		t.Fatalf("disk Volumes = %v, want %d", got, writes/2)
	}
}
