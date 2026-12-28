package shell

import "testing"

// A server whose disks fail reports neither slots nor bytes. The others are
// still ranked by their disk usage.
func TestBalanceByDiskUsageLeavesOutAServerWithoutSlots(t *testing.T) {
	const gb = 1024 * 1024 * 1024
	physicalFull := makeByteNode("physical-full", 2000, 1000*gb, 10*gb, mkByteVolumes(1, 5, 1000)) // 99% used
	dataHeavy := makeByteNode("data-heavy", 2000, 1000*gb, 530*gb, mkByteVolumes(101, 20, 1000))   // 47% used, more volume bytes
	target := makeByteNode("target", 2000, 1000*gb, 900*gb, mkByteVolumes(201, 1, 1000))           // 10% used
	failing := makeByteNode("failing", 0, 0, 0, nil)

	c := &commandVolumeBalance{volumeSizeLimitMb: 1024, byDiskUsage: true, diskUsageHighWaterPercent: 90}
	runBalance(t, c, []*Node{physicalFull, dataHeavy, target, failing})
	if full, heavy, failed := volCount(physicalFull), volCount(dataHeavy), volCount(failing); full >= 5 || heavy != 20 || failed != 0 {
		t.Errorf("%d of 5 volumes left on the fullest server, %d of 20 on the one with most data, %d on the failing one", full, heavy, failed)
	}
}
