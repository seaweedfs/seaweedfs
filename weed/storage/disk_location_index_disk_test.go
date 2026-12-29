package storage

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// No volume of the location can take writes once the disk of its index is full,
// whatever space the data disk has.
func TestDiskSpaceLowOnTheIndexDisk(t *testing.T) {
	savedStatus, savedSameDisk := diskStatusOf, onSameDisk
	t.Cleanup(func() { diskStatusOf, onSameDisk = savedStatus, savedSameDisk })
	var indexDisk *volume_server_pb.DiskStatus
	diskStatusOf = func(string) *volume_server_pb.DiskStatus { return indexDisk }

	type step struct {
		percent float64 // free on the index disk
		wantLow bool
	}
	for _, tc := range []struct {
		name     string
		limit    util.MinFreeSpace
		sameDisk bool
		steps    []step
	}{
		{"1 percent", util.MinFreeSpace{Type: util.AsPercent, Percent: 1}, false, []step{{1.1, false}, {0.9, true}, {1.9, true}, {2.1, false}}},
		{"7 percent are for the data disk", util.MinFreeSpace{Type: util.AsPercent, Percent: 7}, false, []step{{1.1, false}, {0.9, true}}},
		{"no limit", util.MinFreeSpace{Type: util.AsPercent}, false, []step{{0, false}}},
		{"bytes for a big data disk", util.MinFreeSpace{Type: util.AsBytes, Bytes: minFreeTestDiskBytes / 2}, false, []step{{1.1, false}, {0.9, true}}},
		{"a few bytes", util.MinFreeSpace{Type: util.AsBytes, Bytes: minFreeTestDiskBytes / 1000}, false, []step{{0.2, false}, {0.09, true}}},
		{"one disk for both", util.MinFreeSpace{Type: util.AsPercent, Percent: 1}, true, []step{{0, false}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			onSameDisk = func(string, string) bool { return tc.sameDisk }
			location := newMinFreeTestLocation()
			location.MinFreeSpace = tc.limit
			for _, s := range tc.steps {
				indexDisk = readingAt(s.percent)
				if isLow, desc := location.updateDiskSpaceLow(readingAt(90)); isLow != s.wantLow || location.isDiskSpaceLow.Load() != s.wantLow {
					t.Errorf("%.2f%% of the index disk free: low = %t (%s), want %t", s.percent, isLow, desc, s.wantLow)
				}
			}
		})
	}
}
