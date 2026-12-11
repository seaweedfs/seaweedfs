package storage

import (
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const minFreeTestDiskBytes = uint64(1000) << 30

// readingAt is a disk reading with the given percentage of free space.
func readingAt(percent float64) *volume_server_pb.DiskStatus {
	return &volume_server_pb.DiskStatus{
		All:         minFreeTestDiskBytes,
		Free:        uint64(float64(minFreeTestDiskBytes) * percent / 100),
		PercentFree: float32(percent),
	}
}

func newMinFreeTestLocation() *DiskLocation {
	return &DiskLocation{
		DiskType:     types.HardDriveType,
		MinFreeSpace: util.MinFreeSpace{Type: util.AsPercent, Percent: 7},
	}
}

// A disk whose free space hovers at -minFreeSpacePercent must not turn its
// volumes read-only and writable again on every check.
func TestDiskSpaceLowStaysUntilFreeSpaceIsClearlyBack(t *testing.T) {
	location := newMinFreeTestLocation()

	steps := []struct {
		percent float64
		wantLow bool
	}{
		{7.50, false},
		{6.99, true}, // writes take it under the limit
		{7.02, true}, // a delete gives a little back
		{6.98, true}, // more writes
		{7.05, true}, // vacuum gives back more
		{6.99, true},
		{7.60, true},  // still inside the margin
		{8.00, false}, // clearly back
		{7.50, false}, // writes after the release do not trigger it above the limit
		{6.99, true},  // crossing the limit again does
	}
	flips := 0
	prev := false
	for i, step := range steps {
		isLow, desc := location.updateDiskSpaceLow(readingAt(step.percent))
		if isLow != step.wantLow || location.isDiskSpaceLow.Load() != step.wantLow {
			t.Fatalf("check %d (%.2f%% free): low = %v, flag = %v, want %v (%s)",
				i, step.percent, isLow, location.isDiskSpaceLow.Load(), step.wantLow, desc)
		}
		if isLow != prev {
			flips++
			prev = isLow
		}
	}
	if flips != 3 {
		t.Fatalf("state flipped %d times over the sequence, want 3 (enter, leave, enter)", flips)
	}
}

// A reading without space values (statfs failed before any good reading) is
// low, as on a disk with no space, but that verdict is not remembered: the
// next good reading above the limit releases the location at once.
func TestDiskSpaceLowFromFailedReadingIsNotHeld(t *testing.T) {
	location := newMinFreeTestLocation()

	if isLow, _ := location.updateDiskSpaceLow(&volume_server_pb.DiskStatus{Error: "statfs timeout"}); !isLow {
		t.Fatal("a reading without space values must still be low")
	}
	if !location.isDiskSpaceLow.Load() {
		t.Fatal("flag not set by a reading without space values")
	}
	// 7.5% is above the 7% limit but inside the 1% margin.
	if isLow, desc := location.updateDiskSpaceLow(readingAt(7.5)); isLow {
		t.Fatalf("a good reading above the limit stayed low after a failed one: %s", desc)
	}
	if location.isDiskSpaceLow.Load() {
		t.Fatal("flag still set after a good reading above the limit")
	}

	// A held verdict survives a failed reading in between.
	location.updateDiskSpaceLow(readingAt(6.9))
	location.updateDiskSpaceLow(&volume_server_pb.DiskStatus{Error: "statfs timeout"})
	if isLow, desc := location.updateDiskSpaceLow(readingAt(7.5)); !isLow {
		t.Fatalf("a failed reading between two good ones dropped the held verdict: %s", desc)
	}
}

// A byte limit is held the same way.
func TestDiskSpaceLowStaysUntilFreeSpaceIsClearlyBackForByteLimit(t *testing.T) {
	const limit = uint64(70) << 30
	location := &DiskLocation{
		DiskType:     types.HardDriveType,
		MinFreeSpace: util.MinFreeSpace{Type: util.AsBytes, Bytes: limit, Raw: "70GiB"},
	}
	at := func(free uint64) *volume_server_pb.DiskStatus {
		return &volume_server_pb.DiskStatus{All: minFreeTestDiskBytes, Free: free, PercentFree: float32(float64(free) / float64(minFreeTestDiskBytes) * 100)}
	}
	margin := minFreeTestDiskBytes / 100
	for i, step := range []struct {
		free    uint64
		wantLow bool
	}{
		{limit + 1, false},
		{limit - 1, true},
		{limit + 1, true},
		{limit + margin - 1, true},
		{limit + margin, false},
		{limit + 1, false},
	} {
		if isLow, desc := location.updateDiskSpaceLow(at(step.free)); isLow != step.wantLow {
			t.Fatalf("check %d (free %d): low = %v, want %v (%s)", i, step.free, isLow, step.wantLow, desc)
		}
	}
}

// The flag is read by the heartbeat, the write path and the volumes' read-only
// reports while the disk check updates it.
func TestDiskSpaceLowIsSafeToReadWhileItIsUpdated(t *testing.T) {
	location := newMinFreeTestLocation()

	done := make(chan struct{})
	var readers sync.WaitGroup
	for i := 0; i < 4; i++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-done:
					return
				default:
					_ = location.isDiskSpaceLow.Load()
				}
			}
		}()
	}
	for i := 0; i < 1000; i++ {
		location.updateDiskSpaceLow(readingAt([]float64{6.9, 7.1, 7.5, 8.2, 7.1}[i%5]))
	}
	close(done)
	readers.Wait()
}
