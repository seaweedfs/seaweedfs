package topology

import (
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

func diskTags(stalled ...bool) (tags []*master_pb.DiskTag) {
	for id, s := range stalled {
		tags = append(tags, &master_pb.DiskTag{DiskId: uint32(id), WriteStalled: s, MaxVolumeCount: 50})
	}
	return tags
}

// stalledDiskTopology has volumes 1 and 2 on the disks 0 and 1 of one server,
// and volume 3 on the only disk of another.
func stalledDiskTopology(t *testing.T) (topo *Topology, two, one *DataNode, vl *VolumeLayout) {
	t.Helper()
	topo, two, vl = sizeTrackingLayout(t)
	one = two.GetRack().GetOrCreateDataNode("127.0.0.1", 8081, 18081, "", "", map[string]uint32{"": 100})
	on := func(vid, disk uint32) *master_pb.VolumeInformationMessage {
		v := sizeTrackingVolume(vid, 1000, false)
		v.DiskId = disk
		return v
	}
	topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{on(1, 0), on(2, 1)}, two)
	topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{on(3, 0)}, one)
	topo.TakeWritableChanges()
	return topo, two, one, vl
}

func pickedVolumes(t *testing.T, vl *VolumeLayout, option *VolumeGrowOption) []needle.VolumeId {
	t.Helper()
	picked := make(map[needle.VolumeId]bool)
	for range 200 {
		vid, count, locations, _, err := vl.PickForWrite(100, option)
		if err != nil || locations.Length() == 0 {
			t.Fatalf("picked %d on %v: %v", vid, locations, err)
		}
		if stalled := vl.onStalledDisk(vid); stalled && count != 1 || !stalled && count != 100 {
			t.Fatalf("volume %d on a stalled disk (%t) picked for %d writes", vid, stalled, count)
		}
		picked[vid] = true
	}
	return slices.Sorted(maps.Keys(picked))
}

func TestAssignAvoidsAStalledDisk(t *testing.T) {
	for _, tc := range []struct {
		name              string
		two, one          []bool // stalled disks
		maxWritable       int
		any, onTwo, onOne []needle.VolumeId
	}{
		{"none", []bool{false, false}, []bool{false}, 0, []needle.VolumeId{1, 2, 3}, []needle.VolumeId{1, 2}, []needle.VolumeId{3}},
		{"one disk", []bool{true, false}, []bool{false}, 0, []needle.VolumeId{2, 3}, []needle.VolumeId{2}, []needle.VolumeId{3}},
		{"one disk, one volume at a time", []bool{true, false}, []bool{false}, 1, []needle.VolumeId{2}, []needle.VolumeId{2}, []needle.VolumeId{3}},
		{"the only disk of a server", []bool{false, false}, []bool{true}, 0, []needle.VolumeId{1, 2}, []needle.VolumeId{1, 2}, []needle.VolumeId{3}},
		{"all", []bool{true, true}, []bool{true}, 0, []needle.VolumeId{1, 2, 3}, []needle.VolumeId{1, 2}, []needle.VolumeId{3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			topo, two, one, vl := stalledDiskTopology(t)
			vl.maxWritableVolumes = tc.maxWritable
			topo.SetStalledDisks(two, diskTags(tc.two...))
			topo.SetStalledDisks(one, diskTags(tc.one...))
			for _, pick := range []struct {
				option *VolumeGrowOption
				want   []needle.VolumeId
			}{
				{&VolumeGrowOption{}, tc.any},
				{&VolumeGrowOption{DataNode: string(two.Id())}, tc.onTwo},
				{&VolumeGrowOption{DataNode: string(one.Id())}, tc.onOne},
			} {
				if got := pickedVolumes(t, vl, pick.option); !slices.Equal(got, pick.want) {
					t.Errorf("picked %v on %q, want %v", got, pick.option.DataNode, pick.want)
				}
			}
			topo.SetStalledDisks(two, diskTags(false, false))
			topo.SetStalledDisks(one, diskTags(false))
			vl.maxWritableVolumes = 0
			if got := pickedVolumes(t, vl, &VolumeGrowOption{}); !slices.Equal(got, []needle.VolumeId{1, 2, 3}) {
				t.Errorf("picked %v with no stalled disk any more, want all", got)
			}
		})
	}
}

// With many other volumes left each of them gets writes, and the fullest one all
// of them if one volume is to be filled at a time.
func TestAssignBesideAStalledDiskUsesAllOtherVolumes(t *testing.T) {
	topo, dn, vl := sizeTrackingLayout(t)
	var volumes []*master_pb.VolumeInformationMessage
	var others []needle.VolumeId
	for vid := uint32(1); vid <= 9; vid++ {
		v := sizeTrackingVolume(vid, uint64(vid), false)
		if vid > 1 {
			v.DiskId = 1
			others = append(others, needle.VolumeId(vid))
		}
		volumes = append(volumes, v)
	}
	volumes[0].Size = 100
	topo.SyncDataNodeRegistration(volumes, dn)
	topo.SetStalledDisks(dn, diskTags(true, false))
	picked := make(map[needle.VolumeId]bool)
	for range 20 {
		for _, vid := range pickedVolumes(t, vl, &VolumeGrowOption{}) {
			picked[vid] = true
		}
	}
	if got := slices.Sorted(maps.Keys(picked)); !slices.Equal(got, others) {
		t.Errorf("picked %v, want %v", got, others)
	}
	vl.maxWritableVolumes = 1
	if got := pickedVolumes(t, vl, &VolumeGrowOption{}); !slices.Equal(got, []needle.VolumeId{9}) {
		t.Errorf("picked %v, want the fullest one that is not stalled", got)
	}
}

// The file ids a filer has in stock would keep going to the disk.
func TestClientsDropFileIdsOnAStalledDiskOnce(t *testing.T) {
	topo, two, _, vl := stalledDiskTopology(t)
	for i, want := range [][]uint32{{1}, nil} {
		topo.SetStalledDisks(two, diskTags(true, false))
		topo.SetStalledDisks(two, nil) // not a full report
		var got []uint32
		for _, location := range topo.TakeWritableChanges() {
			got = append(got, location.UnwritableVids...)
		}
		if !slices.Equal(got, want) {
			t.Errorf("heartbeat %d: clients drop %v, want %v", i+1, got, want)
		}
	}
	if writable, _ := vl.GetWritableVolumeCount(); writable != 3 {
		t.Errorf("%d writable volumes, want 3", writable)
	}
}

// Volumes on a stalled disk count as used up, and new ones go where a disk is
// left that is not stalled.
func TestGrowthWithAStalledDisk(t *testing.T) {
	topo, two, one, vl := stalledDiskTopology(t)
	option := &VolumeGrowOption{DiskType: types.HardDriveType}
	onOne := &VolumeGrowOption{DiskType: types.HardDriveType, DataNode: string(one.Id())}
	check := func(when string, grow, growOnOne, usedUp, freeOnTwo, freeOnOne bool) {
		t.Helper()
		if got := vl.ShouldGrowVolumes(); got != grow {
			t.Errorf("%s: should grow = %t, want %t", when, got, grow)
		}
		if got := vl.ShouldGrowVolumesWithinLocation(onOne); got != growOnOne {
			t.Errorf("%s: should grow on the second server = %t, want %t", when, got, growOnOne)
		}
		if got := vl.usedUpBy(1, option, time.Nanosecond); got != usedUp {
			t.Errorf("%s: used up by a write to volume 1 = %t, want %t", when, got, usedUp)
		}
		if free := two.AvailableSpaceFor(option) > 0; free != freeOnTwo {
			t.Errorf("%s: room on the first server = %t, want %t", when, free, freeOnTwo)
		}
		if free := one.AvailableSpaceFor(option) > 0; free != freeOnOne {
			t.Errorf("%s: room on the second server = %t, want %t", when, free, freeOnOne)
		}
	}
	check("no stalled disk", false, false, false, true, true)
	topo.SetStalledDisks(two, diskTags(true, false))
	check("one stalled disk", false, false, false, true, true)
	vl.SetVolumeCrowded(2)
	vl.SetVolumeCrowded(3)
	check("the other volumes are crowded", true, false, true, true, true)
	if !vl.usedUpBy(2, option, 0) {
		t.Error("not used up by a write to a crowded volume beside one on a stalled disk")
	}
	topo.SetStalledDisks(one, diskTags(true))
	check("the only disk of the second server is stalled", true, true, true, true, false)
	writables := vl.CloneWritableVolumes()
	if vl.ShouldGrowVolumesByDcAndRack(&writables, one.GetDataCenter().Id(), one.GetRack().Id()) {
		t.Error("the rack counts as uncovered with a volume left on a healthy disk")
	}
	topo.SetStalledDisks(two, diskTags(true, true))
	if !vl.ShouldGrowVolumesByDcAndRack(&writables, one.GetDataCenter().Id(), one.GetRack().Id()) {
		t.Error("the rack counts as covered with all its disks stalled")
	}
	check("all disks are stalled", true, true, true, false, false)
	if vl.usedUpBy(1, option, time.Hour) {
		t.Error("the next write to a stalled disk looked again at whether growth can run")
	}
}

// The free slots of a stalled disk are no room, and neither is another disk
// that is full or reports no slots.
func TestFreeSlotsBesideAStalledDisk(t *testing.T) {
	topo, two, _, _ := stalledDiskTopology(t) // one volume on each disk
	option := &VolumeGrowOption{DiskType: types.HardDriveType}
	for _, tc := range []struct{ slots, want int64 }{{50, 49}, {1, 0}, {0, 0}} {
		topo.SetStalledDisks(two, []*master_pb.DiskTag{{DiskId: 0, WriteStalled: true, MaxVolumeCount: 50}, {DiskId: 1, MaxVolumeCount: tc.slots}})
		if got := two.AvailableSpaceFor(option); got != tc.want {
			t.Errorf("%d free slots with %d on the other disk, want %d", got, tc.slots, tc.want)
		}
	}
	two.AddOrUpdateEcShard(&erasure_coding.EcVolumeInfo{VolumeId: 9, DiskId: 1, ShardsInfo: erasure_coding.ShardsInfoFromVolumeEcShardInformationMessage(
		&master_pb.VolumeEcShardInformationMessage{Id: 9, EcIndexBits: 1<<11 - 1})})
	topo.SetStalledDisks(two, diskTags(true, false))
	if got := two.AvailableSpaceFor(option); got != 47 {
		t.Errorf("%d free slots with 11 shards on the other disk, want 47", got)
	}
}

// Growth registers a volume before the server has told its disk, which is not
// taken for disk 0. Clients drop what they have in stock for it when it turns out
// to be on a disk that was stalled before.
func TestNewVolumeIsOnNoStalledDiskUntilReported(t *testing.T) {
	topo, two, _, vl := stalledDiskTopology(t)
	option := &VolumeGrowOption{DiskType: types.HardDriveType}
	topo.SetStalledDisks(two, diskTags(true, false))
	topo.TakeWritableChanges()
	add := func(vid, disk uint32, reported bool) {
		t.Helper()
		info, err := storage.NewVolumeInfo(sizeTrackingVolume(vid, 0, false))
		if err != nil {
			t.Fatal(err)
		}
		if info.DiskId = disk; reported {
			two.AddOrUpdateVolume(info)
		} else {
			two.AddProvisionalVolume(info)
		}
		topo.RegisterVolumeLayout(info, two)
	}
	check := func(when string, onStalled []needle.VolumeId, dropped []uint32, slots int64) {
		t.Helper()
		topo.SetStalledDisks(two, nil) // new volumes come without the state of the disks
		var got []needle.VolumeId
		for _, vid := range []needle.VolumeId{1, 2, 4, 5} {
			if vl.onStalledDisk(vid) {
				got = append(got, vid)
			}
		}
		if !slices.Equal(got, onStalled) {
			t.Errorf("%s: volumes %v on a stalled disk, want %v", when, got, onStalled)
		}
		var drop []uint32
		for _, location := range topo.TakeWritableChanges() {
			drop = append(drop, location.UnwritableVids...)
		}
		if !slices.Equal(drop, dropped) {
			t.Errorf("%s: clients drop %v, want %v", when, drop, dropped)
		}
		if free := two.AvailableSpaceFor(option); free != slots {
			t.Errorf("%s: %d free slots, want %d", when, free, slots)
		}
	}
	check("before", []needle.VolumeId{1}, nil, 49)
	add(4, 0, false)
	add(5, 0, false)
	if free := two.AvailableSpaceFor(option); free != 47 {
		t.Errorf("%d free slots after two volumes were made, want 47", free)
	}
	check("not reported yet", []needle.VolumeId{1}, nil, 47)
	add(4, 0, true)
	add(5, 1, true)
	check("reported", []needle.VolumeId{1, 4}, []uint32{4}, 48)
}

// A filer that was away when the disk stalled learns it when it is back.
func TestReconnectNamesVolumesOnAStalledDisk(t *testing.T) {
	topo, two, _, _ := stalledDiskTopology(t)
	for _, tc := range []struct {
		stalled bool
		want    []uint32
	}{{true, []uint32{1}}, {false, nil}} {
		topo.SetStalledDisks(two, diskTags(tc.stalled, false))
		var got []uint32
		for _, location := range topo.ToVolumeLocations() {
			got = append(got, location.UnwritableVids...)
		}
		if !slices.Equal(got, tc.want) {
			t.Errorf("disk 0 stalled %t: told to drop %v, want %v", tc.stalled, got, tc.want)
		}
	}
}
