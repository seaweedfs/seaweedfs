package topology

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/sequence"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// Crowding asks for more room to write into, so a read-only volume has nothing
// to say about it. Growth already discounts them by intersecting with the
// writable list, so an entry for one is weight and nothing else.
func TestCrowdedVolumesAreOnesThatCanTakeWrites(t *testing.T) {
	topo := NewTopology("crowd", nil, 10000, 5, false)
	dn := topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("127.0.0.1", 8080, 18080, "", "", map[string]uint32{"": 100})

	// Both are past the growth threshold; only one can be written to.
	topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{
		{Id: 1, Size: 9500, Collection: "c", Version: 3},
		{Id: 2, Size: 9500, Collection: "c", Version: 3, ReadOnly: true},
	}, dn)
	dn.LastSeen = time.Now().Unix()

	// The channels are unbuffered and normally drained by the writable-refresh
	// loop, which is not running here.
	crowded := map[needle.VolumeId]bool{}
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case v := <-topo.chanCrowdedVolumes:
				crowded[v.Id] = true
			case <-topo.chanFullVolumes:
			case <-stop:
				return
			}
		}
	}()
	// The channels are unbuffered, so every send has been received by the time
	// this returns; waiting for the collector to finish covers the recording.
	topo.CollectDeadNodeAndFullVolumes(time.Now().Unix()-1, topo.volumeSizeLimit, 0.9)
	close(stop)
	<-done // the collector owns the map until it returns

	if !crowded[needle.VolumeId(1)] {
		t.Error("a writable volume past the threshold was not reported crowded")
	}
	if crowded[needle.VolumeId(2)] {
		t.Error("a read-only volume was reported crowded, which only adds an entry growth then discounts")
	}
}

// The count growth decides on has to be unchanged by this.
func TestCrowdedCountStillMatchesWritables(t *testing.T) {
	topo := NewTopology("crowd", nil, 10000, 5, false)
	dn := topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("127.0.0.1", 8080, 18080, "", "", map[string]uint32{"": 100})
	topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{
		{Id: 1, Size: 9500, Collection: "c", Version: 3},
	}, dn)

	rp, _ := super_block.NewReplicaPlacementFromString("000")
	vl := topo.GetVolumeLayout("c", rp, needle.EMPTY_TTL, types.HardDriveType)
	vl.SetVolumeCrowded(needle.VolumeId(1))

	writable, crowded := vl.GetWritableVolumeCount()
	if writable != 1 || crowded != 1 {
		t.Errorf("writable=%d crowded=%d, want 1 and 1", writable, crowded)
	}
}

// SetVolumeCrowded mutates the crowded map while GetWritableVolumeCount reads
// it on the Assign hot path. Under RLock both could run at once and the Go
// runtime aborts with "concurrent map read and map write". Run with -race to
// reproduce the original bug; the write lock makes this pass.
func TestSetVolumeCrowdedNoRaceWithGetWritableVolumeCount(t *testing.T) {
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	vl := NewVolumeLayout(rp, needle.EMPTY_TTL, types.HardDriveType, 10000, false)
	// GetWritableVolumeCount iterates vl.writables, so give it something to
	// read while the crowded map is being mutated.
	vl.writables = []needle.VolumeId{1, 2, 3}

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					vl.SetVolumeCrowded(needle.VolumeId(2))
				}
			}
		}()
	}
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					vl.GetWritableVolumeCount()
				}
			}
		}()
	}

	// The race detector needs only a brief window to flag a concurrent
	// map read/write; let the goroutines hammer the lock briefly.
	time.Sleep(50 * time.Millisecond)
	close(stop)
	wg.Wait()
}

func TestAssignGrowsOnceNoUncrowdedWritableIsLeft(t *testing.T) {
	volumes := func(sizes ...int) string {
		var list []string
		for i, size := range sizes {
			list = append(list, fmt.Sprintf(`{"id":%d, "size":%d, "replication":"000"}`, i+1, size))
		}
		return strings.Join(list, ",")
	}
	dc2 := `, "dc2":{"rack1":{"server2":{"volumes":[{"id":9, "size":1000, "replication":"000"}], "limit":10}}}`
	for _, tc := range []struct {
		name     string
		volumes  string
		limit    int
		otherDC  string
		dc       string
		dataSize uint64
		want     bool
	}{
		{"another volume still has room", volumes(8500, 1000), 10, "", "", 600, false},
		{"the write crowds the last volume", volumes(8500), 10, "", "", 600, true},
		{"the write fills the last volume", volumes(8500), 10, "", "", 2000, true},
		{"the write crowds the last volume in the data center", volumes(8500), 10, dc2, "dc1", 600, true},
		{"no slot is left for a new volume", volumes(8500), 1, "", "", 600, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			layout := fmt.Sprintf(`{"dc1":{"rack1":{"server1":{"volumes":[%s], "limit":%d}}}%s}`, tc.volumes, tc.limit, tc.otherDC)
			topo, vl := setupPickTest(t, layout, 10000)
			option := &VolumeGrowOption{ReplicaPlacement: vl.rp, DataCenter: tc.dc}
			_, _, _, shouldGrow, err := topo.PickForWrite(1, option, vl, tc.dataSize)
			if err != nil {
				t.Fatalf("pick: %v", err)
			}
			if shouldGrow != tc.want {
				t.Errorf("shouldGrow = %v, want %v", shouldGrow, tc.want)
			}
		})
	}
}

// While a grow is pending the assign could not queue another, so it skips the
// layout and topology scans that decide one.
func TestAssignAsksNoGrowthWhileOneIsPending(t *testing.T) {
	topo, vl := setupPickTest(t, `{"dc1":{"rack1":{"server1":{"volumes":[{"id":1, "size":8500, "replication":"000"}], "limit":10}}}}`, 10000)
	vl.AddGrowRequestIfAbsent()
	option := &VolumeGrowOption{ReplicaPlacement: vl.rp}
	if _, _, _, shouldGrow, err := topo.PickForWrite(1, option, vl, 600); err != nil || shouldGrow {
		t.Errorf("shouldGrow = %v, err = %v; want false with a grow pending", shouldGrow, err)
	}
}

// A write that crowds the last volume asks for growth, but while growth is
// refused or nobody claims it, the writes after it would each walk the layout
// and the topology to ask again: a location is looked at once a pulse.
func TestAssignAsksGrowthOncePerPulse(t *testing.T) {
	topo, vl := setupPickTest(t, `{"dc1":{"rack1":{"server1":{"volumes":[{"id":1, "size":9100, "replication":"000"}], "limit":10}}}}`, 10000)
	pick := func(dataCenter string) bool {
		option := &VolumeGrowOption{ReplicaPlacement: vl.rp, DataCenter: dataCenter}
		_, _, _, shouldGrow, err := topo.PickForWrite(1, option, vl, 1)
		if err != nil {
			t.Fatalf("pick: %v", err)
		}
		return shouldGrow
	}
	if !pick("") {
		t.Fatal("the write that crowded the last volume asked for no growth")
	}
	if pick("") {
		t.Error("a write in the same pulse looked again at whether growth can run")
	}
	if !pick("dc1") {
		t.Error("a write that crowded the data center did not ask because a write elsewhere did")
	}
	vl.growthChecks[growthLocation{}] = growthCheck{at: time.Now().Add(-time.Duration(topo.pulse) * time.Second)}
	if !pick("") {
		t.Error("a write a pulse later did not ask again for the growth nobody claimed")
	}
}

// A look that finds a volume left must not hide that the volume is crowded a
// moment later. A location found used up is left alone for the interval, unless
// a volume comes.
func TestLocationWithAVolumeLeftIsLookedAtAgainSoon(t *testing.T) {
	for _, dataCenter := range []string{"", "dc1"} {
		topo, vl := setupPickTest(t, `{"dc1":{"rack1":{"server1":{"volumes":[{"id":1, "size":9100, "replication":"000"}, {"id":2, "size":1000, "replication":"000"}], "limit":10}}}}`, 10000)
		option := &VolumeGrowOption{ReplicaPlacement: vl.rp, DataCenter: dataCenter}
		synctest.Test(t, func(t *testing.T) {
			check := func(when string, want bool) {
				t.Helper()
				if got := vl.usedUpBy(1, option, 5*time.Second); got != want {
					t.Errorf("data center %q, %s: used up = %v, want %v", dataCenter, when, got, want)
				}
			}
			vl.RecordAssign(1, 1)
			check("a volume is left", false)
			vl.RecordAssign(2, 8100)
			check("looked at just now", false)
			time.Sleep(roomLeftCheckInterval)
			check("the last volume is crowded", true)
			time.Sleep(4 * time.Second)
			check("found used up within the interval", false)
			time.Sleep(time.Second)
			check("found used up an interval ago", true)
			topo.IncrementalSyncDataNodeRegistration([]*master_pb.VolumeShortInformationMessage{{Id: 3, Version: 3}}, nil, vl.Lookup(1)[0])
			check("a volume has come", false)
			vl.RecordAssign(3, 9100)
			time.Sleep(roomLeftCheckInterval)
			check("that one is crowded as well", true)
		})
	}
}

// A look that takes long, as in a huge layout, is the only one at the location
// meanwhile, and the next one waits longer.
func TestLongLookAtALocation(t *testing.T) {
	_, vl := setupPickTest(t, `{"dc1":{"rack1":{"server1":{"volumes":[{"id":1, "size":9100, "replication":"000"}, {"id":2, "size":1000, "replication":"000"}], "limit":10}}}}`, 10000)
	option := &VolumeGrowOption{ReplicaPlacement: vl.rp, DataCenter: "dc1"}
	vl.RecordAssign(1, 1)
	look := func() chan bool {
		done := make(chan bool, 1)
		go func() { done <- vl.usedUpBy(1, option, time.Hour) }()
		return done
	}
	check := func() (last growthCheck, looked bool) {
		vl.growthCheckLock.Lock()
		defer vl.growthCheckLock.Unlock()
		last, looked = vl.growthChecks[growthLocation{dataCenter: "dc1"}]
		return
	}

	server := vl.Lookup(1)[0]
	server.Lock() // holds up the look, which asks the server for its volumes
	first := look()
	for looked := false; !looked; _, looked = check() {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(roomLeftCheckInterval)
	select {
	case <-look():
	case <-time.After(10 * time.Second):
		t.Error("a second write looks while the first one still does")
	}
	server.Unlock()

	if <-first {
		t.Error("used up with a volume left")
	}
	if last, _ := check(); last.wait < roomLeftCheckShare*roomLeftCheckInterval {
		t.Errorf("looked at again %v after a look of more than %v", last.wait, roomLeftCheckInterval)
	}

	// A volume that becomes writable during a look outdates it.
	forget := func() {
		vl.growthCheckLock.Lock()
		defer vl.growthCheckLock.Unlock()
		clear(vl.growthChecks)
	}
	forget()
	server.Lock()
	outdated := look()
	for looked := false; !looked; _, looked = check() {
		time.Sleep(time.Millisecond)
	}
	forget()
	server.Unlock()
	<-outdated
	if last, looked := check(); looked {
		t.Errorf("an outdated look puts the next one off by %v", last.wait)
	}
}

// Seven volumes of 1000 MB written at 500 MB/s get crowded nearly together and
// are full a second and a half later. The growth has to be asked for in between,
// although writes to the first crowded ones have found the others with room.
func TestGrowthStaysAheadOfASteadyWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		topo := NewTopology("weedfs", sequence.NewMemorySequencer(), 1000<<20, 5, false)
		topo.RaftServer = &countingRaftServer{topo: topo}
		dn := topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
			GetOrCreateDataNode("127.0.0.1", 8080, 18080, "", "", map[string]uint32{"": 100})
		rp, _ := super_block.NewReplicaPlacementFromString("000")
		vl := topo.GetVolumeLayout("", rp, needle.EMPTY_TTL, types.HardDriveType)
		volumes, grows := uint32(0), 0
		grow := func() {
			for range 7 {
				volumes++
				topo.IncrementalSyncDataNodeRegistration([]*master_pb.VolumeShortInformationMessage{{Id: volumes, Version: 3}}, nil, dn)
			}
		}
		grow()
		for start := time.Now(); time.Since(start) < time.Minute; time.Sleep(8 * time.Millisecond) {
			_, _, _, shouldGrow, err := topo.PickForWrite(1, &VolumeGrowOption{ReplicaPlacement: rp}, vl, 4<<20)
			if err != nil {
				t.Fatalf("%v into the write, after %d grows: %v", time.Since(start), grows, err)
			}
			if shouldGrow && vl.AddGrowRequestIfAbsent() {
				grows++
				time.AfterFunc(300*time.Millisecond, func() {
					grow()
					vl.DoneGrowRequest()
				})
			}
		}
		if grows < 4 || grows > 5 {
			t.Errorf("%d grows of seven volumes for 30 GB", grows)
		}
	})
}
