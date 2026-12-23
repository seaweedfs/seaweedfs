package topology

import (
	"math"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/sequence"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

func newGrowthFenceTopology() (*Topology, *VolumeGrowOption) {
	topo := NewTopology("test", sequence.NewMemorySequencer(), 32*1024, 5, false)
	return topo, &VolumeGrowOption{Collection: "bucket", collection: topo.getOrCreateCollection("bucket")}
}

func TestGrowthFenceWaitsForTheVolumeInFlight(t *testing.T) {
	topo, option := newGrowthFenceTopology()
	c := option.collection

	if !topo.lockForGrowth(option) {
		t.Fatal("growth refused by a collection nothing is deleting")
	}
	fenced := make(chan func(), 1)
	go func() { fenced <- c.FenceGrowth() }()
	select {
	case <-fenced:
		t.Fatal("FenceGrowth returned while growth was still creating a volume")
	case <-time.After(100 * time.Millisecond):
	}
	c.unlockForGrowth()

	var unfence func()
	select {
	case unfence = <-fenced:
	case <-time.After(5 * time.Second):
		t.Fatal("FenceGrowth did not return after the volume in flight finished")
	}
	if topo.lockForGrowth(option) {
		t.Fatal("growth entered a collection being deleted")
	}

	unfence()
	if !topo.lockForGrowth(option) {
		t.Fatal("growth still refused after a failed delete lifted the fence")
	}
	c.unlockForGrowth()
}

func TestGrowthStaysOutOfARecreatedCollection(t *testing.T) {
	topo, option := newGrowthFenceTopology()

	option.collection.FenceGrowth()
	topo.DeleteCollection("bucket")
	topo.getOrCreateCollection("bucket")

	if topo.lockForGrowth(option) {
		t.Fatal("growth that started before the delete entered the collection recreated under the same name")
	}
}

func TestGrowthFollowsACollectionDroppedForBeingEmpty(t *testing.T) {
	topo, option := newGrowthFenceTopology()

	topo.DeleteCollection("bucket")

	if !topo.lockForGrowth(option) {
		t.Fatal("growth refused after its collection was dropped without a delete")
	}
	defer option.collection.unlockForGrowth()
	if published, _ := topo.FindCollection("bucket"); published != option.collection {
		t.Error("growth did not follow the collection now published under its name")
	}
}

func TestEmptiedCollectionStaysPublishedWhileHeld(t *testing.T) {
	topo, option := newGrowthFenceTopology()
	c := option.collection
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	dn := NewDataNode("dn1")
	emptyLayout := func() {
		topo.UnRegisterVolumeLayout(storage.VolumeInfo{Id: 1, Collection: "bucket", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL}, dn)
	}

	if !topo.lockForGrowth(option) {
		t.Fatal("growth refused by a collection nothing is deleting")
	}
	emptyLayout()
	if published, _ := topo.FindCollection("bucket"); published != c {
		t.Error("collection dropped while growth was creating a volume in it")
	}
	c.unlockForGrowth()

	unfence := c.FenceGrowth()
	emptyLayout()
	if published, _ := topo.FindCollection("bucket"); published != c {
		t.Error("collection being deleted dropped before the delete listed its servers")
	}
	unfence()

	emptyLayout()
	if _, found := topo.FindCollection("bucket"); found {
		t.Error("idle empty collection still published")
	}
}

// An emptied-layout cleanup that passed its fence check unpublishes the
// collection while the delete waits to fence it, and growth then publishes a
// new one under the name. The delete must fence and list that one.
func TestDeleteFencesTheCollectionPublishedSinceItsLookup(t *testing.T) {
	topo, option := newGrowthFenceTopology()
	c := option.collection

	c.growth.lock.Lock()
	type result struct {
		c      *Collection
		finish func(bool)
	}
	fenced := make(chan result, 1)
	go func() {
		fc, finish, _ := topo.FenceGrowth("bucket")
		fenced <- result{fc, finish}
	}()
	for deadline := time.Now().Add(5 * time.Second); !c.isDeleting(); {
		if time.Now().After(deadline) {
			t.Fatal("FenceGrowth did not mark the collection as being deleted")
		}
		time.Sleep(time.Millisecond)
	}
	topo.DeleteCollection("bucket")
	replacement := topo.getOrCreateCollection("bucket")
	c.growth.lock.Unlock()

	var got result
	select {
	case got = <-fenced:
	case <-time.After(5 * time.Second):
		t.Fatal("FenceGrowth did not return")
	}
	if got.c != replacement {
		t.Fatal("the delete fenced a collection no longer published under its name")
	}
	if !replacement.isDeleting() || c.isDeleting() {
		t.Error("the fence is not on the published collection alone")
	}
	got.finish(false)
}

// A second delete of the name waits for the one running. Once that one removed
// the collection, the second finds nothing, and leaves alone a collection a
// write recreated under the name in between.
func TestOverlappingDeletesRemoveOnlyTheFencedCollection(t *testing.T) {
	topo, option := newGrowthFenceTopology()
	c := option.collection

	_, finishFirst, found := topo.FenceGrowth("bucket")
	if !found {
		t.Fatal("first delete found no collection")
	}
	type result struct {
		c     *Collection
		found bool
	}
	second := make(chan result, 1)
	go func() {
		fc, _, found := topo.FenceGrowth("bucket")
		second <- result{fc, found}
	}()
	waitForLockWaiter(t, "(*Topology).FenceGrowth")

	finishFirst(true)
	replacement := topo.getOrCreateCollection("bucket")

	select {
	case got := <-second:
		if got.found || got.c != nil {
			t.Fatal("second delete went on to the collection recreated under the name")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("second delete did not return")
	}
	if replacement.isDeleting() {
		t.Error("the recreated collection was fenced")
	}
	if !c.isDeleting() {
		t.Error("the deleted collection let growth back in")
	}
}

// A delete waiting on one that failed takes over the collection left in place.
func TestDeleteAfterAFailedOneTakesOverTheCollection(t *testing.T) {
	topo, option := newGrowthFenceTopology()
	c := option.collection

	_, finishFirst, _ := topo.FenceGrowth("bucket")
	type result struct {
		c      *Collection
		finish func(bool)
	}
	second := make(chan result, 1)
	go func() {
		fc, finish, _ := topo.FenceGrowth("bucket")
		second <- result{fc, finish}
	}()
	waitForLockWaiter(t, "(*Topology).FenceGrowth")
	finishFirst(false)

	var got result
	select {
	case got = <-second:
	case <-time.After(5 * time.Second):
		t.Fatal("second delete did not return")
	}
	if got.c != c || !c.isDeleting() {
		t.Fatal("second delete does not hold the collection the failed one left")
	}
	got.finish(false)
	if c.isDeleting() {
		t.Error("growth stayed fenced after both deletes failed")
	}
}

// A delete that read the collection but had not checked its publication yet
// when another delete removed it must stop there, not go on to the collection a
// write recreated under the name since.
func TestDeleteFindsNothingOnceAnotherDeleteRemovedTheCollection(t *testing.T) {
	topo, option := newGrowthFenceTopology()
	c := option.collection

	_, finishFirst, _ := topo.FenceGrowth("bucket")
	c.growth.lock.RLock()
	type result struct {
		c     *Collection
		found bool
	}
	second := make(chan result, 1)
	go func() {
		fc, _, found := topo.FenceGrowth("bucket")
		second <- result{fc, found}
	}()
	for deadline := time.Now().Add(5 * time.Second); c.growth.deleting.Load() < 2; {
		if time.Now().After(deadline) {
			t.Fatal("second delete never fenced the collection")
		}
		time.Sleep(time.Millisecond)
	}
	finishFirst(true)
	replacement := topo.getOrCreateCollection("bucket")
	c.growth.lock.RUnlock()

	select {
	case got := <-second:
		if got.found || got.c != nil {
			t.Fatal("second delete went on to the collection recreated under the name")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("second delete did not return")
	}
	if replacement.isDeleting() {
		t.Error("the recreated collection was fenced")
	}
}

// A name with EC shards only has no collection to fence. The delete fences an
// empty one, which an assign under the name finds and is refused by, and which
// is gone again once the delete is done.
func TestDeleteFencesANameWithoutACollection(t *testing.T) {
	topo := NewTopology("test", sequence.NewMemorySequencer(), 32*1024, 5, false)

	c, finish, found := topo.FenceGrowth("ec-only")
	if !found {
		t.Fatal("the delete fenced nothing for a name with no collection")
	}
	if published, _ := topo.FindCollection("ec-only"); published != c || !c.isDeleting() {
		t.Fatal("the name is not fenced while the delete runs")
	}
	if names := topo.ListCollections(true, false); len(names) != 0 {
		t.Errorf("ListCollections = %v, want no collection for the fence", names)
	}
	finish(true)
	if _, found := topo.FindCollection("ec-only"); found {
		t.Error("the fence outlived the delete")
	}
}

// waitForLockWaiter waits until a goroutine running fn is blocked on a mutex.
func waitForLockWaiter(t *testing.T, fn string) {
	t.Helper()
	buf := make([]byte, 1<<20)
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		n := runtime.Stack(buf, true)
		if n == len(buf) {
			buf = make([]byte, 2*len(buf))
			continue
		}
		for _, g := range strings.Split(string(buf[:n]), "\n\n") {
			if strings.Contains(g, "sync.(*Mutex).lockSlow") && strings.Contains(g, fn) {
				return
			}
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("%s never waited on a mutex", fn)
}

// waitForParked waits until a goroutine running fn is parked.
func waitForParked(t *testing.T, fn string) {
	t.Helper()
	buf := make([]byte, 1<<20)
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		n := runtime.Stack(buf, true)
		if n == len(buf) {
			buf = make([]byte, 2*len(buf))
			continue
		}
		for _, g := range strings.Split(string(buf[:n]), "\n\n") {
			header, _, _ := strings.Cut(g, "\n")
			if strings.Contains(g, fn) && !strings.Contains(header, "[running") && !strings.Contains(header, "[runnable") {
				return
			}
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("%s never parked", fn)
}

func TestAssignStaysOutOfACollectionBeingDeleted(t *testing.T) {
	layout := `
{
  "dc1":{
    "rack1":{
      "server1":{
        "volumes":[
          {"id":1, "size":4096, "fileCount":1, "replication":"000"}
        ],
        "limit":10
      }
    }
  }
}
`
	topo, vl := setupPickTest(t, layout, 30*1024*1024)
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	option := &VolumeGrowOption{ReplicaPlacement: rp}
	c, _ := topo.FindCollection("")

	growth := &VolumeGrowOption{collection: c}
	if !topo.lockForGrowth(growth) {
		t.Fatal("growth refused by a collection nothing is deleting")
	}
	fenced := make(chan func(), 1)
	go func() { fenced <- c.FenceGrowth() }()
	for deadline := time.Now().Add(5 * time.Second); !c.isDeleting(); {
		if time.Now().After(deadline) {
			t.Fatal("FenceGrowth did not mark the collection as being deleted")
		}
		time.Sleep(time.Millisecond)
	}
	if _, _, _, _, err := topo.PickForWrite(1, option, vl, 0); err == nil {
		t.Error("assign picked a volume while the delete waited for the volume in flight")
	}
	c.unlockForGrowth()
	unfence := <-fenced
	if _, _, _, _, err := topo.PickForWrite(1, option, vl, 0); err == nil {
		t.Error("assign picked a volume of a fenced collection")
	}

	unfence()
	if _, _, _, _, err := topo.PickForWrite(1, option, vl, 0); err != nil {
		t.Errorf("assign still refused after a failed delete lifted the fence: %v", err)
	}
}

func TestAssignQueuesNoGrowthForACollectionBeingDeleted(t *testing.T) {
	topo, option := newGrowthFenceTopology()
	option.ReplicaPlacement, _ = super_block.NewReplicaPlacementFromString("000")
	option.Ttl = needle.EMPTY_TTL
	vl := topo.GetVolumeLayout("bucket", option.ReplicaPlacement, option.Ttl, types.HardDriveType)

	option.collection.FenceGrowth()
	if _, _, _, shouldGrow, err := topo.PickForWrite(1, option, vl, 0); err == nil || shouldGrow {
		t.Errorf("pick from an empty layout of a collection being deleted: shouldGrow %v, err %v", shouldGrow, err)
	}
}

func TestGrowQueuedByAnAssignStaysOutOfARecreatedCollection(t *testing.T) {
	topo := NewTopology("test", sequence.NewMemorySequencer(), 32*1024, 5, false)
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	option := &VolumeGrowOption{Collection: "bucket", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL, DiskType: types.HardDriveType}
	vl := topo.GetVolumeLayout("bucket", rp, needle.EMPTY_TTL, types.HardDriveType)
	if _, _, _, shouldGrow, _ := topo.PickForWrite(1, option, vl, 0); !shouldGrow {
		t.Fatal("a pick from an empty layout queued no growth")
	}

	_, finish, _ := topo.FenceGrowth("bucket")
	finish(true)
	topo.GetVolumeLayout("bucket", rp, needle.EMPTY_TTL, types.HardDriveType)

	if _, err := NewDefaultVolumeGrowth().GrowByCountAndType(nil, 1, option, topo); err == nil || !strings.Contains(err.Error(), "being deleted") {
		t.Errorf("grow the assign queued before the delete ran in the recreated collection: %v", err)
	}
}

// An assign retries with the option it built, so a pick that fails keeps the
// collection it saw for a retry that asks for growth after the name's delete.
func TestAssignRetryKeepsTheCollectionItSaw(t *testing.T) {
	topo, vl := setupPickTest(t, `{"dc1":{"rack1":{"server1":{"volumes":[{"id":1, "size":4096, "replication":"000"}], "limit":10}}}}`, 30*1024*1024)
	option := &VolumeGrowOption{ReplicaPlacement: vl.rp, Ttl: needle.EMPTY_TTL, DiskType: types.HardDriveType}
	if _, _, _, _, err := topo.PickForWrite(math.MaxUint32+1, option, vl, 0); err == nil {
		t.Fatal("a pick handed out more file ids than it may")
	}
	vl.removeFromWritable(1)
	_, finish, _ := topo.FenceGrowth("")
	finish(true)

	if _, _, _, shouldGrow, _ := topo.PickForWrite(1, option, vl, 0); !shouldGrow {
		t.Fatal("a retry from the emptied layout asked for no growth")
	}
	if _, fenced := topo.GrowRequestLayout(option); !fenced {
		t.Error("a grow the retry queued after the name's delete is not fenced")
	}
	if _, found := topo.FindCollection(""); found {
		t.Error("a grow the retry queued after the name's delete published the collection again")
	}
}

func TestAssignRetryKeepsTheCollectionOfALayoutGoneDuringThePick(t *testing.T) {
	topo, vl := setupPickTest(t, `{"dc1":{"rack1":{"server1":{"volumes":[{"id":1, "size":4096, "replication":"000"}], "limit":10}}}}`, 30*1024*1024)
	option := &VolumeGrowOption{ReplicaPlacement: vl.rp, Ttl: needle.EMPTY_TTL, DiskType: types.HardDriveType}
	topo.fileIdCeilingLock.Lock()
	picked := make(chan error, 1)
	go func() {
		_, _, _, _, err := topo.PickForWrite(1, option, vl, 0)
		picked <- err
	}()
	waitForLockWaiter(t, "(*Topology).recordFileIdCeiling")
	dn := topo.Lookup("", 1)[0]
	v, err := dn.GetVolumesById(1)
	if err != nil {
		t.Fatal(err)
	}
	topo.UnRegisterVolumeLayout(v, dn)
	topo.Sequence.SetMax(fileIdLimit)
	topo.fileIdCeilingLock.Unlock()
	if err := <-picked; err == nil {
		t.Fatal("test setup: a pick handed out file ids past the limit")
	}
	_, finish, _ := topo.FenceGrowth("")
	finish(true)

	if _, _, _, shouldGrow, _ := topo.PickForWrite(1, option, vl, 0); !shouldGrow {
		t.Fatal("a retry from the emptied layout asked for no growth")
	}
	if _, fenced := topo.GrowRequestLayout(option); !fenced {
		t.Error("a grow the retry queued after the name's delete is not fenced")
	}
	if _, found := topo.FindCollection(""); found {
		t.Error("a grow the retry queued after the name's delete published the collection again")
	}
}

// The collection stays published by another layout, so the write still asks
// for the growth that brings its layout back.
func TestWriteFromALayoutGoneDuringThePickAsksForGrowth(t *testing.T) {
	topo, vl := setupPickTest(t, `{"dc1":{"rack1":{"server1":{"volumes":[{"id":1, "size":4096, "replication":"000"},{"id":2, "size":4096, "replication":"001"}], "limit":10}}}}`, 30*1024*1024)
	option := &VolumeGrowOption{ReplicaPlacement: vl.rp, Ttl: needle.EMPTY_TTL, DiskType: types.HardDriveType}
	topo.fileIdCeilingLock.Lock()
	type pick struct {
		shouldGrow bool
		err        error
	}
	picked := make(chan pick, 1)
	go func() {
		_, _, _, shouldGrow, err := topo.PickForWrite(1, option, vl, 0)
		picked <- pick{shouldGrow, err}
	}()
	waitForLockWaiter(t, "(*Topology).recordFileIdCeiling")
	dn := topo.Lookup("", 1)[0]
	v, err := dn.GetVolumesById(1)
	if err != nil {
		t.Fatal(err)
	}
	topo.UnRegisterVolumeLayout(v, dn)
	if _, found := topo.FindCollection(""); !found {
		t.Fatal("test setup: the collection went away with the layout")
	}
	topo.fileIdCeilingLock.Unlock()
	p := <-picked
	if p.err != nil {
		t.Fatal(p.err)
	}
	if !p.shouldGrow {
		t.Error("a write from a layout that went away while its ids were recorded asked for no growth")
	}
	if option.collection == nil {
		t.Error("a write from a layout that went away while its ids were recorded kept no collection")
	}
}

// Another collection's delete, running all through the pick, does not keep a
// failed pick from binding the collection of a layout that went away while its
// ids were recorded.
func TestAssignRetryKeepsTheCollectionOfALayoutGonePastAnotherCollectionsFence(t *testing.T) {
	topo, vl := setupPickTest(t, `{"dc1":{"rack1":{"server1":{"volumes":[{"id":1, "size":4096, "replication":"000"},{"id":2, "size":4096, "replication":"001"}], "limit":10}}}}`, 30*1024*1024)
	option := &VolumeGrowOption{ReplicaPlacement: vl.rp, Ttl: needle.EMPTY_TTL, DiskType: types.HardDriveType}
	_, finishOther, _ := topo.FenceGrowth("other")
	topo.fileIdCeilingLock.Lock()
	picked := make(chan error, 1)
	go func() {
		_, _, _, _, err := topo.PickForWrite(1, option, vl, 0)
		picked <- err
	}()
	waitForLockWaiter(t, "(*Topology).recordFileIdCeiling")
	dn := topo.Lookup("", 1)[0]
	v, err := dn.GetVolumesById(1)
	if err != nil {
		t.Fatal(err)
	}
	topo.UnRegisterVolumeLayout(v, dn)
	if _, found := topo.FindCollection(""); !found {
		t.Fatal("test setup: the collection went away with the layout")
	}
	topo.Sequence.SetMax(fileIdLimit)
	topo.fileIdCeilingLock.Unlock()
	if err := <-picked; err == nil {
		t.Fatal("test setup: a pick handed out file ids past the limit")
	}
	finishOther(true)
	if option.collection == nil {
		t.Error("a failed pick whose layout went away during another collection's delete kept no collection")
	}
}

// The name's delete unpublishes the collection before it drops the layout, and
// the collection created after it is found by a write it crowded: that write
// asks no growth for it, whether the delete ran during the pick or was already
// finishing when the pick began.
func TestWriteFromALayoutTheNamesDeleteDroppedBindsNoSuccessor(t *testing.T) {
	for _, deleteFirst := range []bool{false, true} {
		topo, vl := setupPickTest(t, `{"dc1":{"rack1":{"server1":{"volumes":[{"id":1, "size":9100, "replication":"000"}], "limit":10}}}}`, 10000)
		option := &VolumeGrowOption{ReplicaPlacement: vl.rp, Ttl: needle.EMPTY_TTL, DiskType: types.HardDriveType}
		deleted, _ := topo.FindCollection("")
		deleted.dropLock.Lock()
		done := make(chan struct{})
		deleteName := func() {
			go func() {
				_, finish, _ := topo.FenceGrowth("")
				finish(true)
				close(done)
			}()
			waitForLockWaiter(t, "(*Collection).drop")
		}
		if deleteFirst {
			deleteName()
		}
		vl.accessLock.Lock()
		topo.fileIdCeilingLock.Lock()
		picked := make(chan error, 1)
		go func() {
			_, _, _, _, err := topo.PickForWrite(1, option, vl, 1)
			picked <- err
		}()
		waitForParked(t, "(*Topology).PickForWrite")
		if !deleteFirst {
			deleteName()
		}
		topo.getOrCreateCollection("")
		vl.accessLock.Unlock()
		waitForLockWaiter(t, "(*Topology).recordFileIdCeiling")
		deleted.dropLock.Unlock()
		<-done
		topo.fileIdCeilingLock.Unlock()
		if err := <-picked; err != nil {
			t.Fatal(err)
		}
		if option.collection != nil {
			t.Errorf("delete first %v: a write from a layout the name's delete dropped bound the collection created after the delete", deleteFirst)
		}
	}
}

// Another collection's delete during the pick does not keep the retry's grow
// from following the collection that replaced its emptied one.
func TestAssignRetryFollowsAReplacementPastAnotherCollectionsDelete(t *testing.T) {
	topo, vl := setupPickTest(t, `{"dc1":{"rack1":{"server1":{"volumes":[{"id":1, "size":4096, "replication":"000"}], "limit":10}}}}`, 30*1024*1024)
	option := &VolumeGrowOption{ReplicaPlacement: vl.rp, Ttl: needle.EMPTY_TTL, DiskType: types.HardDriveType}
	vl.accessLock.Lock()
	picked := make(chan error, 1)
	go func() {
		_, _, _, _, err := topo.PickForWrite(math.MaxUint32+1, option, vl, 0)
		picked <- err
	}()
	waitForParked(t, "(*Topology).PickForWrite")
	_, finish, _ := topo.FenceGrowth("other")
	finish(true)
	vl.accessLock.Unlock()
	if err := <-picked; err == nil {
		t.Fatal("test setup: a pick handed out more file ids than it may")
	}
	if option.collection == nil {
		t.Fatal("a failed pick kept no collection for its retry")
	}
	dn := topo.Lookup("", 1)[0]
	v, err := dn.GetVolumesById(1)
	if err != nil {
		t.Fatal(err)
	}
	topo.UnRegisterVolumeLayout(v, dn)
	if _, found := topo.FindCollection(""); found {
		t.Fatal("test setup: the emptied collection stayed published")
	}
	topo.getOrCreateCollection("")

	if _, fenced := topo.GrowRequestLayout(option); fenced {
		t.Error("another collection's delete during the pick fenced the retry's grow out of the replacement")
	}
}

func TestFailedGrowListsNoCollection(t *testing.T) {
	topo := NewTopology("test", sequence.NewMemorySequencer(), 32*1024, 5, false)
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	option := &VolumeGrowOption{Collection: "archive", ReplicaPlacement: rp, DiskType: types.HardDriveType}

	if _, err := NewDefaultVolumeGrowth().GrowByCountAndType(nil, 1, option, topo); err == nil {
		t.Fatal("grow succeeded on a topology with no volume servers")
	}
	if got := topo.ListCollections(true, false); len(got) != 0 {
		t.Errorf("a grow that created nothing left collections %v listed", got)
	}
}

// A fence stops counting once its delete ends, however it ends, so broadcasts
// go back to skipping the look for fenced collections.
func TestFencesStopCountingWhenTheirDeleteEnds(t *testing.T) {
	topo, _ := newGrowthFenceTopology()

	_, finish, _ := topo.FenceGrowth("bucket")
	if n := topo.fences.Load(); n != 1 {
		t.Fatalf("%d fences counted during a delete, want 1", n)
	}
	finish(false)
	if n := topo.fences.Load(); n != 0 {
		t.Fatalf("%d fences counted after a failed delete, want 0", n)
	}

	_, finishFirst, _ := topo.FenceGrowth("bucket")
	second := make(chan bool, 1)
	go func() {
		_, _, found := topo.FenceGrowth("bucket")
		second <- found
	}()
	waitForLockWaiter(t, "(*Topology).FenceGrowth")
	finishFirst(true)
	select {
	case found := <-second:
		if found {
			t.Fatal("test setup: the second delete found the deleted collection")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("second delete did not return")
	}
	if n := topo.fences.Load(); n != 0 {
		t.Fatalf("%d fences counted after both deletes ended, want 0", n)
	}
}

func TestPickFromADeletedLayoutGrowsNothingInItsSuccessor(t *testing.T) {
	topo, vl := setupPickTest(t, `{"dc1":{"rack1":{"server1":{"volumes":[{"id":1, "size":8500, "replication":"000"}], "limit":10}}}}`, 10000)
	_, finish, _ := topo.FenceGrowth("")
	finish(true)
	topo.GetVolumeLayout("", vl.rp, needle.EMPTY_TTL, types.HardDriveType)

	option := &VolumeGrowOption{ReplicaPlacement: vl.rp}
	_, _, _, shouldGrow, _ := topo.PickForWrite(1, option, vl, 600)
	if shouldGrow || option.collection != nil {
		t.Errorf("a pick from the deleted layout asked to grow the collection recreated under its name: shouldGrow=%v bound=%v", shouldGrow, option.collection != nil)
	}
}

func TestGrowQueuedBeforeADeleteKeepsItsNameUnpublished(t *testing.T) {
	topo := NewTopology("test", sequence.NewMemorySequencer(), 32*1024, 5, false)
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	option := &VolumeGrowOption{Collection: "bucket", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL, DiskType: types.HardDriveType}
	vl := topo.GetVolumeLayout("bucket", rp, needle.EMPTY_TTL, types.HardDriveType)
	topo.PickForWrite(1, option, vl, 0)

	_, finish, _ := topo.FenceGrowth("bucket")
	if got, fenced := topo.GrowRequestLayout(option); !fenced || got != vl {
		t.Errorf("a grow dequeued while the delete runs: fenced=%v, own layout=%v", fenced, got == vl)
	}
	finish(true)
	if _, fenced := topo.GrowRequestLayout(option); !fenced {
		t.Error("a grow dequeued after the delete is not fenced")
	}
	if _, found := topo.FindCollection("bucket"); found {
		t.Error("a grow dequeued after the delete published the collection again")
	}
}

// The growth loop looks up every queued request, so a request for a collection
// whose delete waits on a volume in flight must not wait with it.
func TestGrowRequestDoesNotWaitBehindADelete(t *testing.T) {
	topo, option := newGrowthFenceTopology()
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	option.ReplicaPlacement, option.Ttl, option.DiskType = rp, needle.EMPTY_TTL, types.HardDriveType
	inFlight := *option
	if !topo.lockForGrowth(&inFlight) {
		t.Fatal("growth refused by a collection nothing is deleting")
	}
	defer option.collection.unlockForGrowth()
	go topo.FenceGrowth("bucket")
	for !option.collection.isDeleting() {
		runtime.Gosched()
	}

	done := make(chan bool, 1)
	go func() {
		_, fenced := topo.GrowRequestLayout(option)
		done <- fenced
	}()
	select {
	case fenced := <-done:
		if !fenced {
			t.Error("a grow dequeued while the delete runs is not fenced")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the grow request waited for the volume in flight")
	}
}

// A delete that fences the collection after the request found it unfenced
// leaves its lock wanted by a writer, which a new reader would queue behind.
func TestGrowRequestDoesNotWaitBehindAPendingFence(t *testing.T) {
	topo, option := newGrowthFenceTopology()
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	option.ReplicaPlacement, option.Ttl, option.DiskType = rp, needle.EMPTY_TTL, types.HardDriveType
	c := option.collection
	inFlight := *option
	if !topo.lockForGrowth(&inFlight) {
		t.Fatal("growth refused by a collection nothing is deleting")
	}
	defer c.unlockForGrowth()
	go func() {
		c.growth.lock.Lock()
		c.growth.lock.Unlock()
	}()
	for c.growth.lock.TryRLock() {
		c.growth.lock.RUnlock()
		runtime.Gosched()
	}

	done := make(chan bool, 1)
	go func() {
		_, fenced := topo.GrowRequestLayout(option)
		done <- fenced
	}()
	waitForParked(t, "(*Topology).GrowRequestLayout(")
	c.growth.deleting.Add(1)
	defer c.growth.deleting.Add(-1)
	select {
	case fenced := <-done:
		if !fenced {
			t.Error("a grow dequeued while the delete runs is not fenced")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the grow request waited behind the pending fence for the volume in flight")
	}
}

func TestGrowFromAnEmptiedCollectionKeepsADeletedNameUnpublished(t *testing.T) {
	topo := NewTopology("test", sequence.NewMemorySequencer(), 32*1024, 5, false)
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	option := &VolumeGrowOption{Collection: "bucket", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL, DiskType: types.HardDriveType}
	vl := topo.GetVolumeLayout("bucket", rp, needle.EMPTY_TTL, types.HardDriveType)
	topo.PickForWrite(1, option, vl, 0)
	if option.collection == nil {
		t.Fatal("the pick bound no collection")
	}

	topo.DeleteLayout("bucket", rp, needle.EMPTY_TTL, types.HardDriveType)
	if _, found := topo.FindCollection("bucket"); found {
		t.Fatal("the emptied collection is still published")
	}
	_, finish, _ := topo.FenceGrowth("bucket")
	finish(true)

	if _, fenced := topo.GrowRequestLayout(option); !fenced {
		t.Error("a grow queued before the delete of the name's next collection is not fenced")
	}
	if _, found := topo.FindCollection("bucket"); found {
		t.Error("a grow queued before the delete published the collection again")
	}
}

func TestGrowQueuedInAnEmptiedCollectionFollowsItsSuccessor(t *testing.T) {
	topo := NewTopology("test", sequence.NewMemorySequencer(), 32*1024, 5, false)
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	option := &VolumeGrowOption{Collection: "bucket", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL, DiskType: types.HardDriveType}
	vl := topo.GetVolumeLayout("bucket", rp, needle.EMPTY_TTL, types.HardDriveType)
	topo.PickForWrite(1, option, vl, 0)
	topo.DeleteLayout("bucket", rp, needle.EMPTY_TTL, types.HardDriveType)
	successor := topo.GetVolumeLayout("bucket", rp, needle.EMPTY_TTL, types.HardDriveType)

	if got, fenced := topo.GrowRequestLayout(option); fenced || got != successor {
		t.Errorf("a grow queued in the emptied collection: fenced=%v, successor's layout=%v", fenced, got == successor)
	}
	_, finish, _ := topo.FenceGrowth("bucket")
	finish(true)
	if _, err := NewDefaultVolumeGrowth().GrowByCountAndType(nil, 1, option, topo); err == nil || !strings.Contains(err.Error(), "being deleted") {
		t.Errorf("a grow that followed the successor ran after the successor's delete: %v", err)
	}
	if _, found := topo.FindCollection("bucket"); found {
		t.Error("a grow that followed the successor published it again after its delete")
	}
}

func TestGrowWhoseCollectionEmptiedBeforeADeleteKeepsTheNameUnpublished(t *testing.T) {
	topo := NewTopology("test", sequence.NewMemorySequencer(), 32*1024, 5, false)
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	option := &VolumeGrowOption{Collection: "bucket", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL, DiskType: types.HardDriveType}
	vl := topo.GetVolumeLayout("bucket", rp, needle.EMPTY_TTL, types.HardDriveType)
	topo.PickForWrite(1, option, vl, 0)
	if _, fenced := topo.GrowRequestLayout(option); fenced {
		t.Fatal("a grow queued in a live collection is fenced")
	}

	topo.DeleteLayout("bucket", rp, needle.EMPTY_TTL, types.HardDriveType)
	_, finish, _ := topo.FenceGrowth("bucket")
	finish(true)

	if _, err := NewDefaultVolumeGrowth().GrowByCountAndType(nil, 1, option, topo); err == nil || !strings.Contains(err.Error(), "being deleted") {
		t.Errorf("a grow whose collection emptied before the name's delete ran after it: %v", err)
	}
	if _, found := topo.FindCollection("bucket"); found {
		t.Error("a grow whose collection emptied before the name's delete published it again")
	}
}

func TestGrowQueuedBeforeADeleteFollowsNoLaterCollection(t *testing.T) {
	topo := NewTopology("test", sequence.NewMemorySequencer(), 32*1024, 5, false)
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	option := &VolumeGrowOption{Collection: "bucket", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL, DiskType: types.HardDriveType}
	vl := topo.GetVolumeLayout("bucket", rp, needle.EMPTY_TTL, types.HardDriveType)
	topo.PickForWrite(1, option, vl, 0)
	topo.DeleteLayout("bucket", rp, needle.EMPTY_TTL, types.HardDriveType)
	_, finish, _ := topo.FenceGrowth("bucket")
	finish(true)
	topo.GetVolumeLayout("bucket", rp, needle.EMPTY_TTL, types.HardDriveType)

	if _, fenced := topo.GrowRequestLayout(option); !fenced {
		t.Error("a grow queued before the name's delete followed the collection created after it")
	}
}
