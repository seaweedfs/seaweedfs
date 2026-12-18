package topology

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

func isWritable(t *testing.T, topo *Topology, v storage.VolumeInfo) bool {
	t.Helper()
	vl := topo.FindVolumeLayout(v.Collection, v.ReplicaPlacement, v.Ttl, types.ToDiskType(v.DiskType))
	for _, id := range vl.CloneWritableVolumes() {
		if id == v.Id {
			return true
		}
	}
	return false
}

func TestDuplicateVolumeIdAcrossCollections(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	rp, _ := super_block.NewReplicaPlacementFromString("000")

	dn1 := NewDataNode("server1")
	dn2 := NewDataNode("server2")

	v1 := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL}
	v2 := storage.VolumeInfo{Id: 7, Collection: "b", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL}

	dn1.UpdateVolumes([]storage.VolumeInfo{v1})
	dn2.UpdateVolumes([]storage.VolumeInfo{v2})
	topo.RegisterVolumeLayout(v1, dn1)
	topo.RegisterVolumeLayout(v2, dn2)
	topo.flagDuplicateVolumeId(v2, dn2)

	if isWritable(t, topo, v2) {
		t.Fatal("duplicate newcomer should be quarantined out of the writable list")
	}
	if isWritable(t, topo, v1) {
		t.Fatal("either copy could be the impostor; the earlier copy must be quarantined too")
	}
}

func TestSameLayoutReplicaIsNotDuplicate(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	rp, _ := super_block.NewReplicaPlacementFromString("001")

	dn1 := NewDataNode("server1")
	dn1.Ip = "10.0.0.1"
	dn1.Port = 8080
	dn2 := NewDataNode("server2")
	dn2.Ip = "10.0.0.2"
	dn2.Port = 8080

	v := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL}
	dn1.UpdateVolumes([]storage.VolumeInfo{v})
	dn2.UpdateVolumes([]storage.VolumeInfo{v})
	topo.RegisterVolumeLayout(v, dn1)
	topo.RegisterVolumeLayout(v, dn2)
	topo.flagDuplicateVolumeId(v, dn2)

	if !isWritable(t, topo, v) {
		t.Fatal("a same-layout replica is a legitimate copy, not a duplicate")
	}
}

func TestSameLayoutReplicaWithoutTtlIsNotDuplicate(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	rp, _ := super_block.NewReplicaPlacementFromString("001")

	dn1 := NewDataNode("server1")
	dn1.Ip = "10.0.0.1"
	dn1.Port = 8080
	dn2 := NewDataNode("server2")
	dn2.Ip = "10.0.0.2"
	dn2.Port = 8080

	v1 := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL}
	v2 := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp}
	dn1.UpdateVolumes([]storage.VolumeInfo{v1})
	dn2.UpdateVolumes([]storage.VolumeInfo{v2})
	topo.RegisterVolumeLayout(v1, dn1)
	topo.RegisterVolumeLayout(v2, dn2)
	topo.duplicateFlagChecks.Wait()

	if topo.isQuarantined(dn1, v1.Id) || topo.isQuarantined(dn2, v2.Id) {
		t.Fatal("a nil ttl and the empty ttl share one layout, so the replica is not a duplicate")
	}
}

func TestSameNodeVolumeMoveIsNotDuplicate(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	dn := NewDataNode("server1")

	old := storage.VolumeInfo{Id: 7, Collection: "c", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL}
	moved := storage.VolumeInfo{Id: 7, Collection: "c", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL, DiskType: "ssd"}
	dn.UpdateVolumes([]storage.VolumeInfo{old})
	topo.RegisterVolumeLayout(old, dn)

	// the move registers the new layout before the old entry is removed
	dn.UpdateVolumes([]storage.VolumeInfo{moved})
	topo.RegisterVolumeLayout(moved, dn)
	topo.flagDuplicateVolumeId(moved, dn)

	if !isWritable(t, topo, moved) {
		t.Fatal("a same-node disk move is not a duplicate")
	}
}

func TestQuarantineReleasedWhenConflictResolves(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	rp, _ := super_block.NewReplicaPlacementFromString("000")

	dn1 := NewDataNode("server1")
	dn2 := NewDataNode("server2")
	v1 := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL}
	v2 := storage.VolumeInfo{Id: 7, Collection: "b", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL}
	dn1.UpdateVolumes([]storage.VolumeInfo{v1})
	dn2.UpdateVolumes([]storage.VolumeInfo{v2})
	topo.RegisterVolumeLayout(v1, dn1)
	topo.RegisterVolumeLayout(v2, dn2)
	topo.flagDuplicateVolumeId(v2, dn2)

	topo.UnRegisterVolumeLayout(v2, dn2)

	// Registration flags duplicates asynchronously, so a flag that was still
	// in flight when the conflict resolved releases the surviving copy only
	// once it settles. Wait for that release instead of reading once.
	deadline := time.Now().Add(5 * time.Second)
	for !isWritable(t, topo, v1) {
		if time.Now().After(deadline) {
			t.Fatal("the surviving copy must be released once the conflict is gone")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestFailedReleasePushRestoresQuarantineMark(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	rp, _ := super_block.NewReplicaPlacementFromString("000")

	dn1 := NewDataNode("server1")
	dn2 := NewDataNode("server2")

	var pushFails atomic.Bool
	topo.QuarantineVolumeFn = func(dn *DataNode, vid needle.VolumeId, readOnly bool) error {
		if !readOnly && pushFails.Load() {
			return errors.New("volume server unreachable")
		}
		return nil
	}

	v1 := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL}
	v2 := storage.VolumeInfo{Id: 7, Collection: "b", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL}
	dn1.UpdateVolumes([]storage.VolumeInfo{v1})
	dn2.UpdateVolumes([]storage.VolumeInfo{v2})
	topo.RegisterVolumeLayout(v1, dn1)
	topo.RegisterVolumeLayout(v2, dn2)
	// Registrations flag duplicates asynchronously; let them settle so no
	// late mark can land after the release assertions below.
	topo.duplicateFlagChecks.Wait()
	topo.flagDuplicateVolumeId(v2, dn2)

	// the conflict resolves while the surviving copy is unreachable: the
	// writable push fails, so the record and the layout read-only mark must
	// both come back instead of advertising a writable replica the server
	// still holds read-only
	pushFails.Store(true)
	topo.UnRegisterVolumeLayout(v2, dn2)

	if !topo.isQuarantined(dn1, v1.Id) {
		t.Fatal("a failed writable push must keep the quarantine record for the retry")
	}
	if isWritable(t, topo, v1) {
		t.Fatal("the layout must not advertise a replica the server still holds read-only")
	}

	pushFails.Store(false)
	// An idle replica drops out of the delta reports once its stored flag
	// matches the server's, so the release pass retries off the leader pulse
	// rather than waiting for the volume to be reported again.
	topo.retryPendingQuarantineReleases()
	require.Eventually(t, func() bool {
		return !topo.isQuarantined(dn1, v1.Id) && isWritable(t, topo, v1)
	}, 5*time.Second, time.Millisecond, "the pending release must retry without another volume report")
}

func TestQuarantineKeptWhenReplicaUnreadable(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	rp, _ := super_block.NewReplicaPlacementFromString("000")

	dn1 := NewDataNode("server1")
	dn2 := NewDataNode("server2")

	v1 := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL}
	v2 := storage.VolumeInfo{Id: 7, Collection: "b", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL}
	dn1.UpdateVolumes([]storage.VolumeInfo{v1})
	dn2.UpdateVolumes([]storage.VolumeInfo{v2})
	topo.RegisterVolumeLayout(v1, dn1)
	topo.RegisterVolumeLayout(v2, dn2)
	topo.duplicateFlagChecks.Wait()
	topo.flagDuplicateVolumeId(v2, dn2)

	// the surviving copy drops out of its node's disk map while the lookup
	// index still holds it; its layout key is then unknown, so the release
	// pass must keep the mark rather than assume the conflict resolved
	dn1.UpdateVolumes(nil)
	topo.UnRegisterVolumeLayout(v2, dn2)

	if !topo.isQuarantined(dn1, v1.Id) {
		t.Fatal("an unreadable replica must not lose its quarantine record")
	}
	if isWritable(t, topo, v1) {
		t.Fatal("a replica whose conflict cannot be ruled out must stay read-only")
	}

	dn1.UpdateVolumes([]storage.VolumeInfo{v1})
	topo.RegisterVolumeLayout(v1, dn1)
	topo.duplicateFlagChecks.Wait()
	if !isWritable(t, topo, v1) {
		t.Fatal("once readable again and sole, the copy must be released to writable")
	}
}

func TestStaleDuplicateReportDoesNotQuarantineSurvivor(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	rp, _ := super_block.NewReplicaPlacementFromString("000")

	dn1 := NewDataNode("server1")
	dn2 := NewDataNode("server2")
	v1 := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL}
	v2 := storage.VolumeInfo{Id: 7, Collection: "b", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL}
	dn1.UpdateVolumes([]storage.VolumeInfo{v1})
	topo.RegisterVolumeLayout(v1, dn1)

	// dn2's copy is gone before its delayed duplicate check runs; the report
	// still names dn2 but its layout no longer holds it.
	topo.flagDuplicateVolumeId(v2, dn2)

	if topo.isQuarantined(dn1, v1.Id) || topo.isQuarantined(dn2, v2.Id) {
		t.Fatal("a report for a copy that is already gone must not quarantine anything")
	}
	if !isWritable(t, topo, v1) {
		t.Fatal("the surviving copy must stay writable")
	}
}

func TestQuarantineSurvivesResync(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	rp, _ := super_block.NewReplicaPlacementFromString("000")

	dn1 := NewDataNode("server1")
	dn2 := NewDataNode("server2")
	v1 := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL}
	v2 := storage.VolumeInfo{Id: 7, Collection: "b", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL}
	dn1.UpdateVolumes([]storage.VolumeInfo{v1})
	dn2.UpdateVolumes([]storage.VolumeInfo{v2})
	topo.RegisterVolumeLayout(v1, dn1)
	topo.RegisterVolumeLayout(v2, dn2)
	topo.flagDuplicateVolumeId(v2, dn2)

	// a resync from the same server re-reports the volume as writable;
	// the quarantine must keep it out of the writable list
	topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{{
		Id: 7, Collection: "b", ReplicaPlacement: 0, Version: 3,
	}}, dn2)

	if isWritable(t, topo, v2) {
		t.Fatal("resync must not clear the quarantine")
	}
}

func TestQuarantineSurvivesReplicaRejoin(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	rp, _ := super_block.NewReplicaPlacementFromString("001")

	dn1 := NewDataNode("server1")
	dn1.Ip = "10.0.0.1"
	dn1.Port = 8080
	dn2 := NewDataNode("server2")
	dn2.Ip = "10.0.0.2"
	dn2.Port = 8080
	dn3 := NewDataNode("server3")
	dn3.Ip = "10.0.0.3"
	dn3.Port = 8080

	v1 := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL}
	v2 := storage.VolumeInfo{Id: 7, Collection: "b", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL}
	dn1.UpdateVolumes([]storage.VolumeInfo{v1})
	dn2.UpdateVolumes([]storage.VolumeInfo{v1})
	dn3.UpdateVolumes([]storage.VolumeInfo{v2})
	topo.RegisterVolumeLayout(v1, dn1)
	topo.RegisterVolumeLayout(v1, dn2)
	topo.RegisterVolumeLayout(v2, dn3)
	topo.flagDuplicateVolumeId(v2, dn3)

	// a replica dropped from the lookup index re-registers through the
	// self-heal path; rebuilding location flags from reported state must
	// not lift the quarantine on any copy
	vl := topo.FindVolumeLayout(v1.Collection, v1.ReplicaPlacement, v1.Ttl, types.ToDiskType(v1.DiskType))
	vl.SetVolumeUnavailable(dn1, v1.Id)
	topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{{
		Id: 7, Collection: "a", ReplicaPlacement: uint32(rp.Byte()), Version: 3,
	}}, dn1)

	if isWritable(t, topo, v1) {
		t.Fatal("a re-registering replica must not clear the quarantine on the surviving copies")
	}
	if isWritable(t, topo, v2) {
		t.Fatal("the conflicting copy must stay quarantined too")
	}
}

func TestReplicationChangeIsNotDuplicate(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	rpOld, _ := super_block.NewReplicaPlacementFromString("000")
	rpNew, _ := super_block.NewReplicaPlacementFromString("001")

	dn1 := NewDataNode("server1")
	dn1.Ip = "10.0.0.1"
	dn1.Port = 8080
	dn2 := NewDataNode("server2")
	dn2.Ip = "10.0.0.2"
	dn2.Port = 8080

	vOld := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rpOld, Ttl: needle.EMPTY_TTL}
	vNew := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rpNew, Ttl: needle.EMPTY_TTL}

	dn1.UpdateVolumes([]storage.VolumeInfo{vOld})
	dn2.UpdateVolumes([]storage.VolumeInfo{vNew})
	topo.RegisterVolumeLayout(vOld, dn1)
	topo.RegisterVolumeLayout(vNew, dn2)
	topo.flagDuplicateVolumeId(vNew, dn2)

	if topo.isQuarantined(dn2, vNew.Id) || topo.isQuarantined(dn1, vOld.Id) {
		t.Fatal("an rp-only layout difference is a replication change in flight, not a duplicate")
	}
}

func TestDuplicateVolumeIdAcrossTtls(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	ttl, _ := needle.ReadTTL("3d")

	dn1 := NewDataNode("server1")
	dn1.Ip = "10.0.0.1"
	dn1.Port = 8080
	dn2 := NewDataNode("server2")
	dn2.Ip = "10.0.0.2"
	dn2.Port = 8080

	v1 := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL}
	v2 := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: ttl}

	dn1.UpdateVolumes([]storage.VolumeInfo{v1})
	dn2.UpdateVolumes([]storage.VolumeInfo{v2})
	topo.RegisterVolumeLayout(v1, dn1)
	topo.RegisterVolumeLayout(v2, dn2)
	topo.flagDuplicateVolumeId(v2, dn2)

	if !topo.isQuarantined(dn2, v2.Id) || !topo.isQuarantined(dn1, v1.Id) {
		t.Fatal("same collection with a different ttl is still a reused volume id")
	}
}

func TestFailedWritablePushRetriedOnNextReport(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	rp, _ := super_block.NewReplicaPlacementFromString("000")

	var failWritable atomic.Bool
	var writablePushes atomic.Int32
	topo.QuarantineVolumeFn = func(dn *DataNode, vid needle.VolumeId, readOnly bool) error {
		if !readOnly {
			writablePushes.Add(1)
			if failWritable.Load() {
				return errors.New("volume server unreachable")
			}
		}
		return nil
	}

	dn1 := NewDataNode("server1")
	dn2 := NewDataNode("server2")
	v1 := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL}
	v2 := storage.VolumeInfo{Id: 7, Collection: "b", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL}
	dn1.UpdateVolumes([]storage.VolumeInfo{v1})
	dn2.UpdateVolumes([]storage.VolumeInfo{v2})
	// Register on the layouts directly: RegisterVolumeLayout would spawn an
	// async flagDuplicateVolumeId per call, and a delayed one can re-quarantine
	// the survivor at any later point in this test.
	topo.GetVolumeLayout(v1.Collection, v1.ReplicaPlacement, v1.Ttl, types.ToDiskType(v1.DiskType)).RegisterVolume(&v1, dn1, nil)
	topo.GetVolumeLayout(v2.Collection, v2.ReplicaPlacement, v2.Ttl, types.ToDiskType(v2.DiskType)).RegisterVolume(&v2, dn2, nil)
	topo.flagDuplicateVolumeId(v2, dn2)

	// the conflict resolves while the survivor's writable push cannot land
	failWritable.Store(true)
	topo.UnRegisterVolumeLayout(v2, dn2)
	require.Eventually(t, func() bool {
		// The record reappears only after the failed writable push, and the
		// restore arms it for retry in the same store - so this pair means the
		// next report will take the retry branch rather than observing the
		// release mid-flight.
		return writablePushes.Load() >= 1 && topo.isQuarantined(dn1, v1.Id)
	}, 5*time.Second, time.Millisecond, "a failed writable push must re-arm the record")

	reported := v1
	reported.ReadOnly = true
	failWritable.Store(false)
	topo.enforceQuarantine(dn1, reported)

	require.Eventually(t, func() bool {
		// The release clears the record and the layout mark before the remote
		// push lands, so the count has to be part of the condition or the poll
		// can pass before the retried push runs.
		return !topo.isQuarantined(dn1, v1.Id) && isWritable(t, topo, v1) && writablePushes.Load() >= 2
	}, 5*time.Second, time.Millisecond, "the next volume report must retry the release and its writable push")
}

type quarantinePush struct {
	dn       NodeId
	readOnly bool
}

type quarantinePushRecorder struct {
	mu     sync.Mutex
	pushes []quarantinePush
}

func (r *quarantinePushRecorder) push(dn *DataNode, _ needle.VolumeId, readOnly bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.pushes = append(r.pushes, quarantinePush{dn.Id(), readOnly})
	return nil
}

func (r *quarantinePushRecorder) to(dn *DataNode) []bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	var marks []bool
	for _, p := range r.pushes {
		if p.dn == dn.Id() {
			marks = append(marks, p.readOnly)
		}
	}
	return marks
}

func TestQuarantineLeavesReadOnlyCopyUnpushed(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	var recorder quarantinePushRecorder
	topo.QuarantineVolumeFn = recorder.push

	dn1 := NewDataNode("server1")
	dn2 := NewDataNode("server2")
	v1 := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL, ReadOnly: true}
	v2 := storage.VolumeInfo{Id: 7, Collection: "b", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL}
	dn1.UpdateVolumes([]storage.VolumeInfo{v1})
	dn2.UpdateVolumes([]storage.VolumeInfo{v2})
	topo.GetVolumeLayout(v1.Collection, v1.ReplicaPlacement, v1.Ttl, types.ToDiskType(v1.DiskType)).RegisterVolume(&v1, dn1, nil)
	topo.GetVolumeLayout(v2.Collection, v2.ReplicaPlacement, v2.Ttl, types.ToDiskType(v2.DiskType)).RegisterVolume(&v2, dn2, nil)
	topo.flagDuplicateVolumeId(v2, dn2)

	// the mark still takes deletes, so pushing it onto a copy its server
	// already holds read-only could only relax that copy
	require.Empty(t, recorder.to(dn1), "a copy already read-only must not be pushed")
	require.Equal(t, []bool{true}, recorder.to(dn2))

	topo.UnRegisterVolumeLayout(v2, dn2)
	require.False(t, topo.isQuarantined(dn1, v1.Id))
	require.Empty(t, recorder.to(dn1), "the release must not open a copy the master never marked")
	require.False(t, isWritable(t, topo, v1), "the survivor keeps its own read-only state")
}

func TestQuarantineReleaseFollowsWritableReportAfterMark(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	var recorder quarantinePushRecorder
	topo.QuarantineVolumeFn = recorder.push

	dn1 := NewDataNode("server1")
	dn2 := NewDataNode("server2")
	v1 := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL, ReadOnly: true, Version: needle.Version3}
	v2 := storage.VolumeInfo{Id: 7, Collection: "b", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL}
	dn1.UpdateVolumes([]storage.VolumeInfo{v1})
	dn2.UpdateVolumes([]storage.VolumeInfo{v2})
	topo.GetVolumeLayout(v1.Collection, v1.ReplicaPlacement, v1.Ttl, types.ToDiskType(v1.DiskType)).RegisterVolume(&v1, dn1, nil)
	topo.GetVolumeLayout(v2.Collection, v2.ReplicaPlacement, v2.Ttl, types.ToDiskType(v2.DiskType)).RegisterVolume(&v2, dn2, nil)
	topo.flagDuplicateVolumeId(v2, dn2)

	// whoever froze the copy reopens it while the conflict stands: the
	// master marks it again, and the reopening is what a release restores
	topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{{
		Id: 7, Collection: "a", ReplicaPlacement: 0, Version: uint32(needle.Version3),
	}}, dn1)
	topo.duplicateFlagChecks.Wait()
	require.Equal(t, []bool{true}, recorder.to(dn1))
	require.False(t, isWritable(t, topo, v1), "the writable report must not lift the quarantine")

	topo.UnRegisterVolumeLayout(v2, dn2)
	require.False(t, topo.isQuarantined(dn1, v1.Id))
	require.Equal(t, []bool{true, false}, recorder.to(dn1))
	require.True(t, isWritable(t, topo, v1), "the release must restore the state the server last chose")
}

func TestQuarantineReleaseKeepsStricterMarkAfterMark(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	var recorder quarantinePushRecorder
	topo.QuarantineVolumeFn = recorder.push

	dn1 := NewDataNode("server1")
	dn2 := NewDataNode("server2")
	v1 := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL, Version: needle.Version3}
	v2 := storage.VolumeInfo{Id: 7, Collection: "b", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL}
	dn1.UpdateVolumes([]storage.VolumeInfo{v1})
	dn2.UpdateVolumes([]storage.VolumeInfo{v2})
	topo.GetVolumeLayout(v1.Collection, v1.ReplicaPlacement, v1.Ttl, types.ToDiskType(v1.DiskType)).RegisterVolume(&v1, dn1, nil)
	topo.GetVolumeLayout(v2.Collection, v2.ReplicaPlacement, v2.Ttl, types.ToDiskType(v2.DiskType)).RegisterVolume(&v2, dn2, nil)
	topo.flagDuplicateVolumeId(v2, dn2)
	require.Equal(t, []bool{true}, recorder.to(dn1))

	// the mark lands, then something freezes the copy so it refuses deletes
	// too; that is no longer the master's mark, and a release must keep it
	for _, canDelete := range []bool{true, false} {
		topo.ApplyVolumeChanges([]*master_pb.VolumeInformationMessage{{
			Id: 7, Collection: "a", Version: uint32(needle.Version3), ReadOnly: true, ReadOnlyCanDelete: canDelete,
		}}, dn1)
	}
	topo.duplicateFlagChecks.Wait()

	topo.UnRegisterVolumeLayout(v2, dn2)
	require.False(t, topo.isQuarantined(dn1, v1.Id))
	require.Equal(t, []bool{true}, recorder.to(dn1), "the release must not reopen a copy frozen by someone else")
	require.False(t, isWritable(t, topo, v1))
}

func mountEcShards(topo *Topology, dn *DataNode, vid uint32, shardIds ...erasure_coding.ShardId) {
	msg := buildEcShardMessage(vid, "a", "", 0, shardIds)
	topo.IncrementalSyncDataNodeEcShards([]*master_pb.VolumeEcShardInformationMessage{msg}, nil, dn)
}

func deleteEcShards(topo *Topology, dn *DataNode, vid uint32, shardIds ...erasure_coding.ShardId) {
	msg := buildEcShardMessage(vid, "a", "", 0, shardIds)
	topo.IncrementalSyncDataNodeEcShards(nil, []*master_pb.VolumeEcShardInformationMessage{msg}, dn)
}

// requireOnlyMarked checks that marks were pushed and none of them opened
// the copy; how many land depends on how many checks saw it.
func requireOnlyMarked(t *testing.T, marks []bool) {
	t.Helper()
	require.NotEmpty(t, marks)
	require.NotContains(t, marks, false)
}

// requireReleasedLast checks the copy was marked and then opened once, last.
func requireReleasedLast(t *testing.T, marks []bool) {
	t.Helper()
	require.GreaterOrEqual(t, len(marks), 2)
	requireOnlyMarked(t, marks[:len(marks)-1])
	require.False(t, marks[len(marks)-1])
}

func reportVolume(topo *Topology, dn *DataNode, readOnly bool) {
	topo.ApplyVolumeChanges([]*master_pb.VolumeInformationMessage{{
		Id: 7, Collection: "a", Version: uint32(needle.Version3), ReadOnly: readOnly,
	}}, dn)
}

func TestEcShardsQuarantineRegularCopy(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	var recorder quarantinePushRecorder
	topo.QuarantineVolumeFn = recorder.push
	dn1, dn2, dn3 := NewDataNode("server1"), NewDataNode("server2"), NewDataNode("server3")
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	v := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL, Version: needle.Version3}

	reportVolume(topo, dn1, false)
	topo.duplicateFlagChecks.Wait()
	require.True(t, isWritable(t, topo, v))

	mountEcShards(topo, dn2, 7, 0, 1, 2, 3, 4, 5, 6)
	mountEcShards(topo, dn3, 7, 7, 8, 9, 10, 11, 12, 13)
	topo.duplicateFlagChecks.Wait()

	require.False(t, isWritable(t, topo, v), "a regular copy must leave the writables once its id has EC shards")
	require.True(t, topo.isQuarantined(dn1, v.Id))
	requireOnlyMarked(t, recorder.to(dn1))
	require.Empty(t, recorder.to(dn2), "shard holders are not regular volumes")
	require.Empty(t, recorder.to(dn3), "shard holders are not regular volumes")
}

func TestEcShardsKeepLateRegularCopyOutOfWritables(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	var recorder quarantinePushRecorder
	topo.QuarantineVolumeFn = recorder.push
	dn1, dn2 := NewDataNode("server1"), NewDataNode("server2")
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	v := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL, Version: needle.Version3}

	mountEcShards(topo, dn2, 7, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13)
	topo.duplicateFlagChecks.Wait()

	// a stale copy of the source comes back with its server, writable
	topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{{
		Id: 7, Collection: "a", Version: uint32(needle.Version3),
	}}, dn1)
	require.False(t, isWritable(t, topo, v), "the copy must be read-only from the moment it registers")

	topo.duplicateFlagChecks.Wait()
	require.False(t, isWritable(t, topo, v))
	require.True(t, topo.isQuarantined(dn1, v.Id))
	requireOnlyMarked(t, recorder.to(dn1))
}

func TestEcShardsQuarantineSurvivesVacuumReopen(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	var recorder quarantinePushRecorder
	topo.QuarantineVolumeFn = recorder.push
	dn1, dn2 := NewDataNode("server1"), NewDataNode("server2")
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	v := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL, Version: needle.Version3}

	reportVolume(topo, dn1, false)
	mountEcShards(topo, dn2, 7, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13)
	topo.duplicateFlagChecks.Wait()
	marked := len(recorder.to(dn1))
	requireOnlyMarked(t, recorder.to(dn1))

	// the mark lands, then a compaction ends by marking the copy writable
	reportVolume(topo, dn1, true)
	reportVolume(topo, dn1, false)
	topo.duplicateFlagChecks.Wait()

	require.False(t, isWritable(t, topo, v), "a reopened copy must stay out of the writables while the shards exist")
	require.Greater(t, len(recorder.to(dn1)), marked, "the reopened copy must be marked again")
	requireOnlyMarked(t, recorder.to(dn1))

	// a full heartbeat repeating the writable flag does not lift it either
	topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{{
		Id: 7, Collection: "a", Version: uint32(needle.Version3),
	}}, dn1)
	topo.duplicateFlagChecks.Wait()
	require.False(t, isWritable(t, topo, v))
}

func TestEcShardsGoneReleasesDecodedVolume(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	var recorder quarantinePushRecorder
	topo.QuarantineVolumeFn = recorder.push
	dn1, dn2 := NewDataNode("server1"), NewDataNode("server2")
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	v := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL, Version: needle.Version3}

	mountEcShards(topo, dn1, 7, 0, 1, 2, 3, 4, 5, 6)
	mountEcShards(topo, dn2, 7, 7, 8, 9, 10, 11, 12, 13)
	topo.duplicateFlagChecks.Wait()

	// the decode collects the data shards on dn1, generates the volume there
	// and mounts it, then deletes every shard
	reportVolume(topo, dn1, false)
	topo.duplicateFlagChecks.Wait()
	require.False(t, isWritable(t, topo, v), "the decoded volume stays read-only while shards remain")

	deleteEcShards(topo, dn2, 7, 7, 8, 9, 10, 11, 12, 13)
	require.False(t, isWritable(t, topo, v), "some shards still remain")
	require.True(t, topo.isQuarantined(dn1, v.Id))

	deleteEcShards(topo, dn1, 7, 0, 1, 2, 3, 4, 5, 6)
	topo.duplicateFlagChecks.Wait()
	require.False(t, topo.isQuarantined(dn1, v.Id))
	require.True(t, isWritable(t, topo, v), "the decoded volume must end writable")
	requireReleasedLast(t, recorder.to(dn1))
}

func TestEcEncodeSourceStaysReadOnlyUntilDeleted(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	var recorder quarantinePushRecorder
	topo.QuarantineVolumeFn = recorder.push
	dn1, dn2, dn3 := NewDataNode("server1"), NewDataNode("server2"), NewDataNode("server3")
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	v := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL, Version: needle.Version3}

	reportVolume(topo, dn1, false)
	topo.duplicateFlagChecks.Wait()

	// the encode freezes the source, mounts the shards, then deletes the source
	reportVolume(topo, dn1, true)
	mountEcShards(topo, dn2, 7, 0, 1, 2, 3, 4, 5, 6)
	mountEcShards(topo, dn3, 7, 7, 8, 9, 10, 11, 12, 13)
	topo.duplicateFlagChecks.Wait()
	require.False(t, isWritable(t, topo, v))
	require.Empty(t, recorder.to(dn1), "a frozen source needs no mark, which would let it take deletes")

	topo.SyncDataNodeRegistration(nil, dn1)
	topo.duplicateFlagChecks.Wait()
	require.False(t, topo.isQuarantined(dn1, v.Id), "the record goes with the source")
	require.Empty(t, recorder.to(dn1))
	_, found := topo.FindCollection("a")
	require.False(t, found, "no regular copy is left to write to")
	require.NotEmpty(t, topo.Lookup("a", v.Id), "lookups resolve to the shard holders")
}

func TestEcEncodeRollbackRestoresWritableSource(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	var recorder quarantinePushRecorder
	topo.QuarantineVolumeFn = recorder.push
	dn1, dn2 := NewDataNode("server1"), NewDataNode("server2")
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	v := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL, Version: needle.Version3}

	reportVolume(topo, dn1, false)
	reportVolume(topo, dn1, true)
	mountEcShards(topo, dn2, 7, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13)
	topo.duplicateFlagChecks.Wait()

	// a failed encode tears the shards down and reopens the source; the
	// reopening can reach the master first
	reportVolume(topo, dn1, false)
	require.False(t, isWritable(t, topo, v))
	deleteEcShards(topo, dn2, 7, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13)
	topo.duplicateFlagChecks.Wait()

	require.True(t, isWritable(t, topo, v), "a rolled back source must end writable")
	requireReleasedLast(t, recorder.to(dn1))
}

func TestEcStaleShardsReleaseKeepsEncodeFreeze(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	var recorder quarantinePushRecorder
	topo.QuarantineVolumeFn = recorder.push
	dn1, dn2 := NewDataNode("server1"), NewDataNode("server2")
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	v := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL, Version: needle.Version3}

	// shards left by an earlier failed encode mark the writable source
	reportVolume(topo, dn1, false)
	mountEcShards(topo, dn2, 7, 0, 1, 2)
	topo.duplicateFlagChecks.Wait()
	requireOnlyMarked(t, recorder.to(dn1))

	// the next encode tears them down and freezes the source, and the master
	// can learn of the freeze first
	topo.ApplyVolumeChanges([]*master_pb.VolumeInformationMessage{{
		Id: 7, Collection: "a", Version: uint32(needle.Version3), ReadOnly: true,
	}}, dn1)
	deleteEcShards(topo, dn2, 7, 0, 1, 2)
	topo.duplicateFlagChecks.Wait()

	require.False(t, topo.isQuarantined(dn1, v.Id))
	require.False(t, isWritable(t, topo, v), "the release must not reopen a source an encode froze")
	requireOnlyMarked(t, recorder.to(dn1))
}

func TestQuarantineSurvivesServerMarkingItWritable(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	dn1, dn2 := NewDataNode("server1"), NewDataNode("server2")
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	v := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL, Version: needle.Version3}

	reportVolume(topo, dn1, false)
	mountEcShards(topo, dn2, 7, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13)
	topo.duplicateFlagChecks.Wait()
	require.True(t, topo.isQuarantined(dn1, v.Id))

	// a vacuum's commit ends with the server telling the master the copy is
	// writable again, ahead of its next heartbeat
	vl := topo.GetVolumeLayout(v.Collection, v.ReplicaPlacement, v.Ttl, types.ToDiskType(v.DiskType))
	topo.SetVolumeWritable(vl, dn1, v.Id)
	require.False(t, isWritable(t, topo, v), "the server's word must not lift the quarantine")

	// without a quarantine the same call reopens the copy
	deleteEcShards(topo, dn2, 7, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13)
	reportVolume(topo, dn1, true)
	topo.SetVolumeWritable(vl, dn1, v.Id)
	require.True(t, isWritable(t, topo, v))
}

func TestEcShardsQuarantineSurvivesReleaseBeforeRegistration(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	var recorder quarantinePushRecorder
	var released atomic.Bool
	topo.QuarantineVolumeFn = func(dn *DataNode, vid needle.VolumeId, readOnly bool) error {
		// a release pass for the id, finishing some other check, runs while
		// the first mark is in flight
		if readOnly && released.CompareAndSwap(false, true) {
			topo.releaseResolvedQuarantine(vid)
		}
		return recorder.push(dn, vid, readOnly)
	}
	dn1, dn2 := NewDataNode("server1"), NewDataNode("server2")
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	v := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL, Version: needle.Version3}

	mountEcShards(topo, dn2, 7, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13)
	topo.duplicateFlagChecks.Wait()

	reportVolume(topo, dn1, false)
	topo.duplicateFlagChecks.Wait()

	require.True(t, released.Load())
	require.True(t, topo.isQuarantined(dn1, v.Id))
	require.False(t, isWritable(t, topo, v), "the copy must stay quarantined")
	requireOnlyMarked(t, recorder.to(dn1))
}

func TestEcShardsQuarantineSurvivesHolderDisconnect(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	var recorder quarantinePushRecorder
	topo.QuarantineVolumeFn = recorder.push
	dn1, dn2 := NewDataNode("server1"), NewDataNode("server2")
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	v := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL, Version: needle.Version3}

	reportVolume(topo, dn1, false)
	mountEcShards(topo, dn2, 7, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13)
	topo.duplicateFlagChecks.Wait()
	require.True(t, topo.isQuarantined(dn1, v.Id))

	// the only shard holder drops out; its shards are still on its disks
	topo.UnRegisterDataNode(dn2)
	topo.duplicateFlagChecks.Wait()
	require.True(t, topo.isQuarantined(dn1, v.Id), "a disconnect must not release the quarantine")
	require.False(t, isWritable(t, topo, v))
	requireOnlyMarked(t, recorder.to(dn1))

	back := NewDataNode("server2")
	mountEcShards(topo, back, 7, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13)
	topo.duplicateFlagChecks.Wait()
	require.False(t, isWritable(t, topo, v))

	// only shards reported deleted end the conflict
	deleteEcShards(topo, back, 7, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13)
	topo.duplicateFlagChecks.Wait()
	require.False(t, topo.isQuarantined(dn1, v.Id))
	require.True(t, isWritable(t, topo, v))
	requireReleasedLast(t, recorder.to(dn1))
}

func TestUnRegisterDataNodeDoesNotWaitForQuarantineRelease(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	var recorder quarantinePushRecorder
	answer := make(chan struct{})
	topo.QuarantineVolumeFn = func(dn *DataNode, vid needle.VolumeId, readOnly bool) error {
		if !readOnly {
			<-answer
		}
		return recorder.push(dn, vid, readOnly)
	}
	dn1, dn2 := NewDataNode("server1"), NewDataNode("server2")
	dn1.Ip, dn2.Ip = "10.0.0.1", "10.0.0.2"

	reportVolume(topo, dn1, false)
	topo.ApplyVolumeChanges([]*master_pb.VolumeInformationMessage{{
		Id: 7, Collection: "b", Version: uint32(needle.Version3),
	}}, dn2)
	topo.duplicateFlagChecks.Wait()
	require.True(t, topo.isQuarantined(dn1, 7))

	unregistered := make(chan struct{})
	go func() {
		topo.UnRegisterDataNode(dn2)
		close(unregistered)
	}()
	select {
	case <-unregistered:
		close(answer)
	case <-time.After(5 * time.Second):
		close(answer)
		t.Fatal("waited for the surviving server to answer")
	}
	topo.duplicateFlagChecks.Wait()
	require.False(t, topo.isQuarantined(dn1, 7))
	requireReleasedLast(t, recorder.to(dn1))
}

func TestQuarantineWritablePushKeepsNewerFreeze(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	var recorder quarantinePushRecorder
	var armed, froze atomic.Bool
	topo.QuarantineVolumeFn = func(dn *DataNode, vid needle.VolumeId, readOnly bool) error {
		// a freeze reaches the master while the mark for an older writable
		// report is still in flight
		if readOnly && armed.Load() && froze.CompareAndSwap(false, true) {
			topo.ApplyVolumeChanges([]*master_pb.VolumeInformationMessage{{
				Id: 7, Collection: "a", Version: uint32(needle.Version3), ReadOnly: true,
			}}, dn)
		}
		return recorder.push(dn, vid, readOnly)
	}
	dn1, dn2 := NewDataNode("server1"), NewDataNode("server2")
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	v := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL, Version: needle.Version3}

	reportVolume(topo, dn1, false)
	mountEcShards(topo, dn2, 7, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13)
	topo.duplicateFlagChecks.Wait()
	requireOnlyMarked(t, recorder.to(dn1))

	armed.Store(true)
	reportVolume(topo, dn1, false)
	topo.duplicateFlagChecks.Wait()
	require.True(t, froze.Load())

	deleteEcShards(topo, dn2, 7, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13)
	topo.duplicateFlagChecks.Wait()
	require.False(t, topo.isQuarantined(dn1, v.Id))
	require.False(t, isWritable(t, topo, v), "the release must keep the freeze reported during the push")
	requireOnlyMarked(t, recorder.to(dn1))
}

func TestEcReleaseFollowsServerMarkingItWritable(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	var recorder quarantinePushRecorder
	topo.QuarantineVolumeFn = recorder.push
	dn1, dn2 := NewDataNode("server1"), NewDataNode("server2")
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	v := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL, Version: needle.Version3}

	reportVolume(topo, dn1, false)
	reportVolume(topo, dn1, true)
	mountEcShards(topo, dn2, 7, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13)
	topo.duplicateFlagChecks.Wait()

	// a failed encode reopens the source, which tells the master at once,
	// and its shards are reported gone before the source's next heartbeat
	vl := topo.GetVolumeLayout(v.Collection, v.ReplicaPlacement, v.Ttl, types.ToDiskType(v.DiskType))
	topo.SetVolumeWritable(vl, dn1, v.Id)
	deleteEcShards(topo, dn2, 7, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13)
	topo.duplicateFlagChecks.Wait()

	require.False(t, topo.isQuarantined(dn1, v.Id))
	require.True(t, isWritable(t, topo, v), "the release must restore the flag the server last sent")
	require.Empty(t, recorder.to(dn1), "the master never marked the copy")
}

func TestEcReleaseIgnoresMarkReportedDuringPush(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	var recorder quarantinePushRecorder
	var echoed atomic.Bool
	rp000, _ := super_block.NewReplicaPlacementFromString("000")
	topo.QuarantineVolumeFn = func(dn *DataNode, vid needle.VolumeId, readOnly bool) error {
		// the server applies the mark and reports it before the push returns
		if readOnly && echoed.CompareAndSwap(false, true) {
			topo.SetVolumeReadOnly(topo.GetVolumeLayout("a", rp000, needle.EMPTY_TTL, types.HardDriveType), dn, vid, true)
			topo.ApplyVolumeChanges([]*master_pb.VolumeInformationMessage{{
				Id: 7, Collection: "a", Version: uint32(needle.Version3), ReadOnly: true, ReadOnlyCanDelete: true,
			}}, dn)
		}
		return recorder.push(dn, vid, readOnly)
	}
	dn1, dn2 := NewDataNode("server1"), NewDataNode("server2")
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	v := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL, Version: needle.Version3}

	mountEcShards(topo, dn1, 7, 0, 1, 2, 3, 4, 5, 6)
	mountEcShards(topo, dn2, 7, 7, 8, 9, 10, 11, 12, 13)
	topo.duplicateFlagChecks.Wait()
	reportVolume(topo, dn1, false)
	topo.duplicateFlagChecks.Wait()
	require.True(t, echoed.Load())

	deleteEcShards(topo, dn2, 7, 7, 8, 9, 10, 11, 12, 13)
	deleteEcShards(topo, dn1, 7, 0, 1, 2, 3, 4, 5, 6)
	topo.duplicateFlagChecks.Wait()
	require.False(t, topo.isQuarantined(dn1, v.Id))
	require.True(t, isWritable(t, topo, v), "the decoded volume must end writable")
	requireReleasedLast(t, recorder.to(dn1))
}

func TestEcStaleShardsReleaseKeepsAnnouncedEncodeFreeze(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	var recorder quarantinePushRecorder
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	v := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL, Version: needle.Version3}
	vl := topo.GetVolumeLayout(v.Collection, v.ReplicaPlacement, v.Ttl, types.ToDiskType(v.DiskType))
	topo.QuarantineVolumeFn = func(dn *DataNode, vid needle.VolumeId, readOnly bool) error {
		// a volume server tells the master of every read-only mark it applies
		if readOnly {
			topo.SetVolumeReadOnly(vl, dn, vid, true)
		}
		return recorder.push(dn, vid, readOnly)
	}
	dn1, dn2 := NewDataNode("server1"), NewDataNode("server2")

	// shards left by an earlier failed encode mark the writable source
	reportVolume(topo, dn1, false)
	mountEcShards(topo, dn2, 7, 0, 1, 2)
	topo.duplicateFlagChecks.Wait()
	requireOnlyMarked(t, recorder.to(dn1))

	// the next encode tears them down and freezes the source, which tells
	// the master at once; the shards are reported gone before the source's
	// next heartbeat
	topo.SetVolumeReadOnly(vl, dn1, v.Id, false)
	deleteEcShards(topo, dn2, 7, 0, 1, 2)
	topo.duplicateFlagChecks.Wait()

	require.False(t, topo.isQuarantined(dn1, v.Id))
	require.False(t, isWritable(t, topo, v), "the release must not reopen a source an encode froze")
	requireOnlyMarked(t, recorder.to(dn1))
}

func TestEcStaleShardsReleaseKeepsEncodeFreezeAnnouncedDuringPush(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	var recorder quarantinePushRecorder
	var froze atomic.Bool
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	v := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL, Version: needle.Version3}
	vl := topo.GetVolumeLayout(v.Collection, v.ReplicaPlacement, v.Ttl, types.ToDiskType(v.DiskType))
	topo.QuarantineVolumeFn = func(dn *DataNode, vid needle.VolumeId, readOnly bool) error {
		if readOnly {
			topo.SetVolumeReadOnly(vl, dn, vid, true)
			// an encode freezes the source while the mark is in flight
			if froze.CompareAndSwap(false, true) {
				topo.SetVolumeReadOnly(vl, dn, vid, false)
			}
		}
		return recorder.push(dn, vid, readOnly)
	}
	dn1, dn2 := NewDataNode("server1"), NewDataNode("server2")

	reportVolume(topo, dn1, false)
	mountEcShards(topo, dn2, 7, 0, 1, 2)
	topo.duplicateFlagChecks.Wait()
	require.True(t, froze.Load())

	deleteEcShards(topo, dn2, 7, 0, 1, 2)
	topo.duplicateFlagChecks.Wait()

	require.False(t, topo.isQuarantined(dn1, v.Id))
	require.False(t, isWritable(t, topo, v), "the release must not reopen a source an encode froze")
	requireOnlyMarked(t, recorder.to(dn1))
}

func TestEcReleaseOpensMarkWhosePushFailed(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	var recorder quarantinePushRecorder
	var failing atomic.Bool
	failing.Store(true)
	topo.QuarantineVolumeFn = func(dn *DataNode, vid needle.VolumeId, readOnly bool) error {
		err := recorder.push(dn, vid, readOnly)
		// the server applies the mark, then fails to tell the master
		if readOnly && failing.Load() {
			return errors.New("set volume 7 to read only on master: unavailable")
		}
		return err
	}
	dn1, dn2 := NewDataNode("server1"), NewDataNode("server2")
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	v := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL, Version: needle.Version3}

	reportVolume(topo, dn1, false)
	mountEcShards(topo, dn2, 7, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13)
	topo.duplicateFlagChecks.Wait()
	failing.Store(false)
	topo.ApplyVolumeChanges([]*master_pb.VolumeInformationMessage{{
		Id: 7, Collection: "a", Version: uint32(needle.Version3), ReadOnly: true, ReadOnlyCanDelete: true,
	}}, dn1)

	deleteEcShards(topo, dn2, 7, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13)
	topo.duplicateFlagChecks.Wait()
	require.False(t, topo.isQuarantined(dn1, v.Id))
	require.True(t, isWritable(t, topo, v), "the decoded volume must end writable")
	requireReleasedLast(t, recorder.to(dn1))
}

func TestEcReleaseDuringMarkKeepsFreeze(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	var recorder quarantinePushRecorder
	var released atomic.Bool
	var dn2 *DataNode
	topo.QuarantineVolumeFn = func(dn *DataNode, vid needle.VolumeId, readOnly bool) error {
		// while the mark is in flight the server reports a freeze and the
		// shards are reported gone
		if readOnly && released.CompareAndSwap(false, true) {
			topo.ApplyVolumeChanges([]*master_pb.VolumeInformationMessage{{
				Id: 7, Collection: "a", Version: uint32(needle.Version3), ReadOnly: true,
			}}, dn)
			deleteEcShards(topo, dn2, 7, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13)
		}
		return recorder.push(dn, vid, readOnly)
	}
	dn1 := NewDataNode("server1")
	dn2 = NewDataNode("server2")
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	v := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL, Version: needle.Version3}

	reportVolume(topo, dn1, false)
	mountEcShards(topo, dn2, 7, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13)
	topo.duplicateFlagChecks.Wait()
	require.True(t, released.Load())

	require.False(t, topo.isQuarantined(dn1, v.Id))
	require.False(t, isWritable(t, topo, v), "the release must keep the freeze reported during the push")
	requireOnlyMarked(t, recorder.to(dn1))
}

func TestEcReleaseDuringMarkReopensDecodedVolume(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	var recorder quarantinePushRecorder
	var released atomic.Bool
	var dn2 *DataNode
	topo.QuarantineVolumeFn = func(dn *DataNode, vid needle.VolumeId, readOnly bool) error {
		if readOnly && released.CompareAndSwap(false, true) {
			deleteEcShards(topo, dn2, 7, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13)
		}
		return recorder.push(dn, vid, readOnly)
	}
	dn1 := NewDataNode("server1")
	dn2 = NewDataNode("server2")
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	v := storage.VolumeInfo{Id: 7, Collection: "a", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL, Version: needle.Version3}

	reportVolume(topo, dn1, false)
	topo.duplicateFlagChecks.Wait()
	mountEcShards(topo, dn2, 7, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13)
	topo.duplicateFlagChecks.Wait()
	require.True(t, released.Load())

	require.False(t, topo.isQuarantined(dn1, v.Id))
	require.True(t, isWritable(t, topo, v), "the decoded volume must end writable")
	requireReleasedLast(t, recorder.to(dn1))
}
