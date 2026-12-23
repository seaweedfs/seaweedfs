package topology

import (
	"encoding/json"
	"slices"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

func TestVolumeLayoutToInfoSnapshotsWritables(t *testing.T) {
	topo, dn, vl := sizeTrackingLayout(t)
	if vl.ToInfo().Writables != nil {
		t.Error("new layout should report nil writables")
	}
	topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{
		sizeTrackingVolume(1, 1000, false), sizeTrackingVolume(2, 1000, false),
	}, dn)
	want := vl.CloneWritableVolumes()
	if len(want) != 2 {
		t.Fatalf("expected two writable volumes, got %v", want)
	}

	info := vl.ToInfo()
	// Removing the first volume shifts the second into its slot.
	vl.SetVolumeReadOnly(dn, want[0])
	if !slices.Equal(info.Writables, want) {
		t.Errorf("snapshot after removal = %v, want %v", info.Writables, want)
	}
	vl.SetVolumeReadOnly(dn, want[1])
	if got := vl.ToInfo().Writables; got == nil || len(got) != 0 {
		t.Errorf("expected empty, non-nil writables, got %#v", got)
	}
}

func TestVolumeLayoutToInfoConcurrentWithWritableMutationsRace(t *testing.T) {
	topo, dn, vl := sizeTrackingLayout(t)
	topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{
		sizeTrackingVolume(1, 1000, false), sizeTrackingVolume(2, 1000, false),
	}, dn)

	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 100 {
			vl.SetVolumeReadOnly(dn, 1)
			vl.SetVolumeWritable(dn, 1)
		}
	}()
	for range 100 {
		if _, err := json.Marshal(vl.ToInfo()); err != nil {
			t.Error(err)
		}
	}
	<-done
}
