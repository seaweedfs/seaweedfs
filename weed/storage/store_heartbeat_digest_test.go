package storage

import (
	"os"
	"slices"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
)

func mountTestVolume(t testing.TB, loc *DiskLocation, vid needle.VolumeId, collection string) *Volume {
	t.Helper()
	v, err := NewVolume(loc.Directory, loc.IdxDirectory, collection, vid, NeedleMapInMemory,
		&super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	loc.SetVolume(vid, v)
	return v
}

// The digest has to cover exactly the volumes the heartbeat carries. A volume
// reported but left out of the digest, or the reverse, makes the master's
// comparison disagree forever.
func TestCollectHeartbeatDigestsExactlyWhatItReports(t *testing.T) {
	store := newTestStore(t, 2)
	mountTestVolume(t, store.Locations[0], 1, "")
	mountTestVolume(t, store.Locations[0], 2, "")
	mountTestVolume(t, store.Locations[1], 3, "")

	heartbeat := store.CollectHeartbeat()
	if heartbeat.VolumeDigest == nil {
		t.Fatal("heartbeat carried no digest")
	}
	if len(heartbeat.Volumes) != 3 {
		t.Fatalf("expected 3 volumes reported, got %d", len(heartbeat.Volumes))
	}

	var want uint64
	for _, m := range heartbeat.Volumes {
		vi, err := NewVolumeInfo(m)
		if err != nil {
			t.Fatal(err)
		}
		want ^= vi.ReportHash()
	}
	if got := heartbeat.GetVolumeDigest(); got != want {
		t.Errorf("digest %d does not cover the reported volumes (%d)", got, want)
	}
}

// A server holding nothing reports a digest of 0, which is why the field needs
// explicit presence: it must stay distinguishable from a server that computes
// no digest at all.
func TestCollectHeartbeatDigestsAnEmptyStore(t *testing.T) {
	store := newTestStore(t, 1)

	heartbeat := store.CollectHeartbeat()
	if heartbeat.VolumeDigest == nil {
		t.Fatal("an empty store still has to report a digest, or the master cannot tell it from an old server")
	}
	if got := heartbeat.GetVolumeDigest(); got != 0 {
		t.Errorf("expected an empty store to digest to 0, got %d", got)
	}
	if !heartbeat.HasNoVolumes {
		t.Error("expected has_no_volumes on an empty store")
	}
}

// The maintenance flag has to reach a master that never saw the change: a
// leader elected while a server sits in maintenance only hears from it through
// the regular heartbeats, so each one carries the state.
func TestCollectHeartbeatCarriesState(t *testing.T) {
	store := newTestStore(t, 1)

	heartbeat := store.CollectHeartbeat()
	if heartbeat.State == nil {
		t.Fatal("heartbeat carried no state")
	}
	if heartbeat.State.GetMaintenance() {
		t.Fatal("a fresh store must not report maintenance mode")
	}

	if err := store.State.Update(&volume_server_pb.VolumeServerState{Maintenance: true}); err != nil {
		t.Fatal(err)
	}
	if !store.CollectHeartbeat().GetState().GetMaintenance() {
		t.Error("heartbeat did not report maintenance mode after it was switched on")
	}
}

func TestCollectHeartbeatDigestFollowsVolumeChanges(t *testing.T) {
	store := newTestStore(t, 1)
	mountTestVolume(t, store.Locations[0], 1, "")
	first := store.CollectHeartbeat().GetVolumeDigest()

	if second := store.CollectHeartbeat().GetVolumeDigest(); second != first {
		t.Errorf("an unchanged store reported a different digest: %d then %d", first, second)
	}

	mountTestVolume(t, store.Locations[0], 2, "")
	if grown := store.CollectHeartbeat().GetVolumeDigest(); grown == first {
		t.Error("mounting a volume left the digest unchanged")
	}
}

// The master must not hear of a volume as new when the full heartbeat leaves it
// out.
func TestDropUnreportedVolumesKeepsWhatTheHeartbeatReports(t *testing.T) {
	store := newTestStore(t, 2)
	store.SetVolumeSizeLimit(30 << 30)
	const reported, quarantined, expired, withoutDat, onUnavailableDisk, removed = 1, 2, 3, 4, 5, 6
	var announced []*master_pb.VolumeShortInformationMessage
	for vid := needle.VolumeId(reported); vid <= removed; vid++ {
		diskId := uint32(0)
		if vid == onUnavailableDisk {
			diskId = 1
		}
		announced = append(announced, &master_pb.VolumeShortInformationMessage{Id: uint32(vid), DiskId: diskId})
		if vid == removed {
			continue
		}
		v := mountTestVolume(t, store.Locations[diskId], vid, "")
		fillTestVolume(t, v)
		switch vid {
		case quarantined:
			v.MarkUnavailable("failed recovery")
		case expired:
			v.Ttl = &needle.TTL{Count: 1, Unit: needle.Minute}
			v.lastModifiedTsSeconds = uint64(time.Now().Add(-3 * time.Minute).Unix())
		case withoutDat:
			if err := os.Remove(v.FileName(".dat")); err != nil {
				t.Fatal(err)
			}
		}
	}
	store.Locations[1].isDiskUnavailable.Store(true)

	var kept, inHeartbeat []uint32
	for _, m := range store.DropUnreportedVolumes(announced) {
		kept = append(kept, m.Id)
	}
	for _, m := range store.CollectHeartbeat().Volumes {
		inHeartbeat = append(inHeartbeat, m.Id)
	}
	if want := []uint32{reported}; !slices.Equal(kept, want) || !slices.Equal(inHeartbeat, want) {
		t.Errorf("announced %v, the heartbeat reports %v, want %v", kept, inHeartbeat, want)
	}
}

func TestCollectHeartbeatReportsBytesPerDisk(t *testing.T) {
	store := newTestStore(t, 3)
	for i, free := range []uint64{10, 1000, 500} {
		store.Locations[i].diskTotalBytes.Store(1000)
		store.Locations[i].diskFreeBytes.Store(free)
	}
	store.Locations[2].isDiskUnavailable.Store(true)

	heartbeat := store.CollectHeartbeat()
	if len(heartbeat.DiskTags) != 3 {
		t.Fatalf("want a tag for each of the 3 disks, got %d", len(heartbeat.DiskTags))
	}
	want := []struct{ total, free uint64 }{{1000, 10}, {1000, 1000}, {0, 0}}
	for i, tag := range heartbeat.DiskTags {
		if tag.DiskId != uint32(i) || tag.TotalBytes != want[i].total || tag.FreeBytes != want[i].free {
			t.Errorf("disk %d: want %d total / %d free, got %v", i, want[i].total, want[i].free, tag)
		}
	}
	diskType := string(store.Locations[0].DiskType)
	if total, free := heartbeat.DiskTotalBytes[diskType], heartbeat.DiskFreeBytes[diskType]; total != 2000 || free != 1010 {
		t.Errorf("per type: want 2000 total / 1010 free, got %d / %d", total, free)
	}
}
