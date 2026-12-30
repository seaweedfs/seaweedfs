package storage

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

// The master gets the EC shards from one heartbeat and hears from another one
// that there are none. Both leave out a failing disk, as they do its volumes.
func TestHeartbeatsLeaveOutTheEcShardsOfAnUnavailableDisk(t *testing.T) {
	store := newEcTargetTestStore(t, 2)
	for i, vid := range []needle.VolumeId{7, 8} {
		writeEcVolumeFiles(t, store.Locations[i].Directory, vid)
		if err := store.MountEcShards("", vid, 0, ""); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name        string
		unavailable [2]bool
		want        []uint32
	}{
		{"both disks work", [2]bool{false, false}, []uint32{7, 8}},
		{"one fails", [2]bool{false, true}, []uint32{7}},
		{"both fail", [2]bool{true, true}, nil},
		{"both work again", [2]bool{false, false}, []uint32{7, 8}},
	} {
		for i, unavailable := range tc.unavailable {
			store.Locations[i].isDiskUnavailable.Store(unavailable)
		}
		ecHeartbeat, heartbeat := store.CollectErasureCodingHeartbeat(), store.CollectHeartbeat()
		var got []uint32
		for _, m := range ecHeartbeat.EcShards {
			got = append(got, m.Id)
		}
		if !slices.Equal(got, tc.want) {
			t.Errorf("%s: EC shards of volumes %v reported, want %v", tc.name, got, tc.want)
		}
		if none := len(tc.want) == 0; ecHeartbeat.HasNoEcShards != none || heartbeat.HasNoEcShards != none {
			t.Errorf("%s: the EC heartbeat says no EC shards: %t, the other one: %t, want %t", tc.name, ecHeartbeat.HasNoEcShards, heartbeat.HasNoEcShards, none)
		}
	}
}

func TestFindEcShardTargetLocation_SkipsAnUnavailableDisk(t *testing.T) {
	store := newEcTargetTestStore(t, 2)
	const collection, vid = "grafana-loki", needle.VolumeId(12121)
	mountEcShards(store.Locations[0], collection, vid, 0, 1)
	store.Locations[0].isDiskUnavailable.Store(true)

	if got := store.FindEcShardTargetLocation(collection, vid, dataShardCount, "", 7); got != store.Locations[1] {
		t.Error("a shard the failing disk does not have does not go to the other disk")
	}
	if got := store.FindEcShardTargetLocation(collection, vid, dataShardCount, "", 0); got != nil {
		t.Errorf("another copy of a shard of the failing disk goes to %s, want it refused", got.Directory)
	}
}

func TestMountEcShardsPassesOverAnUnavailableDisk(t *testing.T) {
	store := newTestStore(t, 2)
	const vid = needle.VolumeId(7)
	failing, working := store.Locations[0], store.Locations[1]
	baseFileName, _ := writeEcVolumeFiles(t, failing.Directory, vid)
	for _, ext := range []string{".ec01", ".ecx", ".ecj", ".vif"} {
		data, err := os.ReadFile(baseFileName + ext)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(working.Directory, filepath.Base(baseFileName)+ext), data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	failing.isDiskUnavailable.Store(true)

	if dir, _ := store.findEcxIdxDirForVolume("", vid); dir != working.Directory {
		t.Errorf("index taken from %q, want the working disk", dir)
	}
	if err := store.MountEcShards("", vid, 1, ""); err != nil {
		t.Fatalf("mount from the working disk: %v", err)
	}
	if announced := (<-store.NewEcShardsChan).DiskId; announced != 1 {
		t.Errorf("shard announced on disk %d, want 1", announced)
	}
	if err := store.MountEcShards("", vid, 2, ""); err == nil {
		t.Error("mounted a shard of the failing disk")
	}
	if pending := len(store.NewEcShardsChan); pending != 0 {
		t.Errorf("%d announcements queued for a shard that is not mounted", pending)
	}
}
