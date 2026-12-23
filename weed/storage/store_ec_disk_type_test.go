package storage

import (
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/storage/volume_info"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// setupECStoreWithMixedDisks builds an empty two-location Store
// (HDD + SSD) and starts a goroutine that captures every
// NewEcShardsChan message published after setup. The caller is expected
// to drop an EC shard file plus matching .ecx/.ecj/.vif onto one of the
// locations and then invoke MountEcShards — this mirrors the real
// VolumeEcShardsCopy → VolumeEcShardsMount sequence and avoids racing
// with the startup-scan publish (which uses the location's disk type
// and would otherwise pollute the captured messages). Read them with
// waitForShardMsg.
func setupECStoreWithMixedDisks(t *testing.T) (store *Store, drainedShardMsgs *shardMsgLog, vid needle.VolumeId, collection string, plant func()) {
	t.Helper()
	tempDir := t.TempDir()
	hddDir := filepath.Join(tempDir, "hdd")
	ssdDir := filepath.Join(tempDir, "ssd")
	for _, d := range []string{hddDir, ssdDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
	}

	collection = "logs"
	vid = needle.VolumeId(4242)
	const dataShards, parityShards = 10, 4
	const datSize int64 = 10 * 1024 * 1024
	expectedShardSize := calculateExpectedShardSize(datSize, dataShards)
	diskIOProbeConfig := stats.DefaultDiskIOProbeConfig()

	store = NewStore(nil, "localhost", 8080, 18080, "http://localhost:8080", "store-id",
		[]string{hddDir, ssdDir},
		[]int32{100, 100},
		[]util.MinFreeSpace{{}, {}},
		"",
		NeedleMapInMemory,
		[]types.DiskType{types.HardDriveType, types.SsdType},
		nil,
		3,
		diskIOProbeConfig,
	)

	drainedShardMsgs = &shardMsgLog{}
	done := make(chan struct{})
	go func() {
		for {
			select {
			case msg := <-store.NewEcShardsChan:
				drainedShardMsgs.mu.Lock()
				drainedShardMsgs.msgs = append(drainedShardMsgs.msgs, msg)
				drainedShardMsgs.mu.Unlock()
			case <-store.NewVolumesChan:
			case <-store.DeletedVolumesChan:
			case <-store.DeletedEcShardsChan:
			case <-store.StateUpdateChan:
			case <-done:
				return
			}
		}
	}()
	t.Cleanup(func() {
		store.Close()
		close(done)
	})

	// Caller invokes plant() after the store exists; this mirrors a
	// VolumeEcShardsCopy delivering shard + index files onto the HDD
	// location before a subsequent VolumeEcShardsMount.
	plant = func() {
		t.Helper()
		base := erasure_coding.EcShardFileName(collection, hddDir, int(vid))
		f, err := os.Create(base + erasure_coding.ToExt(0))
		if err != nil {
			t.Fatalf("create shard: %v", err)
		}
		if err := f.Truncate(expectedShardSize); err != nil {
			f.Close()
			t.Fatalf("truncate shard: %v", err)
		}
		f.Close()
		if err := os.WriteFile(base+".ecx", make([]byte, 20), 0o644); err != nil {
			t.Fatalf("write .ecx: %v", err)
		}
		if err := os.WriteFile(base+".ecj", nil, 0o644); err != nil {
			t.Fatalf("write .ecj: %v", err)
		}
		if err := volume_info.SaveVolumeInfo(base+".vif", &volume_server_pb.VolumeInfo{
			Version:     uint32(needle.Version3),
			DatFileSize: datSize,
			EcShardConfig: &volume_server_pb.EcShardConfig{
				DataShards:   dataShards,
				ParityShards: parityShards,
			},
		}); err != nil {
			t.Fatalf("save .vif: %v", err)
		}
	}

	return store, drainedShardMsgs, vid, collection, plant
}

// shardMsgLog collects the NewEcShardsChan messages the drain goroutine reads.
type shardMsgLog struct {
	mu   sync.Mutex
	msgs []*master_pb.VolumeEcShardInformationMessage
}

func (l *shardMsgLog) find(vid needle.VolumeId) *master_pb.VolumeEcShardInformationMessage {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, msg := range l.msgs {
		if msg.Id == uint32(vid) {
			return msg
		}
	}
	return nil
}

// waitForShardMsg returns the first captured mount message for vid, polling
// briefly because the goroutine reads asynchronously from MountEcShards.
func waitForShardMsg(t *testing.T, captured *shardMsgLog, vid needle.VolumeId) *master_pb.VolumeEcShardInformationMessage {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if msg := captured.find(vid); msg != nil {
			return msg
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("no NewEcShardsChan message captured for volume %d within 2s", vid)
	return nil
}

// findHeartbeatShard returns the EC-shard heartbeat entry for vid.
func findHeartbeatShard(t *testing.T, hb *master_pb.Heartbeat, vid needle.VolumeId) *master_pb.VolumeEcShardInformationMessage {
	t.Helper()
	for _, msg := range hb.EcShards {
		if msg.Id == uint32(vid) {
			return msg
		}
	}
	t.Fatalf("no heartbeat EcShards entry for volume %d", vid)
	return nil
}

// TestMountEcShards_AppliesSourceDiskType covers the #9423 mount path: a
// shard physically lives on an HDD location, but MountEcShards is told the
// source volume's disk type was "ssd". The volume server must surface that
// "ssd" value on (a) the one-shot NewEcShardsChan notification, (b) the
// in-memory EcVolume, (c) the mounted shard, and (d) the steady-state
// CollectErasureCodingHeartbeat output.
func TestMountEcShards_AppliesSourceDiskType(t *testing.T) {
	store, captured, vid, collection, plant := setupECStoreWithMixedDisks(t)
	plant()

	if err := store.MountEcShards(collection, vid, 0, "ssd"); err != nil {
		t.Fatalf("MountEcShards: %v", err)
	}

	mountMsg := waitForShardMsg(t, captured, vid)
	if mountMsg.DiskType != "ssd" {
		t.Errorf("NewEcShardsChan disk_type = %q, want %q", mountMsg.DiskType, "ssd")
	}

	hb := store.CollectErasureCodingHeartbeat()
	heartbeatMsg := findHeartbeatShard(t, hb, vid)
	if heartbeatMsg.DiskType != "ssd" {
		t.Errorf("heartbeat EcShards disk_type = %q, want %q", heartbeatMsg.DiskType, "ssd")
	}

	// Inspect the in-memory state directly: both the EcVolume and the shard
	// it holds must report the overridden disk type so subsequent
	// unmount/delete messages stay consistent with mount.
	loc := store.Locations[0] // HDD location holds the shard
	ecVol, found := loc.FindEcVolume(vid)
	if !found {
		t.Fatalf("EC volume %d not found on HDD location after mount", vid)
	}
	if got := string(ecVol.DiskType()); got != "ssd" {
		t.Errorf("EcVolume.DiskType() = %q, want %q", got, "ssd")
	}
	shard, ok := ecVol.FindEcVolumeShard(0)
	if !ok {
		t.Fatalf("EcVolume %d has no shard 0 mounted", vid)
	}
	if got := string(shard.DiskType); got != "ssd" {
		t.Errorf("EcVolumeShard.DiskType = %q, want %q", got, "ssd")
	}
}

// TestMountEcShards_FallsBackToLocationDiskTypeWhenEmpty pins the
// pre-#9423 behavior for the empty-source path: disk-scan reload, the
// orphan-shard reconciler, and any other call site that has no
// orchestrator context passes "" and must still get the location's disk
// type on the heartbeat — i.e. the override path must not regress them.
func TestMountEcShards_FallsBackToLocationDiskTypeWhenEmpty(t *testing.T) {
	store, captured, vid, collection, plant := setupECStoreWithMixedDisks(t)
	plant()

	if err := store.MountEcShards(collection, vid, 0, ""); err != nil {
		t.Fatalf("MountEcShards: %v", err)
	}

	mountMsg := waitForShardMsg(t, captured, vid)
	// HDD location -> HardDriveType -> empty disk_type string on the wire.
	if mountMsg.DiskType != string(types.HardDriveType) {
		t.Errorf("NewEcShardsChan disk_type = %q, want %q (location's HDD)", mountMsg.DiskType, string(types.HardDriveType))
	}

	hb := store.CollectErasureCodingHeartbeat()
	heartbeatMsg := findHeartbeatShard(t, hb, vid)
	if heartbeatMsg.DiskType != string(types.HardDriveType) {
		t.Errorf("heartbeat disk_type = %q, want %q", heartbeatMsg.DiskType, string(types.HardDriveType))
	}
}

// writeEcCounts gives the planted volume three .ecx entries and one deleted
// needle, journaled twice so a count of .ecj records would read 2.
func writeEcCounts(t *testing.T, store *Store, collection string, vid needle.VolumeId) {
	t.Helper()
	base := erasure_coding.EcShardFileName(collection, store.Locations[0].Directory, int(vid))
	if err := os.WriteFile(base+".ecx", make([]byte, 3*types.NeedleMapEntrySize), 0o644); err != nil {
		t.Fatalf("write .ecx: %v", err)
	}
	ecj := make([]byte, 2*types.NeedleIdSize)
	types.NeedleIdToBytes(ecj[:types.NeedleIdSize], types.NeedleId(7))
	types.NeedleIdToBytes(ecj[types.NeedleIdSize:], types.NeedleId(7))
	if err := os.WriteFile(base+".ecj", ecj, 0o644); err != nil {
		t.Fatalf("write .ecj: %v", err)
	}
}

// TestMountEcShards_ReportsFileAndDeleteCounts pins the mount notification to
// the counts the full EC heartbeat carries (EcVolume.FileAndDeleteCount):
// every .ecx entry, and the distinct deletes journaled in .ecj.
func TestMountEcShards_ReportsFileAndDeleteCounts(t *testing.T) {
	store, captured, vid, collection, plant := setupECStoreWithMixedDisks(t)
	plant()
	writeEcCounts(t, store, collection, vid)

	if err := store.MountEcShards(collection, vid, 0, ""); err != nil {
		t.Fatalf("MountEcShards: %v", err)
	}

	mountMsg := waitForShardMsg(t, captured, vid)
	if mountMsg.FileCount != 3 || mountMsg.DeleteCount != 1 {
		t.Errorf("NewEcShardsChan counts = (%d, %d), want (3, 1)", mountMsg.FileCount, mountMsg.DeleteCount)
	}

	hb := store.CollectErasureCodingHeartbeat()
	heartbeatMsg := findHeartbeatShard(t, hb, vid)
	if heartbeatMsg.FileCount != 3 || heartbeatMsg.DeleteCount != 1 {
		t.Errorf("heartbeat counts = (%d, %d), want (3, 1)", heartbeatMsg.FileCount, heartbeatMsg.DeleteCount)
	}
}

// TestNewStore_StartupEcMessageReportsFileAndDeleteCounts covers the message
// the startup scan publishes for a shard it loads.
func TestNewStore_StartupEcMessageReportsFileAndDeleteCounts(t *testing.T) {
	store, _, vid, collection, plant := setupECStoreWithMixedDisks(t)
	plant()
	writeEcCounts(t, store, collection, vid)

	restarted := NewStore(nil, "localhost", 8081, 18081, "http://localhost:8081", "store-id-restarted",
		[]string{store.Locations[0].Directory, store.Locations[1].Directory},
		[]int32{100, 100},
		[]util.MinFreeSpace{{}, {}},
		"",
		NeedleMapInMemory,
		[]types.DiskType{types.HardDriveType, types.SsdType},
		nil,
		3,
		stats.DefaultDiskIOProbeConfig(),
	)
	t.Cleanup(restarted.Close)

	for {
		select {
		case msg := <-restarted.NewEcShardsChan:
			if msg.Id != uint32(vid) {
				continue
			}
			if msg.FileCount != 3 || msg.DeleteCount != 1 {
				t.Errorf("startup NewEcShardsChan counts = (%d, %d), want (3, 1)", msg.FileCount, msg.DeleteCount)
			}
			return
		default:
			t.Fatalf("no startup NewEcShardsChan message for volume %d", vid)
		}
	}
}

// Exercise mount retries while the master heartbeat reads the published volume.
func TestMountEcShards_ConcurrentHeartbeat(t *testing.T) {
	store, _, vid, collection, plant := setupECStoreWithMixedDisks(t)
	plant()
	if err := store.MountEcShards(collection, vid, 0, "ssd"); err != nil {
		t.Fatal(err)
	}

	const iterations = 200
	var wg sync.WaitGroup
	wg.Go(func() {
		for range iterations {
			store.CollectErasureCodingHeartbeat()
		}
	})
	for i := range iterations {
		diskType := []string{"ssd", "nvme"}[i%2]
		if err := store.MountEcShards(collection, vid, 0, diskType); err != nil {
			t.Error(err)
			break
		}
	}
	wg.Wait()

	msg := findHeartbeatShard(t, store.CollectErasureCodingHeartbeat(), vid)
	if msg.DiskType != "nvme" {
		t.Errorf("heartbeat disk type = %q, want nvme", msg.DiskType)
	}
}

// The regular heartbeat builds deletion messages after its initial EC scan.
// Race those snapshots against a retry changing the reported disk type.
func TestMountEcShards_ConcurrentDeletionHeartbeat(t *testing.T) {
	for _, reason := range []string{"expiry", "quarantine"} {
		t.Run(reason, func(t *testing.T) {
			store, _, vid, collection, plant := setupECStoreWithMixedDisks(t)
			loc := store.Locations[0]
			for range 20 {
				plant()
				if reason == "expiry" {
					vif := erasure_coding.EcShardFileName(collection, loc.Directory, int(vid)) + ".vif"
					info, _, found, err := volume_info.MaybeLoadVolumeInfo(vif)
					if err != nil || !found {
						t.Fatalf("load %s: found=%v err=%v", vif, found, err)
					}
					info.ExpireAtSec = 1
					if err := volume_info.SaveVolumeInfo(vif, info); err != nil {
						t.Fatal(err)
					}
				}
				if err := store.MountEcShards(collection, vid, 0, "ssd"); err != nil {
					t.Fatal(err)
				}
				if reason == "quarantine" {
					ev, _ := loc.FindEcVolume(vid)
					quarantineEcVolume(ev)
				}

				var wg sync.WaitGroup
				var hb *master_pb.Heartbeat
				wg.Go(func() { hb = store.CollectHeartbeat() })
				// The retry can fail if the heartbeat deletes or quarantines first.
				err := store.MountEcShards(collection, vid, 0, "nvme")
				wg.Wait()
				deleted := ecShardMessagesFor(hb.DeletedEcShards, vid)
				if len(deleted) != 1 || (deleted[0].DiskType != "ssd" && deleted[0].DiskType != "nvme") {
					t.Fatalf("expected one deletion with either mount's disk type, got %v", deleted)
				}
				if err != nil && deleted[0].DiskType != "ssd" {
					t.Fatalf("failed retry changed deletion disk type to %q: %v", deleted[0].DiskType, err)
				}
				loc.DestroyEcVolume(vid)
			}
		})
	}
}

// Even the first heartbeat that sees a new mount must report the source
// disk type, not the HDD location's default.
func TestMountEcShards_FirstHeartbeat(t *testing.T) {
	store, _, vid, collection, plant := setupECStoreWithMixedDisks(t)
	plant()
	for range 20 {
		var mounted atomic.Bool
		var wg sync.WaitGroup
		wg.Go(func() {
			for !mounted.Load() {
				for _, msg := range store.CollectErasureCodingHeartbeat().EcShards {
					if msg.DiskType != "ssd" {
						t.Errorf("heartbeat during mount reported disk type %q, want ssd", msg.DiskType)
						return
					}
				}
			}
		})
		err := store.MountEcShards(collection, vid, 0, "ssd")
		mounted.Store(true)
		wg.Wait()
		if err != nil {
			t.Fatal(err)
		}
		if msg := findHeartbeatShard(t, store.CollectErasureCodingHeartbeat(), vid); msg.DiskType != "ssd" {
			t.Fatalf("heartbeat after mount reported disk type %q, want ssd", msg.DiskType)
		}
		store.Locations[0].UnloadEcVolume(vid)
	}
}
