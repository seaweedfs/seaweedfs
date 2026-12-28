package storage

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

type (
	mockBackendStorageFile struct {
		backend.DiskFile

		datSize int64
	}
)

func (df *mockBackendStorageFile) GetStat() (datSize int64, modTime time.Time, err error) {
	return df.datSize, time.Now(), nil
}

type (
	mockNeedleMapper struct {
		NeedleMap

		idxSize uint64
	}
)

func (nm *mockNeedleMapper) IndexFileSize() (idxSize uint64) {
	return nm.idxSize
}

func TestUnUsedSpace(t *testing.T) {
	minFreeSpace := util.MinFreeSpace{Type: util.AsPercent, Percent: 1, Raw: "1"}

	diskLocation := DiskLocation{
		Directory:              "/test/",
		DirectoryUuid:          "1234",
		IdxDirectory:           "/test/",
		DiskType:               types.HddType,
		MaxVolumeCount:         0,
		OriginalMaxVolumeCount: 0,
		MinFreeSpace:           minFreeSpace,
	}
	diskLocation.volumes = make(map[needle.VolumeId]*Volume)

	volumes := [3]*Volume{
		{dir: diskLocation.Directory, dirIdx: diskLocation.IdxDirectory, Collection: "", Id: 0, DataBackend: &mockBackendStorageFile{datSize: 990}, nm: &mockNeedleMapper{idxSize: 10}},
		{dir: diskLocation.Directory, dirIdx: diskLocation.IdxDirectory, Collection: "", Id: 1, DataBackend: &mockBackendStorageFile{datSize: 990}, nm: &mockNeedleMapper{idxSize: 10}},
		{dir: diskLocation.Directory, dirIdx: diskLocation.IdxDirectory, Collection: "", Id: 2, DataBackend: &mockBackendStorageFile{datSize: 990}, nm: &mockNeedleMapper{idxSize: 10}},
	}

	for i, vol := range volumes {
		diskLocation.SetVolume(needle.VolumeId(i), vol)
	}

	// Testing when there's still space
	unUsedSpace := diskLocation.UnUsedSpace(1200)
	if unUsedSpace != 600 {
		t.Errorf("unUsedSpace incorrect: %d != %d", unUsedSpace, 1500)
	}

	// Testing when there's exactly 0 space
	unUsedSpace = diskLocation.UnUsedSpace(1000)
	if unUsedSpace != 0 {
		t.Errorf("unUsedSpace incorrect: %d != %d", unUsedSpace, 0)
	}

	// Testing when there's negative free space
	unUsedSpace = diskLocation.UnUsedSpace(900)
	if unUsedSpace != 0 {
		t.Errorf("unUsedSpace incorrect: %d != %d", unUsedSpace, 0)
	}
}

func TestResolveVolumeIDs(t *testing.T) {
	l := DiskLocation{
		volumes: map[needle.VolumeId]*Volume{
			0: &Volume{},
			1: &Volume{},
			2: &Volume{},
		},
		ecVolumes: map[needle.VolumeId]*erasure_coding.EcVolume{
			3: &erasure_coding.EcVolume{},
			4: &erasure_coding.EcVolume{},
			5: &erasure_coding.EcVolume{},
		},
	}

	if got, want := l.VolumeIds(), []needle.VolumeId{0, 1, 2}; !reflect.DeepEqual(got, want) {
		t.Errorf("wanted volume IDs %v, got %v", want, got)
	}
	if got, want := l.EcVolumeIds(), []needle.VolumeId{3, 4, 5}; !reflect.DeepEqual(got, want) {
		t.Errorf("wanted EC volume IDs %v, got %v", want, got)
	}
}

// The threshold a disk is probed against is picked from that disk's own type,
// so a server mixing media holds each of them to its own latency.
func TestCheckDiskSpaceProbesWithTheDiskTypeThreshold(t *testing.T) {
	config := stats.DiskIOProbeConfig{
		SlowLatency: 500 * time.Millisecond,
		SlowLatencyByDiskType: map[string]time.Duration{
			types.HddType:  500 * time.Millisecond,
			types.SsdType:  100 * time.Millisecond,
			types.NvmeType: 50 * time.Millisecond,
		},
	}

	for diskType, want := range map[string]time.Duration{
		"hdd":       500 * time.Millisecond,
		"":          500 * time.Millisecond,
		"ssd":       100 * time.Millisecond,
		"nvme":      50 * time.Millisecond,
		"nvme-gen5": 500 * time.Millisecond,
	} {
		var probed time.Duration
		location := &DiskLocation{Directory: t.TempDir(), DiskType: types.ToDiskType(diskType)}
		location.newDiskStatus = func(path string, probeConfig stats.DiskIOProbeConfig) *volume_server_pb.DiskStatus {
			probed = probeConfig.SlowLatency
			return &volume_server_pb.DiskStatus{Dir: path}
		}
		location.CheckDiskSpace(config)

		if probed != want {
			t.Errorf("-disk %q: probed with %v, want %v", diskType, probed, want)
		}
	}
}

// The probe runs at its own interval, not once per disk check, so that it has
// the samples a verdict needs by the time of the next one.
func TestDiskIOProbeRunsAtItsInterval(t *testing.T) {
	dir := t.TempDir()
	// the probe cannot open its file for writing
	if err := os.Mkdir(filepath.Join(dir, ".disk-health-check"), 0755); err != nil {
		t.Fatal(err)
	}
	config := stats.DefaultDiskIOProbeConfig()
	config.Enabled = true
	config.Interval = 5 * time.Millisecond
	loc := NewDiskLocation(dir, 1, util.MinFreeSpace{}, "", types.HardDriveType, nil, config)
	defer loc.Close()

	for check := 2; check < config.MinSamples; check++ {
		time.Sleep(250 * time.Millisecond)
		if loc.CheckDiskSpace(config); loc.isDiskUnavailable.Load() {
			return
		}
	}
	t.Error("a disk that fails every write is still in use")
}

// -dir.idx naming a directory that does not exist yet used to leave every
// volume unable to open its index.
func TestNewDiskLocation_CreatesIdxDirectory(t *testing.T) {
	root := t.TempDir()
	idxDir := filepath.Join(root, "idx", "nested")

	loc := NewDiskLocation(root, 1, util.MinFreeSpace{}, idxDir, types.HardDriveType, nil, stats.DiskIOProbeConfig{})
	defer loc.Close()

	if _, err := os.Stat(idxDir); err != nil {
		t.Fatalf("idx dir not created: %v", err)
	}
}

func TestLoadExistingVolumesCountsWhileVolumesChange(t *testing.T) {
	dir := t.TempDir()
	loc := &DiskLocation{Directory: dir, IdxDirectory: dir, DiskType: types.HardDriveType}
	loc.volumes = make(map[needle.VolumeId]*Volume)
	loc.ecVolumes = make(map[needle.VolumeId]*erasure_coding.EcVolume)

	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := 0; ; i++ {
			select {
			case <-done:
				return
			default:
			}
			vid := needle.VolumeId(i%8 + 1)
			loc.SetVolume(vid, &Volume{Id: vid})
			loc.volumesLock.Lock()
			delete(loc.volumes, vid)
			loc.volumesLock.Unlock()
			loc.ecVolumesLock.Lock()
			loc.ecVolumes[vid] = &erasure_coding.EcVolume{}
			delete(loc.ecVolumes, vid)
			loc.ecVolumesLock.Unlock()
		}
	})
	for range 20 {
		loc.loadExistingVolumesWithId(NeedleMapInMemory, 0, 0)
	}
	close(done)
	wg.Wait()
}

// An unmount waits for a compaction of the volume, which can run for minutes.
// Every lookup on the disk needs volumesLock, so the wait must not hold it.
func TestUnloadVolumeWaitsForACompactionWithoutTheLock(t *testing.T) {
	for _, mountedAgain := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			compacting, other := &Volume{Id: 1}, &Volume{Id: 1}
			loc := &DiskLocation{volumes: map[needle.VolumeId]*Volume{1: compacting}}
			compacting.isCompactionInProgress.Store(true)

			unloaded := make(chan error, 1)
			go func() { unloaded <- loc.UnloadVolume(1) }()
			synctest.Wait()
			if len(unloaded) != 0 {
				t.Error("the volume was closed under a running compaction")
			}
			if !loc.volumesLock.TryLock() {
				t.Error("lookups on the disk wait for the compaction")
			} else {
				if mountedAgain {
					loc.volumes[1] = other
				}
				loc.volumesLock.Unlock()
			}
			compacting.isCompactionInProgress.Store(false)

			err := <-unloaded
			if v, _ := loc.FindVolume(1); mountedAgain && (err != ErrVolumeNotFound || v != other) {
				t.Errorf("the volume mounted meanwhile was unloaded: %v", err)
			} else if !mountedAgain && (err != nil || v != nil) {
				t.Errorf("the volume is still there: %v", err)
			}
		})
	}
}

// While an unload waits for a compaction step, the volume takes no new one: a
// copy rejected at its mount must not get a compaction committed into its files.
func TestUnloadVolumeAdmitsNoNewCompactionStep(t *testing.T) {
	v := newCompactedVolume(t)
	before := map[string]os.FileInfo{}
	for _, ext := range []string{".dat", ".idx", ".cpd", ".cpx"} {
		var err error
		if before[ext], err = os.Stat(v.FileName(ext)); err != nil {
			t.Fatal(err)
		}
	}
	loc := &DiskLocation{volumes: map[needle.VolumeId]*Volume{1: v}}

	synctest.Test(t, func(t *testing.T) {
		v.isCompactionInProgress.Store(true)
		unloaded := make(chan error, 1)
		go func() { unloaded <- loc.UnloadVolume(1) }()
		synctest.Wait()
		v.isCompactionInProgress.Store(false)

		if err := v.CommitCompact(); !errors.Is(err, ErrVolumeNotFound) {
			t.Errorf("commit during the unload returned %v", err)
		}
		if err := v.CompactByIndex(nil); !errors.Is(err, ErrVolumeNotFound) {
			t.Errorf("compaction during the unload returned %v", err)
		}
		if err := <-unloaded; err != nil {
			t.Errorf("unload: %v", err)
		}
	})
	for ext, was := range before {
		if is, err := os.Stat(v.FileName(ext)); err != nil || !os.SameFile(was, is) {
			t.Errorf("the %s was replaced or removed (%v)", ext, err)
		}
	}
}

// A commit that claimed the volume before the unload began is the step the
// unload waits for, so it finishes, as it did when the unload held the lock.
func TestUnloadVolumeLetsAStartedCommitFinish(t *testing.T) {
	v := newCompactedVolume(t)
	loc := &DiskLocation{volumes: map[needle.VolumeId]*Volume{1: v}}

	v.dataFileAccessLock.RLock()
	committed := make(chan error, 1)
	go func() { committed <- v.CommitCompact() }()
	// admitted once it waits for the lock
	for v.dataFileAccessLock.TryRLock() {
		v.dataFileAccessLock.RUnlock()
		time.Sleep(time.Millisecond)
	}
	unloaded := make(chan error, 1)
	go func() { unloaded <- loc.UnloadVolume(1) }()
	for !v.unloading.Load() {
		time.Sleep(time.Millisecond)
	}
	v.dataFileAccessLock.RUnlock()

	if err := <-committed; err != nil {
		t.Errorf("the commit that started first: %v", err)
	}
	if err := <-unloaded; err != nil {
		t.Errorf("unload: %v", err)
	}
	if _, err := os.Stat(v.FileName(".cpd")); !os.IsNotExist(err) {
		t.Errorf("the compacted .dat was not moved in: %v", err)
	}
}

func newCompactedVolume(t *testing.T) *Volume {
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	if _, _, _, err := v.writeNeedle2(newRandomNeedle(1), true, false, false); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := v.CompactByIndex(nil); err != nil {
		t.Fatalf("compact: %v", err)
	}
	return v
}
