package weed_server

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// watchCopySyncs hands onSync every file and directory a copy syncs; an error
// from it fails that sync.
func watchCopySyncs(t *testing.T, onSync func(name string) error) {
	t.Helper()
	syncFile, syncDir := syncCopiedFile, syncCopiedDir
	t.Cleanup(func() { syncCopiedFile, syncCopiedDir = syncFile, syncDir })
	syncCopiedFile = func(f *os.File) error {
		return errors.Join(onSync(f.Name()), syncFile(f))
	}
	syncCopiedDir = func(dir string) error {
		return errors.Join(onSync(dir), syncDir(dir))
	}
}

// failEachSync runs a copy once for each of its syncs, failing that one, and
// after each run calls check with the name whose sync failed.
func failEachSync(t *testing.T, copyOnce func() error, check func(failed string)) {
	t.Helper()
	diskErr := errors.New("disk error")
	var synced []string
	failing := 0
	watchCopySyncs(t, func(name string) error {
		if synced = append(synced, name); len(synced) == failing {
			return diskErr
		}
		return nil
	})
	for failing = 1; ; failing++ {
		synced = nil
		err := copyOnce()
		if len(synced) < failing {
			if err != nil || failing == 1 {
				t.Fatalf("a copy with %d syncs: %v", len(synced), err)
			}
			return
		}
		if err == nil || !strings.Contains(err.Error(), diskErr.Error()) {
			t.Fatalf("the sync of %s failed, the copy returned %v", synced[failing-1], err)
		}
		check(synced[failing-1])
	}
}

// syncedDisk is what a power cut would leave: the files as last synced, under
// the names their directory had when it was last synced.
type syncedDisk struct {
	files []os.FileInfo
	names map[string]map[string]os.FileInfo
}

func (d *syncedDisk) onSync(name string) error {
	info, err := os.Stat(name)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		d.files = append(d.files, info)
		return nil
	}
	if d.names == nil {
		d.names = make(map[string]map[string]os.FileInfo)
	}
	d.names[name], err = filesIn(name)
	return err
}

func filesIn(dir string) (map[string]os.FileInfo, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	files := make(map[string]os.FileInfo)
	for _, entry := range entries {
		if files[entry.Name()], err = entry.Info(); err != nil {
			return nil, err
		}
	}
	return files, nil
}

// check reports each file starting with prefix that a power cut now would lose,
// cut short or bring back.
func (d *syncedDisk) check(t *testing.T, dir, prefix string, want ...string) {
	t.Helper()
	files, err := filesIn(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, ext := range want {
		info, found := files[prefix+ext]
		if !found {
			t.Errorf("%s%s is missing", prefix, ext)
			continue
		}
		if named := d.names[dir][prefix+ext]; named == nil || !os.SameFile(named, info) {
			t.Errorf("a power cut loses %s%s: its name is not synced", prefix, ext)
		}
		if !slices.ContainsFunc(d.files, func(synced os.FileInfo) bool {
			return os.SameFile(synced, info) && synced.Size() == info.Size()
		}) {
			t.Errorf("a power cut loses %s%s: its content is not synced", prefix, ext)
		}
	}
	for name := range d.names[dir] {
		if _, found := files[name]; !found && strings.HasPrefix(name, prefix) {
			t.Errorf("a power cut brings back %s", name)
		}
	}
}

// serveVolumeToCopy serves a volume with a few needles and returns the port.
func serveVolumeToCopy(t *testing.T, vid needle.VolumeId) int {
	t.Helper()
	source := newTailTestStore(t, vid)
	for k := uint64(1); k <= 3; k++ {
		writeTailTestNeedle(t, source, vid, k, 0x1234, bytes.Repeat([]byte{byte(k)}, 1000))
	}
	return serveGrpc(t, func(server *grpc.Server) {
		volume_server_pb.RegisterVolumeServerServer(server, &VolumeServer{store: source})
	})
}

func TestVolumeCopyIsOnDiskWhenReportedDone(t *testing.T) {
	const vid = needle.VolumeId(70)
	port := serveVolumeToCopy(t, vid)
	dataDir, idxDir := t.TempDir(), t.TempDir()
	targetStore := newVolumeCopyTestStoreOnDisks(t, idxDir, dataDir)

	disk := &syncedDisk{}
	watchCopySyncs(t, func(name string) error {
		// The .note is all that tells a restart that the renames did not finish.
		if _, err := os.Stat(filepath.Join(dataDir, "70.note")); os.IsNotExist(err) && name == dataDir {
			disk.check(t, idxDir, "70", ".idx")
			if disk.names[dataDir]["70.dat"] == nil {
				t.Error("the .note was removed before the rename of the .dat was on disk")
			}
		}
		return disk.onSync(name)
	})
	reported := false
	if err := copyVolume(targetStore, vid, port, &fakeVolumeCopyStream{onSend: func() error {
		reported = true
		disk.check(t, dataDir, "70", ".dat", ".vif")
		disk.check(t, idxDir, "70", ".idx")
		return nil
	}}); err != nil {
		t.Fatalf("VolumeCopy: %v", err)
	}
	if !reported {
		t.Error("the copy was not reported")
	}
}

func TestVolumeCopyKeepsReplicaWhenASyncFails(t *testing.T) {
	const vid = needle.VolumeId(71)
	port := serveVolumeToCopy(t, vid)
	var dataDir, idxDir string
	var targetStore *storage.Store
	failEachSync(t, func() error {
		dataDir, idxDir = t.TempDir(), t.TempDir()
		targetStore = newVolumeCopyTestStoreOnDisks(t, idxDir, dataDir)
		if err := targetStore.AddVolume(vid, "", storage.NeedleMapInMemory, "000", "", 0,
			needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
			t.Fatal(err)
		}
		writeTailTestNeedle(t, targetStore, vid, 11, 0x3344, []byte("replica"))
		return copyVolume(targetStore, vid, port, &fakeVolumeCopyStream{})
	}, func(failed string) {
		n := &needle.Needle{Id: 11}
		if _, err := targetStore.ReadVolumeNeedle(vid, n, nil, nil); err != nil || string(n.Data) != "replica" {
			t.Errorf("the sync of %s failed and the replica reads %q, %v", failed, n.Data, err)
		}
		for _, dir := range []string{dataDir, idxDir} {
			left := slices.DeleteFunc(listDir(t, dir), func(name string) bool {
				return slices.Contains([]string{"71.dat", "71.idx", "71.vif"}, name)
			})
			for _, name := range append(left, listDir(t, filepath.Join(dir, "copying"))...) {
				if strings.Contains(name, "71") {
					t.Errorf("the sync of %s failed and left %s", failed, name)
				}
			}
		}
	})
}

func TestVolumeEcShardsCopyIsOnDiskWhenItReturns(t *testing.T) {
	const vid = needle.VolumeId(72)
	srcDir := filepath.Join(t.TempDir(), "src")
	source := startEcCopySource(t, srcDir)
	srcBase := erasure_coding.EcShardFileName("", srcDir, int(vid))
	writeFile(t, srcBase+".ecx", bytes.Repeat([]byte{9}, types.NeedleMapEntrySize))
	writeFile(t, srcBase+".vif", []byte("{}"))
	writeFile(t, srcBase+".ec00", bytes.Repeat([]byte{1}, 4096))
	writeFile(t, srcBase+".ec05", bytes.Repeat([]byte{2}, 4096))
	var dataDir, idxDir string
	copyShards := func() error {
		dataDir, idxDir = t.TempDir(), t.TempDir()
		receiver := &VolumeServer{
			store:                         newVolumeCopyTestStoreOnDisks(t, idxDir, dataDir),
			grpcDialOption:                grpc.WithTransportCredentials(insecure.NewCredentials()),
			AllowUntrustedRemoteEndpoints: true,
		}
		_, err := receiver.VolumeEcShardsCopy(context.Background(), &volume_server_pb.VolumeEcShardsCopyRequest{
			VolumeId:       uint32(vid),
			ShardIds:       []uint32{0, 5},
			CopyEcxFile:    true,
			CopyVifFile:    true,
			SourceDataNode: source,
		})
		return err
	}

	disk := &syncedDisk{}
	watchCopySyncs(t, disk.onSync)
	if err := copyShards(); err != nil {
		t.Fatalf("VolumeEcShardsCopy: %v", err)
	}
	disk.check(t, dataDir, "72", ".ec00", ".ec05", ".vif")
	disk.check(t, idxDir, "72", ".ecx")

	failEachSync(t, copyShards, func(failed string) {
		for _, name := range append(listDir(t, dataDir), listDir(t, idxDir)...) {
			if strings.HasPrefix(name, "72") {
				t.Errorf("the sync of %s failed and left %s", failed, name)
			}
		}
	})
}

// syncWatchBackend notes how much of the .dat was synced, or fails to sync it.
type syncWatchBackend struct {
	backend.BackendStorageFile
	synced int64
	err    error
}

func (b *syncWatchBackend) Sync() (err error) {
	if b.err != nil {
		return b.err
	}
	if b.synced, _, err = b.GetStat(); err != nil {
		return err
	}
	return b.BackendStorageFile.Sync()
}

func TestVolumeTailReceiverSyncsWhatItTailed(t *testing.T) {
	const vid = needle.VolumeId(73)
	source := newTailTestStore(t, vid)
	writeTailTestNeedle(t, source, vid, 1, 0x1234, []byte("tailed"))
	address := serveTailSource(t, source)
	for _, diskErr := range []error{nil, errors.New("disk error")} {
		target := newTailTestStore(t, vid)
		v := target.GetVolume(vid)
		watched := &syncWatchBackend{BackendStorageFile: v.DataBackend, err: diskErr}
		v.DataBackend = watched
		want := codes.OK
		if diskErr != nil {
			want = codes.DataLoss
		}
		if err := runTailReceiver(t, target, address, vid, 0); status.Code(err) != want {
			t.Fatalf("VolumeTailReceiver: %v, want %v", err, want)
		}
		if size, _, _ := v.FileStat(); diskErr == nil && watched.synced != int64(size) {
			t.Errorf("%d of %d bytes were synced when the tail was reported done", watched.synced, size)
		}
	}
}
