package weed_server

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

type volumeCopyStatusServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	delegate       *VolumeServer
	failStatusCall int32
	statusErr      error
	statusCalls    atomic.Int32
	onStatus       func(call int32)
}

func (s *volumeCopyStatusServer) VolumeStatus(ctx context.Context, req *volume_server_pb.VolumeStatusRequest) (*volume_server_pb.VolumeStatusResponse, error) {
	call := s.statusCalls.Add(1)
	if s.onStatus != nil {
		s.onStatus(call)
	}
	if call == s.failStatusCall {
		return nil, s.statusErr
	}
	return s.delegate.VolumeStatus(ctx, req)
}

func (s *volumeCopyStatusServer) ReadVolumeFileStatus(ctx context.Context, req *volume_server_pb.ReadVolumeFileStatusRequest) (*volume_server_pb.ReadVolumeFileStatusResponse, error) {
	return s.delegate.ReadVolumeFileStatus(ctx, req)
}

func (s *volumeCopyStatusServer) CopyFile(req *volume_server_pb.CopyFileRequest, stream volume_server_pb.VolumeServer_CopyFileServer) error {
	return s.delegate.CopyFile(req, stream)
}

func newVolumeCopyTestStore(t *testing.T, dir string, minFreeSpace ...util.MinFreeSpace) *storage.Store {
	t.Helper()
	if len(minFreeSpace) == 0 {
		minFreeSpace = []util.MinFreeSpace{{}}
	}
	store := storage.NewStore(
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		"127.0.0.1", 0, 0, "", "test-store",
		[]string{dir}, []int32{10}, minFreeSpace,
		dir, storage.NeedleMapInMemory,
		[]types.DiskType{types.HardDriveType}, [][]string{nil},
		0, stats.DefaultDiskIOProbeConfig(),
	)
	store.Locations[0].AvailableSpace.Store(^uint64(0))
	t.Cleanup(store.Close)
	return store
}

func newVolumeCopyTestStoreOnDisks(t *testing.T, idxDir string, dirs ...string) *storage.Store {
	t.Helper()
	store := storage.NewStore(
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		"127.0.0.1", 0, 0, "", "test-store",
		dirs, slices.Repeat([]int32{10}, len(dirs)), make([]util.MinFreeSpace, len(dirs)),
		idxDir, storage.NeedleMapInMemory,
		slices.Repeat([]types.DiskType{types.HardDriveType}, len(dirs)), make([][]string, len(dirs)),
		0, stats.DefaultDiskIOProbeConfig(),
	)
	for _, location := range store.Locations {
		location.AvailableSpace.Store(^uint64(0))
	}
	t.Cleanup(store.Close)
	return store
}

func runVolumeCopyWithStatusFailure(t *testing.T, failStatusCall int32) (error, *storage.Store) {
	t.Helper()
	const vid = needle.VolumeId(43)

	sourceStore := newVolumeCopyTestStore(t, t.TempDir())
	if err := sourceStore.AddVolume(vid, "", storage.NeedleMapInMemory, "000", "", 0,
		needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
		t.Fatalf("add source volume: %v", err)
	}
	source := &volumeCopyStatusServer{
		delegate:       &VolumeServer{store: sourceStore},
		failStatusCall: failStatusCall,
		statusErr:      errors.New("source volume status unavailable"),
	}
	port := serveGrpc(t, func(server *grpc.Server) {
		volume_server_pb.RegisterVolumeServerServer(server, source)
	})

	targetStore := newVolumeCopyTestStore(t, t.TempDir())
	target := &VolumeServer{
		store:                         targetStore,
		grpcDialOption:                grpc.WithTransportCredentials(insecure.NewCredentials()),
		AllowUntrustedRemoteEndpoints: true,
	}
	err := target.VolumeCopy(&volume_server_pb.VolumeCopyRequest{
		VolumeId:       uint32(vid),
		SourceDataNode: fmt.Sprintf("127.0.0.1:%d.%d", port-10000, port),
	}, &fakeVolumeCopyStream{})
	return err, targetStore
}

func TestVolumeCopyContinuesWhenInitialStatusUnavailable(t *testing.T) {
	err, targetStore := runVolumeCopyWithStatusFailure(t, 1)
	if err != nil {
		t.Fatalf("VolumeCopy should continue when the initial status is unavailable: %v", err)
	}
	if targetStore.GetVolume(43) == nil {
		t.Fatal("copied volume was not mounted")
	}
}

func TestVolumeCopyFailsWhenFinalStatusUnavailable(t *testing.T) {
	err, targetStore := runVolumeCopyWithStatusFailure(t, 2)
	if err == nil || !strings.Contains(err.Error(), "status after copy") {
		t.Fatalf("VolumeCopy error = %v, want final status error", err)
	}
	if targetStore.GetVolume(43) != nil {
		t.Fatal("volume was mounted after final status validation failed")
	}
	select {
	case message := <-targetStore.NewVolumesChan:
		t.Fatalf("volume was announced after final status validation failed: %+v", message)
	default:
	}
	dataBaseFileName := storage.VolumeFileName(targetStore.Locations[0].Directory, "", 43)
	indexBaseFileName := storage.VolumeFileName(targetStore.Locations[0].IdxDirectory, "", 43)
	for _, fileName := range []string{
		dataBaseFileName + ".dat",
		indexBaseFileName + ".idx",
		dataBaseFileName + ".vif",
		dataBaseFileName + ".note",
	} {
		if _, statErr := os.Stat(fileName); !os.IsNotExist(statErr) {
			t.Fatalf("copy artifact %s remains after final status validation failed: %v", fileName, statErr)
		}
	}
}

func TestVolumeCopyKeepsExistingReplicaWhenDestinationFull(t *testing.T) {
	const vid = needle.VolumeId(44)

	sourceStore := newVolumeCopyTestStore(t, t.TempDir())
	if err := sourceStore.AddVolume(vid, "", storage.NeedleMapInMemory, "000", "", 0,
		needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
		t.Fatalf("add source volume: %v", err)
	}
	source := &volumeCopyStatusServer{
		delegate:       &VolumeServer{store: sourceStore},
		failStatusCall: 1,
		statusErr:      errors.New("source volume status unavailable"),
	}
	port := serveGrpc(t, func(server *grpc.Server) {
		volume_server_pb.RegisterVolumeServerServer(server, source)
	})

	targetStore := newVolumeCopyTestStore(t, t.TempDir())
	if err := targetStore.AddVolume(vid, "", storage.NeedleMapInMemory, "000", "", 0,
		needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
		t.Fatalf("add target volume: %v", err)
	}
	targetStore.Locations[0].AvailableSpace.Store(0)

	target := &VolumeServer{
		store:                         targetStore,
		grpcDialOption:                grpc.WithTransportCredentials(insecure.NewCredentials()),
		AllowUntrustedRemoteEndpoints: true,
	}
	err := target.VolumeCopy(&volume_server_pb.VolumeCopyRequest{
		VolumeId:       uint32(vid),
		SourceDataNode: fmt.Sprintf("127.0.0.1:%d.%d", port-10000, port),
	}, &fakeVolumeCopyStream{})
	if err == nil {
		t.Fatal("VolumeCopy should fail when no destination location is available")
	}
	if targetStore.GetVolume(vid) == nil {
		t.Fatal("existing replica was destroyed before a destination was reserved")
	}
}

func TestVolumeCopyReplacesReplicaAtSlotLimit(t *testing.T) {
	const vid = needle.VolumeId(45)

	sourceStore := newVolumeCopyTestStore(t, t.TempDir())
	if err := sourceStore.AddVolume(vid, "", storage.NeedleMapInMemory, "000", "", 0,
		needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
		t.Fatalf("add source volume: %v", err)
	}
	source := &volumeCopyStatusServer{
		delegate:       &VolumeServer{store: sourceStore},
		failStatusCall: 1,
		statusErr:      errors.New("source volume status unavailable"),
	}
	port := serveGrpc(t, func(server *grpc.Server) {
		volume_server_pb.RegisterVolumeServerServer(server, source)
	})

	targetStore := newVolumeCopyTestStore(t, t.TempDir())
	if err := targetStore.AddVolume(vid, "", storage.NeedleMapInMemory, "000", "", 0,
		needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
		t.Fatalf("add target volume: %v", err)
	}
	targetStore.Locations[0].MaxVolumeCount = 1

	target := &VolumeServer{
		store:                         targetStore,
		grpcDialOption:                grpc.WithTransportCredentials(insecure.NewCredentials()),
		AllowUntrustedRemoteEndpoints: true,
	}
	err := target.VolumeCopy(&volume_server_pb.VolumeCopyRequest{
		VolumeId:       uint32(vid),
		SourceDataNode: fmt.Sprintf("127.0.0.1:%d.%d", port-10000, port),
	}, &fakeVolumeCopyStream{})
	if err != nil {
		t.Fatalf("VolumeCopy should replace the replica at the slot limit: %v", err)
	}
	if targetStore.GetVolume(vid) == nil {
		t.Fatal("replaced volume was not mounted")
	}
}

// Deleting a replica takes its .dat before its .idx, so a disk that keeps the
// .idx leaves half a replica behind.
func TestVolumeCopyPutsReplicaBackWhenItsDeleteFails(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	const vid = needle.VolumeId(47)
	port := serveEmptyVolume(t, vid)

	for _, tc := range []struct {
		name                              string
		mark                              func(*storage.Store, *storage.Volume) error
		noWriteOrDelete, noWriteCanDelete bool
	}{
		{name: "writable"},
		{"read-only", func(store *storage.Store, _ *storage.Volume) error {
			return store.MarkVolumeReadonly(vid, false, false)
		}, true, false},
		{"can delete", func(store *storage.Store, _ *storage.Volume) error {
			return store.MarkVolumeReadonly(vid, true, false)
		}, false, true},
		{"unavailable", func(_ *storage.Store, v *storage.Volume) error {
			return os.WriteFile(v.FileName(".unavailable"), []byte("unverified"), 0644)
		}, true, false},
		{"unavailable in memory", func(_ *storage.Store, v *storage.Volume) error {
			dir := filepath.Dir(v.FileName(".unavailable"))
			if err := os.Chmod(dir, 0555); err != nil {
				return err
			}
			v.MarkUnavailable("unverified")
			return os.Chmod(dir, 0755)
		}, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			idxDir := t.TempDir()
			targetStore := newVolumeCopyTestStoreOnDisks(t, idxDir, t.TempDir())
			if err := targetStore.AddVolume(vid, "", storage.NeedleMapInMemory, "000", "", 0,
				needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
				t.Fatalf("add target volume: %v", err)
			}
			written := &needle.Needle{Id: 11, Cookie: 0x3344, Data: []byte("replica"), Checksum: needle.NewCRC([]byte("replica"))}
			if _, err := targetStore.WriteVolumeNeedle(vid, written, true, false); err != nil {
				t.Fatalf("write to the replica: %v", err)
			}
			if tc.mark != nil {
				if err := tc.mark(targetStore, targetStore.GetVolume(vid)); err != nil {
					t.Fatalf("mark the replica: %v", err)
				}
			}

			if err := os.MkdirAll(filepath.Join(idxDir, "copying"), 0755); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(idxDir, 0555); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { os.Chmod(idxDir, 0755) })
			err := copyVolume(targetStore, vid, port, &fakeVolumeCopyStream{})
			if err == nil || !strings.Contains(err.Error(), "failed to delete existing volume") {
				t.Fatalf("a replica that cannot be deleted must refuse the copy, got: %v", err)
			}

			v := targetStore.GetVolume(vid)
			if v == nil {
				t.Fatal("the replica must stay mounted")
			}
			_, noWriteOrDelete, noWriteCanDelete, _ := v.ReadOnlyReasons()
			if noWriteOrDelete != tc.noWriteOrDelete || noWriteCanDelete != tc.noWriteCanDelete {
				t.Errorf("noWriteOrDelete = %v, noWriteCanDelete = %v", noWriteOrDelete, noWriteCanDelete)
			}
			var announcedReadOnly bool
			for len(targetStore.NewVolumesChan) > 0 {
				announcedReadOnly = (<-targetStore.NewVolumesChan).ReadOnly
			}
			if want := tc.noWriteOrDelete || tc.noWriteCanDelete; announcedReadOnly != want {
				t.Errorf("announced as read-only = %v, want %v", announcedReadOnly, want)
			}
			read := &needle.Needle{Id: 11, Cookie: 0x3344}
			_, err = targetStore.ReadVolumeNeedle(vid, read, nil, nil)
			if strings.HasPrefix(tc.name, "unavailable") {
				if err == nil || !strings.Contains(err.Error(), "unavailable: unverified") {
					t.Errorf("the replica must stay unavailable for its own reason, read got: %v", err)
				}
			} else if err != nil || string(read.Data) != "replica" {
				t.Errorf("read %q from the replica: %v", read.Data, err)
			}
			for _, dir := range []string{targetStore.Locations[0].Directory, idxDir} {
				backups, err := filepath.Glob(filepath.Join(dir, "copying", "replaced_*"))
				if err != nil || len(backups) != 0 {
					t.Errorf("backups left in %s: %v, %v", dir, backups, err)
				}
			}
			if reserved := targetStore.Locations[0].ReservedSpace.Load(); reserved != 0 {
				t.Errorf("%d bytes still reserved after the copy", reserved)
			}
		})
	}
}

func TestVolumeCopyLetsReplicaTakeWritesAgainWhenItCannotBeBackedUp(t *testing.T) {
	const vid = needle.VolumeId(51)
	port := serveEmptyVolume(t, vid)
	for _, readOnly := range []bool{false, true} {
		targetStore := newVolumeCopyTestStore(t, t.TempDir())
		if err := targetStore.AddVolume(vid, "", storage.NeedleMapInMemory, "000", "", 0,
			needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
			t.Fatalf("add target volume: %v", err)
		}
		if readOnly {
			if err := targetStore.MarkVolumeReadonly(vid, false, false); err != nil {
				t.Fatalf("mark the replica: %v", err)
			}
		}
		// A file that cannot be read is one the backup would miss.
		marker := targetStore.GetVolume(vid).FileName(".unavailable")
		if err := os.Symlink(marker, marker); err != nil {
			t.Fatal(err)
		}

		for len(targetStore.NewVolumesChan) > 0 {
			<-targetStore.NewVolumesChan
		}
		err := copyVolume(targetStore, vid, port, &fakeVolumeCopyStream{})
		if err == nil || !strings.Contains(err.Error(), "preserve files") {
			t.Fatalf("a replica that cannot be backed up must stay, got: %v", err)
		}
		// A mark refused meanwhile had already told the master read-only.
		if len(targetStore.NewVolumesChan) != 1 {
			t.Errorf("announced %d times after the refused copy", len(targetStore.NewVolumesChan))
		} else if announced := <-targetStore.NewVolumesChan; announced.ReadOnly != readOnly {
			t.Errorf("announced as read-only = %v, want %v", announced.ReadOnly, readOnly)
		}
		written := &needle.Needle{Id: 11, Cookie: 0x3344, Data: []byte("late"), Checksum: needle.NewCRC([]byte("late"))}
		if _, err := targetStore.WriteVolumeNeedle(vid, written, true, false); (err != nil) != readOnly {
			t.Errorf("read-only before = %v, write after the refused copy: %v", readOnly, err)
		}
	}
}

// serveEmptyVolume serves a new volume to copy from and returns the port.
func serveEmptyVolume(t *testing.T, vid needle.VolumeId) int {
	t.Helper()
	sourceStore := newVolumeCopyTestStore(t, t.TempDir())
	if err := sourceStore.AddVolume(vid, "", storage.NeedleMapInMemory, "000", "", 0,
		needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
		t.Fatalf("add source volume: %v", err)
	}
	return serveGrpc(t, func(server *grpc.Server) {
		volume_server_pb.RegisterVolumeServerServer(server, &volumeCopyStatusServer{delegate: &VolumeServer{store: sourceStore}})
	})
}

func copyVolume(targetStore *storage.Store, vid needle.VolumeId, port int, stream *fakeVolumeCopyStream) error {
	target := &VolumeServer{
		store:                         targetStore,
		grpcDialOption:                grpc.WithTransportCredentials(insecure.NewCredentials()),
		AllowUntrustedRemoteEndpoints: true,
	}
	return target.VolumeCopy(&volume_server_pb.VolumeCopyRequest{
		VolumeId:       uint32(vid),
		SourceDataNode: fmt.Sprintf("127.0.0.1:%d.%d", port-10000, port),
	}, stream)
}

// A caller that leaves once the copy is mounted has it deleted again. A delete
// that fails partway breaks the copy, and the backups are all that is left.
func TestVolumeCopyKeepsBackupsWhenDeletingTheCopyFails(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	const vid = needle.VolumeId(50)
	dataDir, idxDir := t.TempDir(), t.TempDir()
	targetStore := newVolumeCopyTestStoreOnDisks(t, idxDir, dataDir)
	if err := targetStore.AddVolume(vid, "", storage.NeedleMapInMemory, "000", "", 0,
		needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
		t.Fatalf("add target volume: %v", err)
	}
	written := &needle.Needle{Id: 11, Cookie: 0x3344, Data: []byte("replica"), Checksum: needle.NewCRC([]byte("replica"))}
	if _, err := targetStore.WriteVolumeNeedle(vid, written, true, false); err != nil {
		t.Fatalf("write to the replica: %v", err)
	}
	earlier := filepath.Join(dataDir, "copying", "replaced_50.dat")
	if err := os.MkdirAll(filepath.Dir(earlier), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(earlier, []byte("earlier"), 0644); err != nil {
		t.Fatal(err)
	}
	readFile := func(name string) string {
		t.Helper()
		content, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		return string(content)
	}
	dat := readFile(filepath.Join(dataDir, "50.dat"))
	idx := readFile(filepath.Join(idxDir, "50.idx"))

	t.Cleanup(func() { os.Chmod(idxDir, 0755) })
	err := copyVolume(targetStore, vid, serveEmptyVolume(t, vid), &fakeVolumeCopyStream{onSend: func() error {
		if targetStore.GetVolume(vid) == nil {
			t.Error("the copy must be mounted by now")
		}
		return errors.Join(errors.New("caller left"), os.Chmod(idxDir, 0555))
	}})
	idxBackup := filepath.Join(idxDir, "copying", "replaced_50.idx")
	datBackup := earlier + ".1"
	for _, want := range []string{"caller left", idxBackup, datBackup} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("the error must name %q, got: %v", want, err)
		}
	}
	if targetStore.GetVolume(vid) != nil {
		t.Error("the broken copy is still mounted")
	}
	if readFile(datBackup) != dat {
		t.Error("the backup of the replica's .dat changed")
	}
	if readFile(idxBackup) != idx {
		t.Error("the backup of the replica's .idx changed")
	}
	if readFile(earlier) != "earlier" {
		t.Error("the earlier backup changed")
	}
	if reserved := targetStore.Locations[0].ReservedSpace.Load(); reserved != 0 {
		t.Errorf("%d bytes still reserved after the copy", reserved)
	}
	if err := os.Chmod(idxDir, 0755); err != nil {
		t.Fatal(err)
	}
	if newVolumeCopyTestStoreOnDisks(t, idxDir, dataDir).GetVolume(vid) != nil {
		t.Error("a restart loads the replica without its index")
	}
}

// An unmounted replica on another disk may be older than the files a copy or
// its rollback puts in place.
func TestVolumeCopyMountsFromTheDiskItUsed(t *testing.T) {
	const vid = needle.VolumeId(61)
	for _, sendErr := range []error{nil, errors.New("caller left")} {
		dirs := []string{t.TempDir(), t.TempDir()}
		for _, dir := range dirs {
			store := newVolumeCopyTestStore(t, dir)
			if err := store.AddVolume(vid, "", storage.NeedleMapInMemory, "000", "", 0,
				needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
				t.Fatal(err)
			}
			if err := store.UnmountVolume(vid); err != nil {
				t.Fatal(err)
			}
		}
		targetStore := newVolumeCopyTestStoreOnDisks(t, "", dirs...)
		stale, found := targetStore.Locations[0].FindVolume(vid)
		if !found {
			t.Fatal("the first disk has no replica")
		}
		if err := targetStore.UnmountVolume(vid, stale); err != nil {
			t.Fatal(err)
		}
		targetStore.Locations[0].AvailableSpace.Store(0)

		err := copyVolume(targetStore, vid, serveEmptyVolume(t, vid), &fakeVolumeCopyStream{onSend: func() error { return sendErr }})
		if !errors.Is(err, sendErr) {
			t.Fatalf("VolumeCopy: %v, want %v", err, sendErr)
		}
		mounted := targetStore.GetVolume(vid)
		if mounted == nil || mounted.Location() != targetStore.Locations[1] {
			t.Errorf("reply error %v: the volume is not mounted from the second disk", sendErr)
		}
	}
}

// The .vif holds the read-only mark. While it cannot go back, the .dat must not
// either: the next start would load it as writable.
func TestVolumeCopyKeepsDataAwayWithoutItsMarks(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	const vid = needle.VolumeId(60)
	dir := t.TempDir()
	targetStore := newVolumeCopyTestStore(t, dir)
	if err := targetStore.AddVolume(vid, "", storage.NeedleMapInMemory, "000", "", 0,
		needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
		t.Fatalf("add target volume: %v", err)
	}
	if err := targetStore.MarkVolumeReadonly(vid, false, true); err != nil {
		t.Fatalf("mark the replica: %v", err)
	}

	vif := filepath.Join(dir, "60.vif")
	stuck := filepath.Join(vif, "stuck")
	t.Cleanup(func() { os.Chmod(stuck, 0755) })
	err := copyVolume(targetStore, vid, serveEmptyVolume(t, vid), &fakeVolumeCopyStream{onSend: func() error {
		return errors.Join(errors.New("caller left"), os.Remove(vif), os.MkdirAll(filepath.Join(stuck, "x"), 0755), os.Chmod(stuck, 0555))
	}})
	if err == nil || !strings.Contains(err.Error(), "could not take off "+vif) {
		t.Errorf("the error must name %s, got: %v", vif, err)
	}
	for _, ext := range []string{".vif", ".dat"} {
		backup := filepath.Join(dir, "copying", "replaced_60"+ext)
		if err == nil || !strings.Contains(err.Error(), backup) {
			t.Errorf("the error must name %s, got: %v", backup, err)
		}
		if _, statErr := os.Stat(backup); statErr != nil {
			t.Errorf("backup: %v", statErr)
		}
	}
	if newVolumeCopyTestStore(t, dir).GetVolume(vid) != nil {
		t.Error("a restart loads the replica without its read-only mark")
	}
}

// A copy whose reply fails is discarded with every mark and write it took,
// unless it refuses its delete and stays.
func TestVolumeCopyRefusesMarksAndWritesUntilItsReplyIsSent(t *testing.T) {
	const vid = needle.VolumeId(53)
	port := serveEmptyVolume(t, vid)
	callerLeft := errors.New("caller left")
	for _, tc := range []struct {
		name     string
		replaces bool
		sendErr  error
		stays    bool
	}{
		{"reply sent", true, nil, true},
		{"copy discarded", true, callerLeft, false},
		{"copy refuses its delete", true, callerLeft, true},
		{"first copy, reply sent", false, nil, true},
		{"first copy discarded", false, callerLeft, false},
	} {
		targetStore := newVolumeCopyTestStore(t, t.TempDir())
		if tc.replaces {
			if err := targetStore.AddVolume(vid, "", storage.NeedleMapInMemory, "000", "", 0,
				needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
				t.Fatalf("add target volume: %v", err)
			}
		}
		mark := func() error { return targetStore.MarkVolumeReadonly(vid, false, false) }
		write := func() error {
			written := &needle.Needle{Id: 11, Cookie: 0x3344, Data: []byte("late"), Checksum: needle.NewCRC([]byte("late"))}
			_, err := targetStore.WriteVolumeNeedle(vid, written, true, false)
			return err
		}

		var copied *storage.Volume
		release := func() {}
		err := copyVolume(targetStore, vid, port, &fakeVolumeCopyStream{onSend: func() (err error) {
			if err := write(); err == nil {
				t.Errorf("%s: a write was accepted before the reply", tc.name)
			}
			if err := mark(); !errors.Is(err, storage.ErrVolumeBeingReplaced) {
				t.Errorf("%s: mark before the reply: %v, want %v", tc.name, err, storage.ErrVolumeBeingReplaced)
			}
			copied = targetStore.GetVolume(vid)
			if tc.sendErr != nil && tc.stays {
				if release, err = copied.ClaimCompaction(); err != nil {
					return err
				}
			}
			return tc.sendErr
		}})
		release()
		if !errors.Is(err, tc.sendErr) {
			t.Fatalf("%s: copy: %v, want %v", tc.name, err, tc.sendErr)
		}
		if stays := targetStore.GetVolume(vid) == copied; stays != tc.stays {
			t.Errorf("%s: copy still mounted = %v, want %v", tc.name, stays, tc.stays)
		}
		if !tc.replaces && !tc.stays {
			continue
		}
		announcedReadOnly := true
		for len(targetStore.NewVolumesChan) > 0 {
			announcedReadOnly = (<-targetStore.NewVolumesChan).ReadOnly
		}
		if announcedReadOnly {
			t.Errorf("%s: the master was last told the volume is read-only", tc.name)
		}
		if err := write(); err != nil {
			t.Errorf("%s: write after the copy: %v", tc.name, err)
		}
		if err := mark(); err != nil {
			t.Errorf("%s: mark after the copy: %v", tc.name, err)
		}
	}
}

// A mark that was not persisted is not in the files a failed copy puts back, so
// a write could slip in between the mount and the mark.
func TestVolumeCopyPutsReadOnlyReplicaBackWithoutTakingAWrite(t *testing.T) {
	const vid = needle.VolumeId(57)
	port := serveEmptyVolume(t, vid)
	callerLeft := errors.New("caller left")
	for range 20 {
		targetStore := newVolumeCopyTestStore(t, t.TempDir())
		if err := targetStore.AddVolume(vid, "", storage.NeedleMapInMemory, "000", "", 0,
			needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
			t.Fatalf("add target volume: %v", err)
		}
		if err := targetStore.MarkVolumeReadonly(vid, false, false); err != nil {
			t.Fatalf("mark the replica: %v", err)
		}

		var copyDone, accepted atomic.Bool
		var writer sync.WaitGroup
		writer.Go(func() {
			for !copyDone.Load() {
				written := &needle.Needle{Id: 11, Cookie: 0x3344, Data: []byte("late"), Checksum: needle.NewCRC([]byte("late"))}
				if _, err := targetStore.WriteVolumeNeedle(vid, written, true, false); err == nil {
					accepted.Store(true)
				}
			}
		})
		err := copyVolume(targetStore, vid, port, &fakeVolumeCopyStream{onSend: func() error { return callerLeft }})
		copyDone.Store(true)
		writer.Wait()
		if !errors.Is(err, callerLeft) {
			t.Fatalf("copy: %v, want %v", err, callerLeft)
		}
		if targetStore.GetVolume(vid) == nil {
			t.Fatal("the replica must be mounted again")
		}
		if accepted.Load() {
			t.Fatal("a read-only replica took a write while a failed copy put it back")
		}
	}
}

// A quarantine whose marker was not persisted is not in the files a failed copy
// puts back, so a read could slip in between the mount and the mark.
func TestVolumeCopyPutsUnavailableReplicaBackWithoutServingARead(t *testing.T) {
	const vid = needle.VolumeId(58)
	port := serveEmptyVolume(t, vid)
	callerLeft := errors.New("caller left")
	for range 20 {
		dir := t.TempDir()
		targetStore := newVolumeCopyTestStore(t, dir)
		if err := targetStore.AddVolume(vid, "", storage.NeedleMapInMemory, "000", "", 0,
			needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
			t.Fatalf("add target volume: %v", err)
		}
		written := &needle.Needle{Id: 11, Cookie: 0x3344, Data: []byte("bad"), Checksum: needle.NewCRC([]byte("bad"))}
		if _, err := targetStore.WriteVolumeNeedle(vid, written, true, false); err != nil {
			t.Fatalf("write to the replica: %v", err)
		}
		targetStore.GetVolume(vid).MarkUnavailable("failed recovery")
		if err := os.Remove(filepath.Join(dir, vid.String()+".unavailable")); err != nil {
			t.Fatalf("drop the marker: %v", err)
		}

		var copyDone, served atomic.Bool
		var reader sync.WaitGroup
		reader.Go(func() {
			for !copyDone.Load() {
				if _, err := targetStore.ReadVolumeNeedle(vid, &needle.Needle{Id: 11, Cookie: 0x3344}, nil, nil); err == nil {
					served.Store(true)
				}
			}
		})
		err := copyVolume(targetStore, vid, port, &fakeVolumeCopyStream{onSend: func() error { return callerLeft }})
		copyDone.Store(true)
		reader.Wait()
		if !errors.Is(err, callerLeft) {
			t.Fatalf("copy: %v, want %v", err, callerLeft)
		}
		replica := targetStore.GetVolume(vid)
		if replica == nil {
			t.Fatal("the replica must be mounted again")
		}
		if reason, unavailable := replica.UnavailableReason(); !unavailable || reason != "failed recovery" {
			t.Fatalf("unavailable = %v (%q) after the copy", unavailable, reason)
		}
		if served.Load() {
			t.Fatal("an unavailable replica served a read while a failed copy put it back")
		}
	}
}

// A first copy does not keep its collection from being deleted, and the master
// must not hear of the copy again after that.
func TestVolumeCopyDeletedBeforeItsReplyIsNotAnnounced(t *testing.T) {
	const vid = needle.VolumeId(59)
	port := serveEmptyVolume(t, vid)
	targetStore := newVolumeCopyTestStore(t, t.TempDir())
	if err := copyVolume(targetStore, vid, port, &fakeVolumeCopyStream{onSend: func() error {
		for len(targetStore.NewVolumesChan) > 0 {
			<-targetStore.NewVolumesChan
		}
		return targetStore.DeleteCollection("")
	}}); err != nil {
		t.Fatalf("copy: %v", err)
	}
	if targetStore.GetVolume(vid) != nil {
		t.Fatal("the deleted copy is still mounted")
	}
	if announced := len(targetStore.NewVolumesChan); announced != 0 {
		t.Errorf("a deleted copy was announced %d times", announced)
	}
}

// A failed copy puts the replaced replica back, so its collection must not be
// reported as deleted meanwhile.
func TestDeleteCollectionRefusesWhileACopyReplacesAReplica(t *testing.T) {
	const vid = needle.VolumeId(52)
	port := serveEmptyVolume(t, vid)
	targetStore := newVolumeCopyTestStore(t, t.TempDir())
	if err := targetStore.AddVolume(vid, "", storage.NeedleMapInMemory, "000", "", 0,
		needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
		t.Fatalf("add target volume: %v", err)
	}
	target := &VolumeServer{
		store:                         targetStore,
		grpcDialOption:                grpc.WithTransportCredentials(insecure.NewCredentials()),
		AllowUntrustedRemoteEndpoints: true,
	}
	expectDelete := func(collection string, want codes.Code) {
		t.Helper()
		_, err := target.DeleteCollection(context.Background(), &volume_server_pb.DeleteCollectionRequest{Collection: collection})
		if got := status.Code(err); got != want {
			t.Errorf("delete collection %q: %v, want %v", collection, err, want)
		}
	}

	err := target.VolumeCopy(&volume_server_pb.VolumeCopyRequest{
		VolumeId:       uint32(vid),
		SourceDataNode: fmt.Sprintf("127.0.0.1:%d.%d", port-10000, port),
	}, &fakeVolumeCopyStream{onSend: func() error {
		expectDelete("", codes.Unavailable)
		expectDelete("other", codes.OK)
		return errors.New("caller left")
	}})
	if err == nil || !strings.Contains(err.Error(), "caller left") {
		t.Fatalf("copy: %v", err)
	}
	if targetStore.GetVolume(vid) == nil {
		t.Error("the replaced replica did not go back")
	}

	for len(targetStore.DeletedVolumesChan) > 0 {
		<-targetStore.DeletedVolumesChan
	}
	expectDelete("", codes.OK)
	if targetStore.GetVolume(vid) != nil {
		t.Error("the collection's volume is still mounted")
	}
}

// Files a failed copy could not put back belong to no mounted volume, yet they
// hold the collection's data. The master only asks servers that list a volume
// of the collection, so the volumes stay until those files are gone.
func TestDeleteCollectionRemovesKeptBackups(t *testing.T) {
	const vid = needle.VolumeId(55)
	idxDir := t.TempDir()
	dirs := []string{t.TempDir(), t.TempDir(), idxDir}
	target := &VolumeServer{store: newVolumeCopyTestStoreOnDisks(t, idxDir, dirs[:2]...)}
	if err := target.store.AddVolume(vid, "c", storage.NeedleMapInMemory, "000", "", 0,
		needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
		t.Fatal(err)
	}
	others := []string{"replaced_53.dat", "replaced_c_d_53.dat"}
	for _, dir := range dirs {
		copying := filepath.Join(dir, "copying")
		if err := os.MkdirAll(copying, 0755); err != nil {
			t.Fatal(err)
		}
		for _, name := range append([]string{"replaced_c_52.dat", "replaced_c_53.dat", "replaced_c_53.idx.2"}, others...) {
			if err := os.WriteFile(filepath.Join(copying, name), []byte("kept"), 0644); err != nil {
				t.Fatal(err)
			}
		}
	}
	expectDelete := func(want codes.Code) {
		t.Helper()
		_, err := target.DeleteCollection(context.Background(), &volume_server_pb.DeleteCollectionRequest{Collection: "c"})
		if got := status.Code(err); got != want {
			t.Errorf("delete collection: %v, want %v", err, want)
		}
		if mounted := target.store.GetVolume(vid) != nil; mounted != (want != codes.OK) {
			t.Errorf("after %v, volume mounted = %v", want, mounted)
		}
	}

	guard := target.volumeCopyGuard(53)
	guard.copying = true
	expectDelete(codes.Unavailable)
	guard.copying = false
	for _, dir := range dirs {
		if _, err := os.Stat(filepath.Join(dir, "copying", "replaced_c_52.dat")); err != nil {
			t.Errorf("a refused delete removed a backup: %v", err)
		}
	}

	// a directory with a file in it cannot be removed as a backup
	stuck := filepath.Join(dirs[0], "copying", "replaced_c_54.dat")
	if err := os.MkdirAll(filepath.Join(stuck, "x"), 0755); err != nil {
		t.Fatal(err)
	}
	expectDelete(codes.Unknown)
	if err := os.RemoveAll(stuck); err != nil {
		t.Fatal(err)
	}

	expectDelete(codes.OK)
	for _, dir := range dirs {
		entries, err := os.ReadDir(filepath.Join(dir, "copying"))
		if err != nil {
			t.Fatal(err)
		}
		var left []string
		for _, entry := range entries {
			left = append(left, entry.Name())
		}
		if !slices.Equal(left, others) {
			t.Errorf("%s/copying holds %v, want %v", dir, left, others)
		}
	}
}

func TestVolumeCopyRemovesBackupsOnEveryDisk(t *testing.T) {
	const vid = needle.VolumeId(49)
	for _, canList := range []bool{true, false} {
		t.Run(fmt.Sprintf("canList=%v", canList), func(t *testing.T) {
			idxDir := t.TempDir()
			dirs := []string{t.TempDir(), t.TempDir(), idxDir}
			targetStore := newVolumeCopyTestStoreOnDisks(t, idxDir, dirs[:2]...)
			if err := targetStore.AddVolume(vid, "", storage.NeedleMapInMemory, "000", "", 0,
				needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
				t.Fatalf("add target volume: %v", err)
			}
			const other = "replaced_50.dat"
			for _, dir := range dirs {
				copying := filepath.Join(dir, "copying")
				if err := os.MkdirAll(copying, 0755); err != nil {
					t.Fatal(err)
				}
				if !canList {
					// The backups of this copy can be removed without a listing.
					if err := os.Chmod(copying, 0300); err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { os.Chmod(copying, 0755) })
					continue
				}
				for _, name := range []string{"replaced_49.dat", "replaced_49.idx.2", other} {
					if err := os.WriteFile(filepath.Join(copying, name), []byte("earlier"), 0644); err != nil {
						t.Fatal(err)
					}
				}
			}

			if err := copyVolume(targetStore, vid, serveEmptyVolume(t, vid), &fakeVolumeCopyStream{}); err != nil {
				t.Fatalf("VolumeCopy: %v", err)
			}
			for _, dir := range dirs {
				copying := filepath.Join(dir, "copying")
				if err := os.Chmod(copying, 0755); err != nil {
					t.Fatal(err)
				}
				backups, err := filepath.Glob(filepath.Join(copying, "replaced_*"))
				if err != nil {
					t.Fatal(err)
				}
				var want []string
				if canList {
					want = []string{filepath.Join(copying, other)}
				}
				if !slices.Equal(backups, want) {
					t.Errorf("backups = %v, want %v", backups, want)
				}
			}
		})
	}
}

// The marker belongs to the files it was written for, not to the copy that
// replaces them.
func TestVolumeCopyDropsUnavailableMarkerOfUnmountedReplica(t *testing.T) {
	const vid = needle.VolumeId(48)
	targetStore := newVolumeCopyTestStore(t, t.TempDir())
	marker := storage.VolumeFileName(targetStore.Locations[0].Directory, "", int(vid)) + ".unavailable"
	if err := os.WriteFile(marker, []byte("unverified"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := copyVolume(targetStore, vid, serveEmptyVolume(t, vid), &fakeVolumeCopyStream{}); err != nil {
		t.Fatalf("VolumeCopy: %v", err)
	}
	if err := targetStore.GetVolume(vid).UnavailableError(); err != nil {
		t.Fatalf("the copy took over the marker: %v", err)
	}
}

func TestVolumeCopyReleasesItsReservationWithoutAStagingDir(t *testing.T) {
	const vid = needle.VolumeId(54)
	port := serveEmptyVolume(t, vid)
	targetStore := newVolumeCopyTestStore(t, t.TempDir())
	location := targetStore.Locations[0]
	if err := os.WriteFile(location.Directory+"/copying", nil, 0644); err != nil {
		t.Fatal(err)
	}
	if err := copyVolume(targetStore, vid, port, &fakeVolumeCopyStream{}); err == nil {
		t.Fatal("the copy must fail when its staging directory cannot be created")
	}
	if reserved := location.ReservedSpace.Load(); reserved != 0 {
		t.Errorf("%d bytes still reserved after the copy", reserved)
	}
}

// Tiering a replicated volume ends with a copy of the source's .idx and .vif
// onto each other replica. It must land on a disk under -minFreeSpace: that
// is what frees the replica's .dat there.
func TestVolumeCopyOfTieredVolumeReplacesReplicaOnLowDisk(t *testing.T) {
	b := &tierTestBackend{root: t.TempDir()}
	backend.BackendStorages[tierTestBackendName] = b
	t.Cleanup(func() { delete(backend.BackendStorages, tierTestBackendName) })

	const vid = needle.VolumeId(46)
	sourceDir := t.TempDir()
	tierUpVolumeOnDisk(t, sourceDir, vid, b)
	source := &volumeCopyStatusServer{delegate: &VolumeServer{store: newTierTestStore(t, sourceDir)}}
	port := serveGrpc(t, func(server *grpc.Server) {
		volume_server_pb.RegisterVolumeServerServer(server, source)
	})

	copyToLowDisk := func(t *testing.T, hasReplica, deletedMeanwhile bool) (*storage.Store, error) {
		targetDir := t.TempDir()
		if hasReplica {
			// A low disk takes no new volume, so add it before the disk is low.
			store := newVolumeCopyTestStore(t, targetDir)
			if err := store.AddVolume(vid, "", storage.NeedleMapInMemory, "000", "", 0,
				needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
				t.Fatalf("add target volume: %v", err)
			}
			if err := store.UnmountVolume(vid); err != nil {
				t.Fatalf("unmount target volume: %v", err)
			}
		}
		targetStore := newVolumeCopyTestStore(t, targetDir, util.MinFreeSpace{Type: util.AsBytes, Bytes: math.MaxUint64})
		location := targetStore.Locations[0]
		location.AvailableSpace.Store(0)
		target := &VolumeServer{
			store:                         targetStore,
			grpcDialOption:                grpc.WithTransportCredentials(insecure.NewCredentials()),
			AllowUntrustedRemoteEndpoints: true,
		}
		source.statusCalls.Store(0)
		source.onStatus = func(call int32) {
			// The second status is read once the files are copied.
			if deletedMeanwhile && call == 2 {
				if _, err := target.DeleteCollection(context.Background(), &volume_server_pb.DeleteCollectionRequest{}); err != nil {
					t.Errorf("delete the collection during the copy: %v", err)
				}
			}
		}
		err := target.VolumeCopy(&volume_server_pb.VolumeCopyRequest{
			VolumeId:       uint32(vid),
			SourceDataNode: fmt.Sprintf("127.0.0.1:%d.%d", port-10000, port),
		}, &fakeVolumeCopyStream{})
		if reserved := location.ReservedSpace.Load(); reserved != 0 {
			t.Errorf("%d bytes still reserved after the copy", reserved)
		}
		return targetStore, err
	}

	t.Run("replica", func(t *testing.T) {
		targetStore, err := copyToLowDisk(t, true, false)
		if err != nil {
			t.Fatalf("VolumeCopy should replace the replica: %v", err)
		}
		v := targetStore.GetVolume(vid)
		if v == nil || !v.HasRemoteFile() {
			t.Fatal("the replica was not replaced by the tiered volume")
		}
		if _, statErr := os.Stat(v.FileName(".dat")); !os.IsNotExist(statErr) {
			t.Fatalf("the replaced .dat still takes space: %v", statErr)
		}
	})

	t.Run("no replica", func(t *testing.T) {
		if _, err := copyToLowDisk(t, false, false); err == nil || !strings.Contains(err.Error(), util.ErrVolumeNoSpaceLeft) {
			t.Fatalf("VolumeCopy error = %v, want %q", err, util.ErrVolumeNoSpaceLeft)
		}
	})

	t.Run("replica deleted during the copy", func(t *testing.T) {
		targetStore, err := copyToLowDisk(t, true, true)
		if err == nil || !strings.Contains(err.Error(), util.ErrVolumeNoSpaceLeft) {
			t.Errorf("VolumeCopy error = %v, want %q", err, util.ErrVolumeNoSpaceLeft)
		}
		if targetStore.GetVolume(vid) != nil {
			t.Error("the low disk took a volume that replaces nothing")
		}
	})
}

// fakeVolumeCopyStream is a VolumeServer_VolumeCopyServer that drops what it
// is sent, or hands it to onSend.
type fakeVolumeCopyStream struct {
	grpc.ServerStream
	onSend func() error
}

func (s *fakeVolumeCopyStream) Send(*volume_server_pb.VolumeCopyResponse) error {
	if s.onSend != nil {
		return s.onSend()
	}
	return nil
}
func (s *fakeVolumeCopyStream) Context() context.Context     { return context.Background() }
func (s *fakeVolumeCopyStream) SetHeader(metadata.MD) error  { return nil }
func (s *fakeVolumeCopyStream) SendHeader(metadata.MD) error { return nil }
func (s *fakeVolumeCopyStream) SetTrailer(metadata.MD)       {}
func (s *fakeVolumeCopyStream) SendMsg(any) error            { return nil }
func (s *fakeVolumeCopyStream) RecvMsg(any) error            { return nil }

// TestVolumeCopy_KeepsExistingReplicaWhenSourceUnreachable verifies the
// verify-before-destroy invariant: a pre-existing healthy local replica must
// NOT be deleted when the source cannot be reached. The pre-fix code deleted
// the destination up front (and, on retry, could lose the volume entirely);
// the fix defers the delete until the source ReadVolumeFileStatus succeeds.
func TestVolumeCopy_KeepsExistingReplicaWhenSourceUnreachable(t *testing.T) {
	dir := t.TempDir()
	store := storage.NewStore(
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		"127.0.0.1", 0, 0, "", "test-store",
		[]string{dir}, []int32{10}, []util.MinFreeSpace{{}},
		dir, storage.NeedleMapInMemory,
		[]types.DiskType{types.HardDriveType}, [][]string{nil},
		0, stats.DiskIOProbeConfig{},
	)

	const vid = needle.VolumeId(42)
	if err := store.AddVolume(vid, "", storage.NeedleMapInMemory, "000", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
		t.Fatalf("AddVolume: %v", err)
	}
	if store.GetVolume(vid) == nil {
		t.Fatalf("setup: volume %d should exist", vid)
	}

	vs := &VolumeServer{
		store:                         store,
		grpcDialOption:                grpc.WithTransportCredentials(insecure.NewCredentials()),
		AllowUntrustedRemoteEndpoints: true,
	}

	// 127.0.0.1:1 is unreachable, so ReadVolumeFileStatus on the source fails.
	req := &volume_server_pb.VolumeCopyRequest{
		VolumeId:       uint32(vid),
		SourceDataNode: "127.0.0.1:1",
	}
	err := vs.VolumeCopy(req, &fakeVolumeCopyStream{})
	if err == nil {
		t.Fatalf("VolumeCopy should fail when the source is unreachable")
	}

	if store.GetVolume(vid) == nil {
		t.Fatalf("existing replica %d was destroyed before the source was verified", vid)
	}
}

// The copy and tail handlers dial a caller-supplied source address. With the
// default posture (AllowUntrustedRemoteEndpoints unset) a source on a blocked
// address must be rejected before any dial; the opt-out flag restores the old
// behavior for operators whose sources legitimately sit on those ranges.
func TestCopyTailHandlersRejectUntrustedSources(t *testing.T) {
	for _, source := range []string{"127.0.0.1:1.10001", "169.254.169.254:0.80"} {
		vs := &VolumeServer{
			grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		}
		if err := vs.VolumeCopy(&volume_server_pb.VolumeCopyRequest{VolumeId: 1, SourceDataNode: source}, &fakeVolumeCopyStream{}); err == nil {
			t.Errorf("VolumeCopy accepted source %q", source)
		}
		if _, err := vs.VolumeEcShardsCopy(context.Background(), &volume_server_pb.VolumeEcShardsCopyRequest{VolumeId: 1, SourceDataNode: source}); err == nil {
			t.Errorf("VolumeEcShardsCopy accepted source %q", source)
		}
		if _, err := vs.VolumeTailReceiver(context.Background(), &volume_server_pb.VolumeTailReceiverRequest{VolumeId: 1, SourceVolumeServer: source}); err == nil {
			t.Errorf("VolumeTailReceiver accepted source %q", source)
		}
	}
}
