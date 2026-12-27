package command

import (
	"bytes"
	"context"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// backupTestVolumeServer serves one volume whose .dat is dat. A full copy
// streams it, or fails after failAfter bytes; a resumed copy finds nothing new,
// or refuses the local copy when diverged.
type backupTestVolumeServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	mu         sync.Mutex
	dat        []byte
	diverged   bool
	failAfter  int
	collection string
}

func (vs *backupTestVolumeServer) set(dat []byte, diverged bool, failAfter int) {
	vs.mu.Lock()
	defer vs.mu.Unlock()
	vs.dat, vs.diverged, vs.failAfter = dat, diverged, failAfter
}

func (vs *backupTestVolumeServer) VolumeSyncStatus(_ context.Context, req *volume_server_pb.VolumeSyncStatusRequest) (*volume_server_pb.VolumeSyncStatusResponse, error) {
	vs.mu.Lock()
	defer vs.mu.Unlock()
	return &volume_server_pb.VolumeSyncStatusResponse{
		VolumeId:    req.VolumeId,
		Collection:  vs.collection,
		Replication: "000",
		Version:     uint32(needle.GetCurrentVersion()),
		TailOffset:  uint64(len(vs.dat)),
	}, nil
}

func (vs *backupTestVolumeServer) VolumeIncrementalCopy(req *volume_server_pb.VolumeIncrementalCopyRequest, stream volume_server_pb.VolumeServer_VolumeIncrementalCopyServer) error {
	vs.mu.Lock()
	dat, diverged, failAfter := vs.dat, vs.diverged, vs.failAfter
	vs.mu.Unlock()
	if req.EntryCount > 0 {
		if diverged {
			return status.Error(codes.FailedPrecondition, "local copy diverged")
		}
		return nil
	}
	content := dat[super_block.SuperBlockSize:]
	if failAfter > 0 {
		if err := stream.Send(&volume_server_pb.VolumeIncrementalCopyResponse{FileContent: content[:failAfter]}); err != nil {
			return err
		}
		return status.Error(codes.Unavailable, "volume server went away")
	}
	return stream.Send(&volume_server_pb.VolumeIncrementalCopyResponse{FileContent: content})
}

func startBackupTestVolumeServer(t *testing.T) (*backupTestVolumeServer, pb.ServerAddress) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	vs := &backupTestVolumeServer{}
	server := grpc.NewServer()
	volume_server_pb.RegisterVolumeServerServer(server, vs)
	go server.Serve(lis)
	t.Cleanup(server.Stop)
	return vs, pb.NewServerAddressWithGrpcPort("127.0.0.1:0", lis.Addr().(*net.TCPAddr).Port)
}

func backupTestDat(t *testing.T, firstKey, count int) []byte {
	t.Helper()
	var needles []needle.Needle
	for i := firstKey; i < firstKey+count; i++ {
		needles = append(needles, needle.Needle{Id: types.Uint64ToNeedleId(uint64(i)), Data: bytes.Repeat([]byte{byte(i)}, 4000), AppendAtNs: uint64(i)})
	}
	base, _ := writeTestVolume(t, t.TempDir(), needle.GetCurrentVersion(), needles...)
	dat, err := os.ReadFile(base + ".dat")
	if err != nil {
		t.Fatal(err)
	}
	return dat
}

func setBackupTestFlags(t *testing.T) string {
	oldDir, oldCollection, oldTTL, oldReplication := *s.dir, *s.collection, *s.ttl, *s.replication
	t.Cleanup(func() { *s.dir, *s.collection, *s.ttl, *s.replication = oldDir, oldCollection, oldTTL, oldReplication })
	*s.dir, *s.collection, *s.ttl, *s.replication = t.TempDir(), "", "", ""
	return filepath.Join(*s.dir, "1")
}

func readBackupTestFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func assertNoRebuildLeftovers(t *testing.T, base string) {
	t.Helper()
	for _, p := range []string{base + ".rebuild", base + ".cpd", base + ".cpx", base + ".cpc"} {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Errorf("%s is left behind: %v", filepath.Base(p), err)
		}
	}
}

func TestBackupRebuildKeepsLocalCopyUntilComplete(t *testing.T) {
	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())
	for _, tc := range []struct {
		name     string
		old, new []byte
		diverged bool
	}{
		{"local copy larger than the source", backupTestDat(t, 1, 6), backupTestDat(t, 7, 2), false},
		{"local copy diverged from the source", backupTestDat(t, 1, 3), backupTestDat(t, 4, 6), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := setBackupTestFlags(t)
			vs, address := startBackupTestVolumeServer(t)

			vs.set(tc.old, false, 0)
			if err, _ := backupFromLocation(address, dialOption, 1); err != nil {
				t.Fatalf("first backup: %v", err)
			}
			oldDat, oldIdx := readBackupTestFile(t, base+".dat"), readBackupTestFile(t, base+".idx")
			if !bytes.Equal(oldDat, tc.old) {
				t.Fatalf("first backup .dat differs from the source")
			}

			vs.set(tc.new, tc.diverged, 100)
			if err, _ := backupFromLocation(address, dialOption, 1); err == nil {
				t.Fatalf("backup with a broken stream succeeded")
			}
			if !bytes.Equal(readBackupTestFile(t, base+".dat"), oldDat) || !bytes.Equal(readBackupTestFile(t, base+".idx"), oldIdx) {
				t.Fatalf("a failed rebuild changed the local copy")
			}
			assertNoRebuildLeftovers(t, base)

			vs.set(tc.new, tc.diverged, 0)
			if err, _ := backupFromLocation(address, dialOption, 1); err != nil {
				t.Fatalf("rebuild: %v", err)
			}
			if !bytes.Equal(readBackupTestFile(t, base+".dat"), tc.new) {
				t.Fatalf("rebuilt .dat differs from the source")
			}
			assertNoRebuildLeftovers(t, base)
		})
	}
}

// A crash between the two renames of a rebuild leaves the new .dat with the
// old .idx; the next run finishes the move before it loads the volume.
func TestBackupFinishesInterruptedRebuild(t *testing.T) {
	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())
	base := setBackupTestFlags(t)
	vs, address := startBackupTestVolumeServer(t)

	vs.set(backupTestDat(t, 1, 6), false, 0)
	if err, _ := backupFromLocation(address, dialOption, 1); err != nil {
		t.Fatalf("first backup: %v", err)
	}
	oldIdx := readBackupTestFile(t, base+".idx")

	newDat := backupTestDat(t, 7, 2)
	vs.set(newDat, false, 0)
	if err, _ := backupFromLocation(address, dialOption, 1); err != nil {
		t.Fatalf("rebuild: %v", err)
	}
	newIdx := readBackupTestFile(t, base+".idx")

	if err := os.Rename(base+".idx", base+".cpx"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(base+".idx", oldIdx, 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(base+".cpc", nil, 0644); err != nil {
		t.Fatal(err)
	}

	if err, _ := backupFromLocation(address, dialOption, 1); err != nil {
		t.Fatalf("backup after the interrupted rebuild: %v", err)
	}
	if !bytes.Equal(readBackupTestFile(t, base+".dat"), newDat) || !bytes.Equal(readBackupTestFile(t, base+".idx"), newIdx) {
		t.Fatalf("the interrupted rebuild was not finished")
	}
	assertNoRebuildLeftovers(t, base)
}

// Markers that describe the old copy do not carry over to the rebuilt one.
func TestBackupRebuildDropsMarkersOfOldCopy(t *testing.T) {
	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())
	base := setBackupTestFlags(t)
	vs, address := startBackupTestVolumeServer(t)

	vs.set(backupTestDat(t, 1, 6), false, 0)
	if err, _ := backupFromLocation(address, dialOption, 1); err != nil {
		t.Fatalf("first backup: %v", err)
	}
	if err := os.WriteFile(base+".unavailable", []byte("unverified"), 0644); err != nil {
		t.Fatal(err)
	}

	vs.set(backupTestDat(t, 7, 2), false, 0)
	if err, _ := backupFromLocation(address, dialOption, 1); err != nil {
		t.Fatalf("rebuild: %v", err)
	}
	if _, err := os.Stat(base + ".unavailable"); !os.IsNotExist(err) {
		t.Fatalf(".unavailable of the old copy is left: %v", err)
	}
	if err, _ := backupFromLocation(address, dialOption, 1); err != nil {
		t.Fatalf("backup after the rebuild: %v", err)
	}
}

// A crash after a rebuild writes its commit marker but before it removes the
// old copy's quarantine or incomplete-copy note leaves the marker on the new
// copy; the next run finishes the commit and copies the volume again.
func TestBackupRebuildsQuarantinedCopy(t *testing.T) {
	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())
	for _, marker := range []string{".unavailable", ".note"} {
		t.Run(marker, func(t *testing.T) {
			base := setBackupTestFlags(t)
			vs, address := startBackupTestVolumeServer(t)

			vs.set(backupTestDat(t, 1, 6), false, 0)
			if err, _ := backupFromLocation(address, dialOption, 1); err != nil {
				t.Fatalf("first backup: %v", err)
			}
			oldDat, oldIdx := readBackupTestFile(t, base+".dat"), readBackupTestFile(t, base+".idx")

			newDat := backupTestDat(t, 7, 2)
			vs.set(newDat, false, 0)
			if err, _ := backupFromLocation(address, dialOption, 1); err != nil {
				t.Fatalf("rebuild: %v", err)
			}

			for _, r := range [][2]string{{".dat", ".cpd"}, {".idx", ".cpx"}} {
				if err := os.Rename(base+r[0], base+r[1]); err != nil {
					t.Fatal(err)
				}
			}
			for path, content := range map[string][]byte{base + ".dat": oldDat, base + ".idx": oldIdx, base + ".cpc": nil, base + marker: []byte("unverified")} {
				if err := os.WriteFile(path, content, 0644); err != nil {
					t.Fatal(err)
				}
			}

			if err, _ := backupFromLocation(address, dialOption, 1); err != nil {
				t.Fatalf("backup after the interrupted rebuild: %v", err)
			}
			if _, err := os.Stat(base + marker); !os.IsNotExist(err) {
				t.Fatalf("%s is left: %v", marker, err)
			}
			if !bytes.Equal(readBackupTestFile(t, base+".dat"), newDat) {
				t.Fatalf("copied .dat differs from the source")
			}
			assertNoRebuildLeftovers(t, base)
		})
	}
}

// A rebuild leaves alone a scratch directory holding entries it did not make.
func TestBackupRebuildKeepsUnknownFiles(t *testing.T) {
	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())
	for _, unknown := range []struct {
		name string
		dir  bool
	}{{"keep", false}, {"1.vif.tmp.keep", true}} {
		t.Run(unknown.name, func(t *testing.T) {
			base := setBackupTestFlags(t)
			vs, address := startBackupTestVolumeServer(t)

			vs.set(backupTestDat(t, 1, 6), false, 0)
			if err, _ := backupFromLocation(address, dialOption, 1); err != nil {
				t.Fatalf("first backup: %v", err)
			}
			oldDat := readBackupTestFile(t, base+".dat")
			if err := os.Mkdir(base+".rebuild", 0755); err != nil {
				t.Fatal(err)
			}
			scratchDat, unknownPath := filepath.Join(base+".rebuild", "1.dat"), filepath.Join(base+".rebuild", unknown.name)
			if err := os.WriteFile(scratchDat, []byte("1.dat"), 0644); err != nil {
				t.Fatal(err)
			}
			if unknown.dir {
				if err := os.Mkdir(unknownPath, 0755); err != nil {
					t.Fatal(err)
				}
			} else if err := os.WriteFile(unknownPath, []byte(unknown.name), 0644); err != nil {
				t.Fatal(err)
			}

			vs.set(backupTestDat(t, 7, 2), false, 0)
			if err, _ := backupFromLocation(address, dialOption, 1); err == nil {
				t.Fatalf("rebuild over a directory with other entries succeeded")
			}
			if !bytes.Equal(readBackupTestFile(t, scratchDat), []byte("1.dat")) {
				t.Fatalf("1.dat in the scratch directory was changed")
			}
			if _, err := os.Stat(unknownPath); err != nil {
				t.Fatalf("%s in the scratch directory was removed: %v", unknown.name, err)
			}
			if !bytes.Equal(readBackupTestFile(t, base+".dat"), oldDat) {
				t.Fatalf("a failed rebuild changed the local copy")
			}
		})
	}
}

// A rebuild clears what an interrupted one left in its scratch directory.
func TestBackupRebuildClearsInterruptedScratch(t *testing.T) {
	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())
	base := setBackupTestFlags(t)
	vs, address := startBackupTestVolumeServer(t)

	vs.set(backupTestDat(t, 1, 6), false, 0)
	if err, _ := backupFromLocation(address, dialOption, 1); err != nil {
		t.Fatalf("first backup: %v", err)
	}
	if err := os.Mkdir(base+".rebuild", 0755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"1.dat", "1.idx", "1.vif.tmp.123"} {
		if err := os.WriteFile(filepath.Join(base+".rebuild", name), []byte(name), 0644); err != nil {
			t.Fatal(err)
		}
	}

	newDat := backupTestDat(t, 7, 2)
	vs.set(newDat, false, 0)
	if err, _ := backupFromLocation(address, dialOption, 1); err != nil {
		t.Fatalf("rebuild: %v", err)
	}
	if !bytes.Equal(readBackupTestFile(t, base+".dat"), newDat) {
		t.Fatalf("rebuilt .dat differs from the source")
	}
	assertNoRebuildLeftovers(t, base)
}

// A run that resumes the local copy also clears an interrupted rebuild.
func TestBackupClearsInterruptedScratchOnResume(t *testing.T) {
	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())
	base := setBackupTestFlags(t)
	vs, address := startBackupTestVolumeServer(t)

	vs.set(backupTestDat(t, 1, 6), false, 0)
	if err, _ := backupFromLocation(address, dialOption, 1); err != nil {
		t.Fatalf("first backup: %v", err)
	}
	if err := os.Mkdir(base+".rebuild", 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(base+".rebuild", "1.dat"), []byte("partial"), 0644); err != nil {
		t.Fatal(err)
	}

	if err, _ := backupFromLocation(address, dialOption, 1); err != nil {
		t.Fatalf("resumed backup: %v", err)
	}
	assertNoRebuildLeftovers(t, base)
}

// Without -collection the copy is named for the volume's collection, and one
// that an earlier run named by the id alone goes on being used.
func TestBackupNamesTheCopyForTheCollection(t *testing.T) {
	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())
	for _, tc := range []struct {
		name, flag, earlier, want string
	}{
		{"first backup", "", "", "c_1"},
		{"earlier copy named by the id", "", "1", "1"},
		{"earlier copy with an interrupted commit", "", "1.cpd", "1"},
		{"collection given", "other", "", "other_1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setBackupTestFlags(t)
			vs, address := startBackupTestVolumeServer(t)
			dat := backupTestDat(t, 1, 3)
			vs.set(dat, false, 0)
			if tc.earlier != "" {
				if err, _ := backupFromLocation(address, dialOption, 1); err != nil {
					t.Fatalf("earlier backup: %v", err)
				}
			}
			if tc.earlier == "1.cpd" {
				// the data file is gone and its replacement not renamed yet
				if err := os.Rename(filepath.Join(*s.dir, "1.dat"), filepath.Join(*s.dir, "1.cpd")); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(*s.dir, "1.cpc"), nil, 0644); err != nil {
					t.Fatal(err)
				}
			}
			vs.collection, *s.collection = "c", tc.flag
			if err, _ := backupFromLocation(address, dialOption, 1); err != nil {
				t.Fatalf("backup: %v", err)
			}
			copies, err := filepath.Glob(filepath.Join(*s.dir, "*.dat"))
			if err != nil {
				t.Fatal(err)
			}
			if len(copies) != 1 || copies[0] != filepath.Join(*s.dir, tc.want+".dat") {
				t.Fatalf("copies %v, want only %s.dat", copies, tc.want)
			}
			if !bytes.Equal(readBackupTestFile(t, copies[0]), dat) {
				t.Errorf("%s.dat differs from the source", tc.want)
			}
		})
	}
}

// The collection becomes part of a file name, so it must not lead elsewhere.
func TestBackupRefusesACollectionWithAPath(t *testing.T) {
	setBackupTestFlags(t)
	vs, address := startBackupTestVolumeServer(t)
	vs.set(backupTestDat(t, 1, 3), false, 0)
	vs.collection, *s.collection = "../c", ""
	if err, _ := backupFromLocation(address, grpc.WithTransportCredentials(insecure.NewCredentials()), 1); err == nil {
		t.Error("the backup succeeded")
	}
	if copies, _ := filepath.Glob(filepath.Join(*s.dir, "..", "c_1.*")); len(copies) != 0 {
		t.Errorf("files outside the backup directory: %v", copies)
	}
}
