//go:build linux

package lifecycle

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestImportBatchStagesAllFilesBeforeAnyRename(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestImportBatchStageChild$", "-test.timeout=8s")
	cmd.Env = append(os.Environ(), "IMPORT_BATCH_STAGE_CHILD=1")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("batch stage control: %v context=%v\n%s", err, ctx.Err(), out)
	}
}

func TestImportBatchStageChild(t *testing.T) {
	if os.Getenv("IMPORT_BATCH_STAGE_CHILD") == "" {
		t.Skip("isolated filesystem hooks")
	}
	dir := t.TempDir()
	s, err := OpenNodeInventoryStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	checked := false
	useSyncfs := true
	durableRecordHooksForTest.Store(&durableRecordHooks{batchSyncfs: &useSyncfs, crash: func(point string) {
		if point != "before-rename" || checked {
			return
		}
		checked = true
		temps, err := filepath.Glob(filepath.Join(dir, "*.tmp"))
		if err != nil {
			t.Fatal(err)
		}
		if len(temps) != 2 {
			t.Fatalf("first rename has %d staged files, want 2", len(temps))
		}
	}})
	defer durableRecordHooksForTest.Store(nil)
	if err := s.ImportNodes([]NodeRegistration{{ServerID: "a", Addr: "127.0.0.1:19001"}, {ServerID: "b", Addr: "127.0.0.1:19002"}}); err != nil {
		t.Fatal(err)
	}
	if !checked {
		t.Fatal("rename boundary not observed")
	}
}

func TestImportSyncfsFailureAndOrdering(t *testing.T) {
	for _, kind := range []string{"nodes", "placements"} {
		for _, mode := range []string{"success", "failure", "old-kernel"} {
			t.Run(kind+"/"+mode, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestImportSyncfsChild$", "-test.timeout=8s")
				cmd.Env = append(os.Environ(), "IMPORT_SYNCFS_KIND="+kind, "IMPORT_SYNCFS_MODE="+mode)
				if out, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("syncfs control: %v context=%v\n%s", err, ctx.Err(), out)
				}
			})
		}
	}
}

func TestImportSyncfsChild(t *testing.T) {
	kind := os.Getenv("IMPORT_SYNCFS_KIND")
	if kind == "" {
		t.Skip("isolated filesystem hooks")
	}
	mode := os.Getenv("IMPORT_SYNCFS_MODE")
	dir := t.TempDir()
	var apply func() error
	var reopen func()
	var snapshot func() int
	if kind == "nodes" {
		var s *NodeInventoryStore
		reopen = func() {
			var err error
			s, err = OpenNodeInventoryStore(dir)
			if err != nil {
				t.Fatal(err)
			}
		}
		apply = func() error {
			return s.ImportNodes([]NodeRegistration{{ServerID: "a", Addr: "127.0.0.1:19001"}, {ServerID: "b", Addr: "127.0.0.1:19002"}})
		}
		snapshot = func() int {
			n := 0
			for _, id := range []string{"a", "b"} {
				if _, ok := s.GetNodeSnapshot(id); ok {
					n++
				}
			}
			return n
		}
	} else {
		var s *PlacementIntentStore
		reopen = func() {
			var err error
			s, err = OpenPlacementIntentStore(dir)
			if err != nil {
				t.Fatal(err)
			}
		}
		apply = func() error {
			return s.ImportPlans([]PlacementPlan{{VolumeID: "a", DesiredRF: 1, Candidates: []PlacementCandidate{{ServerID: "node", ReplicaID: "r1", Source: PlacementSourceExistingReplica}}}, {VolumeID: "b", DesiredRF: 1, Candidates: []PlacementCandidate{{ServerID: "node", ReplicaID: "r1", Source: PlacementSourceExistingReplica}}}})
		}
		snapshot = func() int {
			n := 0
			for _, id := range []string{"a", "b"} {
				if _, ok := s.GetPlacementSnapshot(id); ok {
					n++
				}
			}
			return n
		}
	}
	reopen()
	useSyncfs := mode != "old-kernel"
	fault := errors.New("injected filesystem writeback failure")
	var events []string
	var failedTemps []string
	install := func(fail bool) {
		durableRecordHooksForTest.Store(&durableRecordHooks{
			batchSyncfs: &useSyncfs,
			crash: func(point string) {
				if point == "batch-open" {
					temps, _ := filepath.Glob(filepath.Join(dir, "*.tmp"))
					if len(temps) != 0 {
						t.Fatal("syncfs fd opened after temp writes")
					}
					events = append(events, "open")
				}
				if point == "before-rename" {
					if useSyncfs && !reflect.DeepEqual(events, []string{"open", "syncfs"}) && !reflect.DeepEqual(events, []string{"open", "syncfs", "rename"}) {
						t.Fatalf("rename before syncfs completed: %v", events)
					}
					events = append(events, "rename")
				}
			},
			fileSync: func(f *os.File) error {
				if useSyncfs {
					t.Fatal("syncfs path used per-file fsync")
				}
				events = append(events, "file")
				return f.Sync()
			},
			fsSync: func(fd *os.File) error {
				if fd.Name() != dir {
					t.Fatal("wrong filesystem fd")
				}
				for _, name := range []string{"a.json", "b.json"} {
					if _, err := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
						t.Fatalf("final record visible before syncfs: %s %v", name, err)
					}
				}
				temps, _ := filepath.Glob(filepath.Join(dir, "*.tmp"))
				if len(temps) != 2 {
					t.Fatalf("staged temps=%v", temps)
				}
				if snapshot() != 0 {
					t.Fatal("published before syncfs")
				}
				if fail {
					failedTemps = temps
					events = append(events, "syncfs")
					return fault
				}
				for _, temp := range temps {
					for _, old := range failedTemps {
						if temp == old {
							t.Fatal("reused failed temp")
						}
					}
				}
				if err := syncRecordFilesystem(fd); err != nil {
					return err
				}
				events = append(events, "syncfs")
				return nil
			},
			dirSync: func(path string) error {
				if snapshot() != 0 {
					t.Fatal("published before directory barrier")
				}
				events = append(events, "directory")
				return syncBindingParent(path)
			},
		})
	}
	defer durableRecordHooksForTest.Store(nil)
	install(mode == "failure")
	err := apply()
	if mode == "failure" {
		if !errors.Is(err, fault) || !reflect.DeepEqual(events, []string{"open", "syncfs"}) {
			t.Fatalf("failed syncfs retried/renamed: %v %v", events, err)
		}
		if snapshot() != 0 {
			t.Fatal("failed import published")
		}
		if err := apply(); !errors.Is(err, ErrLifecycleRecoveryRequired) {
			t.Fatalf("failed store admitted retry: %v", err)
		}
		if !reflect.DeepEqual(events, []string{"open", "syncfs"}) {
			t.Fatal("poisoned retry performed I/O")
		}
		durableRecordHooksForTest.Store(nil)
		reopen()
		events = nil
		install(false)
		err = apply()
	}
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"open", "syncfs", "rename", "rename", "directory"}
	if !useSyncfs {
		want = []string{"file", "rename", "file", "rename", "directory"}
	}
	if !reflect.DeepEqual(events, want) {
		t.Fatalf("events=%v want=%v", events, want)
	}
	if snapshot() != 2 {
		t.Fatal("successful import not published")
	}
	durableRecordHooksForTest.Store(nil)
	reopen()
	if snapshot() != 2 {
		t.Fatal("completed import lost on reopen")
	}
}

// Returned-error controls complement the process-crash ordering controls:
// the published view stays old while complete disk records may be old or new.
func TestImportSyncfsReturnedFailurePolicyAndReplay(t *testing.T) {
	for _, kind := range []string{"nodes", "placements"} {
		for _, mode := range []string{"syncfs-failure", "syncfs-second-rename", "syncfs-directory"} {
			t.Run(kind+"/"+mode, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRecordEqualityRecoveryChild$", "-test.timeout=8s")
				cmd.Env = append(os.Environ(), "RECORD_RECOVERY_KIND="+kind, "RECORD_RECOVERY_MODE="+mode)
				if out, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("returned syncfs failure control: %v context=%v\n%s", err, ctx.Err(), out)
				}
			})
		}
	}
}

func syncfsFailureReopenedView(old any, mode string) any {
	changed := func(id string) bool {
		return mode == "syncfs-directory" || (mode == "syncfs-second-rename" && id == "a")
	}
	switch records := old.(type) {
	case []NodeRegistration:
		out := make([]NodeRegistration, len(records))
		for i, rec := range records {
			out[i] = copyNodeRegistration(rec)
			if changed(rec.ServerID) {
				out[i].Addr = "127.0.0.1:19002"
			}
		}
		return out
	case []PlacementIntent:
		out := make([]PlacementIntent, len(records))
		for i, rec := range records {
			out[i] = copyPlacementIntent(rec)
			if changed(rec.VolumeID) {
				out[i].Slots[0].ReplicaID = "r2"
			}
		}
		return out
	default:
		panic("unexpected fixture records")
	}
}

func TestSyncfsKernelGate(t *testing.T) {
	for release, want := range map[string]bool{"5.7.19": false, "5.8.0": true, "6.8.0-azure": true, "4.19.0": false, "unknown": false, "5.x.0": false} {
		if got := kernelHasSyncfsErrors(release); got != want {
			t.Errorf("%s: got %v want %v", release, got, want)
		}
	}
}

func TestImportSyncfsCrashBoundaries(t *testing.T) {
	for _, point := range []string{"before-syncfs", "after-syncfs", "after-rename"} {
		t.Run(point, func(t *testing.T) {
			dir := t.TempDir()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestImportSyncfsCrashChild$", "-test.timeout=8s")
			cmd.Env = append(os.Environ(), "IMPORT_CRASH_DIR="+dir, "IMPORT_CRASH_POINT="+point)
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if ctx.Err() != nil || !errors.As(err, &exit) || exit.ExitCode() != 86 {
				t.Fatalf("crash child: %v context=%v\n%s", err, ctx.Err(), out)
			}
			s, err := OpenNodeInventoryStore(dir)
			if err != nil {
				t.Fatal(err)
			}
			want := 0
			if point == "after-rename" {
				want = 1
			}
			if len(s.ListNodes()) != want {
				t.Fatalf("reopen records=%v want=%d", s.ListNodes(), want)
			}
			for _, rec := range s.ListNodes() {
				if rec.ServerID != "a" || rec.Addr != "127.0.0.1:19001" {
					t.Fatalf("incomplete record: %+v", rec)
				}
			}
			// A malformed final name is refused, never silently admitted; leftover
			// unsynced temp names are ignored. This is a process-crash ordering
			// control, not a claim to simulate a machine power loss.
			if err := os.WriteFile(filepath.Join(dir, "broken.json"), []byte(`{"server_id":`), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := OpenNodeInventoryStore(dir); err == nil {
				t.Fatal("torn JSON accepted")
			}
		})
	}
}

func TestImportSyncfsCrashChild(t *testing.T) {
	dir := os.Getenv("IMPORT_CRASH_DIR")
	if dir == "" {
		t.Skip("bounded crash child")
	}
	s, err := OpenNodeInventoryStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	useSyncfs := true
	durableRecordHooksForTest.Store(&durableRecordHooks{batchSyncfs: &useSyncfs, crash: func(point string) {
		if point == os.Getenv("IMPORT_CRASH_POINT") {
			os.Exit(86)
		}
	}})
	if err := s.ImportNodes([]NodeRegistration{{ServerID: "a", Addr: "127.0.0.1:19001"}, {ServerID: "b", Addr: "127.0.0.1:19002"}}); err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(s.ListNodes())
	t.Fatalf("crash boundary not reached: %s", raw)
}

func TestSyncfsFilesystemGate(t *testing.T) {
	for name, tc := range map[string]struct {
		magic uint32
		want  bool
	}{
		"ext4": {unix.EXT4_SUPER_MAGIC, true}, "xfs": {unix.XFS_SUPER_MAGIC, true}, "btrfs": {unix.BTRFS_SUPER_MAGIC, true}, "tmpfs": {unix.TMPFS_MAGIC, true},
		"overlay": {unix.OVERLAYFS_SUPER_MAGIC, false}, "fuse": {unix.FUSE_SUPER_MAGIC, false}, "nfs": {unix.NFS_SUPER_MAGIC, false}, "unknown": {0, false},
	} {
		if got := filesystemReportsSyncfsErrors(tc.magic); got != tc.want {
			t.Errorf("%s: got %v want %v", name, got, tc.want)
		}
	}
	if recordBatchSyncfsSupported(filepath.Join(t.TempDir(), "missing")) {
		t.Error("an unreadable records directory selected syncfs")
	}
}

func TestImportBatchSelectsSyncfsByFilesystem(t *testing.T) {
	for _, fs := range []string{"overlay", "ext4"} {
		t.Run(fs, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestImportBatchSelectChild$", "-test.timeout=8s")
			cmd.Env = append(os.Environ(), "IMPORT_BATCH_SELECT_FS="+fs)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("selector control: %v context=%v\n%s", err, ctx.Err(), out)
			}
		})
	}
}

func TestImportBatchSelectChild(t *testing.T) {
	fs := os.Getenv("IMPORT_BATCH_SELECT_FS")
	if fs == "" {
		t.Skip("isolated filesystem hooks")
	}
	if !recordKernelSyncfsErrors {
		t.Skip("kernel does not report writeback errors through syncfs")
	}
	magic, wantSyncfs := uint32(unix.OVERLAYFS_SUPER_MAGIC), false
	if fs == "ext4" {
		magic, wantSyncfs = unix.EXT4_SUPER_MAGIC, true
	}
	dir := t.TempDir()
	s, err := OpenNodeInventoryStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	var syncfsCalls, fileSyncs int
	durableRecordHooksForTest.Store(&durableRecordHooks{
		statfsType: func(string, uint32) uint32 { return magic },
		fsSync: func(f *os.File) error {
			syncfsCalls++
			return syncRecordFilesystem(f)
		},
		fileSync: func(f *os.File) error {
			fileSyncs++
			return f.Sync()
		},
	})
	defer durableRecordHooksForTest.Store(nil)
	if mode := s.ImportDurabilityMode(); strings.HasPrefix(mode, "syncfs") != wantSyncfs {
		t.Fatalf("%s reports %q", fs, mode)
	}
	if err := s.ImportNodes([]NodeRegistration{{ServerID: "a", Addr: "127.0.0.1:19001"}, {ServerID: "b", Addr: "127.0.0.1:19002"}}); err != nil {
		t.Fatal(err)
	}
	if wantSyncfs && (syncfsCalls != 1 || fileSyncs != 0) || !wantSyncfs && (syncfsCalls != 0 || fileSyncs != 2) {
		t.Fatalf("%s import: %d syncfs, %d file syncs", fs, syncfsCalls, fileSyncs)
	}
	if len(s.ListNodes()) != 2 {
		t.Fatalf("imported %d nodes", len(s.ListNodes()))
	}
}

func TestImportDurabilityModeProbesEachStoreDirectory(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestImportDurabilityModeChild$", "-test.timeout=8s")
	cmd.Env = append(os.Environ(), "IMPORT_MODE_CHILD=1")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("mode control: %v context=%v\n%s", err, ctx.Err(), out)
	}
}

func TestImportDurabilityModeChild(t *testing.T) {
	if os.Getenv("IMPORT_MODE_CHILD") == "" {
		t.Skip("isolated filesystem hooks")
	}
	if !recordKernelSyncfsErrors {
		t.Skip("kernel does not report writeback errors through syncfs")
	}
	root := t.TempDir()
	nodes, err := OpenNodeInventoryStore(filepath.Join(root, "nodes"))
	if err != nil {
		t.Fatal(err)
	}
	placements, err := OpenPlacementIntentStore(filepath.Join(root, "placements"))
	if err != nil {
		t.Fatal(err)
	}
	durableRecordHooksForTest.Store(&durableRecordHooks{statfsType: func(dir string, _ uint32) uint32 {
		if dir == filepath.Join(root, "nodes") {
			return unix.EXT4_SUPER_MAGIC
		}
		return unix.OVERLAYFS_SUPER_MAGIC
	}})
	defer durableRecordHooksForTest.Store(nil)
	nodeMode, placementMode := nodes.ImportDurabilityMode(), placements.ImportDurabilityMode()
	if !strings.HasPrefix(nodeMode, "syncfs") || strings.HasPrefix(placementMode, "syncfs") {
		t.Fatalf("nodes on ext4 report %q, placements on overlay report %q", nodeMode, placementMode)
	}
}
