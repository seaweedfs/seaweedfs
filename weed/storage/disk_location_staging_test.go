package storage

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestStagingFileTarget(t *testing.T) {
	cases := map[string]string{
		"7.dat.tmp":              "7.dat",
		"7.idx.tmp":              "7.idx",
		"c_7.ecsum.tmp":          "c_7.ecsum",
		"c_7.ec03.mirror.tmp":    "c_7.ec03",
		"c_7.ec03.12.copying":    "c_7.ec03",
		"c_7.ecx.copying":        "c_7.ecx",
		"7.vif.tmp.123456":       "7.vif",
		"7.ec01.rebuilding":      "7.ec01",
		"7.dat.copying":          "7.dat",
		"7.ecj.compact.tmp":      "",
		".vid_stamp.tmp":         "",
		"7.dat":                  "",
		"7.ecx":                  "",
		"notes.tmp":              "",
		"7.tmp":                  "",
		"7.copying":              "",
		"c_x.dat.tmp":            "",
		"vol_dir.uuid":           "",
		"c_7.dat.tmp.notdigits1": "",
		"7.vif.tmp.12.3":         "7.vif",
		"7.dat.tmp.photos_9.dat": "",
		"7.dat.tmp.":             "",
	}
	for name, want := range cases {
		if got := stagingFileTarget(name); got != want {
			t.Errorf("stagingFileTarget(%q) = %q, want %q", name, got, want)
		}
	}
}

func TestRemoveStaleStagingFiles(t *testing.T) {
	dir := t.TempDir()
	idxDir := t.TempDir()
	l := NewDiskLocation(dir, 10, util.MinFreeSpace{}, idxDir, types.HardDriveType, nil, stats.DefaultDiskIOProbeConfig())
	defer l.Close()

	oldTime := time.Now().Add(-2 * staleStagingFileAge)
	write := func(p string, old bool) string {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		if old {
			if err := os.Chtimes(p, oldTime, oldTime); err != nil {
				t.Fatal(err)
			}
		}
		return p
	}

	removed := []string{
		write(filepath.Join(dir, "7.dat.tmp"), true),
		write(filepath.Join(dir, "7.ec03.5.copying"), true),
		write(filepath.Join(dir, "7.vif.tmp.99"), true),
		write(filepath.Join(idxDir, "7.idx.tmp"), true),
	}
	kept := []string{
		write(filepath.Join(dir, "8.dat.copying"), false),
		write(filepath.Join(dir, "7.ecj.compact.tmp"), true),
		write(filepath.Join(dir, ".vid_stamp.tmp"), true),
		write(filepath.Join(dir, "7.dat"), true),
		write(filepath.Join(dir, "copying", "7.dat.copying"), true),
	}

	l.removeStaleStagingFiles()

	for _, p := range removed {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Errorf("stale staging file %s not removed (err=%v)", p, err)
		}
	}
	for _, p := range kept {
		if _, err := os.Stat(p); err != nil {
			t.Errorf("%s must survive the sweep: %v", p, err)
		}
	}
}

func TestStagingSweepRunsOnlyAtStoreStart(t *testing.T) {
	dir := t.TempDir()
	staged := filepath.Join(dir, "7.dat.tmp")
	writeStale := func() {
		t.Helper()
		if err := os.WriteFile(staged, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		old := time.Now().Add(-2 * staleStagingFileAge)
		if err := os.Chtimes(staged, old, old); err != nil {
			t.Fatal(err)
		}
	}

	writeStale()
	store := NewStore(nil, "localhost", 8080, 18080, "http://localhost:8080", "store-id",
		[]string{dir}, []int32{10}, []util.MinFreeSpace{{}}, "", NeedleMapInMemory,
		[]types.DiskType{types.HardDriveType}, nil, 3, stats.DefaultDiskIOProbeConfig())
	defer store.Close()
	if _, err := os.Stat(staged); !os.IsNotExist(err) {
		t.Fatalf("store start kept stale %s (err=%v)", staged, err)
	}

	writeStale()
	store.LoadNewVolumes()
	if _, err := os.Stat(staged); err != nil {
		t.Fatalf("a reload must not sweep while operations may be in flight: %v", err)
	}
}

func TestStoreStartRemovesCopyThatWasCutOff(t *testing.T) {
	dir, idxDir := t.TempDir(), t.TempDir()
	write := func(dir, name string) string {
		t.Helper()
		p := filepath.Join(dir, "copying", name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		return p
	}
	staged := []string{write(dir, "c_7.dat"), write(dir, "c_7.vif"), write(idxDir, "c_7.idx")}
	backups := []string{write(dir, "replaced_c_8.dat"), write(dir, "replaced_9.dat.1"), write(idxDir, "replaced_c_8.idx")}

	store := NewStore(nil, "localhost", 8080, 18080, "http://localhost:8080", "store-id",
		[]string{dir}, []int32{10}, []util.MinFreeSpace{{}}, idxDir, NeedleMapInMemory,
		[]types.DiskType{types.HardDriveType}, nil, 3, stats.DefaultDiskIOProbeConfig())
	defer store.Close()

	for _, p := range staged {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Errorf("%s of a copy that was cut off stays (err=%v)", p, err)
		}
	}
	for _, p := range backups {
		if _, err := os.Stat(p); err != nil {
			t.Errorf("the backup %s is gone: %v", p, err)
		}
	}
}
