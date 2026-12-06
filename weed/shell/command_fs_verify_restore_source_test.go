package shell

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// testRestoreVolume writes a regular volume's .dat and .idx the way a volume
// server lays them out, for restore source tests.
type testRestoreVolume struct {
	t   *testing.T
	dat *backend.DiskFile
	idx *os.File
}

func newTestRestoreVolume(t *testing.T, base string) *testRestoreVolume {
	t.Helper()
	datFile, err := os.Create(base + ".dat")
	if err != nil {
		t.Fatal(err)
	}
	superBlock := super_block.SuperBlock{Version: needle.GetCurrentVersion(), ReplicaPlacement: &super_block.ReplicaPlacement{}, Ttl: &needle.TTL{}}
	if _, err := datFile.Write(superBlock.Bytes()); err != nil {
		t.Fatal(err)
	}
	idxFile, err := os.Create(base + ".idx")
	if err != nil {
		t.Fatal(err)
	}
	v := &testRestoreVolume{t: t, dat: backend.NewDiskFile(datFile), idx: idxFile}
	t.Cleanup(v.close)
	return v
}

func (v *testRestoreVolume) write(key uint64, cookie uint32, data []byte, compressed bool) {
	v.t.Helper()
	n := &needle.Needle{Id: types.NeedleId(key), Cookie: types.Cookie(cookie), Data: data}
	n.Checksum = needle.NewCRC(n.Data)
	if compressed {
		n.SetIsCompressed()
	}
	offset, _, _, err := n.Append(v.dat, needle.GetCurrentVersion())
	if err != nil {
		v.t.Fatal(err)
	}
	if _, err := v.idx.Write(needle_map.ToBytes(n.Id, types.ToOffset(int64(offset)), n.Size)); err != nil {
		v.t.Fatal(err)
	}
}

func (v *testRestoreVolume) delete(key uint64) {
	v.t.Helper()
	if _, err := v.idx.Write(needle_map.ToBytes(types.NeedleId(key), types.Offset{}, types.TombstoneFileSize)); err != nil {
		v.t.Fatal(err)
	}
}

func (v *testRestoreVolume) close() {
	v.dat.Close()
	v.idx.Close()
}

func TestRestoreSourceReadsLastLiveRecord(t *testing.T) {
	dir := t.TempDir()
	v := newTestRestoreVolume(t, filepath.Join(dir, "pics_7"))
	v.write(1, 0x11, []byte("first"), false)
	v.write(2, 0x22, []byte("overwritten"), false)
	v.write(2, 0x23, []byte("overwrite"), false)
	v.write(3, 0x33, []byte("deleted later"), false)
	v.delete(3)
	v.write(4, 0x44, []byte("deleted"), false)
	v.delete(4)
	v.close()

	source, err := openRestoreSource(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	volume := source.volumes[7]
	if volume == nil || volume.collection != "pics" {
		t.Fatalf("volume 7 = %+v, want collection pics", volume)
	}
	if volume.needles != nil {
		t.Errorf("index loaded before the first lookup")
	}

	for _, c := range []struct {
		key    uint64
		cookie uint32
		want   string
	}{
		{1, 0x11, "first"},
		{2, 0x23, "overwrite"},
		{3, 0x33, "deleted later"},
		{4, 0x44, "deleted"},
	} {
		n, err := source.readNeedle(7, types.NeedleId(c.key), types.Cookie(c.cookie))
		if err != nil {
			t.Errorf("needle %d: %v", c.key, err)
			continue
		}
		if string(n.Data) != c.want {
			t.Errorf("needle %d holds %q, want %q", c.key, n.Data, c.want)
		}
	}

	if len(volume.needles) != 4 {
		t.Errorf("indexed %d needles, want 4", len(volume.needles))
	}

	// the earlier record of key 2 carried another cookie
	if _, err := source.readNeedle(7, 2, 0x22); err == nil || !strings.Contains(err.Error(), "cookie") {
		t.Errorf("stale cookie: got %v, want a cookie mismatch", err)
	}
	if _, err := source.readNeedle(7, 9, 0x99); !errors.Is(err, errNotInRestoreSource) {
		t.Errorf("unknown key: got %v, want errNotInRestoreSource", err)
	}
	if _, err := source.readNeedle(8, 1, 0x11); !errors.Is(err, errNotInRestoreSource) {
		t.Errorf("unknown volume: got %v, want errNotInRestoreSource", err)
	}
}

func TestRestoreSourceRejectsCorruptedNeedle(t *testing.T) {
	dir := t.TempDir()
	v := newTestRestoreVolume(t, filepath.Join(dir, "7"))
	v.write(1, 0x11, []byte("intact bytes"), false)
	v.close()

	datPath := filepath.Join(dir, "7.dat")
	dat, err := os.ReadFile(datPath)
	if err != nil {
		t.Fatal(err)
	}
	i := bytes.Index(dat, []byte("intact"))
	dat[i] ^= 0xff
	if err := os.WriteFile(datPath, dat, 0644); err != nil {
		t.Fatal(err)
	}

	source, err := openRestoreSource(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	if source.volumes[7].collection != "" {
		t.Errorf("collection %q, want none", source.volumes[7].collection)
	}
	if _, err := source.readNeedle(7, 1, 0x11); !errors.Is(err, needle.ErrorCorrupted) {
		t.Fatalf("got %v, want a CRC failure", err)
	}
}

func TestRestoreSourceOpen(t *testing.T) {
	t.Run("empty directory", func(t *testing.T) {
		if _, err := openRestoreSource(t.TempDir()); err == nil {
			t.Fatal("want an error for a directory without volume files")
		}
	})
	t.Run("same volume twice", func(t *testing.T) {
		dir := t.TempDir()
		newTestRestoreVolume(t, filepath.Join(dir, "a_7")).close()
		newTestRestoreVolume(t, filepath.Join(dir, "b_7")).close()
		if _, err := openRestoreSource(dir); err == nil || !strings.Contains(err.Error(), "volume 7") {
			t.Fatalf("got %v, want a duplicate volume error", err)
		}
	})
	t.Run("unreadable idx fails only its own lookups", func(t *testing.T) {
		dir := t.TempDir()
		v := newTestRestoreVolume(t, filepath.Join(dir, "7"))
		v.write(1, 0x11, []byte("kept"), false)
		v.close()
		newTestRestoreVolume(t, filepath.Join(dir, "8")).close()
		if err := os.Remove(filepath.Join(dir, "8.idx")); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(filepath.Join(dir, "8.idx"), 0755); err != nil {
			t.Fatal(err)
		}
		source, err := openRestoreSource(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer source.Close()
		if _, err := source.readNeedle(7, 1, 0x11); err != nil {
			t.Errorf("volume 7: %v", err)
		}
		if _, err := source.readNeedle(8, 1, 0x11); err == nil || errors.Is(err, errNotInRestoreSource) {
			t.Errorf("volume 8: got %v, want the index read error", err)
		}
	})
	t.Run("directory name is not a pattern", func(t *testing.T) {
		parent := t.TempDir()
		dir := filepath.Join(parent, "restore[1]")
		if err := os.Mkdir(dir, 0755); err != nil {
			t.Fatal(err)
		}
		v := newTestRestoreVolume(t, filepath.Join(dir, "7"))
		v.write(1, 0x11, []byte("kept"), false)
		v.close()
		if err := os.Mkdir(filepath.Join(parent, "restore1"), 0755); err != nil {
			t.Fatal(err)
		}
		newTestRestoreVolume(t, filepath.Join(parent, "restore1", "8")).close()
		source, err := openRestoreSource(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer source.Close()
		if _, err := source.readNeedle(7, 1, 0x11); err != nil {
			t.Errorf("volume 7: %v", err)
		}
		if _, found := source.volumes[8]; found {
			t.Error("volume 8 is read from another directory")
		}
	})
	t.Run("idx without dat", func(t *testing.T) {
		dir := t.TempDir()
		newTestRestoreVolume(t, filepath.Join(dir, "7")).close()
		if err := os.Remove(filepath.Join(dir, "7.dat")); err != nil {
			t.Fatal(err)
		}
		if _, err := openRestoreSource(dir); err == nil {
			t.Fatal("want an error for a missing .dat")
		}
	})
}

func TestRestoreSourceKeepsKeysOfACutShortIndex(t *testing.T) {
	dir := t.TempDir()
	v := newTestRestoreVolume(t, filepath.Join(dir, "pics_7"))
	v.write(1, 0x11, []byte("first"), false)
	v.write(2, 0x22, []byte("second"), false)
	v.close()
	idxPath := filepath.Join(dir, "pics_7.idx")
	info, err := os.Stat(idxPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(idxPath, info.Size()-3); err != nil {
		t.Fatal(err)
	}

	source, err := openRestoreSource(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	_, err = source.readNeedle(7, 2, 0x22)
	if !restoreSourceMayHold(err) {
		t.Fatalf("readNeedle = %v, want a may-hold error for a key the cut record held", err)
	}
}
