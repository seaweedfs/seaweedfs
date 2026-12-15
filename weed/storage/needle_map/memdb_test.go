package needle_map

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

func TestMemDbLoadFromIdxMissingAndEmpty(t *testing.T) {
	db := NewMemDb()
	defer db.Close()
	path := filepath.Join(t.TempDir(), "volume.idx")

	if err := db.LoadFromIdx(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("loading missing index: got %v, want os.ErrNotExist", err)
	}
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := db.LoadFromIdx(path); err != nil {
		t.Fatalf("loading empty index: %v", err)
	}
}

func TestMemDbSaveToIdxOpenError(t *testing.T) {
	db := NewMemDb()
	defer db.Close()
	path := filepath.Join(t.TempDir(), "missing", "volume.cpx")

	if err := db.SaveToIdx(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("saving to an unopenable index: got %v, want os.ErrNotExist", err)
	}
}

func BenchmarkMemDb(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		nm := NewMemDb()

		nid := types.NeedleId(345)
		offset := types.Offset{
			OffsetHigher: types.OffsetHigher{},
			OffsetLower:  types.OffsetLower{},
		}
		nm.Set(nid, offset, 324)
		nm.Close()
	}

}
