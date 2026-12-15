package fragmentation

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
)

func TestFileExtents(t *testing.T) {
	f, err := os.Create(filepath.Join(t.TempDir(), "1.dat"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	if got, err := FileExtents(f); errors.Is(err, ErrUnsupported) {
		t.Skip(err)
	} else if err != nil || len(got) != 0 {
		t.Fatalf("empty file: extents %v, err %v", got, err)
	}

	const size = 3*mib + 4096
	buf := make([]byte, size)
	for i := range buf {
		buf[i] = byte(i)
	}
	if _, err := f.Write(buf); err != nil {
		t.Fatal(err)
	}
	extents, err := FileExtents(f)
	if errors.Is(err, ErrEncoded) {
		t.Skip(err)
	} else if err != nil {
		t.Fatal(err)
	}
	var covered int64
	for i, e := range extents {
		if i > 0 && e.Logical < extents[i-1].Logical+extents[i-1].Length {
			t.Fatalf("extents overlap or are out of order: %+v", extents)
		}
		covered += e.Length
	}
	if covered < size || extents[0].Logical != 0 {
		t.Fatalf("extents %+v cover %d bytes, want %d from 0", extents, covered, size)
	}
	if n, ok := Pieces(Merge(extents), 0, size); n < 1 || !ok {
		t.Fatalf("written range not covered: %d pieces, %+v", n, extents)
	}
}

func TestReplaced(t *testing.T) {
	dir := t.TempDir()
	dat := filepath.Join(dir, "1.dat")
	if err := os.WriteFile(dat, []byte("old"), 0644); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(dat)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if replaced(f) {
		t.Fatal("an unchanged file reads as replaced")
	}
	cpd := filepath.Join(dir, "1.cpd")
	if err := os.WriteFile(cpd, []byte("new"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(cpd, dat); err != nil {
		t.Fatal(err)
	}
	if !replaced(f) {
		t.Fatal("a file renamed over the open one is not reported")
	}
	if err := os.Remove(dat); err != nil {
		t.Fatal(err)
	}
	if !replaced(f) {
		t.Fatal("a removed file is not reported")
	}
}

func TestMeasurePendingCompactionSwap(t *testing.T) {
	dir := t.TempDir()
	dat, idx := filepath.Join(dir, "1.dat"), filepath.Join(dir, "1.idx")
	sb := super_block.SuperBlock{Version: needle.GetCurrentVersion(), ReplicaPlacement: &super_block.ReplicaPlacement{}, Ttl: &needle.TTL{}}
	if err := os.WriteFile(dat, sb.Bytes(), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(idx, nil, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := Measure(dat, idx); errors.Is(err, ErrUnsupported) || errors.Is(err, ErrEncoded) {
		t.Skip(err)
	} else if err != nil {
		t.Fatal(err)
	}
	// Between the .dat and .idx renames, or after a crash there.
	if err := os.WriteFile(filepath.Join(dir, "1.cpc"), nil, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := Measure(dat, idx); err == nil {
		t.Fatal("measured a volume whose compaction swap is still pending")
	}
}
