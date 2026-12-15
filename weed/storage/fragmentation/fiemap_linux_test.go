package fragmentation

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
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
	if err != nil {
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
