package azuresink

import (
	"bytes"
	"errors"
	"testing"
)

func TestAppendBlockWriterCoalescesWrites(t *testing.T) {
	var blocks [][]byte
	w := newAppendBlockWriter(func(p []byte) error {
		blocks = append(blocks, bytes.Clone(p))
		return nil
	})
	piece := bytes.Repeat([]byte{7}, 256*1024)
	for i := 0; i < 40; i++ {
		if _, err := w.Write(piece); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	var sizes []int
	for _, b := range blocks {
		sizes = append(sizes, len(b))
	}
	if len(sizes) != 3 || sizes[0] != 4<<20 || sizes[1] != 4<<20 || sizes[2] != 2<<20 {
		t.Fatalf("append block sizes = %v, want [4 MiB 4 MiB 2 MiB]", sizes)
	}
	if !bytes.Equal(bytes.Join(blocks, nil), bytes.Repeat(piece, 40)) {
		t.Fatal("appended data differs from what was written")
	}

	wantErr := errors.New("append failed")
	w = newAppendBlockWriter(func([]byte) error { return wantErr })
	if _, err := w.Write([]byte("tail")); err != nil {
		t.Fatal(err)
	}
	if err := w.Flush(); !errors.Is(err, wantErr) {
		t.Fatalf("flush error = %v, want %v", err, wantErr)
	}
}
