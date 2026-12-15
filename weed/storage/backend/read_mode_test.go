package backend

import (
	"bytes"
	"io"
	"math/rand"
	"testing"
)

func TestParseReadMode(t *testing.T) {
	for i, name := range readModeNames {
		m, err := ParseReadMode(name)
		if err != nil || m != ReadMode(i) || m.String() != name {
			t.Fatalf("ParseReadMode(%q) = %v, %v", name, m, err)
		}
	}
	if _, err := ParseReadMode("mmap"); err == nil {
		t.Fatal("ParseReadMode accepted an unknown mode")
	}
}

func TestDirectSpan(t *testing.T) {
	cases := []struct {
		off              int64
		n                int
		wantOff, wantLen int64
	}{
		{0, 1, 0, 4096},
		{0, 4096, 0, 4096},
		{1, 4096, 0, 8192},
		{4095, 2, 0, 8192},
		{4096, 4096, 4096, 4096},
		{8191, 1, 4096, 4096},
		{10000, 1, 8192, 4096},
	}
	for _, c := range cases {
		off, n := directSpan(c.off, c.n)
		if off != c.wantOff || int64(n) != c.wantLen {
			t.Errorf("directSpan(%d, %d) = %d, %d; want %d, %d", c.off, c.n, off, n, c.wantOff, c.wantLen)
		}
	}
}

func TestAlignedBuffer(t *testing.T) {
	for _, size := range []int{4096, 8192, 65536, 1 << 20, 3 << 20} {
		buf, free := alignedBuffer(size)
		if len(buf) != size || misalign(buf) != 0 {
			t.Fatalf("alignedBuffer(%d): len %d, misaligned by %d", size, len(buf), misalign(buf))
		}
		free()
	}
}

// TestReadAlignedMatchesData drives readAligned with a reader that refuses
// unaligned requests, like O_DIRECT does, over random spans and EOF tails.
func TestReadAlignedMatchesData(t *testing.T) {
	data := make([]byte, 3*directMaxChunk/2+12345)
	rand.New(rand.NewSource(1)).Read(data)
	read := func(buf []byte, off int64) (int, error) {
		if off%directAlign != 0 || len(buf)%directAlign != 0 || misalign(buf) != 0 {
			t.Fatalf("unaligned request off=%d len=%d", off, len(buf))
		}
		if off >= int64(len(data)) {
			return 0, nil
		}
		return copy(buf, data[off:]), nil
	}
	rng := rand.New(rand.NewSource(2))
	size := int64(len(data))
	spans := [][2]int64{{0, size}, {size - 1, 1}, {size - 100, 100}, {size - 100, 4096}, {size, 10}, {directMaxChunk - 3, 10},
		{size - directMaxChunk - 10, directMaxChunk + 10}, {size - directMaxChunk - 10, directMaxChunk + 100}}
	for i := 0; i < 200; i++ {
		off := rng.Int63n(size)
		spans = append(spans, [2]int64{off, rng.Int63n(2 * 1024 * 1024)})
	}
	for _, s := range spans {
		p := make([]byte, s[1])
		n, err := readAligned(read, p, s[0])
		want := max(0, min(s[1], size-s[0]))
		if int64(n) != want {
			t.Fatalf("readAligned(off=%d, len=%d) = %d bytes, want %d (err %v)", s[0], s[1], n, want, err)
		}
		if want < s[1] && err != io.EOF {
			t.Fatalf("readAligned(off=%d, len=%d) short without EOF: %v", s[0], s[1], err)
		}
		if want == s[1] && err != nil {
			t.Fatalf("readAligned(off=%d, len=%d): %v", s[0], s[1], err)
		}
		if !bytes.Equal(p[:n], data[s[0]:s[0]+want]) {
			t.Fatalf("readAligned(off=%d, len=%d) returned wrong bytes", s[0], s[1])
		}
	}
}
