//go:build linux

package backend

import (
	"bytes"
	"io"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/seaweedfs/seaweedfs/weed/stats"
)

func TestDatReadModesReadTheSameBytes(t *testing.T) {
	defer SetDatReadMode("buffered")
	data := make([]byte, 3<<20+12345)
	rand.New(rand.NewSource(3)).Read(data)
	name := filepath.Join(t.TempDir(), "1.dat")
	if err := os.WriteFile(name, data, 0644); err != nil {
		t.Fatal(err)
	}
	size := int64(len(data))

	for _, mode := range readModeNames {
		t.Run(mode, func(t *testing.T) {
			if err := SetDatReadMode(mode); err != nil {
				t.Fatal(err)
			}
			if got := testutil.ToFloat64(stats.VolumeServerDatReadModeGauge.WithLabelValues(mode)); got != 1 {
				t.Fatalf("dat_read_mode{mode=%s} = %v", mode, got)
			}
			f, err := os.OpenFile(name, os.O_RDWR, 0644)
			if err != nil {
				t.Fatal(err)
			}
			df := NewDiskFile(f)
			defer df.Close()
			fallbacks := func() (n float64) {
				for _, reason := range []string{"advise", "open", "unsupported"} {
					n += testutil.ToFloat64(stats.VolumeServerDatReadFallbackCounter.WithLabelValues(mode, reason))
				}
				return
			}
			before := fallbacks()
			df.UseDatReadMode(func() bool { return false })

			rng := rand.New(rand.NewSource(4))
			spans := [][2]int64{{0, size}, {size - 1, 1}, {size - 100, 4096}, {size, 10}, {4095, 2}}
			for i := 0; i < 300; i++ {
				spans = append(spans, [2]int64{rng.Int63n(size), rng.Int63n(1 << 20)})
			}
			for _, s := range spans {
				p := make([]byte, s[1])
				n, err := df.ReadAt(p, s[0])
				want := max(0, min(s[1], size-s[0]))
				if int64(n) != want || (want < s[1]) != (err == io.EOF) || (want == s[1] && err != nil) {
					t.Fatalf("ReadAt(off=%d, len=%d) = %d, %v; want %d bytes", s[0], s[1], n, err, want)
				}
				if !bytes.Equal(p[:n], data[s[0]:s[0]+want]) {
					t.Fatalf("ReadAt(off=%d, len=%d) returned wrong bytes", s[0], s[1])
				}
			}

			// Bad offsets fail without disabling the mode.
			modeBefore, fallbacksBefore := df.reader.mode.Load(), fallbacks()
			for _, off := range []int64{-1, math.MaxInt64, math.MaxInt64 - 100} {
				if _, err := df.ReadAt(make([]byte, 2), off); err == nil {
					t.Fatalf("ReadAt(off=%d) succeeded", off)
				}
			}
			if df.reader.mode.Load() != modeBefore || fallbacks() != fallbacksBefore {
				t.Fatalf("bad offsets changed the mode or counted a fallback")
			}

			// A needle appended and read back before writeback.
			fresh := make([]byte, 10000)
			rng.Read(fresh)
			if _, err := df.WriteAt(fresh, size); err != nil {
				t.Fatal(err)
			}
			p := make([]byte, len(fresh))
			if n, err := df.ReadAt(p, size); n != len(p) || err != nil || !bytes.Equal(p, fresh) {
				t.Fatalf("read of unflushed write: %d, %v, equal %v", n, err, bytes.Equal(p, fresh))
			}
			if err := df.Truncate(size); err != nil {
				t.Fatal(err)
			}

			effective := ReadMode(df.reader.mode.Load())
			if effective.String() != mode {
				if effective != ReadModeBuffered || fallbacks() != before+1 {
					t.Fatalf("mode %s became %s with %v fallbacks", mode, effective, fallbacks()-before)
				}
				t.Logf("%s unavailable here, fell back to buffered", mode)
			} else if fallbacks() != before {
				t.Fatalf("mode %s kept but counted a fallback", mode)
			}
			if got := testutil.ToFloat64(stats.VolumeServerDatReadBytesCounter.WithLabelValues(effective.String())); got == 0 {
				t.Fatalf("dat_read_bytes_total{mode=%s} not counted", effective)
			}
		})
	}
}

// A snapshot reads as its file does, in the file's read mode, and once the
// file is closed its reads fail without turning the mode off.
func TestDatSnapshotReadsInTheModeAndFailsAfterClose(t *testing.T) {
	defer SetDatReadMode("buffered")
	data := make([]byte, 64<<10+123)
	rand.New(rand.NewSource(5)).Read(data)
	name := filepath.Join(t.TempDir(), "1.dat")
	if err := os.WriteFile(name, data, 0644); err != nil {
		t.Fatal(err)
	}
	for _, mode := range readModeNames {
		t.Run(mode, func(t *testing.T) {
			if err := SetDatReadMode(mode); err != nil {
				t.Fatal(err)
			}
			f, err := os.OpenFile(name, os.O_RDWR, 0644)
			if err != nil {
				t.Fatal(err)
			}
			df := NewDiskFile(f)
			df.UseDatReadMode(func() bool { return false })
			snap := df.Snapshot()
			readBytes := func() (n float64) {
				for _, m := range readModeNames {
					n += testutil.ToFloat64(stats.VolumeServerDatReadBytesCounter.WithLabelValues(m))
				}
				return
			}

			bytesBefore := readBytes()
			p := make([]byte, 5000)
			if n, err := snap.ReadAt(p, 1000); err != nil || n != len(p) || !bytes.Equal(p, data[1000:6000]) {
				t.Fatalf("snapshot read: n=%d err=%v, bytes match %v", n, err, bytes.Equal(p[:n], data[1000:1000+n]))
			}
			// counted as the file's reads are: through its read mode
			if got := readBytes() - bytesBefore; got != float64(len(p)) {
				t.Errorf("dat_read_bytes grew by %v, want %d", got, len(p))
			}
			// the mode the file reads in, after any fallback the read caused
			used := ReadMode(df.reader.mode.Load()).String()

			if err := df.Close(); err != nil {
				t.Fatal(err)
			}
			if df.Snapshot() != nil {
				t.Error("a closed file gave a snapshot")
			}
			if _, err := snap.ReadAt(p, 1000); err == nil {
				t.Fatal("snapshot read of a closed file succeeded")
			}
			if got := ReadMode(df.reader.mode.Load()).String(); got != used {
				t.Errorf("read mode after a read of the closed file = %s, want %s", got, used)
			}
		})
	}
}
