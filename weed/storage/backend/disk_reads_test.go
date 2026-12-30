package backend

import (
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func openTestDiskFile(t testing.TB) *DiskFile {
	name := filepath.Join(t.TempDir(), "1.dat")
	require.NoError(t, os.WriteFile(name, []byte("12345678"), 0o644))
	f, err := os.Open(name)
	require.NoError(t, err)
	df := NewDiskFile(f)
	t.Cleanup(func() { df.Close() })
	return df
}

func setDiskHangTime(t *testing.T, d time.Duration) {
	before := DiskHangTime
	DiskHangTime = d
	t.Cleanup(func() { DiskHangTime = before })
}

func TestReadsOfADiskThatHangsAreRefused(t *testing.T) {
	setDiskHangTime(t, 100*time.Millisecond)
	hanging, other := openTestDiskFile(t), openTestDiskFile(t)
	buf := make([]byte, 8)
	for range MaxDiskReads - 1 {
		require.NoError(t, hanging.reads.Begin())
	}
	_, err := hanging.ReadAt(buf, 0)
	require.NoError(t, err, "one more read is allowed")

	require.NoError(t, hanging.reads.Begin())
	start := time.Now()
	_, err = hanging.ReadAt(buf, 0)
	require.ErrorIs(t, err, ErrDiskHangs)
	require.GreaterOrEqual(t, time.Since(start), 50*time.Millisecond, "the disk gets some time")
	_, err = hanging.Snapshot().ReadAt(buf, 0)
	require.ErrorIs(t, err, ErrDiskHangs)
	_, err = other.ReadAt(buf, 0)
	require.NoError(t, err, "a read of another disk")

	hanging.reads.End()
	_, err = hanging.ReadAt(buf, 0)
	require.NoError(t, err, "once the disk answers again")
}

// A disk with more reads than it may have at a time is only slow as long as some
// of them finish.
func TestReadsOfABusyDiskWait(t *testing.T) {
	setDiskHangTime(t, time.Second)
	df := openTestDiskFile(t)
	for range MaxDiskReads {
		require.NoError(t, df.reads.Begin())
	}
	const waiting = 10
	errs := make(chan error, waiting)
	for range waiting {
		go func() { errs <- df.reads.Begin() }()
	}
	for range waiting {
		time.Sleep(150 * time.Millisecond)
		df.reads.End()
		require.NoError(t, <-errs)
	}
}

// Reads that begin, wait, are refused and end at the same time neither exceed the
// limit nor lose a place.
func TestReadsKeepTheirPlaces(t *testing.T) {
	setDiskHangTime(t, 50*time.Microsecond)
	reads := DiskReadsOf(t.TempDir())
	var running, most, refused atomic.Int64
	var wg sync.WaitGroup
	for range 2 * MaxDiskReads {
		wg.Go(func() {
			for range 200 {
				if err := reads.Begin(); err != nil {
					refused.Add(1)
					continue
				}
				n := running.Add(1)
				for m := most.Load(); n > m && !most.CompareAndSwap(m, n); m = most.Load() {
				}
				time.Sleep(time.Duration(rand.IntN(200)) * time.Microsecond)
				running.Add(-1)
				reads.End()
			}
		})
	}
	wg.Wait()
	require.LessOrEqual(t, most.Load(), int64(MaxDiskReads))
	require.NotZero(t, refused.Load(), "the test has to refuse some reads")
	require.Zero(t, reads.running.Load())
	require.Empty(t, reads.ended)
}

// One read has ended for another that gives up, but a third takes its place first.
func TestReadThatLostItsPlaceIsRefused(t *testing.T) {
	reads := DiskReadsOf(t.TempDir())
	reads.running.Store(MaxDiskReads)
	refused := make(chan error, 1)
	go func() { refused <- reads.giveUp() }()
	time.Sleep(20 * time.Millisecond)
	reads.running.Add(1)
	select {
	case err := <-refused:
		require.ErrorIs(t, err, ErrDiskHangs)
	case <-time.After(10 * time.Second):
		t.Fatal("the read waits for as long as the disk hangs")
	}
	require.EqualValues(t, MaxDiskReads, reads.running.Load())
}

// Parallel reads of cached data, which wait for nothing but the count of the reads.
func BenchmarkDiskFileReadAt(b *testing.B) {
	name := filepath.Join(b.TempDir(), "1.dat")
	require.NoError(b, os.WriteFile(name, make([]byte, 64<<20), 0o644))
	f, err := os.Open(name)
	require.NoError(b, err)
	df := NewDiskFile(f)
	defer df.Close()
	b.SetParallelism(4)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		buf := make([]byte, 4096)
		for i := int64(0); pb.Next(); i++ {
			if _, err := df.ReadAt(buf, i%(64<<8)*4096); err != nil {
				b.Error(err)
				return
			}
		}
	})
}
