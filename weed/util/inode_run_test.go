package util

import (
	"math"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestInodeRunNumbersDiffer(t *testing.T) {
	var a, b InodeRun
	var mu sync.Mutex
	var wg sync.WaitGroup
	seen := make(map[uint64]bool)
	for _, run := range []*InodeRun{&a, &a, &a, &b} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 1000 {
				inode := run.Next()
				mu.Lock()
				if seen[inode] || inode < 2 || inode > math.MaxInt64 {
					t.Errorf("inode %d", inode)
				}
				seen[inode] = true
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	require.Len(t, seen, 4000)
}

func TestInodeRunStaysInRangeWhenItWraps(t *testing.T) {
	var r InodeRun
	r.last.Store(math.MaxInt64 - 1)
	require.Equal(t, uint64(math.MaxInt64), r.Next())
	require.Equal(t, uint64(2), r.Next())
	r.last.Store(math.MaxUint64 - 1)
	require.Equal(t, uint64(math.MaxInt64), r.Next())
	require.NotZero(t, r.Next())
}
