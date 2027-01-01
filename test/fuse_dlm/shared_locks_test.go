//go:build linux || darwin

package fuse_dlm

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSharedFileLocks has programs on two mounts with -dlm.locks, which lets all
// of them have a file open for writing at once, rely on a lock.
func TestSharedFileLocks(t *testing.T) {
	requireForwardedLocks(t)
	c := startTestCluster(t, "-dlm.locks")

	// Each program has to find the number that the one before it wrote, on whatever
	// mount that was, or the last number is too low.
	t.Run("count under a lock", func(t *testing.T) {
		const programs, rounds = 2, 10 // programs on each mount
		require.NoError(t, os.WriteFile(filepath.Join(c.mountPoints[0], "number"), []byte("0"), 0644))
		waitVisible(t, filepath.Join(c.mountPoints[1], "number"))

		var wg sync.WaitGroup
		for _, dir := range c.mountPoints {
			for range programs {
				wg.Go(func() { assert.NoError(t, countUnderLock(filepath.Join(dir, "number"), rounds)) })
			}
		}
		wg.Wait()

		want := strconv.Itoa(len(c.mountPoints) * programs * rounds)
		for _, dir := range c.mountPoints {
			require.EventuallyWithT(t, func(now *assert.CollectT) {
				number, err := os.ReadFile(filepath.Join(dir, "number"))
				assert.NoError(now, err)
				assert.Equal(now, want, string(number))
			}, 15*time.Second, 200*time.Millisecond)
		}
	})

	// The Python package filelock removes its lock file before it gives the lock up.
	// The next program makes a file of that name again.
	t.Run("lock file that is removed", func(t *testing.T) {
		for turn := range 6 {
			path := filepath.Join(c.mountPoints[turn%len(c.mountPoints)], "removed.lock")
			var lock *os.File
			require.EventuallyWithT(t, func(now *assert.CollectT) {
				f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0644)
				if !assert.NoError(now, err) {
					return
				}
				if !assert.NoError(now, syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)) {
					f.Close()
					return
				}
				lock = f
			}, 10*time.Second, 50*time.Millisecond, "turn %d", turn)
			require.NoError(t, errors.Join(os.Remove(path), syscall.Flock(int(lock.Fd()), syscall.LOCK_UN), lock.Close()))
		}
	})
}

// countUnderLock adds one to the number in the file at path, again and again, and
// has the file locked each time. It is open for writing all the while.
func countUnderLock(path string, rounds int) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	for range rounds {
		if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
			return err
		}
		if err := errors.Join(addOne(f), syscall.Flock(int(f.Fd()), syscall.LOCK_UN)); err != nil {
			return err
		}
	}
	return nil
}

// addOne adds one to the number in f.
func addOne(f *os.File) error {
	buf := make([]byte, 20)
	n, err := f.ReadAt(buf, 0)
	if err != nil && err != io.EOF {
		return err
	}
	number, err := strconv.Atoi(string(buf[:n]))
	if err != nil {
		return err
	}
	_, err = f.WriteAt([]byte(strconv.Itoa(number+1)), 0)
	return err
}
