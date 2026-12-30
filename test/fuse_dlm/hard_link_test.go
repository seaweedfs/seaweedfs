//go:build linux || darwin

package fuse_dlm

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func linksOf(path string) uint64 {
	var st syscall.Stat_t
	if err := syscall.Lstat(path, &st); err != nil {
		return 0
	}
	return uint64(st.Nlink)
}

// Two mounts link one file at the same time, then remove names at the same
// time. Every name is counted, and the last one keeps the data.
func TestTwoMountsLinkOneFile(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping FUSE integration test in short mode")
	}
	c := startTestCluster(t)
	const files, each = 5, 10
	atOnce := func(do func(m, i int) error) {
		var wg sync.WaitGroup
		for m := range c.mountPoints {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := range each {
					if err := do(m, i); err != nil {
						t.Errorf("mount%d, name %d: %v", m, i, err)
					}
				}
			}()
		}
		wg.Wait()
	}
	for f := range files {
		path := func(m int, name string) string { return filepath.Join(c.mountPoints[m], fmt.Sprintf("dir%d", f), name) }
		require.NoError(t, os.Mkdir(path(0, ""), 0o755))
		content := []byte(fmt.Sprintf("content of file %d", f))
		require.NoError(t, os.WriteFile(path(0, "file"), content, 0o644))
		require.Eventually(t, func() bool { return linksOf(path(1, "file")) == 1 }, 15*time.Second, 50*time.Millisecond)

		atOnce(func(m, i int) error { return os.Link(path(m, "file"), path(m, fmt.Sprintf("from%d-%d", m, i))) })
		names := []string{"file", "from0-0", "from1-9"}
		if f%2 == 1 {
			names = names[:2] // mount0 has not looked up the name that stays
		}
		for m := range c.mountPoints {
			for _, name := range names {
				require.Eventually(t, func() bool { return linksOf(path(m, name)) == 1+2*each }, 15*time.Second, 50*time.Millisecond,
					"mount%d shows %d links of %s", m, linksOf(path(m, name)), name)
			}
		}

		require.NoError(t, os.Remove(path(0, "file")))
		atOnce(func(m, i int) error {
			if m == 1 && i == each-1 {
				return nil // the name that stays
			}
			return os.Remove(path(m, fmt.Sprintf("from%d-%d", m, i)))
		})
		last := fmt.Sprintf("from1-%d", each-1)
		for m := range c.mountPoints {
			require.Eventually(t, func() bool { return linksOf(path(m, last)) == 1 }, 15*time.Second, 50*time.Millisecond,
				"mount%d shows %d links of the last name", m, linksOf(path(m, last)))
			got, err := os.ReadFile(path(m, last))
			require.NoError(t, err)
			require.Equal(t, content, got)
		}
	}
}
