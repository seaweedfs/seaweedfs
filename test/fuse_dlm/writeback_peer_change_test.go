//go:build linux || darwin

package fuse_dlm

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// With the writeback cache the kernel keeps the size it has for a file. A file that the
// other mount made longer or shorter has its new size here all the same: a read gets all of
// it and no more, and an append does not go over what the other mount has appended.
func TestWritebackMountSeesTheOtherMountsChanges(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping FUSE integration test in short mode")
	}
	c := startTestCluster(t, "-writebackCache")
	// sees waits until the file has the content on the other mount than m.
	sees := func(t *testing.T, m int, name, want string) {
		t.Helper()
		path := filepath.Join(c.mountPoints[1-m], name)
		for end := time.Now().Add(15 * time.Second); ; time.Sleep(50 * time.Millisecond) {
			content, err := os.ReadFile(path)
			st, statErr := os.Stat(path)
			if err == nil && statErr == nil && string(content) == want && st.Size() == int64(len(want)) {
				return
			}
			if time.Now().After(end) {
				t.Fatalf("%s is %q (%v) on the other mount, want %q", name, content, errors.Join(err, statErr), want)
			}
		}
	}

	t.Run("written", func(t *testing.T) {
		for i, content := range []string{"0123456789", "a longer text than before", "short", "", "again"} {
			require.NoError(t, os.WriteFile(filepath.Join(c.mountPoints[0], "written"), []byte(content), 0o644))
			sees(t, 0, "written", content)
			content = fmt.Sprintf("%d from the other side", i*i*1000)
			require.NoError(t, os.WriteFile(filepath.Join(c.mountPoints[1], "written"), []byte(content), 0o644))
			sees(t, 1, "written", content)
		}
	})
	t.Run("renamed over", func(t *testing.T) {
		for _, content := range []string{"0123456789", "a longer text than before", "short"} {
			name := filepath.Join(c.mountPoints[0], "renamed")
			require.NoError(t, os.WriteFile(name+".new", []byte(content), 0o644))
			require.NoError(t, os.Rename(name+".new", name))
			sees(t, 0, "renamed", content)
		}
	})
	t.Run("open here meanwhile", func(t *testing.T) {
		name := func(m int) string { return filepath.Join(c.mountPoints[m], "open") }
		require.NoError(t, os.WriteFile(name(0), []byte("0123456789"), 0o644))
		sees(t, 0, "open", "0123456789")
		f, err := os.Open(name(1))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(name(0), []byte("a longer text than before"), 0o644))
		time.Sleep(2 * time.Second)
		_, err = os.Stat(name(1))
		require.NoError(t, err)
		require.NoError(t, f.Close())
		sees(t, 0, "open", "a longer text than before")
	})
	t.Run("appended in turns", func(t *testing.T) {
		content := ""
		for i := range 6 {
			line := fmt.Sprintf("line %d\n", i)
			f, err := os.OpenFile(filepath.Join(c.mountPoints[i%2], "log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
			require.NoError(t, err)
			_, err = f.WriteString(line)
			require.NoError(t, err)
			require.NoError(t, f.Close())
			content += line
			sees(t, i%2, "log", content)
		}
	})
}
