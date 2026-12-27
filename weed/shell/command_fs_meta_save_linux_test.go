package shell

import (
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFsMetaSavePreservesAccessACL(t *testing.T) {
	for _, cmd := range []string{"setfacl", "getfacl"} {
		if _, err := exec.LookPath(cmd); err != nil {
			t.Skipf("%s is unavailable", cmd)
		}
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "copy.meta")
	require.NoError(t, os.WriteFile(path, []byte("old"), 0640))
	// Only the replacement will inherit the directory's named user.
	if out, err := exec.Command("setfacl", "-m", "d:u:65534:r--", dir).CombinedOutput(); err != nil {
		t.Skipf("default ACL unavailable: %s", out)
	}
	check := func(t *testing.T) {
		t.Helper()
		const special = os.ModeSticky | os.ModeSetgid
		require.NoError(t, os.Chmod(path, special|0640))
		before, err := exec.Command("getfacl", "-cpn", path).Output()
		require.NoError(t, err)
		require.NoError(t, saveMetaFile(path, func(w io.Writer) error {
			_, err := io.WriteString(w, "new")
			return err
		}))
		after, err := exec.Command("getfacl", "-cpn", path).Output()
		require.NoError(t, err)
		require.Equal(t, string(before), string(after))
		info, err := os.Stat(path)
		require.NoError(t, err)
		require.Equal(t, special, info.Mode()&special)
	}
	t.Run("remove inherited entries", check)
	require.NoError(t, exec.Command("setfacl", "--set", "u::rw-,u:65533:r--,g::---,m::r--,o::---", path).Run())
	t.Run("copy named user", check)
}
