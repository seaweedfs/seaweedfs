package shell

import (
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFsMetaSavePreservesReadDeny(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can bypass read restrictions")
	}
	path := filepath.Join(t.TempDir(), "copy.meta")
	require.NoError(t, os.WriteFile(path, []byte("old"), 0644))
	require.NoError(t, exec.Command("/bin/chmod", "+a", "everyone deny read", path).Run())
	_, err := os.ReadFile(path)
	require.ErrorIs(t, err, os.ErrPermission)

	require.NoError(t, saveMetaFile(path, func(w io.Writer) error {
		_, err := io.WriteString(w, "new")
		return err
	}))
	_, err = os.ReadFile(path)
	require.ErrorIs(t, err, os.ErrPermission)
}
