package security

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestReloadKeepsTheKeysWhenOneIsNotText(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	t.Setenv("HOME", dir)
	g := NewGuard(nil, "", 0, "", 0, "", "")
	reload := func(content string) {
		t.Helper()
		require.NoError(t, os.WriteFile(filepath.Join(dir, "security.toml"), []byte(content), 0o600))
		util.LoadConfiguration("security", false)
		g.ReloadSigningKeys("jwt.signing")
		g.ReloadWhiteList(nil)
	}
	reload("[jwt.signing]\nkey = \"first\"\nprevious_key = \"older\"\n[guard]\nwhite_list = \"10.0.0.1\"\n")
	for _, content := range []string{
		"[jwt.signing]\nkey = [\"second\"]\n[guard]\nwhite_list = \"\"\n",
		"[jwt.signing]\nkey = \"second\"\nprevious_key = [\"first\"]\n",
		"[jwt.signing]\nkey = \"second\"\n[jwt.signing.read]\nkey = [\"second\"]\n",
	} {
		reload(content)
		current, previous := g.VerificationKeys(true)
		require.Equal(t, "first", string(current), content)
		require.Equal(t, "older", string(previous), content)
		require.False(t, g.IsWhiteListed("10.0.0.2"), content)
	}
	reload("[jwt.signing]\nkey = \"second\"\nprevious_key = \"first\"\n")
	current, _ := g.VerificationKeys(true)
	require.Equal(t, "second", string(current))
}
