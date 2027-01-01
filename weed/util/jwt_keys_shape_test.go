package util

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestJwtKeysHaveToBeText(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("HOME", dir)
	t.Chdir(dir)
	write := func(content string) {
		t.Helper()
		require.NoError(t, os.WriteFile(filepath.Join(dir, "security.toml"), []byte(content), 0o600))
	}
	const marker = "\n[jwt_shape_test]\nmarker = "
	write("[jwt.signing]\nkey = \"first\"\n" + marker + "\"first\"\n")
	require.True(t, LoadConfiguration("security", false))

	for content, want := range map[string]string{
		"[jwt.signing]\nkey = [\"secret\"]\n":                 "jwt.signing.key in security.toml has to be text",
		"[jwt.signing]\nkey = []\n":                           "jwt.signing.key in security.toml has to be text",
		"[jwt.signing.key]\nvalue = \"secret\"\n":             "jwt.signing.key in security.toml has to be text",
		"[jwt]\nsigning = \"secret\"\n":                       "jwt.signing in security.toml has to be a table",
		"[[jwt.signing]]\nkey = \"secret\"\n":                 "jwt.signing in security.toml has to be a table",
		"[jwt.filer_signing.subscribe]\nkey = [\"secret\"]\n": "jwt.filer_signing.subscribe.key in security.toml has to be text",
	} {
		write(content + marker + "\"second\"\n")
		v, used, err := ReadConfiguration("security", "")
		require.EqualError(t, err, want)
		require.Empty(t, used)
		require.Empty(t, v.GetString("jwt_shape_test.marker"))
		require.EqualError(t, LoadSecurityConfigurationOrError(), want)

		// A reload keeps what is in effect.
		require.False(t, LoadConfiguration("security", false))
		require.Equal(t, "first", GetViper().GetString("jwt.signing.key"))
		require.Equal(t, "first", GetViper().GetString("jwt_shape_test.marker"))
	}

	write("[jwt.signing]\nkey = [\"secret\"]\n[jwt.signing.read]\nkey = 12345\n")
	t.Setenv("WEED_JWT_SIGNING_KEY", "from the environment")
	v, _, err := ReadConfiguration("security", "")
	require.NoError(t, err)
	require.Equal(t, "from the environment", v.GetString("jwt.signing.key"))
	require.Equal(t, "12345", v.GetString("jwt.signing.read.key"))
}

func TestStartRefusesAJwtKeyThatIsNotText(t *testing.T) {
	if os.Getenv("JWT_KEY_SHAPE_START") == "1" {
		LoadSecurityConfiguration()
		return
	}
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "security.toml"), []byte("[jwt.signing]\nkey = [\"secret\"]\n"), 0o600))
	cmd := exec.Command(os.Args[0], "-test.run=^"+t.Name()+"$", "-test.count=1")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "JWT_KEY_SHAPE_START=1", "HOME="+dir)
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	require.True(t, errors.As(err, &exit), "%v: %s", err, out)
	require.Contains(t, string(out), "jwt.signing.key in security.toml has to be text")
	require.NotContains(t, string(out), "secret")
}
