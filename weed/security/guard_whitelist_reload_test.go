package security

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestReloadWhiteList(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	t.Setenv("HOME", dir)
	var g *Guard
	var flag []string
	// Wrapped once, as the master's routes are.
	var handler http.HandlerFunc
	start := func(whiteList []string, flagged ...string) {
		flag = flagged
		g = NewGuard(append(flag, whiteList...), "", 0, "", 0, "", "")
		handler = g.WhiteList(func(http.ResponseWriter, *http.Request) {})
	}
	reload := func(content string) {
		t.Helper()
		require.NoError(t, os.WriteFile(filepath.Join(dir, "security.toml"), []byte(content), 0o600))
		util.LoadConfiguration("security", false)
		g.ReloadWhiteList(flag)
	}
	requireAdmitted := func(want ...string) {
		t.Helper()
		var byAddress, byHttp []string
		for _, host := range []string{"10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4"} {
			if g.IsWhiteListed(host) {
				byAddress = append(byAddress, host)
			}
			r, w := httptest.NewRequest(http.MethodDelete, "/", nil), httptest.NewRecorder()
			r.RemoteAddr = host + ":1"
			if handler(w, r); w.Code == http.StatusOK {
				byHttp = append(byHttp, host)
			}
		}
		require.Equal(t, want, byAddress)
		require.Equal(t, want, byHttp)
	}
	everyone := []string{"10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4"}

	start([]string{"10.0.0.1", "10.0.0.2"})
	requireAdmitted("10.0.0.1", "10.0.0.2")
	reload("[guard]\nwhite_list = \"10.0.0.1,10.0.0.3\"\n")
	requireAdmitted("10.0.0.1", "10.0.0.3")
	reload("[guard]\n")
	requireAdmitted("10.0.0.1", "10.0.0.3")
	reload("[guard\nwhite_list = ")
	requireAdmitted("10.0.0.1", "10.0.0.3")
	reload("[guard]\nwhite_list = \"\"\n")
	requireAdmitted(everyone...)

	start(nil)
	requireAdmitted(everyone...)
	reload("[guard]\nwhite_list = \"10.0.0.1\"\n")
	requireAdmitted("10.0.0.1")

	start([]string{"10.0.0.2"}, "10.0.0.4")
	requireAdmitted("10.0.0.2", "10.0.0.4")
	reload("[guard]\nwhite_list = \"10.0.0.1\"\n")
	requireAdmitted("10.0.0.1", "10.0.0.4")
	reload("[guard]\n")
	requireAdmitted("10.0.0.4")

	t.Setenv("WEED_GUARD_WHITE_LIST", "10.0.0.3")
	reload("[guard]\n")
	requireAdmitted("10.0.0.3", "10.0.0.4")
}
