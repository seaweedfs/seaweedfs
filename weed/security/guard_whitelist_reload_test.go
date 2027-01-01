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

	// Entries of which none is valid never admit everyone.
	for _, invalid := range []string{`"10.0.0.0/x"`, `"10.0.0.0/33,10.0.0.1/"`, `"999.999.999.999,localhost"`, `" "`, `","`, `["10.0.0.0/x"]`} {
		content := "[guard]\nwhite_list = " + invalid + "\n"
		start([]string{"10.0.0.1", "10.0.0.2"})
		reload(content)
		requireAdmitted("10.0.0.1", "10.0.0.2")
		require.NoError(t, g.CheckWhiteList())
		start([]string{"10.0.0.1"}, "10.0.0.4")
		reload(content)
		requireAdmitted("10.0.0.4")

		start(nil)
		reload(content)
		requireAdmitted()
		list, err := WhiteListSetting(util.GetViper())
		require.NoError(t, err)
		start(list)
		requireAdmitted()
		require.Error(t, g.CheckWhiteList())
		g.UpdateSigningKeys("key", 0, "", 0, "", "")
		requireAdmitted()
		reload("[guard]\nwhite_list = \"10.0.0.0/x,10.0.0,10.0.0.1,\"\n")
		requireAdmitted("10.0.0.1")
		require.NoError(t, g.CheckWhiteList())
	}
	reload("[guard]\nwhite_list = [\"10.0.0.2\", \"10.0.0.3\"]\n")
	requireAdmitted("10.0.0.2", "10.0.0.3")
	reload("[guard]\nwhite_list = \"10.0.0.1, 10.0.0.2 , 10.0.0.4/32\"\n")
	requireAdmitted("10.0.0.1", "10.0.0.2", "10.0.0.4")

	// Nor does a value that is not a list.
	for _, invalid := range []string{"white_list = [[\"10.0.0.1\"]]", "white_list = [{ip = \"10.0.0.1\"}]", "white_list.ip = \"10.0.0.1\""} {
		start([]string{"10.0.0.2"})
		reload("[guard]\n" + invalid + "\n")
		requireAdmitted("10.0.0.2")
		fresh, _, _ := util.ReadConfiguration("security", "")
		_, err := WhiteListSetting(fresh)
		require.ErrorContains(t, err, "guard.white_list")
	}
	start(nil)
	reload("[guard]\nwhite_list = []\n")
	requireAdmitted(everyone...)
	start(nil)
	require.NoError(t, g.CheckWhiteList())
	flag = []string{"10.0.0.4"}

	t.Setenv("WEED_GUARD_WHITE_LIST", "10.0.0.3")
	reload("[guard]\n")
	requireAdmitted("10.0.0.3", "10.0.0.4")
}
