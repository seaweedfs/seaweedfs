package weed_server

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/sequence"
	"github.com/seaweedfs/seaweedfs/weed/topology"
)

func TestMasterWithoutALeaderChangesNothing(t *testing.T) {
	ms := &MasterServer{Topo: topology.NewTopology("weedfs", sequence.NewMemorySequencer(), 32*1024, 5, false)}
	for path, isServed := range map[string]bool{"/": true, "/col/delete": false, "/vol/vacuum": false, "/dir/status": false} {
		served := false
		w := httptest.NewRecorder()
		ms.proxyToLeader(func(http.ResponseWriter, *http.Request) { served = true })(w, httptest.NewRequest(http.MethodGet, path, nil))
		if served != isServed || !isServed && w.Code != http.StatusServiceUnavailable {
			t.Errorf("%s: served here %v, status %d", path, served, w.Code)
		}
	}
}
