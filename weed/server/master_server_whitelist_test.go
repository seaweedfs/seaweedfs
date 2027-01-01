package weed_server

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
)

// ledFollowerRaftServer is a raft follower that knows its leader.
type ledFollowerRaftServer struct {
	followerRaftServer
	leader string
}

func (s ledFollowerRaftServer) Leader() string { return s.leader }

func TestFollowerChecksWhiteListOfItsClients(t *testing.T) {
	var reached atomic.Int32
	leader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer leader.Close()

	r := mux.NewRouter()
	ms := NewMasterServer(r, &MasterOption{Master: "127.0.0.1:9333", WhiteList: []string{"10.0.0.1"}}, nil)
	defer ms.stopWritableChanges()
	ms.Topo.RaftServerAccessLock.Lock()
	ms.Topo.RaftServer = ledFollowerRaftServer{leader: leader.Listener.Addr().String()}
	ms.Topo.RaftServerAccessLock.Unlock()

	serve := func(path, remoteAddr string) int {
		req := httptest.NewRequest(http.MethodDelete, path, nil)
		req.RemoteAddr = remoteAddr
		req.Header.Set("X-Forwarded-For", "10.0.0.1")
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		return w.Code
	}

	for _, path := range []string{"/dir/assign", "/dir/status", "/col/delete", "/vol/grow", "/vol/status", "/vol/vacuum"} {
		t.Run(path, func(t *testing.T) {
			before := reached.Load()
			assert.Equal(t, http.StatusUnauthorized, serve(path, "10.0.0.2:1234"))
			assert.Equal(t, before, reached.Load(), "sent on to the leader")

			assert.Equal(t, http.StatusNoContent, serve(path, "10.0.0.1:1234"))
			assert.Equal(t, before+1, reached.Load(), "not sent on to the leader")
		})
	}
	for _, path := range []string{"/dir/lookup", "/submit", "/collection/info"} {
		assert.Equal(t, http.StatusUnauthorized, serve(path, "10.0.0.2:1234"), path)
	}
}
