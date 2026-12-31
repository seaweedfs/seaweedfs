package main

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/ops"
)

// attach-show has the exit of every other command for the server's refusal.
func TestAttachShowKeepsTheExitOfARefusal(t *testing.T) {
	for _, c := range []struct {
		status int
		code   string
		exit   int
	}{
		{http.StatusForbidden, "forbidden", 5},
		{http.StatusNotFound, "volume_not_found", 1},
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(c.status)
			_, _ = io.WriteString(w, `{"code":"`+c.code+`","message":"why it is refused"}`)
		}))
		var stdout, stderr bytes.Buffer
		exit := chunkAttachShow([]string{"--volume", "n1", "--status-addr", server.URL}, &stdout, &stderr)
		server.Close()
		if exit != c.exit || exit == ops.VolumeStatusExitOK || !bytes.Contains(stdout.Bytes(), []byte(`"code":"`+c.code+`"`)) || !bytes.Contains(stdout.Bytes(), []byte("why it is refused")) {
			t.Errorf("%s: exit %d, %s%s; want exit %d with the server's code and words", c.code, exit, stdout.String(), stderr.String(), c.exit)
		}
	}
}
