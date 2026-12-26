package volume

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/ublk"
)

// /status/ublk carries the sentence the process set (a named
// volume on ublk); with none set the body is as it was.
func TestStatusServer_UblkNote(t *testing.T) {
	s := NewStatusServer(NewAdapterProjectionView(stubProjector{}, "v1", "r1", nil))
	s.SetUblkStatusSource(stubUblkStatusSource{stats: ublk.Stats{WriteRequests: 9}})
	get := func() (UblkStatus, string) {
		t.Helper()
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/status/ublk?volume=v1", nil)
		req.RemoteAddr = "127.0.0.1:1" // the status endpoint answers loopback only
		s.handleStatusUblk(w, req)
		raw := w.Body.Bytes()
		var body UblkStatus
		if err := json.Unmarshal(raw, &body); err != nil || w.Code != http.StatusOK {
			t.Fatalf("status %d body %s: %v", w.Code, raw, err)
		}
		return body, string(raw)
	}
	if body, raw := get(); body.Note != "" || strings.Contains(raw, "note") {
		t.Fatalf("with no sentence set the body is %s; want no note field", raw)
	}
	const sentence = "on ublk any exit of this process is an I/O error to the guest's file system and needs an operator step"
	s.SetUblkNote(sentence)
	if body, raw := get(); body.Note != sentence || body.Stats.WriteRequests != 9 {
		t.Fatalf("with the sentence set the body is %s; want the sentence beside the counters", raw)
	}
}
