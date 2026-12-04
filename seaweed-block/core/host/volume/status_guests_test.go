package volume

import (
	"context"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"testing"
)

func getGuests(t *testing.T, addr, vol string) (int, GuestsStatus) {
	t.Helper()
	resp, err := http.Get("http://" + addr + "/status/guests?volume=" + vol)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var body GuestsStatus
	if resp.StatusCode == http.StatusOK {
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
	}
	return resp.StatusCode, body
}

// /status/guests reports the guests connected now through each counted
// frontend, read at request time, and their sum; with none registered it
// reports none; another volume is not answered for.
func TestStatusServer_GuestsEndpoint(t *testing.T) {
	s := NewStatusServer(NewAdapterProjectionView(stubProjector{}, "v1", "r1", nil))
	addr, err := s.Start("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close(context.Background()) }()

	if code, body := getGuests(t, addr, "v1"); code != http.StatusOK || body.Connected != 0 || len(body.Frontends) != 0 {
		t.Fatalf("no frontend served: %d %+v; want 200 and none", code, body)
	}
	var nvmeHosts, iscsiSessions atomic.Int64 // read by the server's handler goroutine
	nvmeHosts.Store(1)
	iscsiSessions.Store(2)
	s.SetGuestSource("nvme", func() int { return int(nvmeHosts.Load()) })
	s.SetGuestSource("iscsi", func() int { return int(iscsiSessions.Load()) })
	code, body := getGuests(t, addr, "v1")
	if code != http.StatusOK || body.VolumeID != "v1" || body.Frontends["nvme"] != 1 || body.Frontends["iscsi"] != 2 || body.Connected != 3 {
		t.Fatalf("two frontends: %d %+v; want nvme 1, iscsi 2, connected 3", code, body)
	}
	nvmeHosts.Store(0)
	iscsiSessions.Store(0)
	if _, body := getGuests(t, addr, "v1"); body.Connected != 0 || len(body.Frontends) != 2 {
		t.Fatalf("all disconnected: %+v; want both frontends at 0 (read now, not cached)", body)
	}
	if code, _ := getGuests(t, addr, "v2"); code != http.StatusNotFound {
		t.Fatalf("another volume: %d; want 404", code)
	}
	if code, _ := getGuests(t, addr, ""); code != http.StatusBadRequest {
		t.Fatalf("no volume: %d; want 400", code)
	}
}
