package volume

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
)

func TestDurableStatusCounterProcessIdentityComesFromTheLiveHost(t *testing.T) {
	read := func(host *Host) string {
		t.Helper()
		s := NewStatusServer(NewAdapterProjectionView(stubProjector{}, "v1", "r1", host))
		s.SetDurableStatusSource(stubDurableStatusSource{vols: []durable.VolumeStatus{{VolumeID: "v1", HeadWrites: map[layout.HeadWriteCause]uint64{}, UnknownOutcome: map[layout.HeadWriteCause]uint64{}}}})
		addr, err := s.Start("127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close(context.Background())
		var identity string
		for n := 0; n < 2; n++ {
			resp, err := http.Get("http://" + addr + "/status/durable?volume=v1")
			if err != nil {
				t.Fatal(err)
			}
			var body struct {
				ProcessID string
				Volumes   []map[string]json.RawMessage
			}
			err = json.NewDecoder(resp.Body).Decode(&body)
			resp.Body.Close()
			if err != nil {
				t.Fatal(err)
			}
			if body.ProcessID == "" || body.ProcessID != host.incarnation {
				t.Fatalf("missing or invented process identity %q", body.ProcessID)
			}
			if n > 0 && body.ProcessID != identity {
				t.Fatal("identity changed between observations of same host")
			}
			identity = body.ProcessID
			for _, name := range []string{"HeadWrites", "UnknownOutcome"} {
				if string(body.Volumes[0][name]) != "{}" {
					t.Fatalf("zero supported counter map %s must be present: %s", name, body.Volumes[0][name])
				}
			}
		}
		return identity
	}
	first := read(&Host{incarnation: newIncarnation()})
	second := read(&Host{incarnation: newIncarnation()})
	if first == second {
		t.Fatal("restarted host reused process identity")
	}
}
