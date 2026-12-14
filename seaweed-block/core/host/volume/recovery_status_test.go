package volume

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

func TestRecoveryStatusReportsOnlyCompletedFrontiers(t *testing.T) {
	h, clk := watchdogHost(t, 30*time.Second)
	h.applyFixtureFact(selfPrimaryFact(1))
	h.ReportRecoveryProgress(storage.RecoveryReplay, 7)
	clk.advance(time.Second)
	h.ReportRecoveryProgress(storage.RecoveryFence, 4<<20)
	s := NewStatusServer(NewAdapterProjectionView(stubProjector{}, "v1", "r1", h))
	addr, err := s.Start("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background())
	read := func() map[string]any {
		t.Helper()
		res, err := http.Get("http://" + addr + "/status/recovery-progress?volume=v1")
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		if res.StatusCode != 200 {
			t.Fatalf("status %d", res.StatusCode)
		}
		var got map[string]any
		if err := json.NewDecoder(res.Body).Decode(&got); err != nil {
			t.Fatal(err)
		}
		return got
	}
	first := read()
	if first["FenceBytes"] != float64(4<<20) || first["ReplayRecords"] != float64(7) || first["ProcessID"] == "" {
		t.Fatalf("frontiers: %v", first)
	}
	clk.advance(10 * time.Second)
	h.ReportRecoveryProgress(storage.RecoveryFence, 4<<20)
	again := read()
	if again["LastProgress"] != first["LastProgress"] {
		t.Fatalf("repeat renewed: %v -> %v", first, again)
	}
	clk.advance(time.Second)
	h.ReportRecoveryProgress(storage.RecoveryAttach, 1)
	if read()["CounterProgressAt"] != first["CounterProgressAt"] {
		t.Fatal("phase-only report changed counter timestamp")
	}
	h.ReportAuthorityWait(true)
	if read()["AwaitingAuthority"] != true {
		t.Fatal("missing authority pause")
	}
	h.ReportAuthorityWait(false)
	clk.advance(31 * time.Second)
	if h.UnhealthyReason() != UnhealthyRecoveryStalled {
		t.Fatal("control did not stall")
	}
	if read()["Stalled"] != true {
		t.Fatal("missing stalled latch")
	}
}
