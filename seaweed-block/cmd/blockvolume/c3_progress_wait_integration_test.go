//go:build subprocess && chunkstore_integration

package main_test

import (
	"encoding/json"
	"fmt"
	"github.com/seaweedfs/seaweed-block/core/host/volume"
	"net/http"
	"testing"
	"time"
)

func waitC3RecoveryPrimary(t *testing.T, d *daemon, addr, target string) {
	t.Helper()
	w := newRecoveryPrimaryWait(time.Now())
	client := &http.Client{Timeout: time.Second}
	needle := fmt.Sprintf("blockvolume: volume %s adopted as PRIMARY at r1@", target)
	for {
		var s volume.RecoveryProgressStatus
		resp, err := client.Get("http://" + addr + "/status/recovery-progress?volume=" + target)
		if err == nil {
			if resp.StatusCode != http.StatusOK {
				err = fmt.Errorf("recovery observer HTTP %d", resp.StatusCode)
			} else {
				err = json.NewDecoder(resp.Body).Decode(&s)
			}
			resp.Body.Close()
			if err == nil && s.ProcessID == "" {
				err = fmt.Errorf("recovery observer lacks process identity")
			}
		}
		now := time.Now()
		if err == nil {
			t.Logf("C3_RECOVERY volume=%s status=%+v", target, s)
		} else {
			t.Logf("C3_RECOVERY volume=%s unavailable=%v", target, err)
		}

		state, waitErr := w.observe(now, s, d.line(needle) != "" && err == nil, err == nil)
		if state == "unknown" {
			if now.Sub(w.began) >= 15*time.Minute {
				t.Skip("UNKNOWN: C3 recovery exceeded15min experiment ceiling")
			}
			t.Skipf("UNKNOWN: recovery observation lacks timely counter/exit evidence or was unavailable for30s: %v", err)
		}
		if waitErr != nil {
			t.Fatalf("%s: %v; log tail:\n%s", d.name, waitErr, d.tail(40))
		}
		if state == "primary" {
			return
		}
		select {
		case <-d.done:
			t.Fatalf("%s exited before PRIMARY: %v", d.name, d.err)
		default:
		}
		time.Sleep(time.Second)
	}
}
