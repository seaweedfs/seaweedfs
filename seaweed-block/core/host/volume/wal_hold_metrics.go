package volume

import (
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// This read-only route shares the status listener's access policy. There are
// no per-request or per-LBA labels; counters are scoped to a volume's open.
func (s *StatusServer) handleWALHoldMetrics(w http.ResponseWriter, r *http.Request) {
	s.serveWALHold(w, r, true)
}
func (s *StatusServer) handleWALHoldStatus(w http.ResponseWriter, r *http.Request) {
	s.serveWALHold(w, r, false)
}
func (s *StatusServer) serveWALHold(w http.ResponseWriter, r *http.Request, metrics bool) {
	if r.Method != http.MethodGet {
		http.Error(w, "metrics requires GET", http.StatusMethodNotAllowed)
		return
	}
	if !s.externalAccessAllowed() && !isLoopbackRemote(r.RemoteAddr) {
		http.Error(w, "metrics restricted to loopback", http.StatusForbidden)
		return
	}
	id := r.URL.Query().Get("volume")
	if id == "" {
		http.Error(w, "missing volume", http.StatusBadRequest)
		return
	}
	p := s.authorityProjection()
	if id != p.VolumeID {
		http.NotFound(w, r)
		return
	}
	s.mu.Lock()
	src := s.durableSource
	s.mu.Unlock()
	reporter, ok := src.(interface {
		WALHoldStatuses() map[string]storage.WALHoldStatus
	})
	if !ok {
		http.NotFound(w, r)
		return
	}
	st, ok := reporter.WALHoldStatuses()[id]
	if !ok {
		http.NotFound(w, r)
		return
	}
	if !metrics {
		processID := ""
		if host, ok := s.view.probe.(*Host); ok && host != nil {
			processID = host.incarnation
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(struct {
			ProcessID string
			VolumeID  string
			WALHold   storage.WALHoldStatus
		}{processID, id, st})
		return
	}
	degraded := 0
	if st.Degraded {
		degraded = 1
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	fmt.Fprintf(w, "swblock_wal_reclaim_degraded{volume=%q} %d\n", id, degraded)
	fmt.Fprintf(w, "swblock_wal_reclaimed_bytes_total{volume=%q} %d\n", id, st.ReclaimedBytes)
	fmt.Fprintf(w, "swblock_wal_extent_bytes_total{volume=%q} %d\n", id, st.ExtentBytes)
	fmt.Fprintf(w, "swblock_wal_hold_active{volume=%q} %d\n", id, st.ActiveWaiters)
	fmt.Fprintf(w, "swblock_wal_hold_commands_total{volume=%q} %d\n", id, st.Commands)
	fmt.Fprintf(w, "swblock_wal_reclaim_stalled_total{volume=%q} %d\n", id, st.StallAnswers)
	fmt.Fprintf(w, "swblock_wal_hold_cap_total{volume=%q} %d\n", id, st.CapAnswers)
	fmt.Fprintf(w, "swblock_wal_hold_wait_nanoseconds_total{volume=%q} %d\n", id, st.WaitNanos)
}
