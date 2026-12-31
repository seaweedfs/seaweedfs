package volume

import (
	"encoding/json"
	"net/http"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// This read-only route shares the status listener's access policy. The
// counters are scoped to a volume's open.
func (s *StatusServer) handleWALHoldStatus(w http.ResponseWriter, r *http.Request) {
	if !s.observerAllowed(w, r) {
		return
	}
	id := r.URL.Query().Get("volume")
	if id == "" {
		http.Error(w, "missing volume", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	src := s.durableSource
	s.mu.Unlock()
	st, ok := walHoldStatus(src, id)
	if id != s.view.Projection().VolumeID || !ok {
		http.NotFound(w, r)
		return
	}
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
}

// walHoldStatus is false while the volume is not open.
func walHoldStatus(src durableStatusSource, id string) (st storage.WALHoldStatus, ok bool) {
	if p, reports := src.(interface {
		WALHoldStatuses() map[string]storage.WALHoldStatus
	}); reports {
		st, ok = p.WALHoldStatuses()[id]
	}
	return st, ok
}
