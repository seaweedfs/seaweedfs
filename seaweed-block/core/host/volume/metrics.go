package volume

import (
	"net/http"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/promtext"
)

// handleMetrics answers GET /metrics with the numbers of this process's one
// volume, in the text format of Prometheus. A volume parameter is not needed; one
// that names another volume is refused. The numbers are atomic counters: a
// scrape waits for no lock that a slow disk or a slow replica can hold.
func (s *StatusServer) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if !s.observerAllowed(w, r) {
		return
	}
	id := s.view.Projection().VolumeID
	if asked := r.URL.Query().Get("volume"); asked != "" && asked != id {
		http.NotFound(w, r)
		return
	}
	s.mu.Lock()
	src := s.durableSource
	s.mu.Unlock()
	var m promtext.Writer
	if p, ok := src.(interface {
		Backend(string) *durable.StorageBackend
	}); ok {
		if b := p.Backend(id); b != nil {
			writeIOMetrics(&m, id, b.IOStatus())
		}
	}
	if st, ok := walHoldStatus(src, id); ok {
		writeWALHoldMetrics(&m, id, st)
	}
	w.Header().Set("Content-Type", promtext.ContentType)
	_, _ = w.Write(m.Bytes())
}

// observerAllowed is the access rule of the routes that only read numbers.
func (s *StatusServer) observerAllowed(w http.ResponseWriter, r *http.Request) bool {
	if r.Method != http.MethodGet {
		http.Error(w, "metrics requires GET", http.StatusMethodNotAllowed)
		return false
	}
	if !s.externalAccessAllowed() && !isLoopbackRemote(r.RemoteAddr) {
		http.Error(w, "metrics restricted to loopback", http.StatusForbidden)
		return false
	}
	return true
}

func writeIOMetrics(m *promtext.Writer, id string, io durable.IOStatus) {
	type op struct {
		name string
		durable.IOOpStatus
	}
	ops := []op{{"read", io.Read}, {"write", io.Write}, {"flush", io.Flush}}
	if io.Discard != nil {
		ops = append(ops, op{"discard", *io.Discard})
	}
	const seconds, bytes, errors, now = "swblock_io_duration_seconds", "swblock_io_bytes_total", "swblock_io_errors_total", "swblock_io_in_progress"
	m.Metric(seconds, promtext.Histogram, "How long the requests of the hosts took, of those that succeeded.")
	for _, o := range ops {
		m.Latency(seconds, o.Latency, "volume", id, "op", o.name)
	}
	m.Metric(bytes, promtext.Counter, "Bytes that the hosts read and wrote.")
	for _, o := range ops[:2] {
		m.Value(bytes, float64(o.Bytes), "volume", id, "op", o.name)
	}
	m.Metric(errors, promtext.Counter, "Requests that ended in an error. retryable: the host repeats it, or takes it to another path; permanent: the guest sees it. Through ublk and NVMe/RDMA the guest sees both.")
	for _, o := range ops {
		m.Value(errors, float64(o.Retryable), "volume", id, "op", o.name, "class", "retryable")
		m.Value(errors, float64(o.Permanent), "volume", id, "op", o.name, "class", "permanent")
	}
	m.Metric(now, promtext.Gauge, "Requests that have not ended yet.")
	for _, o := range ops {
		m.Value(now, float64(o.InProgress), "volume", id, "op", o.name)
	}
}

func writeWALHoldMetrics(m *promtext.Writer, id string, st storage.WALHoldStatus) {
	m.Metric("swblock_wal_reclaim_degraded", promtext.Gauge, "1 after a write gave up waiting for log space, until some is freed.")
	m.Flag("swblock_wal_reclaim_degraded", st.Degraded, "volume", id)
	for _, v := range []struct {
		name, kind, help string
		value            float64
	}{
		{"swblock_wal_reclaimed_bytes_total", promtext.Counter, "Log bytes freed for new writes.", float64(st.ReclaimedBytes)},
		{"swblock_wal_extent_bytes_total", promtext.Counter, "Bytes copied from the log to the data area.", float64(st.ExtentBytes)},
		{"swblock_wal_hold_active", promtext.Gauge, "Writes that wait for log space now.", float64(st.ActiveWaiters)},
		{"swblock_wal_hold_commands_total", promtext.Counter, "Writes that had to wait for log space.", float64(st.Commands)},
		{"swblock_wal_reclaim_stalled_total", promtext.Counter, "Writes given up because no log space was freed for five seconds.", float64(st.StallAnswers)},
		{"swblock_wal_hold_cap_total", promtext.Counter, "Writes given up at the limit of their wait.", float64(st.CapAnswers)},
		{"swblock_wal_hold_wait_nanoseconds_total", promtext.Counter, "Time that writes have waited for log space.", float64(st.WaitNanos)},
	} {
		m.Metric(v.name, v.kind, v.help)
		m.Value(v.name, v.value, "volume", id)
	}
}
