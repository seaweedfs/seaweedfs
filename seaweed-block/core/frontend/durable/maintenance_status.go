package durable

import (
	"context"
	"strings"
	"sync"
	"time"
)

// MaintenanceStatus is process-local observation of the holder's maintenance loop.
type MaintenanceStatus struct {
	PassesOK       int64                  `json:"passesOk"`           // completed passes since this holder process started
	InProgress     bool                   `json:"inProgress"`         // a maintenance callback is running
	CurrentStartNs int64                  `json:"currentStartNs"`     // unix ns start of the running pass; zero when idle
	LastPass       *MaintenancePassStatus `json:"lastPass,omitempty"` // absent until a pass ends
}

// MaintenancePassStatus describes the last completed or failed pass.
type MaintenancePassStatus struct {
	AtNs    int64  `json:"atNs"`    // unix ns when the pass ended
	Planned int64  `json:"planned"` // chunk objects considered for removal
	Removed int64  `json:"removed"` // chunk objects removed
	Error   string `json:"error"`   // one-line error; empty when completed
	HeadGen uint64 `json:"headGen"` // observed cleaning HEAD generation; diagnostic only
}

type maintenanceSlot struct {
	mu     sync.Mutex
	s      MaintenanceStatus
	result MaintenancePassStatus
}
type maintenanceContextKey struct{}

// ReportMaintenance supplies counts from the existing cleaning callback. It does
// not read or write storage, and cannot affect the pass's safety decisions.
func ReportMaintenance(ctx context.Context, planned, removed int64, headGen uint64) {
	slot, _ := ctx.Value(maintenanceContextKey{}).(*maintenanceSlot)
	if slot == nil {
		return
	}
	slot.mu.Lock()
	defer slot.mu.Unlock()
	slot.result.Planned, slot.result.Removed, slot.result.HeadGen = planned, removed, headGen
}
func (m *maintenanceSlot) begin() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.s.InProgress, m.s.CurrentStartNs = true, time.Now().UnixNano()
	m.result = MaintenancePassStatus{}
}
func (m *maintenanceSlot) end(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.result.AtNs = time.Now().UnixNano()
	if err != nil {
		m.result.Error = strings.Join(strings.Fields(err.Error()), " ")
	} else {
		m.s.PassesOK++
	}
	last := m.result
	m.s.LastPass, m.s.InProgress, m.s.CurrentStartNs = &last, false, 0
}
func (m *maintenanceSlot) status() MaintenanceStatus {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := m.s
	if out.LastPass != nil {
		last := *out.LastPass
		out.LastPass = &last
	}
	return out
}
