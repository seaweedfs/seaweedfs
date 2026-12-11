package durable

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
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
	Processed       int64                           `json:"processed"`            // strict completed-work cursor advances in this pass
	ErrorCode       string                          `json:"errorCode,omitempty"`  // no_progress when the inactivity window ends
	SkipReason      layout.ListRetirementSkipReason `json:"skipReason,omitempty"` // conservative list-page retirement skip; never changes serving or the pass outcome
	AtNs            int64                           `json:"atNs"`                 // unix ns when the pass ended
	Planned         int64                           `json:"planned"`              // all objects considered for removal
	Removed         int64                           `json:"removed"`              // all objects removed
	PlannedChunks   int64                           `json:"plannedChunks"`        // chunk objects considered for removal
	PlannedRoots    int64                           `json:"plannedRoots"`         // root objects considered for removal
	PlannedSegments int64                           `json:"plannedSegments"`      // segment objects considered for removal
	PlannedLists    int64                           `json:"plannedLists"`         // immutable list pages considered for removal
	RemovedChunks   int64                           `json:"removedChunks"`        // chunk objects removed
	RemovedRoots    int64                           `json:"removedRoots"`         // root objects removed
	RemovedSegments int64                           `json:"removedSegments"`      // segment objects removed
	RemovedLists    int64                           `json:"removedLists"`         // immutable list pages removed
	Error           string                          `json:"error"`                // one-line callback error; empty when the callback completed
	HeadGenError    string                          `json:"headGenError"`         // diagnostic HEAD read error; empty when read
	HeadGen         uint64                          `json:"headGen"`              // observed cleaning HEAD generation; diagnostic only
}

type maintenanceSlot struct {
	mu     sync.Mutex
	s      MaintenanceStatus
	result MaintenancePassStatus
}
type maintenanceContextKey struct{}

// ReportMaintenance supplies counts from the existing cleaning callback. It does
// not read or write storage, and cannot affect the pass's safety decisions.
func ReportMaintenance(ctx context.Context, result MaintenancePassStatus) {
	slot, _ := ctx.Value(maintenanceContextKey{}).(*maintenanceSlot)
	if slot == nil {
		return
	}
	slot.mu.Lock()
	defer slot.mu.Unlock()
	result.Processed = slot.result.Processed
	slot.result = result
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
		m.result.Error = err.Error()
		if errors.Is(err, ErrMaintenanceNoProgress) {
			m.result.ErrorCode = "no_progress"
		}
	} else {
		m.s.PassesOK++
	}
	m.result.Error = strings.Join(strings.Fields(m.result.Error), " ")
	m.result.HeadGenError = strings.Join(strings.Fields(m.result.HeadGenError), " ")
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
