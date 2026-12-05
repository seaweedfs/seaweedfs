package authority

import (
	"fmt"
	"sort"
	"sync/atomic"
	"time"
)

// FormatReadProof is an in-memory report captured before entering grant locks.
// Revision changes whenever a reporting process or its read level changes.
// Reading it under the grant locks is atomic and never waits on another lock.
type FormatReadProof struct {
	Server, Process, Replica string
	Epoch                    uint64
	Reads                    uint32
	Reported                 bool
	Revision                 *atomic.Uint64
	Version                  uint64
}

func (r FormatReadProof) current(replica string, epoch uint64, incarnation string) bool {
	return r.Reported && r.Reads >= 1 && r.Replica == replica && r.Epoch == epoch &&
		r.Revision != nil && r.Revision.Load() == r.Version &&
		(incarnation == "" || r.Process == incarnation)
}

// FormatServingBlocker names a possibly-serving process without a proven report.
type FormatServingBlocker struct{ Volume, Server, Detail string }

// RequireFormatReadProofs enables the master's report gate before serving.
func (p *Publisher) RequireFormatReadProofs() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.leaseMu.Lock()
	defer p.leaseMu.Unlock()
	p.requireFormatReadProofs = true
}

// BeginFormatFinalize atomically checks possible live leases and closes the
// level-0 grant path. No I/O or caller callback runs under these locks.
// The caller serializes placement/owner changes with this memory step, then
// admits new work at the target level while the durable write runs.
func (p *Publisher) BeginFormatFinalize(proofs map[string]FormatReadProof, otherGuardsPassed bool) []FormatServingBlocker {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.leaseMu.Lock()
	defer p.leaseMu.Unlock()
	now := p.workspaceNow()
	var blocked []FormatServingBlocker
	for volume, lv := range p.leaseViews {
		if !lv.d.bound || !lv.d.leasePresent || (lv.d.revoking && lv.d.ackRecorded) {
			continue
		}
		skew := time.Duration(lv.d.maxSkewNS)
		until := lv.deadline.Add(skew)
		if p.formatLevel == 0 {
			if horizon := time.Unix(0, lv.d.horizon).Add(skew); horizon.After(until) {
				until = horizon
			}
		}
		if !lv.d.uncertain && !now.Before(until) {
			continue
		}
		proof := proofs[volume]
		_, line, ok := p.workspaceLineLocked(volume)
		if ok && (lv.d.issuedHost == "" || proof.Server == lv.d.issuedHost) && proof.current(lv.d.replica, lv.d.epoch, line.info.Incarnation) {
			continue
		}
		server := proof.Server
		if lv.d.issuedHost != "" {
			server = lv.d.issuedHost
		}
		if server == "" {
			server = "unknown"
		}
		detail := fmt.Sprintf("volume %s: serving process has not reported reading level 1", volume)
		if proof.Process != "" {
			detail += fmt.Sprintf(" (process %s reads level %d)", proof.Process, proof.Reads)
		}
		blocked = append(blocked, FormatServingBlocker{volume, server, detail})
	}
	sort.Slice(blocked, func(i, j int) bool {
		if blocked[i].Server == blocked[j].Server {
			return blocked[i].Volume < blocked[j].Volume
		}
		return blocked[i].Server < blocked[j].Server
	})
	if len(blocked) == 0 && otherGuardsPassed {
		p.formatFinalizing = true
		p.requireFormatReadProofs = true
	}
	return blocked
}

// CancelFormatFinalize reopens the level-0 grant path after a failed durable raise.
func (p *Publisher) CancelFormatFinalize() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.leaseMu.Lock()
	defer p.leaseMu.Unlock()
	p.formatFinalizing = false
}

// Caller holds mu or leaseMu; proof validation reads atomics only.
func (p *Publisher) formatReadProofError(proof FormatReadProof, replica string, epoch uint64, incarnation string) error {
	if !p.requireFormatReadProofs || (p.formatLevel == 0 && !p.formatFinalizing) {
		return nil
	}
	if !proof.current(replica, epoch, incarnation) {
		return fmt.Errorf("workspace lease: node %q's process must report reading format level 1 before a grant or lease extension (binary_too_old or no current report)", proof.Server)
	}
	return nil
}

// SetFormatGrantProofSource installs the master's in-memory report projection.
// Configure before serving. The source runs before mu/leaseMu, never under them.
func (p *Publisher) SetFormatGrantProofSource(source func(AssignmentAsk, string) FormatReadProof) {
	p.formatGrantProofSource = source
}
