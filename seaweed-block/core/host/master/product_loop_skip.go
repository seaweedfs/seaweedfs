package master

import (
	"reflect"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweed-block/core/lifecycle"
)

// productLoopShadowCheck makes a tick that would skip run its full placement
// pass anyway and report through productLoopShadowViolation any difference a
// skip would have hidden. Tests only; production never sets it.
var (
	productLoopShadowCheck     atomic.Bool
	productLoopShadowViolation atomic.Pointer[func(string)]
)

// productLoopInputs is every input of the placement pass (reconcile, ready
// placements, verify, the RF1 ask loop) as change counts and values: two
// equal values read the same inputs, but for time, which the deadlines cover.
type productLoopInputs struct {
	volumes, deletions, bindings, placements, nodes uint64
	observations, lines, reads, noWork, journal     uint64
	admissionLevel, formatLevel                     uint32
}

// productLoopSkip is the last full no-op tick's view (workspaceMu held).
type productLoopSkip struct {
	valid bool // the last full tick changed nothing and asked nothing
	key   productLoopInputs
	// placements and verified are that tick's ready placements and their
	// verification, which the gate and the post-probe check read.
	placements []lifecycle.PlacementIntent
	verified   []lifecycle.VerifiedPlacement
	// readServers are the servers whose format reads that tick's reconcile
	// consulted: only their entries' pruning can change its outcome by time.
	readServers []string
	lastFull    time.Time
}

// productLoopInputsNow reads the inputs' counts; ok is false when one of them
// cannot be counted (the tick then never skips).
func (h *Host) productLoopInputsNow(stores *LifecycleStores) (productLoopInputs, bool) {
	if h.obs == nil || stores.Volumes == nil || stores.Nodes == nil || stores.Placements == nil {
		return productLoopInputs{}, false
	}
	bindings, ok := stores.WorkspaceBindings.(interface{ Revision() uint64 })
	if !ok {
		return productLoopInputs{}, false
	}
	in := productLoopInputs{
		volumes:        stores.Volumes.Revision(),
		bindings:       bindings.Revision(),
		placements:     stores.Placements.Revision(),
		nodes:          stores.Nodes.Revision(),
		observations:   h.obs.Store().ChangeCount(),
		lines:          h.Publisher().StateRevision(),
		noWork:         h.noWorkChanges.Load(),
		admissionLevel: h.admissionFormatLevel(),
		formatLevel:    h.formatLevel(),
	}
	if stores.Deletions != nil {
		in.deletions = stores.Deletions.Revision()
	}
	if h.reads != nil {
		in.reads = h.reads.changeCount()
	}
	if h.journal != nil {
		in.journal = h.journal.changeCount()
	}
	return in, true
}

// productLoopFullEvery is the longest a skip lasts: a full tick runs at
// least this often, so an input nothing counts is acted on within it.
func (h *Host) productLoopFullEvery() time.Duration {
	return h.cfg.Freshness.EffectiveFreshnessWindow() / 4
}

// productLoopSkipNow reports whether this tick may reuse the last full
// no-op tick's placement pass: the same counted inputs, inside the safety
// bound, and before the earliest time an input changes by time alone.
func (h *Host) productLoopSkipNow(in productLoopInputs, ok bool, now time.Time) bool {
	s := &h.loopSkip
	if !ok || !s.valid || in != s.key || now.Sub(s.lastFull) >= h.productLoopFullEvery() {
		return false
	}
	// Read at each decision: a heartbeat moves both deadlines without a count.
	if d := h.obs.Store().NextDeadline(); !d.IsZero() && !now.Before(d) {
		return false
	}
	if h.reads != nil && len(s.readServers) > 0 {
		if d := h.reads.nextPrune(h.servedBy, s.readServers); !d.IsZero() && !now.Before(d) {
			return false
		}
	}
	return true
}

// consultedReadServers lists the servers whose format reads reconcile
// consults for these inputs: at a nonzero admission level, each node some
// ready volume is not placed on (newWorkRefused). None at level 0.
func (h *Host) consultedReadServers(stores *LifecycleStores, nodes []lifecycle.NodeRegistration) []string {
	if h.admissionFormatLevel() == 0 {
		return nil
	}
	seen := map[string]bool{}
	var out []string
	for _, v := range h.readyVolumeRecords(stores.liveVolumes()) {
		placed := map[string]bool{}
		if p, ok := stores.Placements.GetPlacement(v.Spec.VolumeID); ok {
			for _, slot := range p.Slots {
				placed[slot.ServerID] = true
			}
		}
		for _, n := range nodes {
			if !placed[n.ServerID] && !seen[n.ServerID] {
				seen[n.ServerID] = true
				out = append(out, n.ServerID)
			}
		}
		if len(out) == len(nodes) {
			break
		}
	}
	return out
}

// shadowCompare reports, in a test build with the shadow check on, a full
// tick that a skip would have hidden: it changed an input, asked anything,
// left a placement unverified, or verified differently from the cache.
func (h *Host) shadowCompare(start, end productLoopInputs, res LifecycleProductTickResult, verified []lifecycle.VerifiedPlacement) {
	report := productLoopShadowViolation.Load()
	if report == nil {
		return
	}
	// Placements are the one input the pass writes (reconcile); any other
	// input changing meanwhile came from outside, and the comparison is void.
	others := end
	others.placements = start.placements
	if others != start {
		return
	}
	switch {
	case start.placements != end.placements:
		(*report)("a skipped tick would have hidden a reconciled placement")
	case res.PublishedAsks != 0:
		(*report)("a skipped tick would have hidden a published ask")
	case res.SkippedUnverified != 0:
		(*report)("a skipped tick would have hidden an unverified placement")
	case !reflect.DeepEqual(verified, h.loopSkip.verified):
		(*report)("a skipped tick would have reused a different verified set")
	}
}
