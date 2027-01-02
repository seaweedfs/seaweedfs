package master

import (
	"errors"
	"fmt"
	"hash/maphash"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	"github.com/seaweedfs/seaweed-block/core/ops"
)

// LifecycleProductTickResult summarizes one explicit product-loop tick.
type LifecycleProductTickResult struct {
	ReconciledVolumes  int
	VerifiedPlacements int
	PublishedAsks      int
	SkippedCurrent     int
	SkippedUnverified  int
	PromotionProbes    int
	PromotionBlocked   int
}

type PromotionCandidateEvidence struct {
	ReplicaID string
	Ready     bool
	// AwaitingReplicaStoresEpoch: the primary answered not ready only because
	// its assignment at this epoch still awaits replica stores (its own
	// report); 0: not awaiting.
	AwaitingReplicaStoresEpoch uint64
	DurableLSN                 uint64
	ProbeAddr                  string
	// LastDataEpoch and LastDataFirstLSN are the candidate's epoch-table row
	// at DurableLSN (zero: no table, or no row): the promotion line carries
	// them, and the target adopts only if its own row at that LSN is the same.
	LastDataEpoch    uint64
	LastDataFirstLSN uint64
	// TableInvalid: a recovery left the candidate's table without a known
	// history; such a candidate is never Ready (never a promotion survivor).
	TableInvalid bool
	// TableValid: the candidate's evidence was read, on a present and valid
	// epoch table. Only such an answer is evidence: one whose table is
	// absent or could not be read says nothing about its end.
	TableValid bool
	// StoreID is the candidate's probed store (its superblock UUID). A
	// candidate is Ready only when it equals the store the volume's primary
	// last attested for it (Host.AttestedStore): a replaced store, or one
	// never attested, is not a survivor.
	StoreID storage.StoreID
	// Floor is the candidate's durable epoch floor when it answered; in a
	// fencing round it is counted only at the round's FencedEpoch.
	Floor uint64
	// AckProfile is the replica's own ack profile as it answered (empty: it
	// did not say).
	AckProfile string
}

type PromotionProbeResult struct {
	// FencedEpoch: this is a fencing round's result at that epoch (0: a plain
	// probe).
	FencedEpoch uint64
	AckProfile  string
	// ProfileMismatch names the answers of this round whose ack profile is
	// missing or differs from AckProfile, or says AckProfile is unknown;
	// empty when every answer runs AckProfile. The gates hold on it.
	ProfileMismatch string
	SyncAckLSN      uint64
	// SyncAckKnown reports that SyncAckLSN is a known required
	// acknowledgement frontier, which may be zero. A nonzero SyncAckLSN
	// is always a known frontier; a zero SyncAckLSN without SyncAckKnown
	// is unknown and is never read as "nothing was acknowledged".
	SyncAckKnown bool
	CurrentKnown bool
	Current      PromotionCandidateEvidence
	Candidates   []PromotionCandidateEvidence
}

type PromotionEvidenceProvider interface {
	ProbePromotionCandidates(volumeID string, current authority.AuthorityBasis, candidates []authority.ReplicaCandidate) (PromotionProbeResult, error)
	// FencePromotionCandidates runs the fencing round of a decision to
	// replace the primary of line current: survivors (ready in the plain
	// round, with their probed store) make current.Epoch+1 their durable
	// floor, then answer. The result's FencedEpoch is current.Epoch+1.
	FencePromotionCandidates(volumeID string, current authority.AuthorityBasis, survivors []PromotionCandidateEvidence) (PromotionProbeResult, error)
}

func (h *Host) SetPromotionEvidenceProvider(p PromotionEvidenceProvider) {
	h.promotionMu.Lock()
	defer h.promotionMu.Unlock()
	h.promotionProber = p
}

// RunLifecycleProductTick drives the first G9G product loop:
// lifecycle facts -> verified placement -> AssignmentAsk -> controller
// directive queue. It never calls Publisher.apply; Publisher remains the only
// authority minter through its normal Run loop.
func (h *Host) RunLifecycleProductTick() (LifecycleProductTickResult, error) {
	h.workspaceMu.Lock()
	stores := h.Lifecycle()
	if stores == nil {
		h.workspaceMu.Unlock()
		return LifecycleProductTickResult{}, nil
	}
	// A tick whose counted inputs equal the last full no-op tick's, inside the
	// safety bound and before any input's deadline, reuses that tick's
	// placement pass: it would reconcile nothing, verify the same and ask
	// nothing. The gate below runs on every tick either way.
	now := h.productLoopNow()
	start, countable := h.productLoopInputsNow(stores)
	skip := h.productLoopSkipNow(start, countable, now)
	shadow := skip && productLoopShadowCheck.Load()
	if shadow {
		skip = false
	}
	var result LifecycleProductTickResult
	var placements []lifecycle.PlacementIntent
	var verified []lifecycle.VerifiedPlacement
	reconcileFailed := false
	if skip {
		placements, verified = h.loopSkip.placements, h.loopSkip.verified
	} else {
		nodes := stores.Nodes.ListNodes()
		// New placements never choose a co-located node under strict journal
		// isolation; existing placements still verify against every node.
		reconciled := h.reconcilePlacements(stores, nodes)
		reconcileFailed = reconcileWriteFailed(reconciled)
		h.noteUnplaced(reconciled)
		placements = h.readyPlacements(stores.Placements.ListPlacements())
		h.forgetGateSaid(placements)
		verified = h.verifyPlacements(placements, nodes)
		result = LifecycleProductTickResult{
			ReconciledVolumes:  len(reconciled),
			VerifiedPlacements: len(verified),
		}
		if !shadow {
			h.recordPlacementVerifiedEvents(verified)
		}
	}
	h.workspaceMu.Unlock()
	submitted, probeCount, blockedCount, directAsks, err := h.submitPlacementSnapshots(placements)
	h.workspaceMu.Lock()
	defer h.workspaceMu.Unlock()
	acted := submitted || len(directAsks) > 0
	// Only a full tick that ends here without acting becomes the reuse point.
	h.loopSkip.valid = h.loopSkip.valid && skip && !acted
	if err != nil {
		return result, err
	}
	// A remote probe may have overlapped a placement/move/delete. Never use
	// its captured intent after that local intent has changed.
	if !reflect.DeepEqual(placements, h.readyPlacements(stores.Placements.ListPlacements())) {
		h.loopSkip.valid = false
		return result, nil
	}
	result.PromotionProbes += probeCount
	result.PromotionBlocked += blockedCount
	if skip && !acted {
		if again, _ := h.productLoopInputsNow(stores); again == start {
			return result, nil
		}
	}
	// A skipped tick whose gate acted, or whose inputs moved while the gate
	// ran unlocked, runs the rest in full; so does the next.
	verified = h.verifyPlacements(placements, stores.Nodes.ListNodes())
	if submitted {
		result.PublishedAsks++
	}
	for _, ask := range directAsks {
		if err := stores.WorkspaceBindings.CheckAvailable(lifecycle.WorkspaceBinding{VolumeID: ask.VolumeID, DataAddr: ask.DataAddr, CtrlAddr: ask.CtrlAddr}); err != nil {
			result.SkippedUnverified++
			continue
		}
		// A fenced reassign is minted only at its fenced epoch (a second
		// application is refused there), so it is never "already current":
		// the heal of a failed fencing round names the current replica.
		if ask.Evidence.FencedEpoch == 0 && h.assignmentAskAlreadyCurrent(ask.VolumeID, ask.ReplicaID, ask.DataAddr, ask.CtrlAddr) {
			result.SkippedCurrent++
			continue
		}
		if err := h.ctrl.SubmitAssignmentAsk(ask); err != nil {
			return result, err
		}
		result.PublishedAsks++
	}
	for _, placement := range verified {
		if len(placement.Slots) > 1 {
			continue
		}
		if !placement.Verified {
			result.SkippedUnverified++
			continue
		}
		asks, err := assignmentRequestsFromVerifiedPlacement(placement)
		if err != nil {
			return result, err
		}
		for _, ask := range asks {
			if err := stores.WorkspaceBindings.CheckAvailable(lifecycle.WorkspaceBinding{VolumeID: ask.VolumeID, ServerID: placement.Slots[0].ServerID, DataAddr: ask.DataAddr, CtrlAddr: ask.CtrlAddr}); err != nil {
				result.SkippedUnverified++
				continue
			}
			if h.assignmentAskAlreadyCurrent(ask.VolumeID, ask.ReplicaID, ask.DataAddr, ask.CtrlAddr) {
				refresh, restarted := h.restartedHolderRefresh(ask)
				if !restarted {
					result.SkippedCurrent++
					continue
				}
				ask = refresh
			}
			if err := h.ctrl.SubmitAssignmentAsk(ask); err != nil {
				return result, err
			}
			result.PublishedAsks++
		}
	}
	if skip {
		return result, nil
	}
	end, _ := h.productLoopInputsNow(stores)
	if shadow {
		h.shadowCompare(start, end, result, verified)
	}
	// An unverified placement is no reason to run again: it becomes verified
	// only through a counted input, and a verified one stops being so through
	// a counted input or a deadline; the cached verified set keeps it as is.
	if countable && start == end && !acted && result.PublishedAsks == 0 && !reconcileFailed {
		h.loopSkip = productLoopSkip{valid: true, key: end, placements: placements, verified: verified, pruneAt: h.productLoopPruneAt(end, stores.Nodes.ListNodes()), lastFull: now}
	}
	return result, nil
}

// restartedHolderRefresh: the current line is this RF1 slot's at these
// addresses, but the process reporting the slot there now is not the one
// the line was issued for (a restarted holder, which refuses the dead
// process's line). It returns the endpoint refresh that re-issues the line
// for the reported process, as the topology controller does for a volume of
// its static topology (endpointStale, refreshAsk).
func (h *Host) restartedHolderRefresh(ask authority.AssignmentAsk) (authority.AssignmentAsk, bool) {
	if h.obs == nil {
		return authority.AssignmentAsk{}, false
	}
	// One read decides and conditions the refresh: the line must be this
	// replica's at exactly the addresses the refresh writes, so its
	// expectation can never name a line a move put elsewhere.
	line, ok := h.Publisher().VolumeAuthorityLine(ask.VolumeID)
	if !ok || !line.Assigned || line.ReplicaID != ask.ReplicaID || line.DataAddr != ask.DataAddr || line.CtrlAddr != ask.CtrlAddr {
		return authority.AssignmentAsk{}, false
	}
	slot, ok := h.obs.Store().SlotFactAt(ask.VolumeID, ask.ReplicaID, ask.DataAddr, ask.CtrlAddr)
	if !ok || slot.Incarnation == "" || slot.Incarnation == line.Incarnation {
		return authority.AssignmentAsk{}, false
	}
	return authority.AssignmentAsk{
		VolumeID:    ask.VolumeID,
		ReplicaID:   ask.ReplicaID,
		DataAddr:    ask.DataAddr,
		CtrlAddr:    ask.CtrlAddr,
		Intent:      authority.IntentRefreshEndpoint,
		Incarnation: slot.Incarnation,
		// Conditional on the line read here: a move that lands before the
		// publisher mints is never rewritten back to these addresses.
		ExpectCurrent: &authority.ExpectedLine{ReplicaID: line.ReplicaID, Epoch: line.Epoch, DataAddr: line.DataAddr, CtrlAddr: line.CtrlAddr},
	}, true
}

func (h *Host) submitPlacementSnapshots(placements []lifecycle.PlacementIntent) (bool, int, int, []authority.AssignmentAsk, error) {
	placements = h.readyPlacements(placements)
	captured := placements

	if h.obs == nil || h.ctrl == nil {
		return false, 0, 0, nil, nil
	}
	// Explicit RF1 placements use only the server-and-pair verified direct
	// path below; generic snapshots may select a different same-replica claim.
	legacy := make([]lifecycle.PlacementIntent, 0, len(placements))
	var boundIDs []string
	for _, p := range placements {
		_, bound, err := h.lifecycle.WorkspaceBindings.Get(p.VolumeID)
		if err != nil {
			return false, 0, 0, nil, err
		}
		if !bound {
			legacy = append(legacy, p)
		} else {
			boundIDs = append(boundIDs, p.VolumeID)
		}
	}
	if len(boundIDs) > 0 {
		h.noteGate(gateNoteBound, fmt.Sprintf("volumes with a workspace binding are left out of this gate: %v", boundIDs))
	} else {
		h.noteGate(gateNoteBound, "")
	}
	placements = legacy
	if len(placements) == 0 {
		h.noteGate(gateNoteTick, "gate not run: no ready placement without a workspace binding")
		return false, 0, 0, nil, nil
	}
	topology, ok := acceptedTopologyFromPlacementIntents(placements)
	if !ok {
		h.noteGate(gateNoteTick, fmt.Sprintf("gate not run: the %d placements form no accepted topology", len(placements)))
		return false, 0, 0, nil, nil
	}
	receipts := h.obs.Store().Snapshot()
	build := authority.BuildSnapshot(receipts, topology, h.Publisher())
	h.notePrimaryLosses(receipts, &build.Snapshot)
	h.takeGateReplaces() // only this tick's decisions are reported
	probeCount, blockedCount, directAsks := h.applyPromotionEvidenceGate(&build.Snapshot)
	supported := supportedSnapshotVolumes(build.Snapshot)
	unsupportedProbeCount, unsupportedBlockedCount, unsupportedDirectAsks := h.applyUnsupportedPromotionEvidenceGate(placements, build.Report, supported)
	probeCount += unsupportedProbeCount
	blockedCount += unsupportedBlockedCount
	directAsks = append(directAsks, unsupportedDirectAsks...)
	// Probes above are remote. Only the final local validation and queueing
	// serialize with workspace mutations, so unrelated CLEAN ACKs can proceed.
	h.workspaceMu.Lock()
	defer h.workspaceMu.Unlock()
	if !reflect.DeepEqual(captured, h.lifecycle.Placements.ListPlacements()) {
		h.noteGate(gateNoteTick, "decisions not submitted: the placements changed during the probe")
		h.reportReplaces("not submitted: the placements changed during the probe", nil, nil)
		return false, probeCount, blockedCount, nil, nil
	}
	for _, p := range placements {
		if _, bound, err := h.lifecycle.WorkspaceBindings.Get(p.VolumeID); err != nil {
			h.reportReplaces("not submitted: the workspace bindings could not be read after the probe: "+err.Error(), nil, nil)
			return false, probeCount, blockedCount, nil, err
		} else if bound {
			h.noteGate(gateNoteTick, "decisions not submitted: volume "+p.VolumeID+" got a workspace binding during the probe")
			h.reportReplaces("not submitted: volume "+p.VolumeID+" got a workspace binding during the probe", nil, nil)
			return false, probeCount, blockedCount, nil, nil
		}
	}
	for _, v := range build.Snapshot.Volumes {
		for _, slot := range v.Slots {
			if err := h.lifecycle.WorkspaceBindings.CheckAvailable(lifecycle.WorkspaceBinding{VolumeID: v.VolumeID, DataAddr: slot.DataAddr, CtrlAddr: slot.CtrlAddr}); err != nil {
				h.noteGate(gateNoteTick, fmt.Sprintf("decisions not submitted: volume %s replica %s endpoints are bound elsewhere: %v", v.VolumeID, slot.ReplicaID, err))
				h.reportReplaces(fmt.Sprintf("not submitted: volume %s replica %s endpoints are bound elsewhere", v.VolumeID, slot.ReplicaID), nil, nil)
				return false, probeCount, blockedCount, nil, nil
			}
		}
	}
	h.noteGate(gateNoteTick, "")
	// The outcomes are this submission's own, read under the controller's
	// lock: the background observation host may submit right after it.
	outcomes, err := h.ctrl.SubmitObservedStateOutcomes(build.Snapshot, build.Report)
	h.reportReplaces("", err, outcomes)
	return true, probeCount, blockedCount, directAsks, err
}

// gateReplace is one replace decision of a tick's promotion gate.
type gateReplace struct{ volumeID, decision string }

func (h *Host) noteGateReplace(volumeID, decision string) {
	h.gateNoteMu.Lock()
	h.gateReplaces = append(h.gateReplaces, gateReplace{volumeID, decision})
	h.gateNoteMu.Unlock()
}

func (h *Host) takeGateReplaces() []gateReplace {
	h.gateNoteMu.Lock()
	defer h.gateNoteMu.Unlock()
	out := h.gateReplaces
	h.gateReplaces = nil
	return out
}

// reportReplaces logs what became of each replace decision of this tick:
// not submitted (notSubmitted says why), a failed submit, or what the
// controller did with the volume (an enqueued ask, or why none). A decision
// the controller does not act on is otherwise silent until the volume is
// seen not to fail over.
func (h *Host) reportReplaces(notSubmitted string, submitErr error, outcomes map[string]string) {
	for _, d := range h.takeGateReplaces() {
		outcome := ""
		switch {
		case notSubmitted != "":
			outcome = notSubmitted
		case submitErr != nil:
			outcome = "submit failed: " + submitErr.Error()
		default:
			if o, ok := outcomes[d.volumeID]; ok {
				outcome = "controller: " + o
			} else {
				outcome = "controller: no outcome (the submission did not carry the volume)"
			}
		}
		h.log.Printf("blockmaster: promotion gate volume=%s decision=%s %s", d.volumeID, d.decision, outcome)
	}
}

// gateOutcome is what a promotion gate did for one volume.
type gateOutcome struct {
	probes, blocked int
	asks            []authority.AssignmentAsk
	// server is the primary's server as a report newer than the snapshot
	// shows it (refreshCurrentSlot); nil: the snapshot's stands.
	server *authority.ServerObservation
}

// turnLimit is how long a volume holds up the decisions of the next ones.
// Volumes whose replicas all answer are decided within it, one at a time.
const turnLimit = 20 * time.Millisecond

// decideEach decides volumes 0 to n-1 in turn and returns the outcomes in that
// order. A replica that does not answer makes each round of its volume wait
// probeRoundWait, and a lost server has a replica of many volumes: a volume
// that is not decided within turnLimit passes the turn on and goes on beside
// the next ones, so their waits overlap.
func decideEach(n int, decide func(i int) gateOutcome) []gateOutcome {
	outcomes := make([]gateOutcome, n)
	turn := make(chan struct{}, 1)
	var undecided sync.WaitGroup
	for i := range n {
		turn <- struct{}{}
		undecided.Go(func() {
			pass := sync.OnceFunc(func() { <-turn })
			defer pass()
			defer time.AfterFunc(turnLimit, pass).Stop()
			outcomes[i] = decide(i)
		})
	}
	undecided.Wait()
	return outcomes
}

func sumOutcomes(outcomes []gateOutcome) (probes, blocked int, asks []authority.AssignmentAsk) {
	for _, o := range outcomes {
		probes, blocked, asks = probes+o.probes, blocked+o.blocked, append(asks, o.asks...)
	}
	return probes, blocked, asks
}

func (h *Host) applyPromotionEvidenceGate(snap *authority.ClusterSnapshot) (int, int, []authority.AssignmentAsk) {
	if snap == nil || len(snap.Volumes) == 0 {
		return 0, 0, nil
	}
	serverIndex := map[string]authority.ServerObservation{}
	for _, server := range snap.Servers {
		serverIndex[server.ServerID] = server
	}
	outcomes := decideEach(len(snap.Volumes), func(vi int) (out gateOutcome) {
		vol := &snap.Volumes[vi]
		servers := serverIndex
		h.noteSlotServers(vol.VolumeID, vol.Slots)
		// Every replicated volume (RF2 and RF3) decides a promotion here.
		if len(vol.Slots) < 2 || !vol.Authority.Assigned {
			return out
		}
		currentIdx := replicaIndex(vol.Slots, vol.Authority.ReplicaID)
		if currentIdx < 0 {
			return out
		}
		// Creation is its own phase: no replacement decision of any kind
		// (no reassign, no fencing round, no heal at a higher epoch) for a
		// volume whose master record still awaits its replica stores.
		if why := h.inCreationPhase(vol.VolumeID, vol.Authority, nil); why != "" {
			h.holdCreating(vol, why)
			return out
		}
		// The snapshot is older than this decision, more so after the probe.
		refresh := func() bool {
			server, ok := h.refreshCurrentSlot(vol.VolumeID, &vol.Slots[currentIdx])
			if ok {
				out.server, servers = &server, map[string]authority.ServerObservation{server.ServerID: server}
			}
			return ok
		}
		if vol.Slots[currentIdx].Unheard {
			refresh()
		}
		restarted, process := authority.PrimaryRestarted(vol.Slots[currentIdx], vol.Authority), vol.Slots[currentIdx].Incarnation
		// A restarted primary is continued below instead, as the process and at
		// the addresses it reports.
		heal := func() bool {
			if restarted {
				return false
			}
			ask, ok := h.healAfterFailedFence(vol.VolumeID, vol.Authority)
			if ok {
				out.asks = append(out.asks, ask)
			}
			return ok
		}
		currentAcceptable := candidateAcceptableForPromotionGate(vol.Slots[currentIdx], servers) && h.placementEligible(vol.Slots[currentIdx].ServerID)
		// A fencing round fenced survivors above this line and nothing was
		// published: they refuse the primary at its epoch (and may no longer
		// look ready), so heal before anything else while it is acceptable.
		if pend := h.pendingFence(vol.VolumeID, vol.Authority.Epoch); pend && currentAcceptable && heal() {
			return out
		}
		candidates := make([]authority.ReplicaCandidate, 0, len(vol.Slots)-1)
		readyCandidate := false
		for _, slot := range vol.Slots {
			if slot.ReplicaID != vol.Authority.ReplicaID {
				candidates = append(candidates, slot)
				if candidateAcceptableForPromotionGate(slot, serverIndex) && h.placementEligible(slot.ServerID) {
					readyCandidate = true
				}
			}
		}
		// A recorded loss of the current primary (its own reports silent
		// for the freshness window, on the master's receipt clock) is a
		// replace trigger whatever the slot's flags still say: the tick
		// runs a fencing round or records too-few, never a direct
		// reassignment (that needs the primary's own not-ready answer).
		lost := h.primaryLostAt(vol.VolumeID, vol.Authority.ReplicaID, vol.Authority.Epoch)
		// No fresh report of the primary's slot is not yet a loss: a master
		// that just started or resumed often hears the survivors first.
		if vol.Slots[currentIdx].Unheard && !lost && !h.primaryHeardAt(vol.VolumeID, vol.Authority.ReplicaID, vol.Authority.Epoch) {
			closeCandidates(vol)
			h.log.Printf("blockmaster: promotion gate volume=%s current=%s: no report of its slot yet: kept until it reports, or is silent for the freshness window", vol.VolumeID, vol.Authority.ReplicaID)
			return out
		}
		if currentAcceptable && !lost && !readyCandidate && !restarted {
			return out
		}
		out.probes++
		result, ok := h.probePromotionCandidatesCurrent(vol.VolumeID, vol.Authority, candidates)
		// The same phase by the primary's own answer: its assignment at
		// this line's epoch still awaits the stores (the master's wait may
		// be over while the re-sent assignment has not arrived).
		if why := h.inCreationPhase(vol.VolumeID, vol.Authority, answerOf(result, ok)); why != "" {
			h.holdCreating(vol, why)
			return out
		}
		allowed := promotionAllowedReplicas(result, ok, len(candidates), h.freshPromotionPeers(vol.VolumeID, candidates))
		// Replacing the primary (it is not acceptable, or answered not
		// ready): the decision is read from a fencing round, never from the
		// plain answers, so no write the old primary gets acknowledged after
		// a survivor answered can be missing from the target.
		// A primary in its boot grace is not replaced, so no fencing round
		// cuts it off from its replicas while it starts.
		replaceWanted := !currentAcceptable || (result.CurrentKnown && !result.Current.Ready) || lost
		bootGrace := replaceWanted && !lost && h.primaryBootGraceHoldsNow(vol.VolumeID, vol.Authority.ReplicaID)
		// Read after the grace, which a ready report ends.
		if !currentAcceptable && !lost && !bootGrace && refresh() {
			replaceWanted = result.CurrentKnown && !result.Current.Ready
		}
		// The primary of a new line answers not ready until it has the line and
		// has asked its peers, while the other replicas read ready.
		takingOver := replaceWanted && !bootGrace && h.takingOver(vol.VolumeID, vol.Authority)
		replacing := replaceWanted && !bootGrace && !takingOver
		// decision names, on the gate's line, the branch this tick took, so a
		// volume that keeps a lost primary says why.
		decision := ""
		replaceDecided := false // the gate decided to replace the primary (reported after the submit)
		switch {
		case !replaceWanted:
			decision = "keep_current(" + gateAcceptance(vol.Slots[currentIdx], servers, h.placementEligible(vol.Slots[currentIdx].ServerID)) + ")"
		case bootGrace:
			decision = "keep_current(boot_grace)"
		case takingOver:
			decision = "keep_current(taking_over)"
		}
		// A survivor answering above the line was fenced by a round that
		// published nothing (e.g. before a master restart): heal.
		if ok && !replacing && floorAboveLine(result, vol.Authority.Epoch) {
			heal()
		}
		holdReason, holdWhy := "", ""
		fencedReplace := false
		if replacing && ok {
			holdReason, holdWhy = automaticFailoverHold(result)
		}
		if holdReason != "" {
			decision = "hold(" + holdReason + ")"
			allowed = map[string]bool{}
			h.log.Printf("blockmaster: promotion gate volume=%s current=%s %s: no automatic failover", vol.VolumeID, vol.Authority.ReplicaID, holdWhy)
			h.recordVolumeBlockedEvent(vol.VolumeID, holdReason)
		} else if (len(allowed) > 0 || emptyVolumeSurvivors(result, ok)) && replacing {
			result, allowed = h.fencedDecision(vol.VolumeID, vol.Authority, result, len(candidates))
			fencedReplace = len(allowed) > 0
			replaceDecided = true
			decision = fmt.Sprintf("replace(fenced_at=%d)", vol.Authority.Epoch+1)
			if len(allowed) == 0 {
				decision = "replace(fencing_round_published_nothing)"
				h.noteFencePending(vol.VolumeID, vol.Authority.Epoch+1)
				// The fencing round ended without a publication: survivors may
				// now refuse the primary at e. Continue that primary at e+1 if
				// it answers ready, else the volume waits (visibly).
				if !heal() {
					h.recordVolumeBlockedEvent(vol.VolumeID, ops.ReasonFenceRoundIncomplete)
				}
			}
		}
		if decision == "" && replacing {
			replaceDecided = true
			decision = "replace(no_candidate_to_fence)"
		}
		if replaceDecided {
			h.noteGateReplace(vol.VolumeID, decision)
		}
		said := false
		if ok {
			said = h.logGate(vol.VolumeID, !replacing, result.Candidates, allowed, func(candidates []PromotionCandidateEvidence, allowed map[string]bool) string {
				return fmt.Sprintf("volume=%s current=%s current_known=%t current_ready=%t ack_profile=%s required_lsn=%d candidates=%v allowed=%v primary_lost=%t decision=%s",
					vol.VolumeID, vol.Authority.ReplicaID, result.CurrentKnown, result.Current.Ready, result.AckProfile, result.SyncAckLSN, candidates, allowed, lost, decision)
			})
			if said {
				h.recordPromotionEvaluationEvents(vol.VolumeID, result, allowed)
			}
		} else if line := fmt.Sprintf("volume=%s current=%s probe_unavailable", vol.VolumeID, vol.Authority.ReplicaID); h.gateSaysNew(vol.VolumeID, line) || replacing {
			said = true
			h.log.Printf("blockmaster: promotion gate %s", line)
			h.recordPromotionProbeUnavailableEvent(vol.VolumeID, vol.Authority.ReplicaID)
		}
		enabledCandidate := false
		for si := range vol.Slots {
			slot := &vol.Slots[si]
			if slot.ReplicaID == vol.Authority.ReplicaID {
				continue
			}
			slot.FenceCounted = fencedReplace && slices.ContainsFunc(result.Candidates, func(c PromotionCandidateEvidence) bool {
				return c.ReplicaID == slot.ReplicaID && countsInFence(c, result.FencedEpoch)
			})
			if allowed[slot.ReplicaID] {
				slot.ReadyForPrimary = !takingOver // the controller keeps the primary, too
				slot.PromotionEvidence = promotionEvidenceFor(result, slot.ReplicaID)
				slot.PlannedMoveAllowed = plannedMoveAllowed(result.AckProfile, len(vol.Slots)) == nil
				enabledCandidate = true
			} else {
				slot.ReadyForPrimary = false
				slot.PromotionEvidence = adapter.PrimaryEvidence{}
				slot.PlannedMoveAllowed = false
			}
		}
		// A fenced replacement reaches the controller as a failover,
		// whatever the gate's reason (a recorded loss, or a primary only
		// the gate reads as unacceptable, such as one on a node below the
		// cluster's format level): its slot no longer reads acceptable, so
		// the controller publishes the fenced target with its fenced
		// evidence (the line is minted only at the fenced epoch), never
		// keeping the old line by its own acceptability predicate nor
		// routing the target as a planned rebalance without that epoch.
		if fencedReplace {
			current := &vol.Slots[currentIdx]
			current.Reachable, current.ReadyForPrimary = false, false
		}
		// After the (blocking) probe, judge the current primary from its
		// own fresh heartbeat slot as it is now, not from the snapshot
		// taken before the probe.
		if enabledCandidate && result.CurrentKnown && !result.Current.Ready && h.primaryBootGraceHoldsNow(vol.VolumeID, vol.Authority.ReplicaID) {
			h.log.Printf("blockmaster: promotion gate volume=%s current=%s not ready but in boot grace; no direct reassign", vol.VolumeID, vol.Authority.ReplicaID)
		} else if enabledCandidate && result.CurrentKnown && !result.Current.Ready && !takingOver {
			current := &vol.Slots[currentIdx]
			current.Reachable = false
			current.ReadyForPrimary = false
			if target, ok := chooseAllowedPromotionTarget(*vol, result, allowed); ok {
				h.log.Printf("blockmaster: promotion gate volume=%s direct_reassign=%s current=%s", vol.VolumeID, target.ReplicaID, vol.Authority.ReplicaID)
				out.asks = append(out.asks, authority.AssignmentAsk{
					VolumeID:  vol.VolumeID,
					ReplicaID: target.ReplicaID,
					DataAddr:  target.DataAddr,
					CtrlAddr:  target.CtrlAddr,
					Intent:    authority.IntentReassign,
					Evidence:  promotionEvidenceFor(result, target.ReplicaID),
				})
			}
		}
		// A restarted primary that is not replaced is continued here, at the
		// next epoch: the controller would refresh its line at the epoch it
		// has. When the process reported only after the probe began, the
		// answer may be the old one's: the next tick has its own. Over an
		// epoch table that a recovery left invalid no process has taken the
		// line (that makes the table valid): the controller refreshes it.
		if slot := &vol.Slots[currentIdx]; !(replacing && enabledCandidate) && !result.Current.TableInvalid && authority.PrimaryRestarted(*slot, vol.Authority) {
			slot.ReissuedByGate = true
			placeable := *slot
			placeable.ReadyForPrimary = true // it is not until it has its line
			// This ask does not pass the controller, which drops one decided on
			// an older report: it takes the newest, of the same process.
			if now, ok := h.freshCurrentSlot(vol.VolumeID, slot.ReplicaID); ok && now.Incarnation == process && now.ServerID == slot.ServerID &&
				now.Reachable && now.Eligible && !now.Withdrawn && candidateAcceptableForPromotionGate(placeable, servers) {
				if ask, ok := h.continueRestarted(vol.VolumeID, vol.Authority, now, result.Current); ok {
					out.asks = append(out.asks, ask)
				}
			}
		}
		if !enabledCandidate {
			out.blocked++
			if said {
				h.recordVolumeBlockedEvent(vol.VolumeID, ops.ReasonNoPromotionReadyCandidate)
			}
		}
		return out
	})
	for _, o := range outcomes {
		if o.server == nil {
			continue
		}
		if i := slices.IndexFunc(snap.Servers, func(s authority.ServerObservation) bool { return s.ServerID == o.server.ServerID }); i >= 0 {
			snap.Servers[i] = *o.server
		} else {
			snap.Servers = append(snap.Servers, *o.server)
		}
	}
	return sumOutcomes(outcomes)
}

// fencedDecision runs the fencing round for every replica that answered the
// plain round, ready or not, and decides on its answers alone. An answer
// counts when it made the line's next epoch its durable floor (a higher
// floor was fenced by a newer decision), from the reference store, on a
// valid epoch table: a lagging replica counts, since it may be the only
// holder of an acknowledged write. At least unknownFrontierSurvivorsNeeded
// must count. The target holds the best counted log position (the data
// epoch at its end, then the end; logPosition) and is ready; when only a
// replica that is not ready holds it, nothing is promoted (a lower ready one
// would drop what only that replica has) and the volume waits.
func (h *Host) fencedDecision(volumeID string, current authority.AuthorityBasis, plain PromotionProbeResult, peerCount int) (PromotionProbeResult, map[string]bool) {
	h.promotionMu.RLock()
	prober := h.promotionProber
	h.promotionMu.RUnlock()
	var survivors []PromotionCandidateEvidence
	for _, c := range plain.Candidates {
		if c.ReplicaID != "" && c.ProbeAddr != "no answer" {
			survivors = append(survivors, c)
		}
	}
	fenced, err := prober.FencePromotionCandidates(volumeID, current, survivors)
	if err != nil || fenced.FencedEpoch != current.Epoch+1 {
		h.log.Printf("blockmaster: promotion gate volume=%s fencing round at %d failed: %v", volumeID, current.Epoch+1, err)
		return plain, map[string]bool{}
	}
	// The fencing round's answers are the evidence the decision uses, so
	// their profiles are checked again: a survivor reconfigured between the
	// two rounds holds the volume like a mismatch in the plain round.
	if fenced.ProfileMismatch != "" {
		h.log.Printf("blockmaster: promotion gate volume=%s fencing round at %d: ack profile mismatch (%s); nothing published", volumeID, fenced.FencedEpoch, fenced.ProfileMismatch)
		h.recordVolumeBlockedEvent(volumeID, ops.ReasonAckProfileMismatch)
		return fenced, map[string]bool{}
	}
	fenced.AckProfile, fenced.SyncAckLSN, fenced.SyncAckKnown = plain.AckProfile, plain.SyncAckLSN, plain.SyncAckKnown
	fenced.CurrentKnown, fenced.Current = plain.CurrentKnown, plain.Current
	counted := map[string]bool{}
	// The target is the best (data epoch, end) pair among the counted
	// answers: a later epoch outranks a longer log of an earlier one.
	var best logPosition
	for i := range fenced.Candidates {
		c := &fenced.Candidates[i]
		if c.ReplicaID != "" && countsInFence(*c, fenced.FencedEpoch) {
			counted[c.ReplicaID] = true
			if p := positionOf(*c); best.before(p) {
				best = p
			}
		} else {
			c.Ready = false
		}
	}
	if need := unknownFrontierSurvivorsNeeded(plain.AckProfile, peerCount); len(counted) < need {
		h.log.Printf("blockmaster: promotion gate volume=%s fencing round at %d: %d fenced survivors, need %d; nothing published", volumeID, fenced.FencedEpoch, len(counted), need)
		return fenced, map[string]bool{}
	}
	allowed := map[string]bool{}
	var holders []string
	for _, c := range fenced.Candidates {
		if !counted[c.ReplicaID] || positionOf(c) != best {
			continue
		}
		holders = append(holders, c.ReplicaID)
		// best.lsn == 0: N-K+1 fenced answers intersect every acknowledgement
		// set and none holds an entry, so nothing was ever acknowledged (an
		// empty volume whose primary was lost): a ready survivor may take it.
		if c.Ready && (fenced.SyncAckLSN == 0 || c.DurableLSN >= fenced.SyncAckLSN) && (c.DurableLSN > 0 || best.lsn == 0) {
			allowed[c.ReplicaID] = true
		}
	}
	if len(allowed) == 0 {
		h.log.Printf("blockmaster: promotion gate volume=%s fencing round at %d: the highest fenced end %d (data epoch %d) is held by %v, none ready; waiting for it", volumeID, fenced.FencedEpoch, best.lsn, best.epoch, holders)
		h.recordVolumeWaitingEvent(volumeID, ops.ReasonHighestEndNotReady, fmt.Sprintf("the highest fenced end %d (data epoch %d) is held by %v, not ready for primary", best.lsn, best.epoch, holders))
	}
	return fenced, allowed
}

// logPosition orders survivors' logs as Raft does: by the data epoch of the
// last entry (the epoch-table row at the end), then by the end. One primary
// process writes each epoch (a restarted one continues at the next,
// continueRestarted), so equal positions hold the same log; an earlier
// epoch's longer tail never outranks a later epoch's entry.
type logPosition struct{ epoch, lsn uint64 }

func positionOf(c PromotionCandidateEvidence) logPosition {
	return logPosition{epoch: c.LastDataEpoch, lsn: c.DurableLSN}
}

// before reports whether p sorts before q.
func (p logPosition) before(q logPosition) bool {
	return p.epoch < q.epoch || (p.epoch == q.epoch && p.lsn < q.lsn)
}

// countsInFence: a fencing round's answer counts when it made the round's
// epoch its durable floor, from a valid epoch table.
func countsInFence(c PromotionCandidateEvidence, fencedEpoch uint64) bool {
	return c.Floor == fencedEpoch && c.TableValid
}

// automaticFailoverHold is the profile rule that holds a lost primary's
// volume before any fencing round, as a blocked-event reason and a log
// phrase ("" when none holds): the round's answers disagree with the
// master's profile or do not name one, the master's profile is unknown, or
// it is best_effort (a write may be on the primary alone, the same reason
// the operator's move refuses it, plannedMoveAllowed).
func automaticFailoverHold(result PromotionProbeResult) (reason, why string) {
	switch {
	case result.ProfileMismatch != "":
		return ops.ReasonAckProfileMismatch, "ack profile mismatch (" + result.ProfileMismatch + ")"
	case !isKnownAckProfile(result.AckProfile):
		return ops.ReasonAckProfileMismatch, fmt.Sprintf("ack_profile=%q unknown", result.AckProfile)
	case isBestEffortProfile(result.AckProfile):
		return ops.ReasonBestEffortNoAutomaticFailover, "ack_profile=best_effort"
	}
	return "", ""
}

// isBestEffortProfile: the ack profile acknowledges a write without any
// replica (planned_move.go's ErrPlannedMoveBestEffort).
func isBestEffortProfile(profile string) bool {
	return canonicalAckProfile(profile) == "best_effort"
}

// canonicalAckProfile: best-effort and best_effort are the same profile.
func canonicalAckProfile(profile string) string {
	return strings.ToLower(strings.ReplaceAll(profile, "-", "_"))
}

// emptyVolumeSurvivors: the plain round saw a ready replica and every answer
// at end 0 with no required frontier. promotionAllowedReplicas never allows
// an end-0 candidate (no data is no evidence); only a fencing round can show
// that nothing was acknowledged, so this case goes to the fence.
func emptyVolumeSurvivors(result PromotionProbeResult, ok bool) bool {
	if !ok || !isKnownAckProfile(result.AckProfile) || result.SyncAckLSN != 0 {
		return false
	}
	ready := false
	for _, c := range result.Candidates {
		if c.DurableLSN != 0 {
			return false
		}
		ready = ready || c.Ready
	}
	return ready
}

func floorAboveLine(result PromotionProbeResult, lineEpoch uint64) bool {
	for _, c := range result.Candidates {
		if c.Floor > lineEpoch {
			return true
		}
	}
	return false
}

func (h *Host) noteFencePending(volumeID string, epoch uint64) {
	h.promotionMu.Lock()
	defer h.promotionMu.Unlock()
	if h.fencePending == nil {
		h.fencePending = map[string]uint64{}
	}
	if epoch > h.fencePending[volumeID] {
		h.fencePending[volumeID] = epoch
	}
}

// pendingFence reports a fencing round above the line at lineEpoch that has
// not been followed by a line; one the line has reached is forgotten.
func (h *Host) pendingFence(volumeID string, lineEpoch uint64) bool {
	h.promotionMu.Lock()
	defer h.promotionMu.Unlock()
	e, ok := h.fencePending[volumeID]
	if ok && lineEpoch >= e {
		delete(h.fencePending, volumeID)
		return false
	}
	return ok
}

func (h *Host) recordVolumeWaitingEvent(volumeID, reason, message string) {
	h.events.append(ops.ClusterEvent{VolumeID: volumeID, Type: "volume_blocked", Severity: "warning", Reason: reason, Message: message})
}

// healAfterFailedFence continues the line's own primary at e+1 after a
// fencing round that published nothing, on that primary's answer to a round
// opened for the heal (a plain one: it needs no fence against itself). The
// current primary holds every write it acknowledged, so continuing it at e+1
// loses nothing; the replicas, at floor e+1 already or later, rejoin by
// reconciliation against its table. Its line is a PROMOTION whose evidence
// is that primary's own answer; the target check is the usual one.
func (h *Host) healAfterFailedFence(volumeID string, current authority.AuthorityBasis) (authority.AssignmentAsk, bool) {
	h.promotionMu.RLock()
	prober := h.promotionProber
	h.promotionMu.RUnlock()
	res, err := prober.ProbePromotionCandidates(volumeID, current, nil)
	c := res.Current
	if err != nil || !res.CurrentKnown || c.ReplicaID != current.ReplicaID || !c.Ready || !c.TableValid || c.StoreID.IsZero() {
		h.log.Printf("blockmaster: promotion gate volume=%s heal: primary %s did not answer ready (%v); waiting", volumeID, current.ReplicaID, err)
		return authority.AssignmentAsk{}, false
	}
	h.log.Printf("blockmaster: promotion gate volume=%s heal: continuing %s at epoch %d", volumeID, current.ReplicaID, current.Epoch+1)
	return continuationAsk(volumeID, current, c), true
}

// continueRestarted continues a primary whose process restarted at e+1, on
// its own answer c to this tick's round. The old process may have numbered
// and shipped entries that never reached its disk. If the machine went down
// the log ends before them, and at e the new process would give their LSNs to
// other entries: a replica that still holds the old ones would then outrank,
// at the next failover, one that acknowledged the new ones (logPosition: one
// primary process writes each epoch). As in a heal, the primary holds every
// write it acknowledged. An answer from another store than the attested one
// continues nothing.
func (h *Host) continueRestarted(volumeID string, current authority.AuthorityBasis, slot authority.ReplicaCandidate, c PromotionCandidateEvidence) (authority.AssignmentAsk, bool) {
	ref, attested := h.AttestedStore(volumeID, current.ReplicaID)
	if !c.TableValid || c.StoreID.IsZero() || attested && c.StoreID != ref {
		return authority.AssignmentAsk{}, false
	}
	h.log.Printf("blockmaster: promotion gate volume=%s continuing the restarted primary %s at epoch %d", volumeID, current.ReplicaID, current.Epoch+1)
	current.DataAddr, current.CtrlAddr = slot.DataAddr, slot.CtrlAddr // it may be back at others
	ask := continuationAsk(volumeID, current, c)
	ask.Incarnation = slot.Incarnation
	return ask, true
}

// leaveRestartsToGate marks, in a snapshot of the observation host, the
// restarted primaries of the volumes that the product loop takes: this snapshot
// does not pass the gate and goes to the same controller, where it must neither
// refresh such a line nor drop what the gate's snapshot asked for. The
// controller still refreshes the other volumes.
func (h *Host) leaveRestartsToGate(snap *authority.ClusterSnapshot) {
	if !h.cfg.LifecycleProductLoop || h.lifecycle == nil {
		return
	}
	for _, vol := range snap.Volumes {
		i := replicaIndex(vol.Slots, vol.Authority.ReplicaID)
		if i < 0 || !authority.PrimaryRestarted(vol.Slots[i], vol.Authority) {
			continue
		}
		if p, ok := h.lifecycle.Placements.GetPlacementSnapshot(vol.VolumeID); ok {
			_, vol.Slots[i].LeftToGate = acceptedTopologyFromPlacementIntents(h.readyPlacements([]lifecycle.PlacementIntent{p}))
		}
	}
}

// continuationAsk issues the line's own primary again at e+1, on its own
// evidence c.
func continuationAsk(volumeID string, current authority.AuthorityBasis, c PromotionCandidateEvidence) authority.AssignmentAsk {
	return authority.AssignmentAsk{
		VolumeID:  volumeID,
		ReplicaID: current.ReplicaID,
		DataAddr:  current.DataAddr,
		CtrlAddr:  current.CtrlAddr,
		Intent:    authority.IntentReassign,
		Evidence: adapter.PrimaryEvidence{Kind: adapter.PrimaryKindPromotion, DurableLSN: c.DurableLSN, DataEpoch: c.LastDataEpoch, DataFirstLSN: c.LastDataFirstLSN,
			StoreID: c.StoreID, FencedEpoch: current.Epoch + 1, Basis: adapter.BasisHeal},
	}
}

func (h *Host) applyUnsupportedPromotionEvidenceGate(placements []lifecycle.PlacementIntent, report authority.SupportabilityReport, supported map[string]bool) (int, int, []authority.AssignmentAsk) {
	if len(report.Unsupported) == 0 {
		return 0, 0, nil
	}
	return sumOutcomes(decideEach(len(placements), func(pi int) (out gateOutcome) {
		placement := placements[pi]
		if supported[placement.VolumeID] {
			return out
		}
		evidence, ok := report.Unsupported[placement.VolumeID]
		if !ok {
			return out
		}
		// Record the current primary's own fresh slot fact for every
		// unsupported volume, whatever the reason and whether or not a
		// promotion is considered, so a ready report ends its boot grace
		// and every start counts toward flap history (#128). The
		// promotion rules below are unchanged.
		h.recordCurrentBootFact(placement.VolumeID)
		if line, ok := h.Publisher().VolumeAuthorityLine(placement.VolumeID); ok {
			if why := h.inCreationPhase(placement.VolumeID, line, nil); why != "" {
				h.noteCreating(placement.VolumeID, line.ReplicaID, why)
				return out
			}
		}
		// A fencing round fenced survivors above this line and nothing was
		// published (e.g. the operator's refused failover): continue the
		// line's own primary at e+1 when it is back and answers ready,
		// before any candidate check, as the supported gate does.
		if line, ok := h.Publisher().VolumeAuthorityLine(placement.VolumeID); ok && line.Assigned &&
			h.pendingFence(placement.VolumeID, line.Epoch) && h.freshPrimaryAcceptable(placement.VolumeID, line.ReplicaID) {
			if heal, healed := h.healAfterFailedFence(placement.VolumeID, line); healed {
				out.asks = append(out.asks, heal)
				return out
			}
		}
		if len(placement.Slots) < 2 || !placementIsConcreteExistingReplica(placement) || !unsupportedReasonsAllowPromotionProbe(evidence.Reasons) {
			return out
		}
		current, ok := h.Publisher().VolumeAuthorityLine(placement.VolumeID)
		if !ok || !current.Assigned {
			return out
		}
		vol := topologyFromUnsupportedPlacement(placement, current)
		currentIdx := replicaIndex(vol.Slots, current.ReplicaID)
		if currentIdx < 0 {
			return out
		}
		candidates := make([]authority.ReplicaCandidate, 0, len(vol.Slots)-1)
		for _, slot := range vol.Slots {
			if slot.ReplicaID != current.ReplicaID {
				candidates = append(candidates, slot)
			}
		}
		out.probes++
		h.noteSlotServers(vol.VolumeID, vol.Slots) // a master that started while a replica is away has no snapshot of it
		asked, _ := h.freshCurrentSlot(vol.VolumeID, current.ReplicaID)
		result, probeOK := h.probePromotionCandidatesCurrent(vol.VolumeID, current, candidates)
		if why := h.inCreationPhase(vol.VolumeID, current, answerOf(result, probeOK)); why != "" {
			h.noteCreating(vol.VolumeID, current.ReplicaID, why)
			return out
		}
		// The newest report of a replica, if it may have the line and comes from
		// the server that the volume is placed on.
		reported := func(i int) (authority.ReplicaCandidate, bool) {
			slot, ok := h.freshCurrentSlot(vol.VolumeID, vol.Slots[i].ReplicaID)
			return slot, ok && slot.ServerID == vol.Slots[i].ServerID && slot.Reachable && slot.Eligible && !slot.Withdrawn && slot.DataAddr != "" && slot.CtrlAddr != ""
		}
		// The controller decides nothing for this volume, and a restarted primary
		// takes no line of the process before it. Unless a replica takes over now,
		// it is continued here, as in the supported gate, and serves while the
		// silent replica is away.
		resume := func() bool {
			slot, ok := reported(currentIdx)
			if !ok || slot.Incarnation != asked.Incarnation || !authority.PrimaryRestarted(slot, current) ||
				!enoughPeers(h.lineAckProfile(), len(candidates), len(h.freshPromotionPeers(vol.VolumeID, candidates))) {
				return false
			}
			ask, ok := h.continueRestarted(vol.VolumeID, current, slot, result.Current)
			if ok {
				out.asks = append(out.asks, ask)
			}
			return ok
		}
		allowed := promotionAllowedReplicas(result, probeOK, len(candidates), h.freshPromotionPeers(vol.VolumeID, candidates))
		said := false
		if probeOK {
			said = h.logGate(vol.VolumeID, !result.CurrentKnown || result.Current.Ready, result.Candidates, allowed, func(candidates []PromotionCandidateEvidence, allowed map[string]bool) string {
				return fmt.Sprintf("unsupported volume=%s current=%s reasons=%v current_known=%t current_ready=%t ack_profile=%s required_lsn=%d candidates=%v allowed=%v",
					vol.VolumeID, current.ReplicaID, evidence.Reasons, result.CurrentKnown, result.Current.Ready, result.AckProfile, result.SyncAckLSN, candidates, allowed)
			})
			if said {
				h.recordPromotionEvaluationEvents(vol.VolumeID, result, allowed)
			}
		} else if line := fmt.Sprintf("unsupported volume=%s current=%s probe_unavailable reasons=%v", vol.VolumeID, current.ReplicaID, evidence.Reasons); h.gateSaysNew(vol.VolumeID, line) {
			said = true
			h.log.Printf("blockmaster: promotion gate %s", line)
			h.recordPromotionProbeUnavailableEvent(vol.VolumeID, current.ReplicaID)
		}
		// A lost primary is held before its candidates are read when the
		// profile rules forbid an automatic failover (best_effort, a profile
		// mismatch or an unknown profile), so the volume shows why.
		if probeOK && result.CurrentKnown && !result.Current.Ready {
			if reason, why := automaticFailoverHold(result); reason != "" {
				if !resume() {
					h.log.Printf("blockmaster: promotion gate unsupported volume=%s current=%s %s: no automatic failover", vol.VolumeID, current.ReplicaID, why)
					h.recordVolumeBlockedEvent(vol.VolumeID, reason)
				}
				return out
			}
		}
		enabledCandidate := false
		for _, slot := range vol.Slots {
			if slot.ReplicaID != current.ReplicaID && allowed[slot.ReplicaID] {
				enabledCandidate = true
				break
			}
		}
		// Only a positive not-ready report from the current primary moves the
		// line. A primary that did not answer is unknown, never failed.
		if enabledCandidate && result.CurrentKnown && !result.Current.Ready {
			// Unsupported does not mean the current primary is unhealthy:
			// a different slot may be stale. Judge the current primary
			// from its own fresh heartbeat slot, never from placement.
			// After the (blocking) probe: the authority must still be the
			// one probed, and the current primary is judged from its own
			// fresh heartbeat slot as it is now.
			if now, ok := h.Publisher().VolumeAuthorityLine(vol.VolumeID); !ok || now.ReplicaID != current.ReplicaID || now.Epoch != current.Epoch || now.EndpointVersion != current.EndpointVersion {
				h.log.Printf("blockmaster: promotion gate unsupported volume=%s authority moved during the probe; no direct reassign", vol.VolumeID)
				return out
			}
			if h.primaryBootGraceHoldsNow(vol.VolumeID, current.ReplicaID) || h.takingOver(vol.VolumeID, current) {
				if !resume() {
					h.log.Printf("blockmaster: promotion gate unsupported volume=%s current=%s not ready but in boot grace or taking over; no direct reassign", vol.VolumeID, current.ReplicaID)
				}
				return out
			}
			// One decision function: the failover is read from a fencing
			// round here too, never from the plain answers.
			result, allowed = h.fencedDecision(vol.VolumeID, current, result, len(candidates))
			target, ok := chooseAllowedPromotionTarget(vol, result, allowed)
			if ok && (target.DataAddr == "" || target.CtrlAddr == "") {
				target, ok = reported(replicaIndex(vol.Slots, target.ReplicaID))
				ok = ok && target.ReadyForPrimary
			}
			if !ok {
				h.noteFencePending(vol.VolumeID, current.Epoch+1)
				if resume() {
					return out
				}
				if heal, healed := h.healAfterFailedFence(vol.VolumeID, current); healed {
					out.asks = append(out.asks, heal)
				} else {
					h.recordVolumeBlockedEvent(vol.VolumeID, ops.ReasonFenceRoundIncomplete)
				}
				return out
			}
			h.log.Printf("blockmaster: promotion gate unsupported volume=%s direct_reassign=%s current=%s", vol.VolumeID, target.ReplicaID, current.ReplicaID)
			out.asks = append(out.asks, authority.AssignmentAsk{
				VolumeID:  vol.VolumeID,
				ReplicaID: target.ReplicaID,
				DataAddr:  target.DataAddr,
				CtrlAddr:  target.CtrlAddr,
				Intent:    authority.IntentReassign,
				Evidence:  promotionEvidenceFor(result, target.ReplicaID),
			})
			return out
		}
		if !enabledCandidate && !resume() {
			out.blocked++
			if said {
				h.recordVolumeBlockedEvent(vol.VolumeID, ops.ReasonNoPromotionReadyCandidate)
			}
		}
		return out
	}))
}

// enoughPeers reports whether fresh of a volume's peers are enough for its
// primary to be continued: an assignment may name only those, and the primary
// counts its acknowledgements over the peers it is given, (peers+1)/2 of them
// with sync_quorum. With fewer it could acknowledge what too few replicas hold.
func enoughPeers(ackProfile string, peers, fresh int) bool {
	switch ackProfile {
	case "sync_quorum":
		return (fresh+1)/2 >= (peers+1)/2
	case "sync_all":
		return fresh >= peers
	case "best_effort":
		return true
	}
	return false
}

// logGate logs what a tick's gate says of a volume, and reports whether it
// did. While the gate keeps the primary, every tick says the same: it is said
// once until it changes. The durable ends of the candidates, and which of them
// is ahead, move with every write and do not count.
func (h *Host) logGate(volumeID string, keeps bool, candidates []PromotionCandidateEvidence, allowed map[string]bool, line func([]PromotionCandidateEvidence, map[string]bool) string) bool {
	still := slices.Clone(candidates)
	for i := range still {
		still[i].DurableLSN = 0
	}
	said := h.gateSaysNew(volumeID, line(still, map[string]bool{"any": len(allowed) > 0})) || !keeps
	if said {
		h.log.Printf("blockmaster: promotion gate %s", line(candidates, allowed))
	}
	return said
}

// gateSaysNew records what the gate says of a volume, and reports whether it
// differs from the last time.
func (h *Host) gateSaysNew(volumeID, line string) bool {
	h.gateNoteMu.Lock()
	defer h.gateNoteMu.Unlock()
	if h.gateSaid == nil {
		h.gateSaid = map[string]uint64{}
	}
	sum := maphash.String(gateSaidSeed, line)
	last, ok := h.gateSaid[volumeID]
	h.gateSaid[volumeID] = sum
	return !ok || last != sum
}

var gateSaidSeed = maphash.MakeSeed()

// forgetGateSaid drops what the gate said of volumes that are gone.
func (h *Host) forgetGateSaid(placements []lifecycle.PlacementIntent) {
	placed := make(map[string]bool, len(placements))
	for _, placement := range placements {
		placed[placement.VolumeID] = true
	}
	h.gateNoteMu.Lock()
	defer h.gateNoteMu.Unlock()
	maps.DeleteFunc(h.gateSaid, func(volumeID string, _ uint64) bool { return !placed[volumeID] })
}

// gateAcceptance names the fields the gate read to keep the current primary
// (candidateAcceptableForPromotionGate and the format gate's placement check).
func gateAcceptance(slot authority.ReplicaCandidate, servers map[string]authority.ServerObservation, placementEligible bool) string {
	server, known := servers[slot.ServerID]
	return fmt.Sprintf("slot reachable=%t ready_for_primary=%t eligible=%t withdrawn=%t; server known=%t reachable=%t eligible=%t; placement_eligible=%t",
		slot.Reachable, slot.ReadyForPrimary, slot.Eligible, slot.Withdrawn, known, server.Reachable, server.Eligible, placementEligible)
}

// The kinds noteGate keeps apart: what a tick left out of the gate (bound
// volumes), and how the tick ended when it did not submit (the gate not run,
// or its decisions dropped).
const (
	gateNoteBound  = "bound"
	gateNoteTick   = "tick"
	gateNoteIngest = "ingest" // no report accepted from any server for the window (primary_loss.go)
)

// noteGate logs, once per change of its kind, why a product-loop tick left
// volumes out of the promotion gate, did not run it, or dropped its decisions
// before the controller saw them; "" marks the normal case, so the next skip
// or drop logs again.
func (h *Host) noteGate(kind, why string) {
	h.gateNoteMu.Lock()
	if h.gateNoteLast == nil {
		h.gateNoteLast = map[string]string{}
	}
	changed := why != h.gateNoteLast[kind]
	h.gateNoteLast[kind] = why
	h.gateNoteMu.Unlock()
	if changed && why != "" {
		h.log.Printf("blockmaster: promotion gate tick: %s (logged once until it changes)", why)
	}
}

// noteUnplaced logs why a volume got no placement, once until its reason
// changes: its PVC is bound and its pod waits, and only this says for what. A
// failed write counts as one reason: its text can name a new temporary file.
func (h *Host) noteUnplaced(results []lifecycle.ReconcileResult) {
	h.gateNoteMu.Lock()
	last := h.unplacedLast
	h.gateNoteMu.Unlock()
	now := map[string]string{}
	for _, r := range results {
		if r.Err == nil {
			continue
		}
		why, reason := r.Err.Error(), "failed"
		if errors.Is(r.Err, lifecycle.ErrInsufficientPlacementCandidates) {
			why = fmt.Sprintf("%d of the %d servers that it needs can take it", len(r.Plan.Candidates), r.Plan.DesiredRF)
			for _, c := range r.Plan.Conflicts {
				why += fmt.Sprintf("; %s: %s", c.ServerID, c.Reason)
			}
			reason = why
		}
		now[r.VolumeID] = reason
		if reason != last[r.VolumeID] {
			h.log.Printf("blockmaster: volume %s is not placed: %s (logged once until it changes)", r.VolumeID, why)
		}
	}
	h.gateNoteMu.Lock()
	h.unplacedLast = now
	h.gateNoteMu.Unlock()
}

func supportedSnapshotVolumes(snap authority.ClusterSnapshot) map[string]bool {
	out := make(map[string]bool, len(snap.Volumes))
	for _, volume := range snap.Volumes {
		out[volume.VolumeID] = true
	}
	return out
}

func unsupportedReasonsAllowPromotionProbe(reasons []string) bool {
	if len(reasons) == 0 {
		return false
	}
	for _, reason := range reasons {
		switch reason {
		case authority.ReasonPartialInventory, authority.ReasonMissingServerObservation, authority.ReasonStaleObservation:
			continue
		default:
			return false
		}
	}
	return true
}

func topologyFromUnsupportedPlacement(placement lifecycle.PlacementIntent, current authority.AuthorityBasis) authority.VolumeTopologySnapshot {
	vol := authority.VolumeTopologySnapshot{
		VolumeID:  placement.VolumeID,
		Authority: current,
		Slots:     make([]authority.ReplicaCandidate, 0, len(placement.Slots)),
	}
	for _, slot := range placement.Slots {
		dataAddr := slot.DataAddr
		ctrlAddr := slot.CtrlAddr
		if slot.ReplicaID == current.ReplicaID {
			if dataAddr == "" {
				dataAddr = current.DataAddr
			}
			if ctrlAddr == "" {
				ctrlAddr = current.CtrlAddr
			}
		}
		vol.Slots = append(vol.Slots, authority.ReplicaCandidate{
			ReplicaID: slot.ReplicaID,
			ServerID:  slot.ServerID,
			DataAddr:  dataAddr,
			CtrlAddr:  ctrlAddr,
			Reachable: true,
			Eligible:  true,
		})
	}
	return vol
}

// recordPlacementVerifiedEvents records a volume when a pass verifies its
// placement and the last pass did not, or with another number of replicas. The
// caller holds workspaceMu.
func (h *Host) recordPlacementVerifiedEvents(placements []lifecycle.VerifiedPlacement) {
	last := h.placementsVerified
	h.placementsVerified = map[string]int{}
	for _, placement := range placements {
		if !placement.Verified {
			continue
		}
		h.placementsVerified[placement.VolumeID] = len(placement.Slots)
		if slots, ok := last[placement.VolumeID]; ok && slots == len(placement.Slots) {
			continue
		}
		h.events.append(ops.ClusterEvent{
			VolumeID: placement.VolumeID,
			Type:     "placement_verified",
			Severity: "info",
			Message:  fmt.Sprintf("placement verified with %d replica slots", len(placement.Slots)),
			Reason:   "placement_verified",
		})
	}
}

func (h *Host) recordPromotionEvaluationEvents(volumeID string, result PromotionProbeResult, allowed map[string]bool) {
	for _, candidate := range result.Candidates {
		reason := ops.ReasonNoPromotionReadyCandidate
		severity := "warning"
		message := fmt.Sprintf("candidate %s is not promotion-ready", candidate.ReplicaID)
		if allowed[candidate.ReplicaID] {
			reason = ops.ReasonCandidateCoversRequiredFrontier
			severity = "info"
			message = fmt.Sprintf("candidate %s covers required frontier lsn=%d", candidate.ReplicaID, result.SyncAckLSN)
		} else if candidate.Ready {
			reason = ops.ReasonCandidateFrontierBehind
			message = fmt.Sprintf("candidate %s ready=%t durable_lsn=%d required_lsn=%d", candidate.ReplicaID, candidate.Ready, candidate.DurableLSN, result.SyncAckLSN)
		}
		h.events.append(ops.ClusterEvent{
			VolumeID:  volumeID,
			ReplicaID: candidate.ReplicaID,
			Type:      "promotion_candidate_evaluated",
			Severity:  severity,
			Reason:    reason,
			Message:   message,
		})
	}
}

func (h *Host) recordPromotionProbeUnavailableEvent(volumeID, currentReplica string) {
	h.events.append(ops.ClusterEvent{
		VolumeID:  volumeID,
		ReplicaID: currentReplica,
		Type:      "promotion_candidate_evaluated",
		Severity:  "warning",
		Reason:    ops.ReasonNoPromotionReadyCandidate,
		Message:   "promotion evidence probe unavailable",
	})
}

func (h *Host) recordVolumeBlockedEvent(volumeID, reason string) {
	h.events.append(ops.ClusterEvent{
		VolumeID: volumeID,
		Type:     "volume_blocked",
		Severity: "warning",
		Reason:   reason,
		Message:  "no candidate passed promotion readiness gate",
	})
}

func (h *Host) recordAuthorityPublishedEvent(event authority.PublishEvent) {
	if h == nil {
		return
	}
	message := fmt.Sprintf("authority published replica %s epoch=%d endpoint_version=%d", event.Info.ReplicaID, event.Info.Epoch, event.Info.EndpointVersion)
	if event.Ask.Intent == authority.IntentReassign {
		message = fmt.Sprintf("authority reassigned to replica %s epoch=%d endpoint_version=%d", event.Info.ReplicaID, event.Info.Epoch, event.Info.EndpointVersion)
	}
	if h.log != nil {
		h.log.Printf("blockmaster: volume=%s %s (%s)", event.Info.VolumeID, message, event.Ask.Intent)
	}
	if h.events == nil {
		return
	}
	h.events.append(ops.ClusterEvent{
		VolumeID:        event.Info.VolumeID,
		ReplicaID:       event.Info.ReplicaID,
		Type:            "authority_published",
		Severity:        "info",
		Reason:          ops.ReasonCandidateCoversRequiredFrontier,
		Message:         message,
		NewValue:        event.Info.ReplicaID,
		Epoch:           event.Info.Epoch,
		EndpointVersion: event.Info.EndpointVersion,
	})
}

func replicaIndex(slots []authority.ReplicaCandidate, replicaID string) int {
	for i, slot := range slots {
		if slot.ReplicaID == replicaID {
			return i
		}
	}
	return -1
}

func candidateAcceptableForPromotionGate(slot authority.ReplicaCandidate, servers map[string]authority.ServerObservation) bool {
	server, ok := servers[slot.ServerID]
	return ok &&
		slot.Reachable &&
		slot.ReadyForPrimary &&
		slot.Eligible &&
		!slot.Withdrawn &&
		server.Reachable &&
		server.Eligible
}

func (h *Host) probePromotionCandidates(volumeID string, current authority.AuthorityBasis, candidates []authority.ReplicaCandidate) (PromotionProbeResult, bool) {
	h.promotionMu.RLock()
	prober := h.promotionProber
	h.promotionMu.RUnlock()
	if prober == nil {
		return PromotionProbeResult{}, false
	}
	result, err := prober.ProbePromotionCandidates(volumeID, current, candidates)
	if err != nil {
		h.log.Printf("blockmaster: promotion probe volume=%s failed: %v", volumeID, err)
		return PromotionProbeResult{}, false
	}
	return result, true
}

// probePromotionCandidatesCurrent probes like probePromotionCandidates,
// but does not let an outdated verdict on the current primary stand
// (#128). The provider probes the current primary before the peers; if
// the current primary's own fresh heartbeat advanced to ready (a newer
// fact, or a new incarnation) while the probe ran, its "not ready"
// verdict may predate a finished recovery, so the probe is run once
// more and that fresh result is used. The trigger is the whole fresh
// verdict, never the single ReadyForPrimary bit: the newer fact must be
// ready AND placeable (reachable, eligible, not withdrawn), so frontend
// readiness can never preserve a primary the newest fact excludes. A
// heartbeat alone is never taken as frontend readiness either: the fresh
// probe still decides, so a frontend that is still unready keeps a
// legitimate failover.
func (h *Host) probePromotionCandidatesCurrent(volumeID string, current authority.AuthorityBasis, candidates []authority.ReplicaCandidate) (PromotionProbeResult, bool) {
	before, beforeOK := h.freshCurrentSlot(volumeID, current.ReplicaID)
	result, ok := h.probePromotionCandidates(volumeID, current, candidates)
	if !ok || (result.CurrentKnown && result.Current.Ready) {
		return result, ok
	}
	after, afterOK := h.freshCurrentSlot(volumeID, current.ReplicaID)
	// A primary that answers it awaits replica stores is in the creation
	// phase: the gates hold the volume on that answer (inCreationPhase),
	// so it is returned as it is.
	if result.CurrentKnown && current.Epoch != 0 && result.Current.AwaitingReplicaStoresEpoch == current.Epoch {
		return result, ok
	}
	if !afterOK || !after.ReadyForPrimary || !after.Reachable || !after.Eligible || after.Withdrawn {
		return result, ok
	}
	if beforeOK && !after.ObservedAt.After(before.ObservedAt) && after.Incarnation == before.Incarnation {
		return result, ok
	}
	h.log.Printf("blockmaster: promotion gate volume=%s current=%s reported ready during the probe; probing again", volumeID, current.ReplicaID)
	return h.probePromotionCandidates(volumeID, current, candidates)
}

// freshPromotionPeers returns the peers that have a fresh heartbeat slot
// now, by the observation store's own freshness rule (FreshSlotCandidate),
// and report themselves reachable. Only these may count toward the
// unknown-frontier survivor rule in promotionAllowedReplicas.
func (h *Host) freshPromotionPeers(volumeID string, peers []authority.ReplicaCandidate) map[string]bool {
	fresh := make(map[string]bool, len(peers))
	for _, peer := range peers {
		if slot, ok := h.freshCurrentSlot(volumeID, peer.ReplicaID); ok && slot.Reachable {
			fresh[peer.ReplicaID] = true
		}
	}
	return fresh
}

// unknownFrontierSurvivorsNeeded is how many of peerCount peers must be
// probed ready, with a known durable frontier, before the highest durable
// candidate may be promoted while the required acknowledgement frontier is
// unknown. It mirrors replication.waitForSyncAcks
// (core/replication/async_ack.go): a write is acknowledged only after the
// primary's local sync and K peer acks, K = peerCount for sync_all and
// K = (peerCount+1)/2 for sync_quorum. An acknowledged write therefore lives
// on at least K of the peerCount peers, so any peerCount-K+1 peers include at
// least one of them, and the best log position among those peers
// (logPosition) covers every acknowledged write. With fewer, an acknowledged write may
// live only on the peers that were not seen. RF3 sync_quorum: 2 of 2;
// RF3 sync_all: 1 of 2.
func unknownFrontierSurvivorsNeeded(ackProfile string, peerCount int) int {
	required := peerCount
	if strings.ToLower(strings.ReplaceAll(ackProfile, "-", "_")) == "sync_quorum" {
		required = (peerCount + 1) / 2
	}
	return peerCount - required + 1
}

// promotionAllowedReplicas returns the candidates that may be promoted.
// peerCount is the number of replicas other than the current primary, and
// freshPeers holds those of them with a fresh heartbeat now.
//
// With a quorum ack profile and a known required frontier (SyncAckKnown or
// a nonzero SyncAckLSN), a candidate must cover it: durable >= required.
// With a quorum ack profile and an unknown frontier, coverage must be
// proven from the survivors instead: at least
// unknownFrontierSurvivorsNeeded peers must be probed ready in this probe
// (ready implies a known durable frontier) and be fresh; otherwise nothing
// is allowed. An unknown frontier is never read as zero. best_effort keeps
// its rule: no required frontier can be covered, so a nonzero one refuses,
// and otherwise the ready candidate with the best log position is allowed.
func promotionAllowedReplicas(result PromotionProbeResult, ok bool, peerCount int, freshPeers map[string]bool) map[string]bool {
	allowed := map[string]bool{}
	if !ok || !isKnownAckProfile(result.AckProfile) {
		return allowed
	}
	if result.SyncAckLSN > 0 && !isQuorumAckProfile(result.AckProfile) {
		return allowed
	}
	frontierKnown := result.SyncAckKnown || result.SyncAckLSN > 0
	if isQuorumAckProfile(result.AckProfile) && !frontierKnown {
		// Survivors are counted only from result, the probe run for this
		// tick, and freshPeers, read for this tick. Nothing from an
		// earlier tick is kept: a survivor seen ready last tick and not
		// seen now does not count.
		seen := map[string]bool{}
		for _, candidate := range result.Candidates {
			if candidate.ReplicaID != "" && candidate.Ready && freshPeers[candidate.ReplicaID] {
				seen[candidate.ReplicaID] = true
			}
		}
		if len(seen) < unknownFrontierSurvivorsNeeded(result.AckProfile, peerCount) {
			return allowed
		}
	}
	var best logPosition
	for _, candidate := range result.Candidates {
		if candidate.ReplicaID == "" || !candidate.Ready {
			continue
		}
		if result.SyncAckLSN > 0 && candidate.DurableLSN < result.SyncAckLSN {
			continue
		}
		if result.SyncAckLSN == 0 && candidate.DurableLSN == 0 {
			continue
		}
		if p := positionOf(candidate); len(allowed) == 0 || best.before(p) {
			best = p
			allowed = map[string]bool{candidate.ReplicaID: true}
			continue
		} else if p == best {
			allowed[candidate.ReplicaID] = true
		}
	}
	return allowed
}

// promotionEvidenceFor is the line's evidence for promoting replicaID: what
// this tick's probe saw on it (its durable LSN and its epoch-table row there).
func promotionEvidenceFor(result PromotionProbeResult, replicaID string) adapter.PrimaryEvidence {
	for _, c := range result.Candidates {
		if c.ReplicaID == replicaID {
			ev := adapter.PrimaryEvidence{Kind: adapter.PrimaryKindPromotion, DurableLSN: c.DurableLSN, DataEpoch: c.LastDataEpoch, DataFirstLSN: c.LastDataFirstLSN, StoreID: c.StoreID, FencedEpoch: result.FencedEpoch}
			if result.FencedEpoch != 0 {
				ev.Basis = adapter.BasisFenced
			}
			return ev
		}
	}
	return adapter.PrimaryEvidence{Kind: adapter.PrimaryKindPromotion}
}

func chooseAllowedPromotionTarget(vol authority.VolumeTopologySnapshot, result PromotionProbeResult, allowed map[string]bool) (authority.ReplicaCandidate, bool) {
	pos := map[string]logPosition{}
	for _, candidate := range result.Candidates {
		pos[candidate.ReplicaID] = positionOf(candidate)
	}
	var best authority.ReplicaCandidate
	var bestPos logPosition
	ok := false
	for _, slot := range vol.Slots {
		if !allowed[slot.ReplicaID] {
			continue
		}
		p := pos[slot.ReplicaID]
		if !ok || bestPos.before(p) || (p == bestPos && slot.ReplicaID < best.ReplicaID) {
			best = slot
			bestPos = p
			ok = true
		}
	}
	return best, ok
}

func isKnownAckProfile(profile string) bool {
	switch strings.ToLower(strings.ReplaceAll(profile, "-", "_")) {
	case "best_effort", "sync_quorum", "sync_all":
		return true
	default:
		return false
	}
}

func isQuorumAckProfile(profile string) bool {
	switch strings.ToLower(strings.ReplaceAll(profile, "-", "_")) {
	case "sync_quorum", "sync_all":
		return true
	default:
		return false
	}
}

func acceptedTopologyFromPlacementIntents(placements []lifecycle.PlacementIntent) (authority.AcceptedTopology, bool) {
	topology := authority.AcceptedTopology{Volumes: make([]authority.VolumeExpected, 0, len(placements))}
	for _, placement := range placements {
		if len(placement.Slots) <= 1 {
			continue
		}
		if !placementIsConcreteExistingReplica(placement) {
			continue
		}
		expected := authority.VolumeExpected{
			VolumeID: placement.VolumeID,
			Slots:    make([]authority.ExpectedSlot, 0, len(placement.Slots)),
		}
		for _, slot := range placement.Slots {
			expected.Slots = append(expected.Slots, authority.ExpectedSlot{
				ReplicaID: slot.ReplicaID,
				ServerID:  slot.ServerID,
			})
		}
		topology.Volumes = append(topology.Volumes, expected)
	}
	return topology, len(topology.Volumes) > 0
}

func placementIsConcreteExistingReplica(placement lifecycle.PlacementIntent) bool {
	for _, slot := range placement.Slots {
		if slot.Source != lifecycle.PlacementSourceExistingReplica || slot.ReplicaID == "" || slot.ServerID == "" {
			return false
		}
	}
	return true
}

func (h *Host) assignmentAskAlreadyCurrent(volumeID, replicaID, dataAddr, ctrlAddr string) bool {
	line, ok := h.Publisher().VolumeAuthorityLine(volumeID)
	if !ok {
		return false
	}
	return line.Assigned &&
		line.ReplicaID == replicaID &&
		line.DataAddr == dataAddr &&
		line.CtrlAddr == ctrlAddr
}

// primaryBootGraceHoldsNow reports whether the current primary is a
// restarted primary that is merely not ready yet, judged from its own
// fresh heartbeat slot read now: placeable by that report and inside its
// boot grace (#128). No fresh slot, or an explicit unhealthy report
// (unreachable, ineligible, withdrawn), never holds.
func (h *Host) primaryBootGraceHoldsNow(volumeID, replicaID string) bool {
	if h.ctrl == nil {
		return false
	}
	cur, ok := h.freshCurrentSlot(volumeID, replicaID)
	if !ok {
		return false
	}
	return h.ctrl.PrimaryBootGraceHolds(volumeID, cur)
}

// takingOver reports whether volumeID's primary may not serve yet because its
// line is new: this master moved the volume to it less than a boot grace ago,
// and the primary's newest report is healthy.
func (h *Host) takingOver(volumeID string, line authority.AuthorityBasis) bool {
	return h.ctrl != nil && h.freshPrimaryAcceptable(volumeID, line.ReplicaID) &&
		time.Since(h.Publisher().ReassignedAt(volumeID, line.ReplicaID, line.Epoch)) < h.ctrl.PrimaryBootGrace()
}

// recordCurrentBootFact records the current primary's own fresh slot
// fact for the volume, if it has an authority line and a fresh slot.
func (h *Host) recordCurrentBootFact(volumeID string) {
	if h.ctrl == nil {
		return
	}
	line, ok := h.Publisher().VolumeAuthorityLine(volumeID)
	if !ok || !line.Assigned {
		return
	}
	if cur, ok := h.freshCurrentSlot(volumeID, line.ReplicaID); ok {
		h.ctrl.RecordPrimaryBootFact(volumeID, cur)
	}
}

// refreshCurrentSlot replaces the current primary's slot of the tick's
// snapshot with its newest report, when that is of the same server and reads
// acceptable by now, and reports whether it did. The controller decides nothing
// on an older report (supersededFactsLocked), so a fencing round for it would
// only cut the primary off from its replicas. The server's facts are returned:
// the snapshot can lack the server, or hold it as unreachable, and any volume's
// report brings it back.
func (h *Host) refreshCurrentSlot(volumeID string, slot *authority.ReplicaCandidate) (authority.ServerObservation, bool) {
	now, ok := h.freshCurrentSlot(volumeID, slot.ReplicaID)
	if !ok || now.ServerID != slot.ServerID ||
		!now.ReadyForPrimary || !now.Reachable || !now.Eligible || now.Withdrawn || !h.placementEligible(now.ServerID) {
		return authority.ServerObservation{}, false
	}
	*slot = now
	return authority.ServerObservation{ServerID: now.ServerID, Reachable: true, Eligible: true}, true
}

// freshCurrentSlot returns the replica's own fresh heartbeat slot from
// the observation store (server facts folded in).
// freshPrimaryAcceptable: the replica has a fresh heartbeat slot that is
// reachable, eligible and not withdrawn.
func (h *Host) freshPrimaryAcceptable(volumeID, replicaID string) bool {
	s, ok := h.freshCurrentSlot(volumeID, replicaID)
	return ok && s.Reachable && s.Eligible && !s.Withdrawn
}

func (h *Host) freshCurrentSlot(volumeID, replicaID string) (authority.ReplicaCandidate, bool) {
	if h.obs == nil {
		return authority.ReplicaCandidate{}, false
	}
	return h.obs.Store().FreshSlotCandidate(volumeID, replicaID)
}

// inCreationPhase is the one decision of the creation phase, which every
// replacement entry (both promotion gates, the operator's move and planned
// move, the rebalance through the gate) calls first: it returns why the
// volume is creating, or "" once creation ended. A replacement acts only on
// ended: one durable, one-way fact in the master's record, written by the
// first of
//   - the line's primary answering ready (its first Healthy), or
//   - a survivor answering DurableLSN > 0 at the current line (under the
//     quorum ack every acknowledged write is on a survivor, so a volume
//     that served and lost its primary before the master read a ready
//     answer still ends creation and fails over),
//
// once every initial store is attested (stage 1 holds whatever is
// answered). Nothing clears it. Besides, the current
// primary's own answer, when one was read, holds the volume while its
// assignment at this line's epoch still awaits the stores (the master's
// wait may be over before the re-sent assignment arrives); an answer can
// only hold a volume, never release one.
func (h *Host) inCreationPhase(volumeID string, current authority.AuthorityBasis, answer *PromotionProbeResult) string {
	if h.attest != nil {
		if waiting, _ := h.attest.awaited(volumeID, h.replicaSlotsFor(volumeID)); waiting > 0 {
			return "the master's record awaits replica stores"
		}
		if h.attest.awaitingFirstReady(volumeID) {
			by := ""
			ready := h.firstReadyNow(volumeID, current, answer)
			if ready {
				by = "primary " + current.ReplicaID + " answered ready"
			} else if holder, ok := h.survivorHoldingAWrite(volumeID, current, answer); ok {
				by = "survivor " + holder + " holds a write"
			} else {
				return "neither a ready answer of the primary nor a write on a survivor yet"
			}
			// Its newest report can predate the answer.
			cur, fresh := h.freshCurrentSlot(volumeID, current.ReplicaID)
			ended, err := h.attest.noteFirstReady(volumeID, func() {
				if ready && fresh && h.ctrl != nil {
					h.ctrl.RestartPrimaryBootGrace(volumeID, cur)
				}
			})
			if err != nil {
				return "the end of creation could not be recorded: " + err.Error()
			}
			if ended {
				h.log.Printf("blockmaster: volume=%s creation complete: %s at %s@%d", volumeID, by, current.ReplicaID, current.Epoch)
			}
		}
	}
	if answer != nil && answer.CurrentKnown && current.Epoch != 0 && answer.Current.AwaitingReplicaStoresEpoch == current.Epoch {
		return "the primary's answer awaits replica stores"
	}
	return ""
}

// firstReadyNow: the line's own primary answers ready now (from the answer
// given, or a round of the primary alone). A primary that awaits the stores,
// or one that does not answer, is not ready.
func (h *Host) firstReadyNow(volumeID string, current authority.AuthorityBasis, answer *PromotionProbeResult) bool {
	if !current.Assigned || current.ReplicaID == "" {
		return false
	}
	res := answer
	if res == nil {
		h.promotionMu.RLock()
		prober := h.promotionProber
		h.promotionMu.RUnlock()
		if prober == nil {
			return false
		}
		r, err := prober.ProbePromotionCandidates(volumeID, current, nil)
		if err != nil {
			return false
		}
		res = &r
	}
	return res.CurrentKnown && res.Current.ReplicaID == current.ReplicaID && res.Current.Ready && res.Current.AwaitingReplicaStoresEpoch == 0
}

// survivorHoldingAWrite: a survivor (any replica but the line's own) answers,
// in a probe of the current line, DurableLSN > 0 with its epoch-table row at
// the current epoch (or no row). It reads the answer given, else a round of
// the survivors alone. It names the survivor.
func (h *Host) survivorHoldingAWrite(volumeID string, current authority.AuthorityBasis, answer *PromotionProbeResult) (string, bool) {
	if !current.Assigned || current.ReplicaID == "" {
		return "", false
	}
	res := answer
	if res == nil {
		h.promotionMu.RLock()
		prober := h.promotionProber
		h.promotionMu.RUnlock()
		if prober == nil {
			return "", false
		}
		r, err := prober.ProbePromotionCandidates(volumeID, current, h.survivorCandidates(volumeID, current.ReplicaID))
		if err != nil {
			return "", false
		}
		res = &r
	}
	for _, c := range res.Candidates {
		if c.ReplicaID == "" || c.ReplicaID == current.ReplicaID {
			continue
		}
		if c.DurableLSN > 0 && (c.LastDataEpoch == 0 || c.LastDataEpoch == current.Epoch) {
			return c.ReplicaID, true
		}
	}
	return "", false
}

// survivorCandidates are the volume's replicas other than the line's own,
// each from its fresh heartbeat slot when it has one.
func (h *Host) survivorCandidates(volumeID, currentReplica string) []authority.ReplicaCandidate {
	var out []authority.ReplicaCandidate
	for _, id := range h.replicaSlotsFor(volumeID) {
		if id == currentReplica {
			continue
		}
		c, ok := h.freshCurrentSlot(volumeID, id)
		if !ok {
			c = authority.ReplicaCandidate{ReplicaID: id}
		}
		out = append(out, c)
	}
	return out
}

// answerOf is the probe's answer, or nil when the probe gave none.
func answerOf(result PromotionProbeResult, ok bool) *PromotionProbeResult {
	if !ok {
		return nil
	}
	return &result
}

// holdCreating keeps a creating volume out of every replacement decision:
// no candidate is enabled (the controller reassigns only to an enabled
// slot), and the wait is visible.
func (h *Host) holdCreating(vol *authority.VolumeTopologySnapshot, why string) {
	closeCandidates(vol)
	h.noteCreating(vol.VolumeID, vol.Authority.ReplicaID, why)
}

// closeCandidates leaves the controller no replica to move the volume to.
func closeCandidates(vol *authority.VolumeTopologySnapshot) {
	for si := range vol.Slots {
		slot := &vol.Slots[si]
		if slot.ReplicaID == vol.Authority.ReplicaID {
			continue
		}
		slot.ReadyForPrimary = false
		slot.PromotionEvidence = adapter.PrimaryEvidence{}
		slot.PlannedMoveAllowed = false
	}
}

// noteCreating makes the hold of a creating volume visible.
func (h *Host) noteCreating(volumeID, current, why string) {
	if line := fmt.Sprintf("volume=%s current=%s creating (%s): no replacement decision", volumeID, current, why); h.gateSaysNew(volumeID, line) {
		h.log.Printf("blockmaster: promotion gate %s", line)
		h.recordVolumeWaitingEvent(volumeID, ops.ReasonAwaitingReplicaAttestations, "creating: "+why+"; no replacement decision")
	}
}
