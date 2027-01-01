package authority

import "time"

// Primary boot grace (#128).
//
// A freshly started volume process reports ReadyForPrimary=false until
// its engine has a promotion fact, so a plain restart of the current
// primary would otherwise fail over the moment a ready peer exists.
// The controller keeps the CURRENT primary through one boot grace:
//
//  1. the grace starts when the controller first records a new process
//     incarnation for the replica, and lasts at most PrimaryBootGrace
//     (the master caps it at its freshness window);
//  2. it covers only "not ready yet": the replica must stay placeable
//     (reachable, eligible, not withdrawn, on a reachable eligible
//     server). Any explicit unhealthy report fails over at once;
//  3. once it expires with the replica still unready, failover
//     proceeds as before;
//  4. it is granted at most once per incarnation (repeated not-ready
//     heartbeats never extend it), ends for good the moment the
//     replica reports ready, and is refused to a flapping replica
//     (PrimaryBootFlapRestarts incarnations within
//     PrimaryBootFlapWindow);
//  5. the end of its volume's creation starts it once more for a replica
//     that does not report ready yet: it could not turn ready while the
//     creation waited (RestartPrimaryBootGrace).
//
// Ordering: a fact changes the history only if its ObservedAt is
// strictly newer than the last fact recorded for that replica, so a
// delayed or superseded snapshot can never count a restart, reset a
// grace, or end one. A superseded fact (older, or equal-time with a
// different incarnation) is not a decision input either. In the
// controller this is enforced once, at ingestion: a supported snapshot
// that carries a superseded slot fact its decision depends on is a stale
// snapshot, and no decision branch runs on it (supersededFactsLocked).
// The decision depends on every fact while the volume has no line, on
// the current primary's fact, and on the process of every replica the
// gate's evidence came from; other superseded facts
// defer to the newest recorded one, which keeps the gate's decision when a
// survivor reports during its probe. The master's
// promotion gates read the observation store, which keeps only the
// newest fact per server; for them a superseded fact defers to the
// newest recorded one and its endpoint is never used. A slot without an incarnation (an older volume
// binary) or without an observation time gets no grace. All state is
// guarded by TopologyController.mu.

type primaryBootGrace struct {
	incarnation    string
	lastObservedAt time.Time   // newest fact recorded for this replica
	lastPlaceable  bool        // whether that newest fact was placeable
	lastReady      bool        // whether that newest fact was ready
	graceStart     time.Time   // controller clock when the incarnation was first recorded
	ended          bool        // reported ready, expired, or never granted
	starts         []time.Time // incarnation starts within the flap window
}

func bootGraceKey(volumeID, replicaID string) string { return volumeID + "/" + replicaID }

// supersededFactsLocked reports whether vol carries a superseded slot fact
// (older than the newest fact recorded for that replica, or the same
// observation time with another incarnation) that its decision depends
// on. Such a snapshot is stale: it must neither change history nor drive
// any decision. The decision depends on:
//   - every slot fact while the volume has no line: the first bind is
//     decided from the facts alone, and an older fact of a restarted
//     process would bind it at its old address;
//   - the current primary's fact: a primary that reported again may no
//     longer be the one the gate replaced;
//   - the process of a replica the gate's evidence came from (it carries
//     promotion evidence, or the fencing round counted it): a newer fact
//     of another incarnation means that process no longer exists.
//
// Any other superseded fact (a survivor of the same process reporting
// again, or a survivor the decision did not use restarting) defers to the
// newest recorded one: it records nothing (recordBootFactLocked keeps only
// newer facts) and does not hold the decision back.
func (c *TopologyController) supersededFactsLocked(vol VolumeTopologySnapshot) bool {
	for _, slot := range vol.Slots {
		g, superseded := c.slotSupersededLocked(vol.VolumeID, slot)
		if !superseded {
			continue
		}
		if !vol.Authority.Assigned || slot.ReplicaID == vol.Authority.ReplicaID {
			return true
		}
		evidenceFrom := slot.FenceCounted || slot.PromotionEvidence.Kind != 0
		if evidenceFrom && slot.Incarnation != g.incarnation {
			return true
		}
	}
	return false
}

// anySupersededFactLocked reports whether vol carries any superseded slot
// fact, including one that defers to the newest recorded fact. Such an
// intake is behind a newer one: it never clears or replaces a desired
// action (processSupportedVolumeLocked).
func (c *TopologyController) anySupersededFactLocked(vol VolumeTopologySnapshot) bool {
	for _, slot := range vol.Slots {
		if _, superseded := c.slotSupersededLocked(vol.VolumeID, slot); superseded {
			return true
		}
	}
	return false
}

// slotSupersededLocked reports whether slot's fact is older than the
// newest fact recorded for its replica, or has the same observation time
// with another incarnation, and returns that record.
func (c *TopologyController) slotSupersededLocked(volumeID string, slot ReplicaCandidate) (*primaryBootGrace, bool) {
	if slot.Incarnation == "" || slot.ObservedAt.IsZero() {
		return nil, false
	}
	g := c.bootGrace[bootGraceKey(volumeID, slot.ReplicaID)]
	if g == nil {
		return nil, false
	}
	return g, slot.ObservedAt.Before(g.lastObservedAt) ||
		(slot.ObservedAt.Equal(g.lastObservedAt) && slot.Incarnation != g.incarnation)
}

// observeIncarnationsLocked records each slot's boot fact.
func (c *TopologyController) observeIncarnationsLocked(vol VolumeTopologySnapshot, servers map[string]ServerObservation) {
	for _, slot := range vol.Slots {
		c.recordBootFactLocked(vol.VolumeID, slot, candidatePlaceable(slot, servers))
	}
}

// recordBootFactLocked is the only writer of bootGrace.
func (c *TopologyController) recordBootFactLocked(volumeID string, slot ReplicaCandidate, placeable bool) {
	if slot.Incarnation == "" || slot.ObservedAt.IsZero() {
		return
	}
	key := bootGraceKey(volumeID, slot.ReplicaID)
	g := c.bootGrace[key]
	switch {
	case g == nil:
		g = c.startIncarnation(nil, slot.Incarnation)
		c.bootGrace[key] = g
	case !slot.ObservedAt.After(g.lastObservedAt):
		return // not newer than what is recorded: never changes history
	case g.incarnation != slot.Incarnation:
		g = c.startIncarnation(g, slot.Incarnation)
		c.bootGrace[key] = g
	}
	g.lastObservedAt = slot.ObservedAt
	g.lastPlaceable, g.lastReady = placeable, slot.ReadyForPrimary
	if slot.ReadyForPrimary {
		g.ended = true
	}
}

// startIncarnation returns the grace record for a newly recorded
// incarnation: its start is counted, and the grace is refused when that
// makes the replica a flapper.
func (c *TopologyController) startIncarnation(prev *primaryBootGrace, incarnation string) *primaryBootGrace {
	now := c.now()
	var starts []time.Time
	if prev != nil {
		for _, t := range prev.starts {
			if now.Sub(t) < c.config.PrimaryBootFlapWindow {
				starts = append(starts, t)
			}
		}
	}
	starts = append(starts, now)
	return &primaryBootGrace{
		incarnation: incarnation,
		graceStart:  now,
		ended:       len(starts) >= c.config.PrimaryBootFlapRestarts,
		starts:      starts,
	}
}

// primaryBootGraceLocked decides whether the current primary, described
// by fact, holds its authority through a boot grace. hold is true when
// it does; superseded reports that fact is older than the newest
// recorded one (or equal-time with another incarnation), in which case
// the decision follows the recorded fact and the caller must not use
// fact's endpoint.
func (c *TopologyController) primaryBootGraceLocked(volumeID string, fact ReplicaCandidate, placeable bool) (hold, superseded bool) {
	if fact.Incarnation == "" {
		return false, false
	}
	g := c.bootGrace[bootGraceKey(volumeID, fact.ReplicaID)]
	if g == nil {
		return false, false
	}
	if !fact.ObservedAt.IsZero() && (fact.ObservedAt.Before(g.lastObservedAt) ||
		(fact.ObservedAt.Equal(g.lastObservedAt) && fact.Incarnation != g.incarnation)) {
		return g.lastPlaceable && c.graceActiveLocked(g), true
	}
	if !placeable || fact.ReadyForPrimary || g.incarnation != fact.Incarnation {
		return false, false
	}
	return c.graceActiveLocked(g), false
}

// graceActiveLocked reports whether g's grace is running. Expiry ends
// it for good.
func (c *TopologyController) graceActiveLocked(g *primaryBootGrace) bool {
	if g.ended {
		return false
	}
	if c.now().Sub(g.graceStart) >= c.config.PrimaryBootGrace {
		g.ended = true
		return false
	}
	return true
}

// PrimaryBootGraceHolds records the current primary's fresh slot fact
// (ordered, as above) and reports whether a reassignment away from it
// must wait: the slot is placeable by its own report and inside its
// boot grace. The caller passes the replica's own fresh heartbeat slot
// with its server's reachability and eligibility folded in, never a
// slot synthesized from placement. The master's promotion gates call it
// while holding no lock the controller takes.
func (c *TopologyController) PrimaryBootGraceHolds(volumeID string, current ReplicaCandidate) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	placeable := ownPlaceable(current)
	c.recordBootFactLocked(volumeID, current, placeable)
	hold, _ := c.primaryBootGraceLocked(volumeID, current, placeable)
	return hold
}

// RecordPrimaryBootFact records the current primary's fresh slot fact
// (ordered, as above) whether or not a promotion is being considered,
// so a ready report ends the grace and every start counts toward flap
// history. Same caller contract as PrimaryBootGraceHolds.
func (c *TopologyController) RecordPrimaryBootFact(volumeID string, current ReplicaCandidate) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.recordBootFactLocked(volumeID, current, ownPlaceable(current))
}

// RestartPrimaryBootGrace records the current primary's fresh slot fact and
// starts its boot grace again from now, unless the newest fact is ready or
// the replica is a flapper. The master calls it once, when the volume's
// creation ends. Same caller contract as PrimaryBootGraceHolds.
func (c *TopologyController) RestartPrimaryBootGrace(volumeID string, current ReplicaCandidate) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.recordBootFactLocked(volumeID, current, ownPlaceable(current))
	g := c.bootGrace[bootGraceKey(volumeID, current.ReplicaID)]
	if g == nil || g.lastReady || len(g.starts) >= c.config.PrimaryBootFlapRestarts {
		return
	}
	g.graceStart, g.ended = c.now(), false
}

// ownPlaceable reports placeability from a slot that already carries
// its server's reachability and eligibility.
func ownPlaceable(slot ReplicaCandidate) bool {
	return slot.Reachable && slot.Eligible && !slot.Withdrawn
}

// PrimaryBootGrace returns the effective boot-grace bound.
func (c *TopologyController) PrimaryBootGrace() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.config.PrimaryBootGrace
}

// FreshSlotCandidate returns the replica's own fresh heartbeat slot for
// the volume, with the reporting server's reachability and eligibility
// folded in. It reports false when no fresh slot exists, or when more
// than one fresh server claims the replica. The promotion gate reads
// several slots of each volume on every tick, so the store is not copied.
func (st *ObservationStore) FreshSlotCandidate(volumeID, replicaID string) (ReplicaCandidate, bool) {
	st.mu.Lock()
	defer st.mu.Unlock()
	now := st.now()
	var out ReplicaCandidate
	found := false
	for _, obs := range st.observations {
		if now.After(obs.ExpiresAt) {
			continue
		}
		for _, s := range obs.Slots {
			if s.VolumeID != volumeID || s.ReplicaID != replicaID || slotExpired(s, obs, now) {
				continue
			}
			if found {
				return ReplicaCandidate{}, false
			}
			found = true
			out = ReplicaCandidate{
				ReplicaID:       s.ReplicaID,
				ServerID:        obs.ServerID,
				DataAddr:        s.DataAddr,
				CtrlAddr:        s.CtrlAddr,
				Reachable:       s.Reachable && obs.Server.Reachable,
				ReadyForPrimary: s.ReadyForPrimary,
				Eligible:        s.Eligible && obs.Server.Eligible,
				Withdrawn:       s.Withdrawn,
				EvidenceScore:   s.EvidenceScore,
				Incarnation:     s.Incarnation,
				ObservedAt:      slotObservedAt(s, obs),
			}
		}
	}
	return out, found
}
