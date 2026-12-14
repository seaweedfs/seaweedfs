package authority

import (
	"container/heap"
	"reflect"
	"time"
)

// What a snapshot build reads changes only by a heartbeat that changes it,
// by time (a server's or a slot's expiry, the pending grace's end), by a
// published line, or by the topology. A heartbeat that refreshes only
// timestamps changes none of these, so it wakes no rebuild; the time each
// such fact changes is kept as a deadline, and the host wakes then.

// buildReadsChangedLocked says whether storing next for its server (prev the
// observation it replaces) can change a snapshot build at now: a new server;
// a change of the server's facts or freshness; a slot added, removed, or
// changed in anything but its timestamps; a slot whose expiry state flips;
// or any slot of a volume that another server also reports (a build orders
// such slots by their timestamps, so a refresh can change it). s.mu held.
func (s *ObservationStore) buildReadsChangedLocked(prev Observation, hadPrev bool, next Observation, now time.Time) bool {
	if !hadPrev || prev.Server != next.Server || now.After(prev.ExpiresAt) != now.After(next.ExpiresAt) || len(prev.Slots) != len(next.Slots) {
		return true
	}
	before := make(map[string]SlotFact, len(prev.Slots))
	for _, sl := range prev.Slots {
		before[slotKey(sl)] = sl
	}
	for _, sl := range next.Slots {
		p, ok := before[slotKey(sl)]
		if !ok || !sameSlotContent(p, sl) || slotExpired(p, prev, now) != slotExpired(sl, next, now) {
			return true
		}
		if len(s.volServers[sl.VolumeID]) > 1 {
			return true
		}
	}
	return false
}

// sameSlotContent compares two slot facts but for their timestamps.
func sameSlotContent(a, b SlotFact) bool {
	a.ObservedAt, a.ExpiresAt, b.ObservedAt, b.ExpiresAt = time.Time{}, time.Time{}, time.Time{}, time.Time{}
	return reflect.DeepEqual(a, b)
}

// indexServerLocked records which volumes server id reports (prev's slots
// out, next's in). s.mu held.
func (s *ObservationStore) indexServerLocked(id string, prev []SlotFact, next []SlotFact) {
	if s.volServers == nil {
		s.volServers = map[string]map[string]struct{}{}
	}
	for _, sl := range prev {
		if m := s.volServers[sl.VolumeID]; m != nil {
			delete(m, id)
			if len(m) == 0 {
				delete(s.volServers, sl.VolumeID)
			}
		}
	}
	for _, sl := range next {
		m := s.volServers[sl.VolumeID]
		if m == nil {
			m = map[string]struct{}{}
			s.volServers[sl.VolumeID] = m
		}
		m[id] = struct{}{}
	}
}

// nextExpiry is the earliest expiry of obs (its own, or a slot's) not yet
// passed at now; zero when none is ahead. A fact expires once now is after
// its expiry (observation_store.go), so an expiry equal to now is still
// ahead.
func nextExpiry(obs Observation, now time.Time) time.Time {
	var at time.Time
	consider := func(t time.Time) {
		if !t.IsZero() && !now.After(t) && (at.IsZero() || t.Before(at)) {
			at = t
		}
	}
	consider(obs.ExpiresAt)
	for _, sl := range obs.Slots {
		consider(sl.ExpiresAt)
	}
	return at
}

// deadlineEntry is one server's next expiry; seq tells a current entry from
// one a later heartbeat replaced (lazy deletion).
type deadlineEntry struct {
	at     time.Time
	server string
	seq    uint64
}

type deadlineHeap []deadlineEntry

func (h deadlineHeap) Len() int           { return len(h) }
func (h deadlineHeap) Less(i, j int) bool { return h[i].at.Before(h[j].at) }
func (h deadlineHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *deadlineHeap) Push(x any)        { *h = append(*h, x.(deadlineEntry)) }
func (h *deadlineHeap) Pop() any {
	old := *h
	e := old[len(old)-1]
	*h = old[:len(old)-1]
	return e
}

// scheduleLocked records server id's next expiry after now. s.mu held.
func (s *ObservationStore) scheduleLocked(id string, obs Observation, now time.Time) {
	if s.deadlineSeq == nil {
		s.deadlineSeq = map[string]uint64{}
	}
	s.deadlineSeq[id]++
	if at := nextExpiry(obs, now); !at.IsZero() {
		heap.Push(&s.deadlines, deadlineEntry{at: at, server: id, seq: s.deadlineSeq[id]})
	}
}

// NextDeadline is the earliest time a build's input changes with no
// heartbeat and ExpireDue has not reported yet: a server's or slot's expiry,
// or the pending grace's end (possibly already past); zero when none is
// left.
func (s *ObservationStore) NextDeadline() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	for s.deadlines.Len() > 0 {
		e := s.deadlines[0]
		if e.seq == s.deadlineSeq[e.server] {
			break
		}
		heap.Pop(&s.deadlines) // replaced by a later heartbeat
	}
	var at time.Time
	if s.deadlines.Len() > 0 {
		at = s.deadlines[0].at
	}
	// The grace's end stays a deadline until ExpireDue reports it, even once
	// past: a build taken just before it, with the host's next look just
	// after it, must still be rebuilt.
	if g := s.startedAt.Add(s.config.PendingGrace); !s.graceSeen && (at.IsZero() || g.Before(at)) {
		at = g
	}
	return at
}

// ExpireDue reports whether a deadline has passed since the last call (an
// expiry or the pending grace's end: a build's input changed), and moves
// each such server to its next deadline.
func (s *ObservationStore) ExpireDue() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.expireDueLocked(s.now())
}

// expireDueLocked is ExpireDue with s.mu held.
func (s *ObservationStore) expireDueLocked(now time.Time) bool {
	due := false
	for s.deadlines.Len() > 0 && now.After(s.deadlines[0].at) {
		e := heap.Pop(&s.deadlines).(deadlineEntry)
		if e.seq != s.deadlineSeq[e.server] {
			continue
		}
		due = true
		if obs, ok := s.observations[e.server]; ok {
			s.scheduleLocked(e.server, obs, now)
		}
	}
	if !s.graceSeen {
		if g := s.startedAt.Add(s.config.PendingGrace); !g.After(now) {
			s.graceSeen = true
			due = true
		}
	}
	if due {
		s.changes++
	}
	return due
}
