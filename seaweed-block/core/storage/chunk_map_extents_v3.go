package storage

import (
	"sort"
	"sync/atomic"
)

// The owned-map file reuses space. A candidate's new pages and root go into
// 4 KiB extents that no live root references, and the file's free tail is
// truncated once the file exceeds 4x the live bytes.
//
// Live roots are the roots the two descriptor slots name and every prepared
// candidate not yet published or superseded (an uncertain candidate stays
// live, because a failed publication latches the publisher). An extent is
// released only after a publication leaves neither slot naming it. New
// pages and the root are fsynced before a publication names them, so a
// crash leaves every slot-named root intact. Roots and pages are addressed
// by offset and SHA-256, so the on-disk format is unchanged.
//
// Map pages are read by offset only at open, before any candidate exists;
// other openers take the same exclusive volume lock.
//
// Lock order: WALStore.mu -> descMu -> liveMu (the publisher's report and
// the definite-abandon path run under descMu), and chunkLSNMapV3.mu ->
// liveMu (a prepare snapshots and registers under it). liveMu is held only
// for map and slice bookkeeping (it may allocate a slice or a map entry),
// never across I/O; incremental heap operations and reservations run under it,
// and nothing holding liveMu takes another lock.

type mapRootKeyV3 struct{ off, gen uint64 }

type mapRootExtentsV3 struct {
	rootOff, rootLen uint64         // bytes, 4 KiB aligned
	refs             mapRefSnapshot // shared immutable page references
}

// chunkMapLiveV3 is the live set of one owned map.
type chunkMapLiveV3 struct {
	pins               mapExtentPins
	roots              map[mapRootKeyV3]mapRootExtentsV3
	inflight           map[mapRootKeyV3]bool
	truncations        atomic.Uint64
	priorRefused       atomic.Uint64 // prepares refused because their prior root was released
	halfFenceFallbacks atomic.Uint64 // successful opens selecting an intact unmarked slot
	fileBytes          atomic.Uint64 // set at open, after each prepare and truncation
}

// ChunkMapStats reports the owned map file's size, the bytes its live roots
// reference, how many times its free tail was truncated, and how many
// prepares were refused because their prior root had been released.
type ChunkMapStats struct {
	LastCheckpoint                                   *MapCheckpointPhases `json:"lastCheckpoint,omitempty"`
	LastStop                                         *StoreStopPhases     `json:"lastStop,omitempty"`
	FileBytes, LiveBytes, Truncations, PriorReleased uint64
	HalfFenceFallbacks                               uint64 // since this process opened the store; not a replay/ready count
}

// registerRootV3 records a slot-named root read at open. Caller holds no lock
// other than possibly m.mu.
func (m *chunkLSNMapV3) registerRootV3(gen, rootOff, rootLen uint64, refs []mapPageRefV3) mapRefSnapshot {
	m.liveMu.Lock()
	defer m.liveMu.Unlock()
	key := mapRootKeyV3{rootOff, gen}
	if existing, ok := m.live.roots[key]; ok {
		return existing.refs
	}
	// Open may read the same pages through both slots. Intern their equal
	// immutable subtrees once, so dropping the old slot later visits only
	// differences rather than every unchanged reference.
	baseline := mapRefSnapshot{}
	for _, existing := range m.live.roots {
		baseline = existing.refs
		break
	}
	snapshot := snapshotMapRefs(refs, baseline)
	m.addRootV3(mapRootKeyV3{rootOff, gen}, mapRootExtentsV3{rootOff: rootOff, rootLen: rootLen, refs: snapshot})
	return snapshot
}

// Caller holds liveMu; the root set and its extent counts change atomically.
func (m *chunkLSNMapV3) addRootV3(key mapRootKeyV3, x mapRootExtentsV3) {
	// Pin the replacement first: shared extents never become temporarily free.
	m.live.pins.root(x, true)
	if old, ok := m.live.roots[key]; ok {
		m.live.pins.root(old, false)
	}
	m.live.roots[key] = x
}
func (m *chunkLSNMapV3) dropRootV3(key mapRootKeyV3) {
	if old, ok := m.live.roots[key]; ok {
		m.live.pins.root(old, false)
		delete(m.live.roots, key)
	}
}

// slotsPublishedV3 is the publisher's report after a successful publication
// (under descMu). Roots named by neither slot are released, and so is every
// in-flight candidate the new current generation supersedes (it can never
// be published: a publication needs a strictly higher generation).
func (m *chunkLSNMapV3) slotsPublishedV3(cur, other descriptorV3, otherValid bool) {
	m.liveMu.Lock()
	defer m.liveMu.Unlock()
	keep := map[mapRootKeyV3]bool{{cur.MapRootLocator, cur.MapGeneration}: true}
	if otherValid {
		keep[mapRootKeyV3{other.MapRootLocator, other.MapGeneration}] = true
	}
	for k := range m.live.roots {
		if keep[k] {
			delete(m.live.inflight, k)
			continue
		}
		if m.live.inflight[k] && k.gen > cur.MapGeneration {
			continue // a newer candidate, still publishable
		}
		m.dropRootV3(k)
		delete(m.live.inflight, k)
	}
}

// abandonCandidateV3 releases a prepared candidate that is known never to
// have reached a descriptor slot: its publication was refused before any
// slot I/O (a stale proof, a validation refusal, a latched fault), or its
// caller gave up before publishing. A candidate whose publication I/O
// started stays pinned (uncertain) until reopen.
func (m *chunkLSNMapV3) abandonCandidateV3(c *chunkMapCandidateV3) {
	m.liveMu.Lock()
	defer m.liveMu.Unlock()
	k := mapRootKeyV3{c.rootOffset, c.generation}
	if m.live.inflight[k] {
		delete(m.live.inflight, k)
		m.dropRootV3(k)
	}
}

// abandonV3 is the definite-abandon path for a prepared publication.
func (p *preparedMapPublicationV3) abandonV3() {
	if p != nil && p.candidate != nil && p.candidate.owner != nil {
		p.candidate.owner.abandonCandidateV3(p.candidate)
	}
}

// liveSnapshotV3 copies the live roots' extents under liveMu.
func (m *chunkLSNMapV3) liveSnapshotV3() []mapRootExtentsV3 {
	out, _ := m.liveSnapshotWithPriorV3(nil)
	return out
}

// liveSnapshotWithPriorV3 copies the live roots' extents and reports whether
// prior's root is still live, in ONE liveMu section
// (INV-WAL-V3-MAP-PRIOR-LIVE-001): the prior's extents are then in the
// snapshot exactly when the prepare may reuse its pages. A nil prior is live.
func (m *chunkLSNMapV3) liveSnapshotWithPriorV3(prior *chunkMapCandidateV3) ([]mapRootExtentsV3, bool) {
	m.liveMu.Lock()
	defer m.liveMu.Unlock()
	priorLive := true
	if prior != nil {
		_, priorLive = m.live.roots[mapRootKeyV3{prior.rootOffset, prior.generation}]
	}
	out := make([]mapRootExtentsV3, 0, len(m.live.roots))
	for _, x := range m.live.roots {
		out = append(out, x)
	}
	return out, priorLive
}

// usedPagesV3 returns the sorted, distinct 4 KiB page indexes a live-set
// snapshot references, and the live byte count. It needs no lock.
func usedPagesV3(roots []mapRootExtentsV3) ([]uint64, uint64) {
	set := map[uint64]bool{}
	for _, x := range roots {
		for p := x.rootOff / 4096; p < (x.rootOff+x.rootLen)/4096; p++ {
			set[p] = true
		}
		for i := 0; i < x.refs.len(); i++ {
			ref := x.refs.at(i)
			if !isCoverageZeroRef(ref) {
				set[ref.Offset/4096] = true
			}
		}
	}
	used := make([]uint64, 0, len(set))
	for p := range set {
		used = append(used, p)
	}
	sort.Slice(used, func(i, j int) bool { return used[i] < used[j] })
	return used, uint64(len(used)) * 4096
}

// extentAllocatorV3 hands out free 4 KiB-aligned runs, lowest first, given
// the pages in use; it grows the file only when no free run fits.
type extentAllocatorV3 struct {
	used map[uint64]bool
	end  uint64 // page index just past the file's last page
	next uint64 // scan start: pages below it were found used or allocated
}

func newExtentAllocatorV3(used []uint64, fileBytes uint64) *extentAllocatorV3 {
	a := &extentAllocatorV3{used: make(map[uint64]bool, len(used)), end: (fileBytes + 4095) / 4096}
	for _, p := range used {
		a.used[p] = true
	}
	return a
}

// alloc reserves n contiguous pages and returns the byte offset.
func (a *extentAllocatorV3) alloc(n uint64) uint64 {
	run, start := uint64(0), uint64(0)
	for p := a.next; p < a.end; p++ {
		if a.used[p] {
			run = 0
			if p == a.next {
				a.next++
			}
			continue
		}
		if run == 0 {
			start = p
		}
		run++
		if run == n {
			for q := start; q < start+n; q++ {
				a.used[q] = true
			}
			if start == a.next {
				a.next = start + n
			}
			return start * 4096
		}
	}
	if run > 0 && start+run == a.end { // a free run at the end grows in place
		for q := start; q < a.end; q++ {
			a.used[q] = true
		}
		need := n - run
		for q := a.end; q < a.end+need; q++ {
			a.used[q] = true
		}
		a.end += need
		return start * 4096
	}
	off := a.end * 4096
	for q := a.end; q < a.end+n; q++ {
		a.used[q] = true
	}
	a.end += n
	return off
}

// Stats reports the map file's size, live bytes and truncations. The live
// bytes include fresh reservations in an in-progress preparation.
func (m *chunkLSNMapV3) Stats() ChunkMapStats {
	m.liveMu.Lock()
	live := uint64(len(m.live.pins.pages)) * 4096
	m.liveMu.Unlock()
	return ChunkMapStats{FileBytes: m.live.fileBytes.Load(), LiveBytes: live, Truncations: m.live.truncations.Load(), PriorReleased: m.live.priorRefused.Load(), HalfFenceFallbacks: m.live.halfFenceFallbacks.Load()}
}

// ChunkMapStatsV3 reports the owned map file's bounded-growth counters, or
// the zero value when the store has no owned map. Close clears the map
// under lifecycleMu, so the read holds it shared.
func (s *WALStore) ChunkMapStatsV3() ChunkMapStats {
	s.lifecycleMu.RLock()
	defer s.lifecycleMu.RUnlock()
	stats := ChunkMapStats{LastCheckpoint: s.closedCheckpoint.Load(), LastStop: s.lastStop.Load()}
	if s.v3 != nil && s.v3.ownedMap != nil {
		stats = s.v3.ownedMap.Stats()
		stats.LastCheckpoint = s.v3.ownedMap.lastCheckpoint.Load()
		stats.LastStop = s.lastStop.Load()
	}
	return stats
}
