package posixlock

import (
	"errors"
	"math"
	"sync"
	"time"
)

// Manager is the owner filer's in-memory authority for POSIX advisory locks
// across inodes. Lock state lives here, not in replicated metadata: it is
// transient coordination, so keeping it out of the meta-log avoids churn and
// does not pollute what subscribers see (the distributed lock manager holds its
// locks the same way). A `Set` per inode key, plus a session index so a dead
// mount's locks are reaped in O(locks held) rather than by scanning every inode.
//
// key is an opaque inode identity supplied by the caller — the file's path, or
// "hl:"+hex(HardLinkId) for a hardlinked inode — so all names of one inode share
// a Set. The Manager is safe for concurrent use.
//
// Unscoped sessions (empty Principal) are leased as a whole once they renew,
// and also per key when their requests carry a Lease, like scoped ones: a mount
// that re-asserts every lock it holds does not hold a key it no longer names.
// A scoped session is always leased per key from its first acquisition: the lease ends
// at the earlier of Lease.TTL after its last acquisition or renewal on that key
// and Lease.NotAfter; no request moves it earlier, so a late request under an
// older token cannot cut short a replacement's renewal. A renewal also extends
// the session's other keys taken under the same Lease.Grant, skipping the scan
// while those keys already last long enough, so a mount renewing many keys one
// by one costs linear, not quadratic, work. Expired scoped locks are dropped
// before any operation on their key, so they never block a new holder until
// the next sweep.
type Manager struct {
	mu       sync.Mutex
	now      func() time.Time
	byKey    map[string]*Set               // inode key -> held locks
	sessions map[Session]*sessionState     // session -> keys it holds locks on, and its leases
	changes  map[string]map[Session]change // inode key -> what the sessions changed under a lock there
}

// change is the newest change a session has made when it gave up a write lock.
type change struct {
	tsNs    int64     // its position in the metadata log
	notedAt time.Time // when the lock was given up
}

// changeKept is how long a change is kept for the next holders of a lock. A
// mount follows the metadata log within a second, but for a filer that is gone
// it can wait for up to two minutes.
const changeKept = 2 * time.Minute

// sessionState is one session's index and lease state. keys maps each key the
// session holds locks on to its lease there, zero for an unscoped session that
// is leased only as a whole.
// lastSeen is an unscoped session's last keepalive or grant, zero until it renews:
// only renewing sessions are leased. floors maps a scoped session's grant to the
// deadline every live key under it reaches.
//
// pass counts an unscoped session's rounds of re-assertions seen here. round names
// the latest, and named is when a key was last re-asserted in any.
type sessionState struct {
	keys     map[string]keyLease
	lastSeen time.Time
	floors   map[string]time.Time
	named    time.Time
	round    int64
	pass     uint64
}

// ErrLeaseEnded refuses a scoped lock whose lease would end before it is
// granted, such as a request admitted just before its token expired.
var ErrLeaseEnded = errors.New("posix lock lease has already ended")

// Session is a mount session under the authority that holds it. Sid is chosen
// by the client; Principal, set by the server from the verified credential, is
// empty for unscoped callers.
type Session struct {
	Principal string
	Sid       uint64
}

// Lease bounds a session's hold on a key. A scoped session always has one. An
// unscoped session has one when TTL is set, without NotAfter: it re-asserts every
// lock it holds, in one round after the other, whose increasing Round each
// re-assertion carries. A key's lease does not end while the session goes on with
// them and may not have come to it yet.
//
// Grant identifies the authority the caller holds, such as a digest of its
// verified grants. A key remembers the Grant it was acquired or re-asserted
// under, and a renewal under the same non-empty Grant extends every such key of
// the session: the caller could renew each of them on its own, and renewing
// them together keeps a mount that holds many keys from losing some while it
// renews them one by one. A key taken under another Grant, or under none, is
// renewed only by name.
type Lease struct {
	TTL      time.Duration
	NotAfter time.Time
	Grant    string
	Round    int64
}

// keyLease is a session's lease on one key, without a deadline when an unscoped
// session is leased only as a whole. pass is the session's when the key was last
// granted or re-asserted.
type keyLease struct {
	deadline time.Time
	grant    string
	ttl      time.Duration
	pass     uint64
}

func NewManager() *Manager {
	return NewManagerWithClock(time.Now)
}

// NewManagerWithClock returns a Manager whose leases follow now.
func NewManagerWithClock(now func() time.Time) *Manager {
	return &Manager{
		now:      now,
		byKey:    make(map[string]*Set),
		sessions: make(map[Session]*sessionState),
		changes:  make(map[string]map[Session]change),
	}
}

// Renew records a keepalive from a session. An unscoped session is placed under
// lease management as a whole, regardless of key: only sessions that have
// renewed are subject to ReapExpired, so a session that never sends keepalives
// (e.g. before the mount keepalive exists) is never reaped. A scoped session
// renews its existing lease on key, keeping the Grant the key was taken under,
// and its other live leases taken under lease.Grant.
func (m *Manager) Renew(key string, ss Session, lease Lease) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if ss.Principal == "" {
		m.session(ss).lastSeen = m.now()
		return
	}
	m.live(key)
	if st := m.sessions[ss]; st != nil {
		if l, held := st.keys[key]; held {
			l.deadline = laterOf(l.deadline, m.deadline(lease))
			st.keys[key] = l
			st.lowerFloor(l)
		}
	}
	m.renewGrant(ss, lease)
}

// ReapExpired releases the locks of every leased unscoped session whose last
// keepalive is older than ttl — a dead or partitioned mount — and of every
// lease on a key past its deadline. Unscoped sessions that never renewed and
// have no such lease are left untouched. Returns the reaped session ids.
func (m *Manager) ReapExpired(ttl time.Duration) []uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	m.forgetChanges(now)
	cutoff := now.Add(-ttl)
	var reaped []uint64
	for ss, st := range m.sessions {
		if ss.Principal == "" && !st.lastSeen.IsZero() && !st.lastSeen.After(cutoff) {
			for key := range st.keys {
				m.releaseOn(key, ss)
			}
			delete(m.sessions, ss)
			reaped = append(reaped, ss.Sid)
			continue
		}
		expired := false
		for key, l := range st.keys {
			if !st.ended(ss, l, now) {
				continue
			}
			m.releaseOn(key, ss)
			m.deindex(ss, key)
			expired = true
		}
		if expired {
			reaped = append(reaped, ss.Sid)
		}
	}
	return reaped
}

// TryLock grants lk on key, or returns the conflicting lock and false. The set
// is created on first use and dropped again when it empties. A grant to a
// scoped session, or one with a lease, starts or extends the lease on key; when
// a scoped session's has already ended, nothing is granted and the error is
// ErrLeaseEnded.
func (m *Manager) TryLock(key string, lk Range, lease Lease) (Range, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if lk.Principal != "" && !m.now().Before(m.deadline(lease)) {
		return Range{}, false, ErrLeaseEnded
	}
	s := m.live(key)
	created := s == nil
	if created {
		s = &Set{}
	}
	if c, granted := s.Acquire(lk); !granted {
		return c, false, nil
	}
	if created {
		m.byKey[key] = s
	}
	m.index(lk.Session(), key)
	if lk.Principal != "" || lease.TTL > 0 {
		m.lease(lk.Session(), key, lease)
	}
	// Without a lock to renew, the session's last keepalive can be long ago. It is
	// alive all the same, and has a TTL for the next one.
	if st := m.session(lk.Session()); !st.lastSeen.IsZero() {
		st.lastSeen = m.now()
	}
	return Range{}, true, nil
}

// Track records a lock the server already granted, without arbitration. A mount
// uses it to mirror its own held locks so it can re-assert them to the inode's
// current owner filer after an ownership change or owner restart.
func (m *Manager) Track(key string, lk Range) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.byKey[key]
	if !ok {
		s = &Set{}
		m.byKey[key] = s
	}
	s.Grant(lk)
	m.index(lk.Session(), key)
}

// Snapshot returns a copy of the held locks per key. A mount calls it to drive
// re-assertion keepalives; the filer never does.
func (m *Manager) Snapshot() map[string][]Range {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string][]Range, len(m.byKey))
	for key, s := range m.byKey {
		out[key] = append([]Range(nil), s.locks...)
	}
	return out
}

// Held returns a copy of the locks held on key.
func (m *Manager) Held(key string) []Range {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.live(key)
	if s == nil {
		return nil
	}
	return append([]Range(nil), s.locks...)
}

// Reassert rebuilds session ss's locks on key from the client's authoritative
// list, renewing the lease. It replaces ss's existing locks on the key, then
// re-acquires each asserted lock as ss — arbitrating against other sessions so
// it never double-grants. Locks that lost to another session in a migration
// window are returned as conflicts. A scoped re-assertion also renews ss's other
// live leases taken under lease.Grant, as Renew does. An unscoped one is leased
// on key when the re-assertion carries a lease. The owner filer calls this on a
// re-assertion keepalive.
func (m *Manager) Reassert(key string, ss Session, locks []Range, lease Lease) (conflicts []Range) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if ss.Principal == "" {
		st := m.session(ss)
		st.lastSeen = m.now()
		if lease.Round > st.round {
			st.round = lease.Round
			st.pass++
		}
		if lease.Round != 0 {
			st.named = st.lastSeen
		}
	}

	s := m.live(key)
	if s == nil {
		if len(locks) == 0 {
			return nil
		}
		s = &Set{}
		m.byKey[key] = s
	}
	s.ReleaseSession(ss)
	for _, lk := range locks {
		lk.Sid, lk.Principal = ss.Sid, ss.Principal
		if c, granted := s.Acquire(lk); !granted {
			conflicts = append(conflicts, c)
		}
	}
	if setHasSession(s, ss) {
		m.index(ss, key)
		if ss.Principal != "" || lease.TTL > 0 {
			m.lease(ss, key, lease)
		} else {
			// An older filer on the way leaves the lease out: the session has one as
			// a whole.
			m.session(ss).keys[key] = keyLease{}
		}
	} else {
		m.deindex(ss, key)
	}
	if s.Empty() {
		delete(m.byKey, key)
	}
	if ss.Principal != "" {
		m.renewGrant(ss, lease)
	}
	return conflicts
}

// Unlock releases lk's owner's locks within its namespace over lk's range.
func (m *Manager) Unlock(key string, lk Range) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.live(key)
	if s == nil {
		return
	}
	s.Release(lk)
	m.afterRelease(key, s, lk.Session())
}

// GetLk reports the lock that would block proposed on key, if any.
func (m *Manager) GetLk(key string, proposed Range) (Range, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.live(key)
	if s == nil {
		return Range{}, false
	}
	return s.Conflict(proposed)
}

// ReleasePosixOwner drops (ss, owner)'s fcntl locks on key — the flush-time path.
func (m *Manager) ReleasePosixOwner(key string, ss Session, owner uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.live(key)
	if s == nil {
		return
	}
	s.ReleasePosixOwner(ss, owner)
	m.afterRelease(key, s, ss)
}

// ReleaseFlockOwner drops (ss, owner)'s flock locks on key — the release-time path.
func (m *Manager) ReleaseFlockOwner(key string, ss Session, owner uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.live(key)
	if s == nil {
		return
	}
	s.ReleaseFlockOwner(ss, owner)
	m.afterRelease(key, s, ss)
}

// ReleaseSession drops every lock held by a session across all inodes it touched,
// reaping a mount whose lease expired. O(locks held by the session).
func (m *Manager) ReleaseSession(ss Session) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if st := m.sessions[ss]; st != nil {
		for key := range st.keys {
			m.releaseOn(key, ss)
		}
	}
	delete(m.sessions, ss)
}

// releaseOn drops ss's locks on key, and the set when it empties.
func (m *Manager) releaseOn(key string, ss Session) {
	s := m.byKey[key]
	if s == nil {
		return
	}
	s.ReleaseSession(ss)
	if s.Empty() {
		delete(m.byKey, key)
	}
}

// ended reports whether ss's lease l on a key it holds locks on has run out. An
// unscoped session without a deadline there is leased as a whole, or not at all.
// One that is still renewing has given the key up once two whole rounds left it
// out: with many keys or a slow filer, a round can take longer than the lease.
func (st *sessionState) ended(ss Session, l keyLease, now time.Time) bool {
	if ss.Principal != "" {
		return !now.Before(l.deadline)
	}
	if l.deadline.IsZero() || now.Before(l.deadline) {
		return false
	}
	return !now.Before(st.named.Add(l.ttl)) || st.pass > l.pass+2
}

// live returns key's set after dropping the locks of sessions whose lease on
// key has ended, or nil when nothing is held.
func (m *Manager) live(key string) *Set {
	s := m.byKey[key]
	if s == nil {
		return nil
	}
	now := m.now()
	// One pass finds the expired sessions and one more drops all their ranges,
	// however many sessions expired and ranges they hold.
	var expired map[Session]struct{}
	for _, l := range s.locks {
		ss := l.Session()
		if _, seen := expired[ss]; seen {
			continue
		}
		st := m.sessions[ss]
		if st == nil {
			st = &sessionState{}
		}
		if !st.ended(ss, st.keys[key], now) {
			continue
		}
		if expired == nil {
			expired = make(map[Session]struct{})
		}
		expired[ss] = struct{}{}
	}
	if expired != nil {
		s.remove(func(h Range) bool {
			_, gone := expired[h.Session()]
			return gone
		}, 0, math.MaxUint64)
		for ss := range expired {
			m.deindex(ss, key)
		}
	}
	if s.Empty() {
		delete(m.byKey, key)
		return nil
	}
	return s
}

// lease sets ss's lease on key to lease's deadline, held under lease.Grant.
func (m *Manager) lease(ss Session, key string, lease Lease) {
	st := m.session(ss)
	l := st.keys[key]
	l.deadline, l.grant, l.ttl, l.pass = laterOf(l.deadline, m.deadline(lease)), lease.Grant, lease.TTL, st.pass
	st.keys[key] = l
	st.lowerFloor(l)
}

// lowerFloor keeps the floor for l.grant at or below l's deadline, so a key
// leased for less than the last same-grant renewal gave its peers is never
// skipped by the next one.
func (st *sessionState) lowerFloor(l keyLease) {
	if f, ok := st.floors[l.grant]; ok && l.deadline.Before(f) {
		st.floors[l.grant] = l.deadline
	}
}

// deadline is the earlier of lease.TTL from now and lease.NotAfter, if set.
func (m *Manager) deadline(lease Lease) time.Time {
	deadline := m.now().Add(lease.TTL)
	if !lease.NotAfter.IsZero() && lease.NotAfter.Before(deadline) {
		deadline = lease.NotAfter
	}
	return deadline
}

// renewGrant extends ss's leases taken under lease.Grant to lease's deadline.
// A lease that has already ended stays ended even before it is swept, so when
// a lease ends never depends on when the sweep runs.
//
// A mount renews its keys one by one, and a scan per renewal would cost N² for
// N keys. So the scan is skipped while every live key under the grant already
// lasts until the earlier of lease's deadline and three quarters of a TTL from
// now: the floor the last scan set, lowered by any key leased for less since.
// A renewal with a later deadline than the floor, such as one under a
// replacement token that expires later, scans as soon as the floor falls short.
func (m *Manager) renewGrant(ss Session, lease Lease) {
	st := m.sessions[ss]
	if lease.Grant == "" || st == nil {
		return
	}
	now, deadline := m.now(), m.deadline(lease)
	enough := now.Add(lease.TTL * 3 / 4)
	if deadline.Before(enough) {
		enough = deadline
	}
	if f, ok := st.floors[lease.Grant]; ok && !f.Before(enough) {
		return
	}
	renewed := false
	for key, l := range st.keys {
		if l.grant == lease.Grant && now.Before(l.deadline) {
			l.deadline = laterOf(l.deadline, deadline)
			st.keys[key] = l
			renewed = true
		}
	}
	if !renewed {
		return
	}
	if st.floors == nil {
		st.floors = make(map[string]time.Time)
	}
	st.floors[lease.Grant] = deadline
}

func laterOf(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// afterRelease prunes the session index when ss no longer holds any lock on key,
// and drops the set when it empties. Only ss's presence can have changed, since
// a release only removes ss's locks.
func (m *Manager) afterRelease(key string, s *Set, ss Session) {
	if s.Empty() {
		delete(m.byKey, key)
		m.deindex(ss, key)
		return
	}
	if !setHasSession(s, ss) {
		m.deindex(ss, key)
	}
}

// session returns ss's state, creating it on first use.
func (m *Manager) session(ss Session) *sessionState {
	st := m.sessions[ss]
	if st == nil {
		st = &sessionState{keys: make(map[string]keyLease)}
		m.sessions[ss] = st
	}
	return st
}

func (m *Manager) index(ss Session, key string) {
	st := m.session(ss)
	if _, ok := st.keys[key]; !ok {
		st.keys[key] = keyLease{}
	}
}

// deindex forgets that ss holds locks on key, along with its lease there. A
// session holding no keys is forgotten, with its floors, unless it is an
// unscoped session that has renewed.
func (m *Manager) deindex(ss Session, key string) {
	st := m.sessions[ss]
	if st == nil {
		return
	}
	delete(st.keys, key)
	if len(st.keys) == 0 && st.lastSeen.IsZero() {
		delete(m.sessions, ss)
	}
}

func setHasSession(s *Set, ss Session) bool {
	for _, l := range s.Locks() {
		if l.Session() == ss {
			return true
		}
	}
	return false
}

// NoteChange keeps the newest change ss has made, by its position in the
// metadata log, for the next holders of a lock on key: ss calls it before it
// gives up a write lock there.
func (m *Manager) NoteChange(key string, ss Session, tsNs int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	bySession := m.changes[key]
	if bySession == nil {
		bySession = make(map[Session]change)
		m.changes[key] = bySession
	}
	bySession[ss] = change{tsNs: max(tsNs, bySession[ss].tsNs), notedAt: m.now()}
}

// ChangedByOthers returns the newest change that a session other than ss has
// lately noted on key, or 0.
func (m *Manager) ChangedByOthers(key string, ss Session) (tsNs int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for by, c := range m.changes[key] {
		if by != ss {
			tsNs = max(tsNs, c.tsNs)
		}
	}
	return tsNs
}

// forgetChanges drops the changes noted longer ago than changeKept.
func (m *Manager) forgetChanges(now time.Time) {
	for key, bySession := range m.changes {
		for ss, c := range bySession {
			if now.Sub(c.notedAt) > changeKept {
				delete(bySession, ss)
			}
		}
		if len(bySession) == 0 {
			delete(m.changes, key)
		}
	}
}
