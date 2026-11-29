package posixlock

import (
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"
)

type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t
}

func newScopedTestManager() (*Manager, *testClock, time.Time) {
	start := time.Unix(1_000_000, 0)
	clock := &testClock{now: start}
	return NewManagerWithClock(clock.Now), clock, start
}

func TestManagerOwnersWithEqualSidAndOwnerDifferUnderAnotherPrincipal(t *testing.T) {
	m, _, start := newScopedTestManager()
	lease := Lease{TTL: 15 * time.Second, NotAfter: start.Add(time.Hour)}
	holder := Range{Start: 0, End: 99, Type: Write, Sid: 1, Owner: 1, Pid: 7, Principal: "a"}
	if _, granted, _ := m.TryLock("k", holder, lease); !granted {
		t.Fatal("holder should be granted")
	}
	for _, other := range []string{"b", ""} {
		same := holder
		same.Principal = other
		if c, granted, _ := m.TryLock("k", same, lease); granted || c.Pid != 7 {
			t.Fatalf("principal %q with the holder's sid/owner must conflict, got granted=%v conflict=%+v", other, granted, c)
		}
		if _, found := m.GetLk("k", same); !found {
			t.Fatalf("GET_LK under principal %q must report the holder", other)
		}
		unlock := same
		unlock.Type, unlock.Start, unlock.End = Unlock, 10, 20
		m.Unlock("k", unlock)
		m.ReleasePosixOwner("k", same.Session(), same.Owner)
		m.ReleaseSession(same.Session())
		m.Reassert("k", same.Session(), []Range{same}, lease)
		m.Renew("k", same.Session(), lease)
	}
	if got := m.Snapshot()["k"]; !reflect.DeepEqual(got, []Range{holder}) {
		t.Fatalf("holder's lock changed by other principals: %+v", got)
	}
	if _, found := m.GetLk("k", holder); found {
		t.Fatal("the holder must not conflict with itself")
	}
}

func TestManagerAdjacentRangesOfDifferentPrincipalsNeverCoalesce(t *testing.T) {
	m, _, start := newScopedTestManager()
	lease := Lease{TTL: 15 * time.Second, NotAfter: start.Add(time.Hour)}
	m.TryLock("k", Range{Start: 0, End: 9, Type: Read, Sid: 1, Owner: 1, Principal: "a"}, lease)
	m.TryLock("k", Range{Start: 10, End: 19, Type: Read, Sid: 1, Owner: 1, Principal: "b"}, lease)
	m.TryLock("k", Range{Start: 20, End: 29, Type: Read, Sid: 1, Owner: 1}, lease)
	if got := m.Snapshot()["k"]; len(got) != 3 {
		t.Fatalf("ranges of different principals must stay separate, got %+v", got)
	}
	// A partial unlock by one principal splits only its own range.
	m.Unlock("k", Range{Start: 3, End: 5, Type: Unlock, Sid: 1, Owner: 1, Principal: "a"})
	if got := m.Snapshot()["k"]; len(got) != 4 || got[0].End != 2 || got[1].Start != 6 || got[2].Principal != "b" {
		t.Fatalf("partial unlock should split only principal a's range, got %+v", got)
	}
}

func TestManagerScopedLeaseEndsAtEarlierOfTTLAndNotAfter(t *testing.T) {
	cases := []struct {
		name     string
		notAfter time.Duration
		ends     time.Duration
	}{
		{name: "ttl first", notAfter: time.Hour, ends: 15 * time.Second},
		{name: "token expiry first", notAfter: 5 * time.Second, ends: 5 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m, clock, start := newScopedTestManager()
			lk := Range{Start: 0, End: 99, Type: Write, Sid: 1, Owner: 1, Principal: "a"}
			m.TryLock("k", lk, Lease{TTL: 15 * time.Second, NotAfter: start.Add(tc.notAfter)})
			other := Range{Start: 0, End: 99, Type: Write, Sid: 2, Owner: 1, Principal: "b"}

			clock.Set(start.Add(tc.ends - time.Nanosecond))
			if _, found := m.GetLk("k", other); !found {
				t.Fatal("lease must hold until its deadline")
			}
			clock.Set(start.Add(tc.ends))
			if _, granted, _ := m.TryLock("k", other, Lease{TTL: 15 * time.Second, NotAfter: start.Add(time.Hour)}); !granted {
				t.Fatal("an expired lease must not block a new holder")
			}
			if _, ok := m.bySession[lk.Session()]; ok {
				t.Fatal("expired session should be gone from the index")
			}
			if _, ok := m.leases[lk.Session()]; ok {
				t.Fatal("expired lease should be forgotten")
			}
		})
	}
}

func TestManagerScopedRenewalExtendsOnlyTheRenewedKey(t *testing.T) {
	m, clock, start := newScopedTestManager()
	lease := Lease{TTL: 15 * time.Second, NotAfter: start.Add(time.Hour)}
	ss := Session{Principal: "a", Sid: 1}
	m.TryLock("a", Range{Start: 0, End: 9, Type: Write, Sid: 1, Owner: 1, Principal: "a"}, lease)
	m.TryLock("b", Range{Start: 0, End: 9, Type: Write, Sid: 1, Owner: 1, Principal: "a"}, lease)

	clock.Set(start.Add(10 * time.Second))
	m.Renew("a", ss, lease)
	clock.Set(start.Add(15 * time.Second))
	other := Range{Start: 0, End: 9, Type: Write, Sid: 2, Owner: 1, Principal: "b"}
	if _, found := m.GetLk("a", other); !found {
		t.Fatal("renewed key a must still be held")
	}
	if _, found := m.GetLk("b", other); found {
		t.Fatal("key b was not renewed and must have expired")
	}
	if m.leases[ss]["b"] != (keyLease{}) || m.bySession[ss]["b"] {
		t.Fatal("key b's lease and index entry should be gone")
	}
	clock.Set(start.Add(25 * time.Second))
	if _, found := m.GetLk("a", other); found {
		t.Fatal("key a's renewed lease ends 15s after the renewal")
	}
}

func TestManagerScopedRenewWithoutLocksLeasesNothing(t *testing.T) {
	m, _, start := newScopedTestManager()
	m.Renew("k", Session{Principal: "a", Sid: 1}, Lease{TTL: 15 * time.Second, NotAfter: start.Add(time.Hour)})
	if len(m.leases) != 0 || len(m.lastSeen) != 0 {
		t.Fatalf("a renewal of nothing must record nothing: leases=%v lastSeen=%v", m.leases, m.lastSeen)
	}
}

func TestManagerReapExpiredDropsScopedLeasesAndKeepsUnleasedUnscopedLocks(t *testing.T) {
	m, clock, start := newScopedTestManager()
	lease := Lease{TTL: 15 * time.Second, NotAfter: start.Add(time.Hour)}
	m.TryLock("scoped", Range{Start: 0, End: 9, Type: Write, Sid: 1, Owner: 1, Principal: "a"}, lease)
	m.TryLock("unscoped", Range{Start: 0, End: 9, Type: Write, Sid: 1, Owner: 1}, lease)

	clock.Set(start.Add(time.Hour))
	if reaped := m.ReapExpired(15 * time.Second); len(reaped) != 1 || reaped[0] != 1 {
		t.Fatalf("only the scoped lease should be reaped, got %v", reaped)
	}
	held := m.Snapshot()
	if len(held["scoped"]) != 0 || len(held["unscoped"]) != 1 {
		t.Fatalf("sweep should drop the scoped lock and keep the never-renewed unscoped one: %+v", held)
	}
	if len(m.leases) != 0 {
		t.Fatalf("reaped leases should be forgotten: %v", m.leases)
	}
	if !m.bySession[Session{Sid: 1}]["unscoped"] {
		t.Fatal("the unscoped session's index must survive")
	}
}

func TestManagerExpiredScopedSessionWithManyRangesIsDroppedWhole(t *testing.T) {
	m, clock, start := newScopedTestManager()
	lease := Lease{TTL: 15 * time.Second, NotAfter: start.Add(time.Hour)}
	keep := Range{Start: 0, End: 9, Type: Read, Sid: 2, Owner: 2, Principal: "b"}
	if _, granted, _ := m.TryLock("k", keep, lease); !granted {
		t.Fatal("unexpired holder should be granted")
	}
	// Disjoint ranges that never coalesce, interleaved with another session's.
	for i := uint64(1); i <= 50; i++ {
		lk := Range{Start: i * 100, End: i*100 + 9, Type: Write, Sid: 1, Owner: 1, Principal: "a"}
		if _, granted, _ := m.TryLock("k", lk, lease); !granted {
			t.Fatalf("range %d should be granted", i)
		}
	}
	clock.Set(start.Add(10 * time.Second))
	m.Renew("k", keep.Session(), lease)
	clock.Set(start.Add(16 * time.Second))

	other := Range{Start: 100, End: 5009, Type: Write, Sid: 3, Owner: 3, Principal: "c"}
	if c, granted, _ := m.TryLock("k", other, lease); !granted {
		t.Fatalf("expired session's ranges should be gone, conflict %+v", c)
	}
	expired := Session{Principal: "a", Sid: 1}
	if _, indexed := m.bySession[expired]; indexed {
		t.Fatal("expired session is still indexed")
	}
	if got := m.Snapshot()["k"]; len(got) != 2 || got[0] != keep {
		t.Fatalf("unexpired holder or new grant missing: %+v", got)
	}
}

func TestManagerSeveralExpiredScopedSessionsAreDroppedTogether(t *testing.T) {
	m, clock, start := newScopedTestManager()
	lease := Lease{TTL: 15 * time.Second, NotAfter: start.Add(time.Hour)}
	keep := Range{Start: 0, End: 9, Type: Read, Sid: 9, Owner: 9, Principal: "keep"}
	m.TryLock("k", keep, lease)
	for i := uint64(1); i <= 20; i++ {
		principal := []string{"a", "b", "c"}[i%3]
		lk := Range{Start: i * 100, End: i*100 + 9, Type: Read, Sid: i % 3, Owner: 1, Principal: principal}
		if _, granted, _ := m.TryLock("k", lk, lease); !granted {
			t.Fatalf("range %d should be granted", i)
		}
	}
	clock.Set(start.Add(10 * time.Second))
	m.Renew("k", keep.Session(), lease)
	clock.Set(start.Add(16 * time.Second))

	if got := m.Snapshot()["k"]; len(got) != 21 {
		t.Fatalf("snapshot should not reap, got %d ranges", len(got))
	}
	if _, found := m.GetLk("k", Range{Start: 100, End: 2009, Type: Write, Sid: 5, Owner: 5, Principal: "w"}); found {
		t.Fatal("ranges of the expired sessions are still held")
	}
	for _, p := range []string{"a", "b", "c"} {
		for sid := uint64(0); sid < 3; sid++ {
			if _, indexed := m.bySession[Session{Principal: p, Sid: sid}]; indexed {
				t.Fatalf("expired session %s/%d is still indexed", p, sid)
			}
		}
	}
	if got := m.Snapshot()["k"]; len(got) != 1 || got[0] != keep {
		t.Fatalf("only the renewed holder should remain: %+v", got)
	}
}

func TestManagerScopedRenewalExtendsTheSessionsKeysUnderTheSameGrant(t *testing.T) {
	// A bare keepalive keeps the grant a key was taken under; a re-assertion
	// takes the key again, under the request's grant.
	renewals := []struct {
		name      string
		renew     func(m *Manager, key string, ss Session, lease Lease)
		keptGrant string
	}{
		{name: "bare keepalive", keptGrant: "narrow", renew: func(m *Manager, key string, ss Session, lease Lease) { m.Renew(key, ss, lease) }},
		{name: "reassertion", keptGrant: "g", renew: func(m *Manager, key string, ss Session, lease Lease) {
			m.Reassert(key, ss, []Range{{Start: 0, End: 9, Type: Write, Owner: 1}}, lease)
		}},
	}
	for _, r := range renewals {
		t.Run(r.name, func(t *testing.T) {
			m, clock, start := newScopedTestManager()
			lease := func(grant string) Lease {
				return Lease{TTL: 15 * time.Second, NotAfter: start.Add(time.Hour), Grant: grant}
			}
			lock := func(key, principal string, sid uint64, grant string) {
				lk := Range{Start: 0, End: 9, Type: Write, Sid: sid, Owner: 1, Principal: principal}
				if _, granted, _ := m.TryLock(key, lk, lease(grant)); !granted {
					t.Fatalf("%s should be granted", key)
				}
			}
			ss := Session{Principal: "a", Sid: 1}
			for _, key := range []string{"k1", "k2", "k3"} {
				lock(key, "a", 1, "g")
			}
			lock("narrow1", "a", 1, "narrow")
			lock("narrow2", "a", 1, "narrow")
			lock("other-sid", "a", 2, "g")
			lock("other-principal", "b", 1, "g")

			clock.Set(start.Add(10 * time.Second))
			r.renew(m, "k1", ss, lease("g"))
			r.renew(m, "narrow1", ss, lease("g"))

			clock.Set(start.Add(25*time.Second - time.Nanosecond))
			probe := Range{Start: 0, End: 9, Type: Write, Sid: 9, Owner: 9, Principal: "probe"}
			for key, want := range map[string]bool{
				"k1": true, "k2": true, "k3": true, // same session, same grant
				"narrow1":         true,  // renewed by name
				"narrow2":         false, // another grant, not named
				"other-sid":       false,
				"other-principal": false,
			} {
				if _, held := m.GetLk(key, probe); held != want {
					t.Errorf("%s held=%v, want %v", key, held, want)
				}
			}
			if got := m.leases[ss]["narrow1"].grant; got != r.keptGrant {
				t.Fatalf("narrow1 is held under grant %q, want %q", got, r.keptGrant)
			}
			clock.Set(start.Add(25 * time.Second))
			for _, key := range []string{"k1", "k2", "k3", "narrow1"} {
				if _, held := m.GetLk(key, probe); held {
					t.Errorf("%s should end 15s after the renewal", key)
				}
			}
		})
	}
}

func TestManagerSameGrantRenewalIsBoundedAndDoesNotReviveEndedLeases(t *testing.T) {
	m, clock, start := newScopedTestManager()
	ss := Session{Principal: "a", Sid: 1}
	lease := Lease{TTL: 15 * time.Second, NotAfter: start.Add(time.Hour), Grant: "g"}
	lk := Range{Start: 0, End: 9, Type: Write, Sid: 1, Owner: 1, Principal: "a"}
	probe := Range{Start: 0, End: 9, Type: Write, Sid: 9, Owner: 9, Principal: "probe"}
	m.TryLock("ended", lk, lease)
	clock.Set(start.Add(10 * time.Second))
	m.TryLock("live", lk, lease)
	m.TryLock("bounded", lk, lease)

	// "ended" lapsed at 15s and has not been swept; a renewal must not revive it.
	clock.Set(start.Add(15 * time.Second))
	expiring := lease
	expiring.NotAfter = start.Add(28 * time.Second)
	m.Renew("live", ss, expiring)
	if _, held := m.GetLk("ended", probe); held {
		t.Fatal("a same-grant renewal revived an ended lease")
	}
	clock.Set(start.Add(28*time.Second - time.Nanosecond))
	if _, held := m.GetLk("bounded", probe); !held {
		t.Fatal("bounded should be held until the renewal's NotAfter")
	}
	clock.Set(start.Add(28 * time.Second))
	for _, key := range []string{"live", "bounded"} {
		if _, held := m.GetLk(key, probe); held {
			t.Fatalf("%s outlived the renewal's NotAfter", key)
		}
	}
}

func TestManagerScopedTryLockRefusesALeaseThatHasAlreadyEnded(t *testing.T) {
	m, _, start := newScopedTestManager()
	lk := Range{Start: 0, End: 9, Type: Write, Sid: 1, Owner: 1, Principal: "a"}
	probe := Range{Start: 0, End: 9, Type: Write, Sid: 9, Owner: 9, Principal: "probe"}

	// The token expired while the request waited for the manager.
	ended := Lease{TTL: 15 * time.Second, NotAfter: start, Grant: "g"}
	if _, granted, err := m.TryLock("k", lk, ended); granted || !errors.Is(err, ErrLeaseEnded) {
		t.Fatalf("granted=%v err=%v, want a refusal with ErrLeaseEnded", granted, err)
	}
	if _, held := m.GetLk("k", probe); held {
		t.Fatal("a refused grant must leave no lock behind")
	}
	if len(m.bySession) != 0 || len(m.leases) != 0 || len(m.byKey) != 0 {
		t.Fatalf("a refused grant must leave no state: %v %v %v", m.bySession, m.leases, m.byKey)
	}

	live := Lease{TTL: 15 * time.Second, NotAfter: start.Add(time.Nanosecond), Grant: "g"}
	if _, granted, err := m.TryLock("k", lk, live); !granted || err != nil {
		t.Fatalf("granted=%v err=%v, want a grant while the lease is still running", granted, err)
	}
	// Unscoped locks carry no lease.
	unscoped := Range{Start: 0, End: 9, Type: Write, Sid: 2, Owner: 1}
	if _, granted, err := m.TryLock("u", unscoped, Lease{}); !granted || err != nil {
		t.Fatalf("granted=%v err=%v, want an unscoped grant", granted, err)
	}
}

func TestManagerSameGrantRenewalSkipsTheScanWhileKeysLastLongEnough(t *testing.T) {
	m, clock, start := newScopedTestManager()
	ss := Session{Principal: "a", Sid: 1}
	lease := Lease{TTL: 16 * time.Second, NotAfter: start.Add(time.Hour), Grant: "g"}
	lk := Range{Start: 0, End: 9, Type: Write, Sid: 1, Owner: 1, Principal: "a"}
	for _, key := range []string{"k1", "k2", "k3"} {
		m.TryLock(key, lk, lease)
	}
	deadlines := func() []time.Duration {
		var out []time.Duration
		for _, key := range []string{"k1", "k2", "k3"} {
			out = append(out, m.leases[ss][key].deadline.Sub(start))
		}
		return out
	}
	steps := []struct {
		at   time.Duration
		key  string
		want []time.Duration
	}{
		// Scans: every key ends at 26s.
		{10 * time.Second, "k1", []time.Duration{26 * time.Second, 26 * time.Second, 26 * time.Second}},
		// Every key still lasts 12s (three quarters of the TTL): only k2 moves.
		{13 * time.Second, "k2", []time.Duration{26 * time.Second, 29 * time.Second, 26 * time.Second}},
		{14 * time.Second, "k1", []time.Duration{30 * time.Second, 29 * time.Second, 26 * time.Second}},
		// k3 would last less than 12s: scans again.
		{14*time.Second + time.Millisecond, "k2", []time.Duration{30001 * time.Millisecond, 30001 * time.Millisecond, 30001 * time.Millisecond}},
	}
	for _, step := range steps {
		clock.Set(start.Add(step.at))
		m.Renew(step.key, ss, lease)
		if got := deadlines(); !reflect.DeepEqual(got, step.want) {
			t.Fatalf("after renewing %s at %v: deadlines %v, want %v", step.key, step.at, got, step.want)
		}
	}
}

func TestManagerSameGrantRenewalUnderALaterExpiringTokenScansAtOnce(t *testing.T) {
	// A replacement token with the same id and grants but a later expiry must
	// not leave the other keys on the old token's expiry.
	m, clock, start := newScopedTestManager()
	ss := Session{Principal: "a", Sid: 1}
	expiring := Lease{TTL: 15 * time.Second, NotAfter: start.Add(2 * time.Second), Grant: "g"}
	replaced := Lease{TTL: 15 * time.Second, NotAfter: start.Add(time.Hour), Grant: "g"}
	lk := Range{Start: 0, End: 9, Type: Write, Sid: 1, Owner: 1, Principal: "a"}
	probe := Range{Start: 0, End: 9, Type: Write, Sid: 9, Owner: 9, Principal: "probe"}
	m.TryLock("k1", lk, expiring)
	m.TryLock("k2", lk, expiring)
	m.Renew("k1", ss, expiring) // every key ends at the token's expiry, 2s
	clock.Set(start.Add(time.Second))
	m.Renew("k1", ss, replaced)
	clock.Set(start.Add(3 * time.Second))
	if _, held := m.GetLk("k2", probe); !held {
		t.Fatal("k2 expired with the old token although the replacement renewed its grant")
	}
}

func TestManagerSameGrantRenewalScansAgainAfterAKeyIsLeasedForLess(t *testing.T) {
	m, clock, start := newScopedTestManager()
	ss := Session{Principal: "a", Sid: 1}
	lease := Lease{TTL: 15 * time.Second, NotAfter: start.Add(time.Hour), Grant: "g"}
	short := Lease{TTL: 15 * time.Second, NotAfter: start.Add(4 * time.Second), Grant: "g"}
	lk := Range{Start: 0, End: 9, Type: Write, Sid: 1, Owner: 1, Principal: "a"}
	probe := Range{Start: 0, End: 9, Type: Write, Sid: 9, Owner: 9, Principal: "probe"}
	m.TryLock("k1", lk, lease)
	m.Renew("k1", ss, lease) // floor at 15s
	m.TryLock("k2", lk, short)
	clock.Set(start.Add(time.Second))
	m.Renew("k1", ss, lease) // k2 ends at 4s, below the floor: must scan
	clock.Set(start.Add(5 * time.Second))
	if _, held := m.GetLk("k2", probe); !held {
		t.Fatal("k2 kept its shorter lease although its grant was renewed")
	}
}

func TestManagerScopedKeepalivesWithoutLocksLeaveNoState(t *testing.T) {
	m, _, start := newScopedTestManager()
	lease := Lease{TTL: 15 * time.Second, NotAfter: start.Add(time.Hour), Grant: "g"}
	for sid := uint64(1); sid <= 100; sid++ {
		m.Renew("k", Session{Principal: "a", Sid: sid}, lease)
	}
	if len(m.floors) != 0 || len(m.leases) != 0 || len(m.bySession) != 0 {
		t.Fatalf("keepalives of sessions without locks left state: %d floors, %d leases, %d sessions", len(m.floors), len(m.leases), len(m.bySession))
	}
	// A session's floors go with its last lease.
	ss := Session{Principal: "a", Sid: 1}
	lk := Range{Start: 0, End: 9, Type: Write, Sid: 1, Owner: 1, Principal: "a"}
	m.TryLock("k", lk, lease)
	m.Renew("k", ss, lease)
	if len(m.floors[ss]) != 1 {
		t.Fatalf("a renewing session should have one floor, got %v", m.floors[ss])
	}
	m.Unlock("k", lk)
	if len(m.floors) != 0 || len(m.leases) != 0 {
		t.Fatalf("unlocking the last lock left state: %v %v", m.floors, m.leases)
	}
}

func TestManagerManyKeysRenewedOneByOneStayHeldThroughLongRounds(t *testing.T) {
	// A mount renews its keys one keepalive at a time; a round over 128 keys at
	// 200ms each takes 25.6s, longer than the 15s lease.
	m, clock, start := newScopedTestManager()
	ss := Session{Principal: "a", Sid: 1}
	lease := Lease{TTL: 15 * time.Second, NotAfter: start.Add(time.Hour), Grant: "g"}
	lk := Range{Start: 0, End: 9, Type: Write, Sid: 1, Owner: 1, Principal: "a"}
	probe := Range{Start: 0, End: 9, Type: Write, Sid: 9, Owner: 9, Principal: "probe"}
	keys := make([]string, 128)
	for i := range keys {
		keys[i] = fmt.Sprintf("k%03d", i)
		m.TryLock(keys[i], lk, lease)
	}
	now := start
	for step := 0; step < 3*len(keys); step++ {
		now = now.Add(200 * time.Millisecond)
		clock.Set(now)
		m.Renew(keys[step%len(keys)], ss, lease)
		for _, key := range keys {
			if _, held := m.GetLk(key, probe); !held {
				t.Fatalf("%s was lost at %v while its session kept renewing", key, now.Sub(start))
			}
		}
	}
}

func TestManagerScopedRenewalUnderAnEarlierExpiringTokenKeepsTheLaterLease(t *testing.T) {
	// A request under the old token can land after the replacement renewed the
	// key; it must not cut the lease back to the old token's expiry.
	m, clock, start := newScopedTestManager()
	ss := Session{Principal: "a", Sid: 1}
	expiring := Lease{TTL: 15 * time.Second, NotAfter: start.Add(2 * time.Second), Grant: "g"}
	replaced := Lease{TTL: 15 * time.Second, NotAfter: start.Add(time.Hour), Grant: "g"}
	lk := Range{Start: 0, End: 9, Type: Write, Sid: 1, Owner: 1, Principal: "a"}
	probe := Range{Start: 0, End: 9, Type: Write, Sid: 9, Owner: 9, Principal: "probe"}
	for name, late := range map[string]func(){
		"renew":    func() { m.Renew("k", ss, expiring) },
		"reassert": func() { m.Reassert("k", ss, []Range{lk}, expiring) },
		"trylock":  func() { m.TryLock("k", lk, expiring) },
	} {
		t.Run(name, func(t *testing.T) {
			clock.Set(start)
			m.ReleaseSession(ss)
			m.TryLock("k", lk, replaced)
			clock.Set(start.Add(time.Second))
			late()
			clock.Set(start.Add(3 * time.Second))
			if _, held := m.GetLk("k", probe); !held {
				t.Fatal("the old token's request cut the replacement's lease back to its own expiry")
			}
		})
	}
}
