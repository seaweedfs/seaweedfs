package posixlock

import (
	"slices"
	"testing"
	"time"
)

const testLeaseTTL = 15 * time.Second

// keyLeaseTest is a manager on a clock that the test moves on. holder is an
// unscoped session with a lease on each key, as a mount that re-asserts every
// lock it holds; other is one that wants its locks.
type keyLeaseTest struct {
	*Manager
	t   *testing.T
	now time.Time
}

func newKeyLeaseTest(t *testing.T) *keyLeaseTest {
	k := &keyLeaseTest{t: t, now: time.Unix(1000, 0)}
	k.Manager = NewManagerWithClock(func() time.Time { return k.now })
	return k
}

func holderLock() Range { return Range{Start: 0, End: 99, Type: Write, Sid: 1, Owner: 1} }

// lock takes the holder's lock on key.
func (k *keyLeaseTest) lock(key string, lease Lease) {
	k.t.Helper()
	if _, granted, err := k.TryLock(key, holderLock(), lease); !granted || err != nil {
		k.t.Fatalf("lock %s: granted %v, error %v", key, granted, err)
	}
}

func (k *keyLeaseTest) heldByOther(key string) bool {
	_, held := k.GetLk(key, Range{Start: 0, End: 99, Type: Write, Sid: 2, Owner: 1})
	return held
}

func (k *keyLeaseTest) wantHeld(key string, want bool, when string) {
	k.t.Helper()
	if got := k.heldByOther(key); got != want {
		k.t.Fatalf("%s: held %v, want %v", when, got, want)
	}
}

// A mount renews its other locks all along, but no longer names this one: the
// release got lost on the way.
func TestUnscopedLeaseEndsForAKeyNoLongerNamed(t *testing.T) {
	lease := Lease{TTL: testLeaseTTL}
	for _, sweep := range []bool{false, true} {
		k := newKeyLeaseTest(t)
		k.lock("released", lease)
		k.lock("held", lease)
		for range 4 { // every 5 s, for 20 s
			k.wantHeld("held", true, "between two renewals")
			k.now = k.now.Add(testLeaseTTL / 3)
			if lost := k.Reassert("held", Session{Sid: 1}, []Range{holderLock()}, lease); len(lost) > 0 {
				t.Fatalf("lost %v", lost)
			}
			if sweep {
				k.ReapExpired(testLeaseTTL)
			}
		}
		k.wantHeld("released", false, "a lease after the last time it was named")
		k.wantHeld("held", true, "renewed all along")
	}
}

// The machine is gone before the first renewal.
func TestUnscopedLeaseStartsWithTheGrant(t *testing.T) {
	k := newKeyLeaseTest(t)
	k.lock("a", Lease{TTL: testLeaseTTL})
	k.now = k.now.Add(testLeaseTTL - time.Second)
	k.wantHeld("a", true, "within the lease")
	k.now = k.now.Add(time.Second)
	if reaped := k.ReapExpired(testLeaseTTL); !slices.Equal(reaped, []uint64{1}) {
		t.Fatalf("reaped %v, want session 1", reaped)
	}
	k.wantHeld("a", false, "after the lease")
	if len(k.byKey) != 0 || len(k.sessions) != 0 {
		t.Fatalf("left behind: %d keys, %d sessions", len(k.byKey), len(k.sessions))
	}
}

// The machine had no lock to renew for some time and then gets one.
func TestLockAfterAPauseIsKept(t *testing.T) {
	for _, lease := range []Lease{{}, {TTL: testLeaseTTL}} {
		k := newKeyLeaseTest(t)
		k.lock("a", lease)
		k.Reassert("a", Session{Sid: 1}, []Range{holderLock()}, lease)
		k.Unlock("a", holderLock())
		k.now = k.now.Add(testLeaseTTL + time.Second)
		k.lock("b", lease)
		k.now = k.now.Add(testLeaseTTL - time.Second)
		if reaped := k.ReapExpired(testLeaseTTL); len(reaped) > 0 {
			t.Fatalf("%v: reaped %v before a renewal was due", lease, reaped)
		}
		k.wantHeld("b", true, "before a renewal was due")
		k.now = k.now.Add(time.Second)
		k.ReapExpired(testLeaseTTL)
		k.wantHeld("b", false, "never renewed")
	}
}

// Another grant to the session on the key is as good as a renewal, and a
// session that asks for no lease has none.
func TestUnscopedLeaseIsForWhoAsksForOne(t *testing.T) {
	k := newKeyLeaseTest(t)
	k.lock("a", Lease{TTL: testLeaseTTL})
	k.lock("legacy", Lease{})
	k.now = k.now.Add(testLeaseTTL - time.Second)
	k.lock("a", Lease{TTL: testLeaseTTL})
	k.now = k.now.Add(testLeaseTTL - time.Second)
	k.wantHeld("a", true, "within the lease of the second grant")
	k.now = k.now.Add(time.Hour)
	k.ReapExpired(testLeaseTTL)
	k.wantHeld("a", false, "after it")
	k.wantHeld("legacy", true, "taken without a lease and never renewed")
}

// A re-assertion with a lease puts one on locks that were granted without.
func TestUnscopedReassertionStartsTheLease(t *testing.T) {
	k := newKeyLeaseTest(t)
	k.lock("a", Lease{})
	k.Reassert("a", Session{Sid: 1}, []Range{holderLock()}, Lease{TTL: testLeaseTTL})
	k.now = k.now.Add(testLeaseTTL)
	k.Renew("b", Session{Sid: 1}, Lease{}) // the session lives on
	k.wantHeld("a", false, "a lease after the re-assertion")
}

func TestChangesAreForTheNextHolders(t *testing.T) {
	k := newKeyLeaseTest(t)
	one, two, three := Session{Sid: 1}, Session{Sid: 2}, Session{Sid: 3}
	want := func(ss Session, key string, tsNs int64) {
		t.Helper()
		if got := k.ChangedByOthers(key, ss); got != tsNs {
			t.Fatalf("session %d on %s is told of %d, want %d", ss.Sid, key, got, tsNs)
		}
	}
	want(one, "a", 0)
	k.NoteChange("a", one, 100)
	want(one, "a", 0) // its own
	want(two, "a", 100)
	want(two, "b", 0)
	// Locks on two ranges of one file are given up in any order.
	k.NoteChange("a", two, 300)
	k.NoteChange("a", one, 200)
	want(one, "a", 300)
	want(two, "a", 200)
	want(three, "a", 300)
	// A late release does not hide a newer change.
	k.NoteChange("a", two, 250)
	want(three, "a", 300)
	// Of many changes the newest counts.
	for sid := uint64(10); sid < 20; sid++ {
		k.NoteChange("a", Session{Sid: sid}, int64(sid))
	}
	want(three, "a", 300)

	k.now = k.now.Add(changeKept)
	k.ReapExpired(testLeaseTTL)
	want(three, "a", 300)
	k.now = k.now.Add(time.Second)
	k.ReapExpired(testLeaseTTL)
	want(three, "a", 0)
	if len(k.changes) != 0 {
		t.Fatalf("%d keys left", len(k.changes))
	}
}

func TestHeldIsACopyOfWhatIsHeld(t *testing.T) {
	k := newKeyLeaseTest(t)
	if held := k.Held("a"); held != nil {
		t.Fatalf("held on a key without locks: %v", held)
	}
	k.lock("a", Lease{TTL: testLeaseTTL})
	k.lock("b", Lease{})
	held := k.Held("a")
	if !slices.Equal(held, []Range{holderLock()}) {
		t.Fatalf("held %v, want the holder's lock", held)
	}
	held[0].Sid = 2
	if held := k.Held("a"); !slices.Equal(held, []Range{holderLock()}) {
		t.Fatalf("held %v after a change to what was returned before", held)
	}
	k.now = k.now.Add(testLeaseTTL)
	if held := k.Held("a"); held != nil {
		t.Fatalf("held after the end of the lease: %v", held)
	}
}

// A scoped session's lock has a lease from its grant on. One without is not kept
// for ever, as an unscoped session's is.
func TestScopedLockWithoutALeaseHoldsNobodyUp(t *testing.T) {
	m := NewManager()
	m.Track("scoped", Range{End: maxEnd, Type: Write, Sid: 1, Owner: 1, Principal: "a"})
	m.Track("unscoped", Range{End: maxEnd, Type: Write, Sid: 1, Owner: 1})
	if held := m.Held("scoped"); len(held) != 0 {
		t.Fatalf("held %v", held)
	}
	if held := m.Held("unscoped"); len(held) != 1 {
		t.Fatalf("held %v", held)
	}
}

// With many keys or a slow filer, a round of renewals takes longer than the lease.
func TestUnscopedLeaseLastsForARoundOfRenewals(t *testing.T) {
	k := newKeyLeaseTest(t)
	lease := Lease{TTL: testLeaseTTL}
	keys := []string{"a", "b", "c", "d"}
	for _, key := range append(keys, "released") {
		k.lock(key, lease)
	}
	for round := range int64(4) {
		lease.Round = round + 1
		for _, key := range keys {
			k.now = k.now.Add(testLeaseTTL * 2 / 3)
			if lost := k.Reassert(key, Session{Sid: 1}, []Range{holderLock()}, lease); len(lost) > 0 {
				t.Fatalf("lost %v", lost)
			}
			k.ReapExpired(testLeaseTTL)
			for _, held := range keys {
				k.wantHeld(held, true, "during a round")
			}
		}
	}
	k.wantHeld("released", false, "after rounds without it")
	k.now = k.now.Add(testLeaseTTL)
	k.wantHeld("a", false, "after the last renewal")
}

// Each round names a lock that is new. So does nobody the one whose release got lost.
func TestUnscopedLeaseEndsBesideShortLocks(t *testing.T) {
	k := newKeyLeaseTest(t)
	lease := Lease{TTL: testLeaseTTL}
	k.lock("released", lease)
	for round, key := range []string{"a", "b", "c", "d"} {
		lease.Round = int64(round + 1)
		k.lock(key, lease)
		k.now = k.now.Add(testLeaseTTL / 3)
		k.Reassert(key, Session{Sid: 1}, []Range{holderLock()}, lease)
		k.Unlock(key, holderLock())
	}
	k.wantHeld("released", false, "after rounds without it")
}

// During an upgrade, an older filer on the way passes the locks on without the lease.
func TestReassertionThroughAnOlderFilerKeepsTheLock(t *testing.T) {
	k := newKeyLeaseTest(t)
	k.lock("a", Lease{TTL: testLeaseTTL})
	for range 6 {
		k.now = k.now.Add(testLeaseTTL / 3)
		k.Reassert("a", Session{Sid: 1}, []Range{holderLock()}, Lease{})
		k.ReapExpired(testLeaseTTL)
		k.wantHeld("a", true, "renewed all along")
	}
	k.now = k.now.Add(testLeaseTTL)
	k.ReapExpired(testLeaseTTL)
	k.wantHeld("a", false, "a lease after the last renewal")
}
