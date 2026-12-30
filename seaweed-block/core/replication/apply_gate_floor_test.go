package replication

import (
	"bytes"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// A synced scalar maximum does not establish recovery coverage for other LBAs.
func TestApplyGate_SyncedLiveMaximumDoesNotCoverRecoveryHole(t *testing.T) {
	gate, store := newGate(t)
	if err := gate.ApplyLive(liveLineage(1), 5, makeData(0xBB), 120); err != nil {
		t.Fatal(err)
	}
	if r, err := store.Sync(); err != nil || r != 120 {
		t.Fatalf("sync: R=%d err=%v", r, err)
	}
	want := makeData(0xAA)
	if err := gate.ApplyRecovery(recoveryLineage(2, 100), 6, want, 95); err != nil {
		t.Fatal(err)
	}
	got, err := store.Read(6)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("synced maximum swallowed an uncovered recovery LBA: err=%v got=%x", err, got[:8])
	}
}

// Each batch has a successful recovery close and an explicit prefix certificate.
// Durability alone is insufficient: every batch starts after a hole, so its
// entries keep their versions until the certificate covers it.
func TestApplyGate_CertifiedRecoveryClosesBoundVersionHistory(t *testing.T) {
	const batch = 32
	store := storage.NewBlockStore(1025, 1)
	gate := NewReplicaApplyGate(store)
	var lsn uint64
	for round := uint64(0); round < 32; round++ {
		session := round + 1
		lsn++ // the hole
		for j := uint64(0); j < batch; j++ {
			lba := uint32(round*batch + j)
			lsn++
			if err := gate.ApplyLive(liveLineage(session), lba, []byte{0xBB}, lsn); err != nil {
				t.Fatal(err)
			}
		}
		if tracked, _, _ := gate.SessionState(session); tracked != batch {
			t.Fatalf("round=%d: %d versions after the hole; want %d", round, tracked, batch)
		}
		if _, err := store.Sync(); err != nil {
			t.Fatal(err)
		}
		if err := gate.CertifyRecoveryPrefix(recoveryLineage(session, lsn)); err != nil {
			t.Fatal(err)
		}
		// A subsequent apply provides a lazy-pruning opportunity.
		lsn++
		if err := gate.ApplyLive(liveLineage(session), 1024, []byte{0xCC}, lsn); err != nil {
			t.Fatal(err)
		}
		tracked, _, _ := gate.SessionState(session)
		if tracked != 0 {
			t.Fatalf("durable version history grew with historical LBAs: round=%d tracked=%d", round, tracked)
		}
		gate.CloseSession(session)
	}
}

func TestApplyGate_PrunedDurableVersionsRemainStale(t *testing.T) {
	gate, store := newGate(t)
	want := makeData(0xBB)
	for lba := uint32(0); lba < 32; lba++ { // from LSN 2: the certificate prunes
		if err := gate.ApplyLive(liveLineage(1), lba, want, uint64(lba)+2); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := gate.CertifyRecoveryPrefix(recoveryLineage(1, 33)); err != nil {
		t.Fatal(err)
	}
	gate.CloseSession(1)
	if err := gate.ApplyRecovery(recoveryLineage(2, 32), 5, makeData(0xAA), 1); err != nil {
		t.Fatal(err)
	}
	if !gate.SessionRecoveryCoverage(2, 5) {
		t.Fatal("pruned stale recovery did not cover its own session")
	}
	if err := gate.ApplyLive(liveLineage(3), 6, makeData(0xCC), 2); err == nil {
		t.Fatal("pruned stale live write was accepted")
	}
	if gate.SessionRecoveryCoverage(3, 6) {
		t.Fatal("stale live write advanced recovery coverage")
	}
	for _, lba := range []uint32{5, 6} {
		got, err := store.Read(lba)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("pruned stale record changed LBA %d: err=%v", lba, err)
		}
	}
	tracked, _, _ := gate.SessionState(2)
	if tracked != 0 {
		t.Fatalf("durable versions were not pruned: tracked=%d want=0", tracked)
	}
}

func TestApplyGate_CertifiedPrefixFreezesAcrossSessions(t *testing.T) {
	gate, store := newGate(t)
	if err := gate.ApplyRecovery(recoveryLineage(1, 1), 0, makeData(1), 1); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := gate.CertifyRecoveryPrefix(recoveryLineage(1, 1)); err != nil {
		t.Fatal(err)
	}
	gate.CloseSession(1)
	if err := gate.ApplyLive(liveLineage(2), 5, makeData(0xBB), 120); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Sync(); err != nil {
		t.Fatal(err)
	}
	if got := gate.CertifiedPrefix(); got != 1 {
		t.Fatalf("new session or Sync extended certified floor: P=%d", got)
	}
	want := makeData(0xAA)
	if err := gate.ApplyRecovery(recoveryLineage(3, 100), 6, want, 95); err != nil {
		t.Fatal(err)
	}
	got, err := store.Read(6)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("frozen prefix swallowed missing recovery: err=%v", err)
	}
	if err := gate.CertifyRecoveryPrefix(recoveryLineage(3, 121)); err == nil {
		t.Fatal("certificate above durable boundary accepted")
	}
	if err := gate.CertifyRecoveryPrefix(recoveryLineage(3, 1)); err != nil {
		t.Fatal(err)
	}
	if gate.CertifiedPrefix() != 1 {
		t.Fatal("failed/repeated certificate changed prefix")
	}
}

// A live entry lands at the store's next LSN, so the store holds every entry
// through it: no block keeps a version, however many are written. An older entry
// is stale all the same, whatever its block.
func TestApplyGate_LiveEntriesInOrderKeepNoVersion(t *testing.T) {
	gate, store := newGate(t)
	want := makeData(0xBB)
	for lsn := uint64(1); lsn <= 32; lsn++ {
		if err := gate.ApplyLive(liveLineage(1), uint32(lsn), want, lsn); err != nil {
			t.Fatal(err)
		}
		if tracked, _, _ := gate.SessionState(1); tracked != 0 || gate.CertifiedPrefix() != lsn {
			t.Fatalf("after LSN %d: %d versions, floor %d; want none and %d", lsn, tracked, gate.CertifiedPrefix(), lsn)
		}
	}
	requireStale(t, gate, store, 5, 5, want)
	requireStale(t, gate, store, 6, 32, want)
	requireStale(t, gate, store, 40, 7, makeData(0)) // never written
}

// What the store is said to hold needs no version; a block written above it
// keeps its own.
func TestApplyGate_HoldsThroughDropsOnlyTheVersionsBelow(t *testing.T) {
	gate, store := newGate(t)
	want := makeData(0xBB)
	for lba, lsn := range map[uint32]uint64{1: 5, 2: 7} {
		if err := gate.ApplyLive(liveLineage(1), lba, want, lsn); err != nil {
			t.Fatal(err)
		}
	}
	for _, held := range []uint64{5, 3} { // the second does not lower it
		gate.HoldsThrough(held)
		if tracked, _, _ := gate.SessionState(1); tracked != 1 || gate.CertifiedPrefix() != 5 {
			t.Fatalf("told %d: %d versions, floor %d; want 1 and 5", held, tracked, gate.CertifiedPrefix())
		}
	}
	requireStale(t, gate, store, 1, 5, want)
	requireStale(t, gate, store, 2, 7, want)
	requireStale(t, gate, store, 3, 4, makeData(0))
	if err := gate.ApplyLive(liveLineage(1), 3, want, 6); err != nil {
		t.Fatalf("an entry above the floor and its block's version: %v", err)
	}
}

// requireStale: an entry of block lba at lsn is refused on the live lane and
// skipped on the recovery lane, and the block still reads want.
func requireStale(t *testing.T, gate *ReplicaApplyGate, store storage.LogicalStorage, lba uint32, lsn uint64, want []byte) {
	t.Helper()
	if err := gate.ApplyLive(liveLineage(2), lba, makeData(0xEE), lsn); err == nil {
		t.Fatalf("live: LSN %d for block %d was applied", lsn, lba)
	}
	if err := gate.ApplyRecovery(recoveryLineage(3, 100), lba, makeData(0xEE), lsn); err != nil {
		t.Fatal(err)
	}
	if got, err := store.Read(lba); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("LSN %d changed block %d: err=%v", lsn, lba, err)
	}
}
