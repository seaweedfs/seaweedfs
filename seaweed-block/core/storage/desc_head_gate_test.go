package storage

// The excluded-slot head gate: an open that finds a pending intent of THIS boot admits no
// write until a bracketed publication INTO its destination has durably
// retired that intent. Neither a simulated reboot nor a failed repair may
// hide the conflict or admit a write. Not parallel: it swaps bootIDSource.

import (
	"errors"
	"sync/atomic"
	"testing"
)

const (
	gateBootA = "0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0"
	gateBootB = "1a2b3c4d-5e6f-7081-92a3-b4c5d6e7f809"
)

func useBootForTest(t *testing.T, id string) {
	t.Helper()
	old := bootIDSource
	bootIDSource = func() (string, error) { return id, nil }
	t.Cleanup(func() { bootIDSource = old })
}

// halfResetStoreForTest leaves a reset stopped at its step 3 (the second
// slot write refused before any I/O) under boot A, and returns the path.
func halfResetStoreForTest(t *testing.T) string {
	t.Helper()
	useBootForTest(t, gateBootA)
	s, path, crash := checkpointedStoreV3(t, 2)
	var n atomic.Int64
	s.v3.testBeforeSlotWrite = func() error {
		if n.Add(1) == 2 {
			return errors.New("injected step-3 write error")
		}
		return nil
	}
	if err := s.resetIncarnationV3(); err == nil {
		t.Fatal("setup: the reset should fail at step 3")
	}
	crash()
	return path
}

// mustRefuseAnyWrite: no write is admitted, whatever refuses it (a failed
// repair also latches the open store).
func mustRefuseAnyWrite(t *testing.T, r *WALStore, when string) {
	t.Helper()
	w := r.v3.pub.current().W
	if _, err := r.Write(3, blk(3)); err == nil {
		t.Fatalf("%s: a write was admitted", when)
	}
	if got := r.v3.pub.current().W; got != w {
		t.Fatalf("%s: a refused write moved W %d -> %d", when, w, got)
	}
}

func mustRefuseWrite(t *testing.T, r *WALStore, when string) {
	t.Helper()
	w := r.v3.pub.current().W
	if _, err := r.Write(3, blk(3)); !errors.Is(err, errWALBindingV3) {
		t.Fatalf("%s: write err = %v, want errWALBindingV3", when, err)
	}
	if got := r.v3.pub.current().W; got != w {
		t.Fatalf("%s: a refused write moved W %d -> %d", when, w, got)
	}
}

func TestDescHeadGateHoldsAcrossAReboot(t *testing.T) {
	path := halfResetStoreForTest(t)
	// Same boot: the old-nonce destination is excluded and the gate holds.
	r, err := openWALStoreV3ForTest(path)
	if err != nil {
		t.Fatal(err)
	}
	r.DisableAutoFlushForRecoveryTest()
	if !r.v3.pub.cellHeadPending || r.v3.pub.otherValid {
		t.Fatalf("same-boot open: head pending %v, other valid %v; want pending, excluded", r.v3.pub.cellHeadPending, r.v3.pub.otherValid)
	}
	mustRefuseWrite(t, r, "same boot, before the head")
	crashRecoveryHardeningStore(t, r)
	// Reboot: the earlier boot's intent excludes nothing, so the half reset
	// is visible again, and still no write is admitted before the head.
	useBootForTest(t, gateBootB)
	r2, err := openWALStoreV3ForTest(path)
	if err != nil {
		t.Fatal(err)
	}
	r2.DisableAutoFlushForRecoveryTest()
	t.Cleanup(func() { crashRecoveryHardeningStore(t, r2) })
	if r2.v3.pub.cellHeadPending || !r2.v3.pub.halfResetV3() {
		t.Fatalf("after a reboot: head pending %v, half reset %v; want the half reset visible", r2.v3.pub.cellHeadPending, r2.v3.pub.halfResetV3())
	}
	mustRefuseWrite(t, r2, "after a reboot, before Recover")
	if _, err := r2.Recover(); err != nil {
		t.Fatalf("Recover: %v", err)
	}
	writeSynced(t, r2, 3, 3)
}

func TestDescHeadGateHoldsThroughAFailedRepair(t *testing.T) {
	path := halfResetStoreForTest(t)
	r, err := openWALStoreV3ForTest(path)
	if err != nil {
		t.Fatal(err)
	}
	r.DisableAutoFlushForRecoveryTest()
	// The repair's head publication into the destination is refused before
	// its slot write: the conflict stays on disk.
	r.v3.testBeforeSlotWrite = func() error { return errors.New("injected repair failure") }
	if _, err := r.Recover(); err == nil {
		t.Fatal("the injected repair completed")
	}
	if !r.v3.pub.cellHeadPending {
		t.Fatal("a failed repair cleared the head gate")
	}
	mustRefuseAnyWrite(t, r, "after a failed repair")
	crashRecoveryHardeningStore(t, r)
	// Same boot again: still gated.
	r2, err := openWALStoreV3ForTest(path)
	if err != nil {
		t.Fatal(err)
	}
	r2.DisableAutoFlushForRecoveryTest()
	if !r2.v3.pub.cellHeadPending {
		t.Fatal("the reopen after a failed repair is not gated")
	}
	mustRefuseWrite(t, r2, "reopen after a failed repair")
	crashRecoveryHardeningStore(t, r2)
	// And after a reboot the conflict is visible, not hidden.
	useBootForTest(t, gateBootB)
	r3, err := openWALStoreV3ForTest(path)
	if err != nil {
		t.Fatal(err)
	}
	r3.DisableAutoFlushForRecoveryTest()
	t.Cleanup(func() { crashRecoveryHardeningStore(t, r3) })
	if !r3.v3.pub.halfResetV3() {
		t.Fatal("after a reboot the failed repair's conflict is hidden")
	}
	mustRefuseWrite(t, r3, "after a reboot following a failed repair")
}

// mustCellBoot is this boot's identity as a cell records it (one verified
// read); a test fails rather than record an unknown boot.
func mustCellBoot(t *testing.T) string {
	t.Helper()
	b, err := cellBootIdentity()
	if err != nil {
		t.Fatalf("this boot's identity: %v", err)
	}
	return b
}
