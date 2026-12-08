package topology

import (
	"testing"
	"time"
)

const reservationLayout = `
{
  "dc1":{
    "rack1":{
      "server1":{
        "volumes":[
          {"id":1, "size":2000, "replication":"000"}
        ],
        "limit":10
      }
    }
  }
}
`

func expireReservations(vl *VolumeLayout) {
	vl.accessLock.Lock()
	defer vl.accessLock.Unlock()
	for _, st := range vl.sizeTracking {
		for i := range st.reservations {
			st.reservations[i].until = time.Now().Add(-time.Second)
		}
	}
}

func effectiveSizeOf(vl *VolumeLayout) uint64 {
	vl.accessLock.RLock()
	defer vl.accessLock.RUnlock()
	return vl.sizeTracking[1].effectiveSize
}

func TestBatchDrawStaysPendingAcrossPulses(t *testing.T) {
	topo, vl := setupPickTest(t, reservationLayout, 100000)
	fid, count, _, _, err := topo.PickForWrite(10, &VolumeGrowOption{}, vl, 1000)
	if err != nil || count != 10 {
		t.Fatalf("draw: fid %q count %d err %v", fid, count, err)
	}
	want := uint64(2000 + 10*1000)

	reported := uint64(2000)
	for pulse := 0; pulse < 8; pulse++ {
		reported += 500
		advanceSizeTrackingClock(vl, 1, 3*time.Second)
		vl.UpdateVolumeSize(1, reported, 0, true)
		vl.DecayQuietVolumeSizes(0)
		if got := effectiveSizeOf(vl); got < want {
			t.Fatalf("pulse %d: effective size %d forgot the batch's unspent bytes, want at least %d", pulse, got, want)
		}
	}

	expireReservations(vl)
	advanceSizeTrackingClock(vl, 1, 3*time.Second)
	vl.UpdateVolumeSize(1, reported, 0, true)
	if got := effectiveSizeOf(vl); got >= want {
		t.Fatalf("effective size %d still holds an expired batch", got)
	}
}

func TestSingleDrawStillDecays(t *testing.T) {
	topo, vl := setupPickTest(t, reservationLayout, 100000)
	if _, _, _, _, err := topo.PickForWrite(1, &VolumeGrowOption{}, vl, 10000); err != nil {
		t.Fatal(err)
	}
	advanceSizeTrackingClock(vl, 1, 3*time.Second)
	vl.UpdateVolumeSize(1, 2000, 0, true)
	if got := effectiveSizeOf(vl); got != 2000+5000 {
		t.Fatalf("effective size %d, want a single assign halved to %d", got, 2000+5000)
	}
}

func TestFullVolumeStaysOutWhileBatchIsLive(t *testing.T) {
	topo, vl := setupPickTest(t, reservationLayout, 10000)
	if _, _, _, _, err := topo.PickForWrite(9, &VolumeGrowOption{}, vl, 1000); err != nil {
		t.Fatal(err)
	}
	if w, _ := vl.GetWritableVolumeCount(); w != 0 {
		t.Fatalf("a volume drawn past its limit is still writable")
	}

	advanceSizeTrackingClock(vl, 1, capacityRecoveryDelay)
	for pulse := 0; pulse < 6; pulse++ {
		advanceSizeTrackingClock(vl, 1, 3*time.Second)
		if vl.UpdateVolumeSize(1, 2000, 0, true) {
			t.Fatalf("pulse %d: the volume returned to writable while a batch can still fill it", pulse)
		}
	}

	expireReservations(vl)
	recovered := false
	for pulse := 0; pulse < 6 && !recovered; pulse++ {
		advanceSizeTrackingClock(vl, 1, 3*time.Second)
		recovered = vl.UpdateVolumeSize(1, 2000, 0, true)
	}
	if !recovered {
		t.Fatalf("the volume did not return to writable after its batch expired")
	}
}

func TestCompactionDropsReservations(t *testing.T) {
	topo, vl := setupPickTest(t, reservationLayout, 100000)
	if _, _, _, _, err := topo.PickForWrite(10, &VolumeGrowOption{}, vl, 1000); err != nil {
		t.Fatal(err)
	}
	advanceSizeTrackingClock(vl, 1, 3*time.Second)
	vl.UpdateVolumeSize(1, 1500, 1, true)
	if got := effectiveSizeOf(vl); got != 1500 {
		t.Fatalf("effective size %d after compaction, want the reported 1500", got)
	}
}

func backdateReservation(vl *VolumeLayout, by time.Duration) (until time.Time) {
	vl.accessLock.Lock()
	defer vl.accessLock.Unlock()
	r := &vl.sizeTracking[1].reservations[0]
	r.since, r.until = r.since.Add(-by), r.until.Add(-by)
	return r.until
}

func TestMergedDrawHoldsItsBytesUntilItsOwnExpiry(t *testing.T) {
	_, vl := setupPickTest(t, reservationLayout, 100000)
	vl.reserveAssign(1, 100)
	firstUntil := backdateReservation(vl, 500*time.Millisecond)
	vl.reserveAssign(1, 100)

	vl.accessLock.Lock()
	defer vl.accessLock.Unlock()
	st := vl.sizeTracking[1]
	if len(st.reservations) != 1 || st.reservations[0].size != 200 {
		t.Fatalf("reservations %+v: want the two draws merged", st.reservations)
	}
	if floor := st.reservedFloor(firstUntil.Add(250 * time.Millisecond)); floor != 2200 {
		t.Fatalf("floor %d between the two draws' expiries, want 2200", floor)
	}
}

func TestDrawsASecondApartAreNotMerged(t *testing.T) {
	_, vl := setupPickTest(t, reservationLayout, 100000)
	vl.reserveAssign(1, 100)
	backdateReservation(vl, 1500*time.Millisecond)
	vl.reserveAssign(1, 100)

	vl.accessLock.RLock()
	defer vl.accessLock.RUnlock()
	if rs := vl.sizeTracking[1].reservations; len(rs) != 2 {
		t.Fatalf("reservations %+v: a draw a second after a reservation began must not extend it", rs)
	}
}

func TestLaterDrawKeepsItsOwnBase(t *testing.T) {
	_, vl := setupPickTest(t, reservationLayout, 100000)
	vl.reserveAssign(1, 100)
	vl.RecordAssign(1, 100)
	advanceSizeTrackingClock(vl, 1, 3*time.Second)
	vl.UpdateVolumeSize(1, 3000, 0, true)

	backdateReservation(vl, 2*time.Second)
	vl.reserveAssign(1, 100)
	vl.RecordAssign(1, 100)
	advanceSizeTrackingClock(vl, 1, 3*time.Second)
	vl.UpdateVolumeSize(1, 3000, 0, true)
	if got := effectiveSizeOf(vl); got < 3100 {
		t.Fatalf("effective size %d decayed a live batch drawn at 3000, want at least 3100", got)
	}
}

func TestDrawAfterAHeartbeatIsNotMergedIntoAnEarlierBase(t *testing.T) {
	_, vl := setupPickTest(t, reservationLayout, 100000)
	vl.RecordAssign(1, 100)
	vl.reserveAssign(1, 100)
	advanceSizeTrackingClock(vl, 1, 3*time.Second)
	vl.UpdateVolumeSize(1, 3000, 0, true)

	// within a second of the first draw, so its expiry would merge
	vl.RecordAssign(1, 100)
	vl.reserveAssign(1, 100)
	advanceSizeTrackingClock(vl, 1, 3*time.Second)
	vl.UpdateVolumeSize(1, 3000, 0, true)
	if got := effectiveSizeOf(vl); got < 3100 {
		t.Fatalf("effective size %d decayed a live batch drawn at 3000, want at least 3100", got)
	}
}

func TestHeartbeatBetweenChargeAndReservationCountsTheDrawOnce(t *testing.T) {
	_, vl := setupPickTest(t, reservationLayout, 100000)
	vl.RecordAssign(1, 10000)
	advanceSizeTrackingClock(vl, 1, 3*time.Second)
	vl.UpdateVolumeSize(1, 2000, 0, true)
	vl.reserveAssign(1, 10000)
	if got := effectiveSizeOf(vl); got != 12000 {
		t.Fatalf("effective size %d, want the draw counted once on top of 2000", got)
	}
}

func TestReservationPastTheLimitTakesTheVolumeOut(t *testing.T) {
	_, vl := setupPickTest(t, reservationLayout, 10000)
	advanceSizeTrackingClock(vl, 1, 3*time.Second)
	vl.UpdateVolumeSize(1, 8000, 0, true)
	if got := effectiveSizeOf(vl); got != 8000 {
		t.Fatalf("effective size %d, want the reported 8000", got)
	}
	if vl.RecordAssign(1, 1000) {
		t.Fatalf("a charge under the limit marked the volume full")
	}
	advanceSizeTrackingClock(vl, 1, 3*time.Second)
	vl.UpdateVolumeSize(1, 9500, 0, true)
	if !vl.reserveAssign(1, 1000) {
		t.Fatalf("a reservation that commits the volume past its limit left it writable")
	}
	if w, _ := vl.GetWritableVolumeCount(); w != 0 {
		t.Fatalf("a volume committed past its limit is still writable")
	}
}
