package authority

import (
	"context"
	"errors"
	"os"
	"runtime"
	"testing"
	"time"
)

type retireStore struct {
	deleteGrantStore
	retired int
	fail    error
}

func (s *retireStore) RetireDeletedVolume(string) error { s.retired++; return s.fail }

func TestRetirementKeepsReservationAndWaitsForLiveLease(t *testing.T) {
	ctx := context.Background()
	bareStore := &retireStore{}
	bare := newLeasePublisher(t, bareStore, 30*time.Second, newTestClock())
	if err := bare.RetireDeletedWorkspace(ctx, "unreserved"); err == nil || bareStore.retired != 0 {
		t.Fatalf("unreserved absence retired: %v writes=%d", err, bareStore.retired)
	}
	clock := newTestClock()
	store := &retireStore{}
	p := newLeasePublisher(t, store, 30*time.Second, clock)
	bindAndGrant(t, p, "v", "r")
	if err := p.RetireDeletedWorkspace(ctx, "v"); err == nil {
		t.Fatal("retired without permanent reservation")
	}
	if err := p.ReserveWorkspaceDeletion(ctx, "v", nil); err != nil {
		t.Fatal(err)
	}
	if err := p.RetireDeletedWorkspace(ctx, "v"); err == nil || store.retired != 0 {
		t.Fatalf("retired while lease live: %v writes=%d", err, store.retired)
	}
	clock.at(1000)
	store.fail = errors.New("remove failed")
	if err := p.RetireDeletedWorkspace(ctx, "v"); !errors.Is(err, store.fail) {
		t.Fatal(err)
	}
	if _, ok := p.VolumeAuthorityLine("v"); !ok {
		t.Fatal("failed retirement lost published line")
	}
	store.fail = nil
	if err := p.RetireDeletedWorkspace(ctx, "v"); err != nil {
		t.Fatal(err)
	}
	if _, ok := p.VolumeAuthorityLine("v"); ok {
		t.Fatal("retired line remains")
	}
	if _, ok := p.PublishedAuthorityLines()["v"]; ok {
		t.Fatal("retired lease view remains bound")
	}
	assertLeaseViewMatches(t, p, "retirement")
	if !p.deleteReserved["v"] {
		t.Fatal("retirement dropped permanent reservation")
	}
	if err := p.apply(AssignmentAsk{VolumeID: "v", ReplicaID: "r", DataAddr: "d", CtrlAddr: "c", Intent: IntentBind}); err == nil {
		t.Fatal("retired id was rebound")
	}
	if err := p.NoLiveWorkspaceLease(ctx, "v"); err != nil {
		t.Fatalf("resumed delete: %v", err)
	}
}

func TestFileAuthorityRetirementSurvivesReloadAndKeepsOtherRecords(t *testing.T) {
	s, _ := newTempStore(t)
	kept := sampleRecord("kept", "r", 2, 1, 1)
	if err := s.Put(sampleRecord("gone", "r", 1, 1, 1)); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(kept); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := s.RetireDeletedVolume("gone"); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.Load()
	if err != nil || len(got) != 1 || got[0].VolumeID != "kept" || got[0].Epoch != kept.Epoch || got[0].WriteSeq != kept.WriteSeq {
		t.Fatalf("reload after retire: %+v %v", got, err)
	}
}

// The real unlink succeeds, but its durability acknowledgement is lost.
// Publisher must keep the published line until the idempotent retry settles.
type unlinkThenErrorStore struct {
	*FileAuthorityStore
	uncertain bool
}

func (s *unlinkThenErrorStore) RetireDeletedVolume(id string) error {
	if s.uncertain {
		if err := os.Remove(s.volumePath(id)); err != nil {
			return err
		}
		return errors.New("injected directory-sync acknowledgement lost after unlink")
	}
	return s.FileAuthorityStore.RetireDeletedVolume(id)
}
func TestRetirementUncertainAfterRealUnlinkKeepsLineUntilRetry(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Linux directory fsync durability witness")
	}
	disk, _ := newTempStore(t)
	store := &unlinkThenErrorStore{FileAuthorityStore: disk, uncertain: true}
	clock := newTestClock()
	p := newLeasePublisher(t, store, 30*time.Second, clock)
	if err := p.apply(AssignmentAsk{VolumeID: "gone", ReplicaID: "r1", DataAddr: "127.0.0.1:9011", CtrlAddr: "127.0.0.1:9012", Intent: IntentBind}); err != nil {
		t.Fatal(err)
	}
	if err := p.ReserveWorkspaceDeletion(context.Background(), "gone", nil); err != nil {
		t.Fatal(err)
	}
	if err := p.RetireDeletedWorkspace(context.Background(), "gone"); err == nil {
		t.Fatal("lost acknowledgement hidden")
	}
	if _, err := os.Stat(disk.volumePath("gone")); !os.IsNotExist(err) {
		t.Fatalf("real unlink did not occur: %v", err)
	}
	if _, ok := p.VolumeAuthorityLine("gone"); !ok {
		t.Fatal("uncertain unlink discarded in-memory line")
	}
	assertLeaseViewMatches(t, p, "uncertain unlink")
	if !p.deleteReserved["gone"] {
		t.Fatal("uncertainty lost tombstone")
	}
	store.uncertain = false
	if err := p.RetireDeletedWorkspace(context.Background(), "gone"); err != nil {
		t.Fatal(err)
	}
	if _, ok := p.VolumeAuthorityLine("gone"); ok {
		t.Fatal("retry did not finish retirement")
	}
	assertLeaseViewMatches(t, p, "settled unlink")
	if err := p.apply(AssignmentAsk{VolumeID: "gone", ReplicaID: "r1", DataAddr: "127.0.0.1:9011", CtrlAddr: "127.0.0.1:9012", Intent: IntentBind}); err == nil {
		t.Fatal("retry lost permanent exclusion")
	}
}
