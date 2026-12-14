//go:build linux

package lifecycle

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"reflect"
	"testing"
	"time"
)

func TestVolumeEqualityRequiresRecovery(t *testing.T) {
	for _, mode := range []string{"reopen", "failed-put"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestVolumeRecoveryChild$", "-test.timeout=8s")
			cmd.Env = append(os.Environ(), "VOLUME_RECOVERY_MODE="+mode)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("volume recovery: %v context=%v\n%s", err, ctx.Err(), out)
			}
		})
	}
}

func TestVolumeRecoveryChild(t *testing.T) {
	mode := os.Getenv("VOLUME_RECOVERY_MODE")
	if mode == "" {
		t.Skip("isolated recovery hooks")
	}
	dir := t.TempDir()
	s, err := OpenFileStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	spec := VolumeSpec{VolumeID: "v", SizeBytes: 1 << 20, ReplicationFactor: 1}
	rec, err := s.CreateVolume(spec)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.MarkStoreReady("v", rec.Spec.LayoutID); err != nil {
		t.Fatal(err)
	}
	old, _ := s.GetVolumeSnapshot("v")
	fault := errors.New("injected volume directory barrier failure")
	callbacks := 0
	s.SetPersistenceFailureHandler(func(failure *RecordPersistenceError) {
		callbacks++
		if s.writeErr == nil || failure.Store != dir || failure.Record != "v.json" || !errors.Is(failure, fault) {
			t.Fatalf("incorrect volume policy context: %+v", failure)
		}
	})
	durableRecordHooksForTest.Store(&durableRecordHooks{dirSync: func(string) error { return fault }})
	defer durableRecordHooksForTest.Store(nil)
	if mode == "reopen" {
		if _, err := OpenFileStore(dir); !errors.Is(err, fault) {
			t.Fatalf("loaded volume published without recovery barrier: %v", err)
		}
		durableRecordHooksForTest.Store(nil)
		reopened, err := OpenFileStore(dir)
		if err != nil {
			t.Fatal(err)
		}
		if got, _ := reopened.GetVolumeSnapshot("v"); got != old {
			t.Fatal("recovery changed volume")
		}
		return
	}
	if _, err := s.AttachVolume("v", "node"); !errors.Is(err, fault) {
		t.Fatalf("attachment did not fail at barrier: %v", err)
	}
	if callbacks != 1 {
		t.Fatalf("volume failure callbacks=%d want1", callbacks)
	}
	if got, _ := s.GetVolumeSnapshot("v"); got != old {
		t.Fatal("failed attach published")
	}
	durableRecordHooksForTest.Store(nil)
	if _, err := s.CreateVolume(spec); !errors.Is(err, ErrLifecycleRecoveryRequired) {
		t.Fatalf("equal create must refuse after possibly-applied failure: %v", err)
	}
	_, redrawErr := s.RedrawPendingLayoutID("v", rec.Spec.LayoutID)
	_, markErr := s.MarkStoreReady("v", rec.Spec.LayoutID)
	_, attachErr := s.AttachVolume("v", "node")
	_, detachErr := s.DetachVolume("v", "node")
	for _, err := range []error{redrawErr, markErr, attachErr, detachErr, s.DeleteVolume("v")} {
		if !errors.Is(err, ErrLifecycleRecoveryRequired) {
			t.Fatalf("mutation after uncertainty: %v", err)
		}
	}
	reopened, err := OpenFileStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := reopened.GetVolumeSnapshot("v"); got.AttachedTo != "node" {
		t.Fatal("fixture did not retain renamed attachment")
	}
	if _, err := reopened.DetachVolume("v", "node"); err != nil {
		t.Fatal(err)
	}
	again, err := OpenFileStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := again.GetVolumeSnapshot("v"); !reflect.DeepEqual(got, old) {
		t.Fatal("recovered successful detach differs on disk")
	}
}
