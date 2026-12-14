package lifecycle

import (
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"runtime"
	"testing"
)

func TestRedrawPendingLayoutID(t *testing.T) {
	if os.Getenv("SWB_REDRAW_CHILD") != "1" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestRedrawPendingLayoutID$", "-test.v")
		cmd.Env = append(os.Environ(), "SWB_REDRAW_CHILD=1")
		if out, e := cmd.CombinedOutput(); e != nil {
			t.Fatalf("child: %v\n%s", e, out)
		}
		return
	}
	hooks := &durableRecordHooks{}
	if runtime.GOOS == "windows" {
		hooks.dirSync = func(string) error { return nil }
	}
	durableRecordHooksForTest.Store(hooks)
	defer durableRecordHooksForTest.Store(nil)
	s, e := OpenFileStore(t.TempDir())
	if e != nil {
		t.Fatal(e)
	}
	spec := VolumeSpec{VolumeID: "v", SizeBytes: 1 << 20, ReplicationFactor: 1}
	old, e := s.CreateVolume(spec)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = s.RedrawPendingLayoutID("v", "00000000000000000000000000000001"); !errors.Is(e, ErrVolumeConflict) {
		t.Fatalf("stale ID accepted: %v", e)
	}
	// A lost directory-sync reply after rename must settle the replacement
	// from disk, even though the in-memory record still has the rejected ID.
	fail := true
	hooks.dirSync = func(string) error {
		if fail {
			return errors.New("lost directory sync")
		}
		return nil
	}
	if _, e = s.RedrawPendingLayoutID("v", old.Spec.LayoutID); e == nil {
		t.Fatal("sync failure hidden")
	}
	cur, _ := s.GetVolume("v")
	if cur != old {
		t.Fatal("uncertain replacement published")
	}
	raw, e := os.ReadFile(s.path("v"))
	if e != nil {
		t.Fatal(e)
	}
	var disk VolumeRecord
	if e = json.Unmarshal(raw, &disk); e != nil {
		t.Fatal(e)
	}
	fail = false
	if _, e := s.CreateVolume(spec); !errors.Is(e, ErrLifecycleRecoveryRequired) {
		t.Fatalf("retry before recovery: %v", e)
	}
	s, e = OpenFileStore(s.dir)
	if e != nil {
		t.Fatal(e)
	}
	// Exercise the public retry path, including metadata enrichment. It
	// must preserve recovered disk B before a metadata put could overwrite it with A.
	retry := spec
	retry.PVCName, retry.PVName = "claim", "pv"
	public, retryErr := s.CreateVolume(retry)
	if retryErr != nil || public.Spec.LayoutID != disk.Spec.LayoutID || public.Spec.PVCName != "claim" || public.Spec.PVName != "pv" {
		t.Fatalf("public retry lost disk replacement: disk=%s public=%+v err=%v", disk.Spec.LayoutID, public, retryErr)
	}
	// Re-enter the direct method with its current ID for a separate
	// replacement; the stale original ID must no longer be admitted.
	if _, e = s.RedrawPendingLayoutID("v", old.Spec.LayoutID); !errors.Is(e, ErrVolumeConflict) {
		t.Fatalf("settled replacement accepted stale rejected ID: %v", e)
	}
	got := public
	if got.Spec.LayoutID[:8] == old.Spec.LayoutID[:8] {
		t.Fatal("replacement reused directory")
	}
	reopened, e := OpenFileStore(s.dir)
	if e != nil {
		t.Fatal(e)
	}
	again, e := reopened.CreateVolume(spec)
	if e != nil || again != got {
		t.Fatalf("restart reminted: %+v %v", again, e)
	}
	if _, e = s.MarkStoreReady("v", got.Spec.LayoutID); e != nil {
		t.Fatal(e)
	}
	if _, e = s.RedrawPendingLayoutID("v", got.Spec.LayoutID); !errors.Is(e, ErrVolumeConflict) {
		t.Fatalf("ready identity redrawn: %v", e)
	}
	spec.VolumeID = "attached"
	attached, e := s.CreateVolume(spec)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = s.AttachVolume("attached", "host"); e != nil {
		t.Fatal(e)
	}
	if _, e = s.RedrawPendingLayoutID("attached", attached.Spec.LayoutID); !errors.Is(e, ErrVolumeConflict) {
		t.Fatalf("attached identity redrawn: %v", e)
	}
	spec.VolumeID = "restore"
	spec.SourceVolume = "source"
	spec.SourceLayoutID = got.Spec.LayoutID
	spec.SourceSnapshot = "snap"
	spec.CreateRequestID = "request"
	restore, e := s.CreateVolume(spec)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = s.RedrawPendingLayoutID("restore", restore.Spec.LayoutID); !errors.Is(e, ErrVolumeConflict) {
		t.Fatalf("restore identity redrawn: %v", e)
	}
}
