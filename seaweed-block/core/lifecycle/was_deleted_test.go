package lifecycle

import (
	"os"
	"testing"
)

// The launcher deletes a live Deployment on the word of WasDeleted alone: it
// is true for the identity that DeleteVolume removed, and for nothing else.
func TestWasDeletedKnowsOnlyWhatDeleteVolumeRemoved(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenFileStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	make := func() VolumeIdentity {
		t.Helper()
		r, err := s.CreateVolume(VolumeSpec{VolumeID: "v", SizeBytes: 1 << 20, ReplicationFactor: 1})
		if err != nil {
			t.Fatal(err)
		}
		return VolumeIdentity{"v", r.Spec.LayoutID}
	}
	remove := func(volume string) {
		t.Helper()
		if err := s.DeleteVolume(volume); err != nil {
			t.Fatal(err)
		}
	}
	want := func(when string, v VolumeIdentity, deleted bool) {
		t.Helper()
		if s.WasDeleted(v) != deleted {
			t.Fatalf("%s: %v counts as deleted=%t, want %t", when, v, !deleted, deleted)
		}
	}
	first := make()
	want("the volume is there", first, false)
	remove("v")
	second := make()
	want("its name is made again", first, true)
	want("made again", second, false)
	want("no layout id", VolumeIdentity{"v", ""}, false)
	want("another name", VolumeIdentity{"w", first.LayoutID}, false)
	s.ForgetDeleted(map[VolumeIdentity]bool{first: true})
	want("in use", first, true)
	s.ForgetDeleted(nil)
	want("not in use", first, false)

	// No record, or one without a layout id: nothing says which volume it was.
	remove("none")
	s.records["old"] = VolumeRecord{Spec: VolumeSpec{VolumeID: "old"}}
	remove("old")
	if len(s.deleted) != 0 {
		t.Fatalf("noted %v, want nothing", s.deleted)
	}
	// The record's file was gone already: its delete was asked all the same.
	if err := os.Remove(s.path("v")); err != nil {
		t.Fatal(err)
	}
	remove("v")
	want("the file was gone", second, true)
	if s, err = OpenFileStore(dir); err != nil {
		t.Fatal(err)
	}
	want("after a restart", second, false)
}
