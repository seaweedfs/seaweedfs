package node

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/host/hold"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// The volumes' user owns the places of the copies, the holds and the locks. What
// it puts there does not lead root to other files, and does not stop it.

func TestARemovalThatIsALinkIsNotFollowed(t *testing.T) {
	for _, target := range []string{"../wish", "..", dropped} {
		o := newOnADisk(t, true)
		if err := errors.Join(o.d.root.Mkdir(wishDir, 0o755), o.d.root.WriteFile(wishDir+"/"+volumeA+".json", []byte("w"), 0o600)); err != nil {
			t.Fatal(err)
		}
		was := o.files(t)
		name := removalPrefix + volumeA[1:] + "f-x"
		if err := os.Symlink(target, filepath.Join(o.root, name)); err != nil {
			t.Fatal(err)
		}
		if err := o.n.endRemoval(o.d, name); err != nil {
			t.Errorf("to %s: %v", target, err)
		}
		if _, err := os.Lstat(filepath.Join(o.root, name)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("to %s: the link is still there: %v", target, err)
		}
		if b, err := o.d.root.ReadFile(wishDir + "/" + volumeA + ".json"); err != nil || string(b) != "w" {
			t.Errorf("to %s: a wish is gone: %v", target, err)
		}
		if len(o.files(t)) != len(was) || len(was) == 0 {
			t.Errorf("to %s: files of the copy are gone", target)
		}
	}
}

func TestACopyWithAPathForItsNameStays(t *testing.T) {
	const id = "x/../../moved"
	o := newOnADisk(t, true)
	file := filepath.Join(o.root, dropped, "v1.bin")
	for _, old := range []string{file, file + ".chunkmap"} {
		if err := os.Remove(old); err != nil {
			t.Fatal(err)
		}
	}
	s, err := storage.CreateWALStore(file, 1024, 4096)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(s.SetLayoutIdentity(id, true), s.SetLayoutIdentity(id, false), s.FenceChunkStateUpgrade(7), s.Close(),
		os.Mkdir(filepath.Join(o.root, removalPrefix+dropped+"-x"), 0o700)); err != nil {
		t.Fatal(err)
	}
	if why, _ := o.n.removeCopy(o.v, o.d, o.w, id, true); why == nil || why.reason != "copy_not_known" {
		t.Errorf("%+v; want copy_not_known", why)
	}
	if _, err := os.Lstat(filepath.Join(o.root, dropped)); err != nil {
		t.Errorf("the copy was moved: %v", err)
	}
}

func TestAPipeForAHoldOrALockHoldsNothingUp(t *testing.T) {
	was := lockPlace
	t.Cleanup(func() { lockPlace = was })
	lockPlace = t.TempDir()
	holds := t.TempDir()
	for _, pipe := range []string{filepath.Join(holds, dropped+".json"), filepath.Join(lockPlace, "v1.lock")} {
		if err := syscall.Mkfifo(pipe, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for what, open := range map[string]func() error{
		"the hold": func() error { _, err := hold.Look(holds, dropped); return err },
		"the lock": func() error { _, err := lockVolume("v1"); return err },
	} {
		done := make(chan error, 1)
		go func() { done <- open() }()
		select {
		case err := <-done:
			if err == nil {
				t.Errorf("%s: a pipe is taken for a file", what)
			}
		case <-time.After(10 * time.Second):
			t.Errorf("%s holds the program up", what)
		}
	}
}
