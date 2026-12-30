package nvme_test

import (
	"testing"
	"testing/synctest"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
)

// A stop, a detach or a fence beside an attach. What a detach does with the
// real owner of the volume is in core/frontend/durable, serving_gate_test.go.

// heldAtTheDoor is a target whose attach for vm-b stands there.
func heldAtTheDoor(t *testing.T, dir string) (r *attachRig, a attachAnswer, b <-chan attachAnswer, goOn func()) {
	t.Helper()
	hold, stands := make(chan struct{}), false
	armed := false
	r = newAttachRig(t, dir, "c1", func(at string) error {
		if at == "answer" && armed {
			stands = true
			<-hold
		}
		return nil
	})
	a = r.mustAttach("none", "vm-a")
	armed = true
	b = r.attach(a.right, "vm-b")
	if _, early := r.answered(b); early || !stands {
		t.Fatalf("the attach does not stand before the door (answered: %t)", early)
	}
	armed = false
	return r, a, b, func() { close(hold) }
}

// The stop is first: the attach is refused and names no host. Its right was
// stored, so the next start shows it as ended.
func TestAttachStopBeforeTheDoorOpens(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		r, a, c, goOn := heldAtTheDoor(t, dir)
		if err := r.target.Close(); err != nil {
			t.Fatal(err)
		}
		goOn()
		if b := r.wait(c, "attach for vm-b"); b.code != nvme.ErrTargetClosing.Error() || b.right != "" || b.pair != (hostPair{}) {
			t.Errorf("attach for vm-b after the stop: %+v; want it refused as closing", b)
		}
		r.mustShow(next(t, a.right), "closed")
		after := newAttachRig(t, dir, "c1", nil)
		after.mustShow(next(t, a.right), "ended")
		after.mustRefuse("vm-a after the start", a.pair, statusNoRight)
	})
}

// A detach is at work, or its outcome is not known: no attach, and also the host
// with the current right does not get in. When the volume serves again it does.
// After a done detach no attach is taken any more.
func TestAttachOnlyWhileTheVolumeServes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		steps := 0
		r := newAttachRig(t, t.TempDir(), "c1", func(string) error { steps++; return nil })
		a := r.mustAttach("none", "vm-a")
		before := steps
		for _, c := range []struct {
			down error
			code string
		}{{frontend.ErrNotReady, codeBusy}, {frontend.ErrBackendClosed, nvme.ErrTargetClosing.Error()}} {
			r.gate.down.Store(&c.down)
			if got := r.wait(r.attach(a.right, "vm-b"), "attach"); got.code != c.code || got.pair != (hostPair{}) {
				t.Errorf("%v: attach: %+v; want %s", c.down, got, c.code)
			}
			r.mustShow(a.right, "closed")
			r.mustRefuse("vm-a", a.pair, statusBusy)
			r.gate.down.Store(nil)
			r.mustShow(a.right, "open")
		}
		if steps != before {
			t.Errorf("a refused attach made %d steps on the record", steps-before)
		}
		r.use(r.mustAttach(a.right, "vm-b").pair)
	})
}

// The volume is held from before the first step to after the last one, and let
// go when the attach is over, also a refused one.
func TestAttachHoldsTheVolume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, a, c, goOn := heldAtTheDoor(t, t.TempDir())
		if _, err := r.gate.Hold(); err == nil {
			t.Fatal("a detach can begin while the attach stands before the door")
		}
		if got := r.wait(r.attach(a.right, "vm-c"), "a second attach"); got.code != codeBusy {
			t.Errorf("a second attach: %+v; want %s", got, codeBusy)
		}
		goOn()
		b := r.done(r.wait(c, "attach for vm-b"), "vm-b")
		if got := r.wait(r.attach("none", "vm-c"), "attach"); got.code != codeMismatch {
			t.Errorf("attach that names another right: %+v; want %s", got, codeMismatch)
		}
		release, err := r.gate.Hold()
		if err != nil {
			t.Fatalf("the volume is still held after the attach: %v", err)
		}
		release()
		r.use(b.pair)
	})
}

// A fence comes while the new right is being stored: the attach is refused.
func TestAttachFenceBeforeTheDoorOpens(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, a, c, goOn := heldAtTheDoor(t, t.TempDir())
		r.gate.down.Store(&frontend.ErrBackendClosed)
		goOn()
		if b := r.wait(c, "attach for vm-b"); b.code != nvme.ErrTargetClosing.Error() || b.pair != (hostPair{}) {
			t.Errorf("attach for vm-b after the fence: %+v; want it refused as closing", b)
		}
		r.mustShow(next(t, a.right), "closed")
	})
}
