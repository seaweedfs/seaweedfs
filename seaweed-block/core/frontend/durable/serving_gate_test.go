package durable_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// The attach of a host (nvme.Target) against the detach of its volume, with the
// real owner of the volume.

func attachTarget(t *testing.T, p *durable.DurableProvider, gate nvme.VolumeGate) (tg *nvme.Target, record func() string) {
	t.Helper()
	dir := t.TempDir()
	tg = nvme.NewTarget(nvme.TargetConfig{SubsysNQN: "nqn.2026-12.example:v1", VolumeID: "v1", Provider: p})
	tg.UseRights(gate, dir, "v1", "c1")
	return tg, func() string {
		b, err := os.ReadFile(filepath.Join(dir, "attach-right"))
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
}

func mustAttach(t *testing.T, tg *nvme.Target, expect, label string) string {
	t.Helper()
	h, err := tg.Attach(expect, label)
	if err != nil {
		t.Fatalf("attach for %s: %v", label, err)
	}
	return h.Right
}

// The answer of the detach's write to the record is lost and the record cannot
// be read. While that is so no new right is stored or answered. If the detach
// had happened there is none any more; if not, there is one again only when the
// volume's I/O has gone on.
func TestAttachWhileADetachIsNotSettled(t *testing.T) {
	for _, applied := range []bool{true, false} {
		t.Run(map[bool]string{true: "the detach happened", false: "it did not"}[applied], func(t *testing.T) {
			remote, p, b := detachFixture(t)
			gate := p.ServingGate("v1")
			tg, record := attachTarget(t, p, gate)
			a := mustAttach(t, tg, nvme.NoRight, "vm-a")
			before := record()
			remote.set(func(r *faultRemote) {
				r.casMode, r.getHeadErr = map[bool]string{true: "applied-lost", false: "lost"}[applied], errInjected
			})
			if _, _, err := p.DetachVolume(context.Background(), "v1"); !errors.Is(err, durable.ErrDetachOutcomeUnknown) {
				t.Fatalf("the detach: %v; want its outcome unknown", err)
			}
			refused := func(when string, want error) {
				t.Helper()
				if h, err := tg.Attach(a, "vm-b"); !errors.Is(err, want) || h != (nvme.AttachedHost{}) {
					t.Fatalf("attach %s: right %q, %v; want %v", when, h.Right, err, want)
				}
				if s := tg.Right(); s.Right != a || s.Door != nvme.DoorClosed {
					t.Fatalf("%s: %+v; want right %s, the door closed", when, s, a)
				}
				if record() != before {
					t.Fatalf("%s: the record of the right changed", when)
				}
			}
			for range 3 {
				refused("while the outcome is not known", nvme.ErrAttachBusy)
			}
			remote.set(func(r *faultRemote) { r.getHeadErr = nil })
			ctx, cancel := waits.Deadline(t, context.Background(), 20*time.Second)
			defer cancel()
			if err := waits.Poll(ctx, "the settlement ends", 5*time.Millisecond, func(context.Context) (bool, error) {
				release, err := gate.Hold()
				if err == nil {
					release()
				}
				return !errors.Is(err, frontend.ErrNotReady), nil
			}); err != nil {
				t.Fatal(err)
			}
			if applied {
				if head := layoutHead(t, remote.fixture); head.State != layout.StateDetached {
					t.Fatalf("setup: the record is %v", head.State)
				}
				refused("on the detached volume", nvme.ErrTargetClosing)
				return
			}
			assertServing(t, p, b, remote)
			if s := tg.Right(); s.Right != a || s.Door != nvme.DoorOpen {
				t.Fatalf("after the volume's I/O has gone on: %+v; want right %s, the door open", s, a)
			}
			if n := mustAttach(t, tg, a, "vm-b"); n == a || record() == before {
				t.Fatalf("attach after the volume's I/O has gone on: right %s; want a new one, stored", n)
			}
		})
	}
}

// standingGate holds the attach at its last look at the volume.
type standingGate struct {
	*durable.ServingGate
	stands, goOn chan struct{}
}

func (g *standingGate) Serves() bool {
	if g.stands != nil {
		close(g.stands)
		g.stands = nil
		<-g.goOn
	}
	return g.ServingGate.Serves()
}

// A detach that comes when the new right is stored and not answered yet waits
// for the attach. After it no attach is taken.
func TestDetachWaitsForTheAttach(t *testing.T) {
	remote, p, _ := detachFixture(t)
	g := &standingGate{ServingGate: p.ServingGate("v1")}
	tg, _ := attachTarget(t, p, g)
	a := mustAttach(t, tg, nvme.NoRight, "vm-a")
	stands := make(chan struct{})
	g.stands, g.goOn = stands, make(chan struct{})
	goOn := sync.OnceFunc(func() { close(g.goOn) })
	defer goOn()
	type answer struct {
		host nvme.AttachedHost
		err  error
	}
	attached, detached := make(chan answer, 1), make(chan error, 1)
	go func() {
		h, err := tg.Attach(a, "vm-b")
		attached <- answer{h, err}
	}()
	<-stands
	go func() {
		_, _, err := p.DetachVolume(context.Background(), "v1")
		detached <- err
	}()
	select {
	case err := <-detached:
		t.Fatalf("the detach (%v) did not wait for the attach", err)
	case <-time.After(300 * time.Millisecond):
	}
	if head := layoutHead(t, remote.fixture); head.State == layout.StateDetached {
		t.Fatal("the record is detached while an attach is not over")
	}
	goOn()
	b := <-attached
	if b.err != nil {
		t.Fatalf("the attach: %v", b.err)
	}
	if err := <-detached; err != nil {
		t.Fatalf("the detach: %v", err)
	}
	if _, err := tg.Attach(b.host.Right, "vm-c"); !errors.Is(err, nvme.ErrTargetClosing) {
		t.Fatalf("attach after the detach: %v; want %v", err, nvme.ErrTargetClosing)
	}
	if s := tg.Right(); s.Door != nvme.DoorClosed {
		t.Fatalf("after the detach: %+v; want the door closed", s)
	}
}

// failStore makes a guest's write fail in v1's log. After it the store has
// stopped, for this error.
func failStore(t *testing.T, p *durable.DurableProvider, b frontend.Backend) {
	t.Helper()
	ws := durable.StoreForTest(p, "v1")
	ws.FailWALWritesForTest(errInjected)
	if _, err := b.Write(context.Background(), 12288, block(3)); !errors.Is(err, errInjected) {
		t.Fatalf("the control: a write whose log write fails: %v; want %v", err, errInjected)
	}
	if err := ws.Stopped(); !errors.Is(err, errInjected) {
		t.Fatalf("the control: the store has not stopped for the injected error: %v", err)
	}
}

// The store of the volume stops after an error of a write. The right
// has ended, and nobody gets a new one from this process.
func TestAttachAfterTheStoreHasStopped(t *testing.T) {
	_, p, b := detachFixture(t)
	tg, record := attachTarget(t, p, p.ServingGate("v1"))
	a := mustAttach(t, tg, nvme.NoRight, "vm-a")
	before := record()
	failStore(t, p, b)
	faulted := func(when string) {
		t.Helper()
		if s := tg.Right(); s.Right != a || s.Door != nvme.DoorFaulted {
			t.Errorf("%s: %+v; want right %s, the door faulted", when, s, a)
		}
	}
	faulted("after the fault")
	for _, c := range []struct{ expect, label string }{{a, "vm-b"}, {a, "vm-a"}, {nvme.NoRight, "vm-b"}} {
		if h, err := tg.Attach(c.expect, c.label); !errors.Is(err, nvme.ErrVolumeFaulted) || h != (nvme.AttachedHost{}) {
			t.Errorf("attach for %s with expect %s after the fault: right %q, %v; want %v", c.label, c.expect, h.Right, err, nvme.ErrVolumeFaulted)
		}
	}
	faulted("after the attaches")
	if record() != before {
		t.Error("an attach after the fault stored a new right")
	}
}

// The store stops while an attach stands between the end of the last
// session and the opening of the door. Its right is stored; it is not given out.
func TestAttachWhileTheStoreStops(t *testing.T) {
	_, p, b := detachFixture(t)
	g := &standingGate{ServingGate: p.ServingGate("v1")}
	tg, _ := attachTarget(t, p, g)
	a := mustAttach(t, tg, nvme.NoRight, "vm-a")
	stands := make(chan struct{})
	g.stands, g.goOn = stands, make(chan struct{})
	goOn := sync.OnceFunc(func() { close(g.goOn) })
	defer goOn()
	type answer struct {
		host nvme.AttachedHost
		err  error
	}
	attached := make(chan answer, 1)
	go func() {
		h, err := tg.Attach(a, "vm-b")
		attached <- answer{h, err}
	}()
	limit := time.After(30 * time.Second)
	select {
	case <-stands:
	case got := <-attached:
		t.Fatalf("the attach did not look at the volume before its answer: %v", got.err)
	case <-limit:
		t.Fatal("the attach did not come to its last look at the volume")
	}
	failStore(t, p, b)
	goOn()
	var got answer
	select {
	case got = <-attached:
	case <-limit:
		t.Fatal("the attach did not end")
	}
	if !errors.Is(got.err, nvme.ErrVolumeFaulted) || got.host != (nvme.AttachedHost{}) {
		t.Errorf("the attach during which the store stopped: right %q, %v; want %v", got.host.Right, got.err, nvme.ErrVolumeFaulted)
	}
	for range 2 {
		s := tg.Right()
		if s.Door != nvme.DoorFaulted {
			t.Errorf("show: %+v; want the door faulted", s)
		}
		if h, err := tg.Attach(s.Right, "vm-c"); !errors.Is(err, nvme.ErrVolumeFaulted) || h != (nvme.AttachedHost{}) {
			t.Errorf("a later attach: right %q, %v; want %v", h.Right, err, nvme.ErrVolumeFaulted)
		}
	}
}

// While a disk fault is being written down the store does not say yet that it
// has stopped. No host gets a right, no save is confirmed, and no answer names
// the fault.
func TestNoRightWhileAFaultIsWrittenDown(t *testing.T) {
	for _, saved := range []bool{false, true} {
		t.Run(map[bool]string{false: "alive", true: "saved"}[saved], func(t *testing.T) {
			_, p, _ := detachFixture(t)
			gate := p.ServingGate("v1")
			gate.Fault = new(frontend.FaultGate)
			tg, record := attachTarget(t, p, gate)
			a := mustAttach(t, tg, nvme.NoRight, "vm-a")
			if saved {
				if err := tg.Save(a); err != nil {
					t.Fatal(err)
				}
			}
			before := record()
			gate.Fault.Close()

			if s := tg.Right(); s.Door != nvme.DoorClosed {
				t.Errorf("the door is %s; want %s", s.Door, nvme.DoorClosed)
			}
			calls := map[string]func() error{
				"attach": func() error { _, err := tg.Attach(a, "vm-b"); return err },
			}
			if saved {
				calls["wake"] = func() error { _, err := tg.Wake(a, "vm-b"); return err }
			} else {
				calls["save"] = func() error { return tg.Save(a) }
			}
			for _, name := range []string{"save", "wake", "attach"} { // an attach ends what the others ask for
				call, ok := calls[name]
				if !ok {
					continue
				}
				if err := call(); !errors.Is(err, nvme.ErrTargetClosing) {
					t.Errorf("%s: %v; want %v", name, err, nvme.ErrTargetClosing)
				}
			}
			if record() != before {
				t.Error("a new right was stored")
			}
		})
	}
}
