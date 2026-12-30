package nvme_test

import (
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
)

// What the attach tests ask of the target, in their own words.

// noAttachCall was the answer before the target had the call.
const noAttachCall = "there is no attach call"

// noSaveCall and noWakeCall are the answers of a target without the calls.
const (
	noSaveCall = "there is no save call"
	noWakeCall = "there is no wake call"
)

// hostPair is what a host logs in with.
type hostPair struct {
	name string
	id   [16]byte
}

// attachAnswer: code "" is done. right is COPY.NUMBER: the new right, or the
// current one with right_mismatch.
type attachAnswer struct {
	code, right string
	pair        hostPair
}

// attachView is what show gives. door: open, closed, ended (with the process),
// uncertain (the local record).
type attachView struct {
	code, right, label, door string
	connected                bool
}

type attachDoor interface {
	attach(expect, label string) attachAnswer
	// save: code "" is saved. right is the current one with right_mismatch.
	save(right string) attachAnswer
	// wake is an attach that is done only if expect is saved.
	wake(expect, label string) attachAnswer
	show() attachView
}

// openDoor gives target its right to use the volume, with the record in dir,
// for the local copy named copyID, before the target starts. step runs before
// each step on the record, at a start and in an attach: "write", "sync",
// "rename", "syncdir"; and before the door opens for a new right: "answer". An
// error from it is the error of that step. After a step has returned without an
// error it runs with the name and " done", and its error means nothing.
func openDoor(target *nvme.Target, gate nvme.VolumeGate, dir, copyID string, step func(string) error) attachDoor {
	nvme.UseTestRights(target, gate, dir, "v1", copyID, step)
	return targetDoor{target}
}

// testGate is a volume that serves until down is set, and one hold of it.
type testGate struct {
	hold sync.Mutex
	down atomic.Pointer[error] // what a Hold says then

	faulted atomic.Bool // the store has stopped
	onHold  func()      // at the start of a Hold
}

func (g *testGate) Faulted() bool { return g.faulted.Load() }

func (g *testGate) Serves() bool { return g.down.Load() == nil }

func (g *testGate) Hold() (func(), error) {
	if g.onHold != nil {
		g.onHold()
	}
	if !g.hold.TryLock() {
		return nil, frontend.ErrNotReady
	}
	if err := g.down.Load(); err != nil {
		g.hold.Unlock()
		return nil, *err
	}
	return g.hold.Unlock, nil
}

type targetDoor struct{ target *nvme.Target }

func (d targetDoor) attach(expect, label string) attachAnswer {
	return said(d.target.Attach(expect, label))
}

func (d targetDoor) save(right string) attachAnswer {
	s, ok := any(d.target).(interface{ Save(right string) error })
	if !ok {
		return attachAnswer{code: noSaveCall}
	}
	return said(nvme.AttachedHost{}, s.Save(right))
}

func (d targetDoor) wake(expect, label string) attachAnswer {
	w, ok := any(d.target).(interface {
		Wake(expect, label string) (nvme.AttachedHost, error)
	})
	if !ok {
		return attachAnswer{code: noWakeCall}
	}
	return said(w.Wake(expect, label))
}

func said(h nvme.AttachedHost, err error) attachAnswer {
	a := attachAnswer{right: h.Right, pair: hostPair{name: h.HostNQN}}
	if b, herr := hex.DecodeString(strings.ReplaceAll(h.HostID, "-", "")); herr == nil {
		copy(a.pair.id[:], b)
	}
	var mismatch *nvme.RightMismatchError
	switch {
	case err == nil:
	case errors.As(err, &mismatch):
		a.code, a.right = codeMismatch, mismatch.Right
	case errors.Is(err, nvme.ErrAttachBusy):
		a.code = codeBusy
	case errors.Is(err, nvme.ErrRightUncertain):
		a.code = codeUncertain
	case errors.Is(err, nvme.ErrNotSaved):
		a.code = codeNotSaved
	case errors.Is(err, nvme.ErrRightNotAlive):
		a.code = codeNotAlive
	default:
		a.code = err.Error()
	}
	return a
}

func (d targetDoor) show() attachView {
	s := d.target.Right()
	return attachView{right: s.Right, label: s.Label, door: s.Door, connected: s.Connected}
}
