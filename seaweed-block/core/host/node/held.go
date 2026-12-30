package node

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/host/hold"
)

// holdPlace is where a volume's process writes that its disk has failed (package
// hold): beside the permits, not on the volumes' disks, and not cleared by a boot.
var holdPlace = "/var/lib/sw-block/holds"

// makeHoldPlace makes the place before the first disk is taken. When it is missing
// later, holds may be lost with it: it is not made again, and nothing is started.
func makeHoldPlace(gid int) error {
	if _, err := os.Lstat(holdPlace); errors.Is(err, fs.ErrNotExist) {
		if ids, bad := permits(); bad != nil || len(ids) > 0 {
			log.Printf("host: %s is missing, and this server has disks: no volume is started, for nobody knows which of them had failed", holdPlace)
			return nil
		}
		if err := os.Mkdir(holdPlace, 0o770); err != nil {
			return err
		}
		if err := syncDir(filepath.Dir(holdPlace)); err != nil {
			return err
		}
	}
	return errors.Join(os.Chown(holdPlace, 0, gid), os.Chmod(holdPlace, 0o770)) // the volumes' user writes there
}

var errNoGuard = errors.New("the volume's guard cannot be made")

// guardRelease makes the guard of a volume whose hold is taken away, if it has
// none: whoever opens the volume asks for it under the volume's lock, as the
// release has it. done takes away what was made here. If the release does not come
// to its end, the guard stays until the boot, and then the disk says whether the
// volume is held.
func guardRelease(id string) (done func() error, err error) {
	path := filepath.Join(guardPlace, id)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	switch {
	case errors.Is(err, fs.ErrExist):
		return func() error { return nil }, nil
	case err != nil:
		return nil, fmt.Errorf("%w: %w", errNoGuard, err)
	}
	_ = f.Close() // it is empty: that it exists is all it says
	return func() error { return os.Remove(path) }, nil
}

// holdOf looks for a volume's hold. With an error nobody knows if there is one.
func holdOf(id string) (*hold.Record, error) {
	h, err := hold.Look(holdPlace, id)
	if err != nil {
		return nil, fmt.Errorf("%w. If %s is lost, holds may be lost with it: look at every disk of this server and at the kernel's log first; then make the directory and start this program again, or restore the volumes elsewhere", err, holdPlace)
	}
	return h, nil
}

// judgedWithHold is judge, with the hold before it.
func (n *Node) judgedWithHold(id string, r *exitRecord, number uint64, guard bool) verdict {
	h, err := holdOf(id)
	return judgeHeld(h, err, judge(r, number, n.boot, guard))
}

// judgeHeld puts the hold before all else that is known of a volume's end: a
// held volume is not started, in no boot. err: nobody knows if it is held.
func judgeHeld(h *hold.Record, err error, end verdict) verdict {
	switch {
	case h != nil:
		return verdict{reason: "held", detail: fmt.Sprintf("its disk %q failed at %s (%s: %s); it stays closed, also after a reboot, until a person looked at the disk and called release-hold with the hold %s", h.Disk, h.Time.Format(time.RFC3339), h.Operation, h.Error, h.Mark)}
	case err != nil && end.reason != "unclean_end": // that one is certain and lasts for this boot
		return verdict{retry: true, reason: "hold_unknown", detail: fmt.Sprintf("nobody can say if it is held after a disk fault, so it is not started: %v", err)}
	}
	return end
}

// closedHere: why no process of the volume may be started now, whatever its last
// one said.
func (n *Node) closedHere(id string) (verdict, bool) {
	end := n.judgedWithHold(id, nil, 0, guarded(id))
	return end, end.reason != ""
}

// held: what cannot be looked for is there, and has no mark.
func held(id string) (mark string, held bool) {
	h, err := holdOf(id)
	if h != nil {
		mark = h.Mark
	}
	return mark, h != nil || err != nil
}

type releaseCall struct {
	Volume   string `json:"volume"`
	Hold     string `json:"hold"`     // the mark of the hold that the person has looked at, as list shows it
	Sentence string `json:"sentence"` // what was found and done
}

func (c releaseCall) bad() error {
	if _, err := layout.ParseVolumeID(c.Volume); err != nil {
		return err
	}
	if strings.TrimSpace(c.Sentence) == "" {
		return errors.New("sentence is needed: what was found and done")
	}
	return nil
}

// releaseHold takes a volume's hold away. It needs nothing of the volume's disk,
// which may be gone. It starts nothing; the guard of this boot stays.
func (n *Node) releaseHold(ctx context.Context, c releaseCall) Answer {
	v := n.volume(c.Volume)
	if a := n.takeFor(ctx, v); a != nil {
		return *a
	}
	defer n.wakeAll()
	defer v.done()
	n.mu.Lock()
	a := Answer{N: v.view.N, Want: v.view.Want, Address: v.view.Address}
	n.mu.Unlock()
	r, err := hold.Release(holdPlace, c.Volume, c.Hold, lockVolume, func() (func() error, error) { return guardRelease(c.Volume) })
	switch {
	case err == nil:
		log.Printf("host: volume %s: released from its hold (disk %q, %s, %s: %s): %q", c.Volume, r.Disk, r.Time.Format(time.RFC3339), r.Operation, r.Error, c.Sentence)
		a.Outcome, a.Detail = outReleased, "the hold is gone. If a guard of this boot is there, the volume starts after a reboot and not before"
		return a
	case errors.Is(err, hold.ErrNone):
		a.Reason, a.Detail = "not_held", "there is no hold of this volume"
		if guarded(c.Volume) {
			a.Detail += "; its guard is there, so it does not start before a reboot of the server. If a release-hold did not come to its end, the hold can be there again then: read list"
		}
	case errors.Is(err, errNoGuard):
		a.Reason, a.Detail = "guard_unknown", fmt.Sprintf("the hold stays: %v; only the boot makes the place of the guards: reboot the server", err)
	case errors.Is(err, hold.ErrAnother):
		a.Reason, a.Detail = "another_hold", fmt.Sprintf("the call names the hold %q; the one that is there is %s (disk %q, %s, %s: %s): look at that fault too", c.Hold, r.Mark, r.Disk, r.Time.Format(time.RFC3339), r.Operation, r.Error)
	case lockedByAnother(err):
		a.Reason, a.Detail = "a_process_runs", "a process of the volume is still there; its hold stays"
	default:
		a.Reason, a.Detail = "hold_unknown", fmt.Sprintf("the hold could not be taken away for certain: %v; the volume does not start before a reboot of the server; read list then", err)
	}
	a.Outcome = outRefused
	return a
}
