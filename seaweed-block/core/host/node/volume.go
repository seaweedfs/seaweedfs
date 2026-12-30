package node

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"time"
)

const (
	startLimit = 60 * time.Second // a start that takes longer goes on; nobody waits for it
	stopLimit  = 45 * time.Second // more than a unit has until systemd kills it
	lookEvery  = 2 * time.Second  // how often a disk's volumes are looked at
	startsMax  = 8                // the loop begins none beside so many that are younger than startLimit and do not serve yet
)

// recordLimit is how long a stop waits for the record of the exit, when no process
// is left. A var only so a test can shorten it.
var recordLimit = 5 * time.Second

// volume is what this program knows of one. The truth is on the disk and with
// systemd; nothing here has to survive the program.
type volume struct {
	id   string
	turn chan struct{} // held by one call, or one piece of the loop's work, at a time

	// With the turn only:
	safe    string       // the bytes of its wish that are known to be safe on the disk
	stopped uint64       // the number whose stop was brought to its end
	silent  uint64       // the number whose process ended in this boot and wrote no record
	ready   string       // the invocation that was seen to serve
	write   pause        // between tries to make the wish safe
	start   pause        // between starts of the loop
	tidied  uint64       // the number whose copy, after the stop, was removed or has to stay
	ask     pause        // between tries to know that
	old     oldCopy      // what is known of that copy
	leaving atomic.Int64 // since when its copy is being removed, in its turn; 0: it is not
	touched time.Time    // the end of the last piece of work

	reading atomic.Bool // a stop reads the record of its last exit

	// With Node.mu:
	view    View
	exposed exposure
	limit   time.Duration // of unsaved writes, from its wish; 0: none
	asked   time.Time     // when its process was asked last how old they are
	asking  bool
}

// View is a volume in the answer to list.
type View struct {
	ID      string `json:"id"`
	Name    string `json:"name,omitempty"`
	Disk    string `json:"disk"`
	N       uint64 `json:"n,omitempty"`
	Want    string `json:"want,omitempty"`
	State   string `json:"state"`
	Reason  string `json:"reason,omitempty"`
	Detail  string `json:"detail,omitempty"`
	Unit    string `json:"unit,omitempty"`
	Address string `json:"address,omitempty"`
	Status  string `json:"status_address,omitempty"` // of the volume's process, on this server
	Guard   bool   `json:"guard"`
	Held    bool   `json:"held,omitempty"`  // after a disk fault, whatever else is said; or nobody knows
	Hold    string `json:"hold,omitempty"`  // the mark of that hold, for release-hold
	Right   string `json:"right,omitempty"` // as last seen, for the eye: no call decides from it
	Door    string `json:"door,omitempty"`
	oldCopy

	Unsaved *unsavedView `json:"unsaved,omitempty"` // how long writes have been unsaved; worked out at the call
}

const (
	stateServing  = "serving"
	stateStarting = "starting"
	stateStopping = "stopping"
	stateStopped  = "stopped"
	stateGone     = "gone"
	stateDown     = "down"
	stateNotKnown = "not_known"
)

// pause grows from 5 s to 60 s while something fails.
type pause struct {
	last time.Duration
	next time.Time
}

func (p *pause) failed() {
	p.last = min(max(2*p.last, 5*time.Second), time.Minute)
	p.next = time.Now().Add(p.last)
}

func (p *pause) over() bool { return time.Now().After(p.next) }

func (v *volume) take(ctx context.Context) bool {
	select {
	case v.turn <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	}
}

// takeFor is take for a call. A disk that hangs can hold up the removal of the copy for
// ever; a call that comes then has its answer all the same. A volume that is gone is
// looked at again after the call.
func (n *Node) takeFor(ctx context.Context, v *volume) *Answer {
	check := time.NewTicker(200 * time.Millisecond)
	defer check.Stop()
	for {
		select {
		case v.turn <- struct{}{}:
			n.mu.Lock()
			defer n.mu.Unlock()
			for _, d := range n.disks {
				delete(d.gone, v.id)
			}
			return nil
		case <-ctx.Done():
			return &Answer{Outcome: outRefused, Reason: "caller_gone", Detail: "the caller went away before the volume's turn; nothing was done"}
		case <-check.C:
			if since := v.leaving.Load(); since != 0 && time.Since(time.Unix(0, since)) > answerWaits {
				n.mu.Lock()
				defer n.mu.Unlock()
				return &Answer{Outcome: outRefused, Reason: "at_work", Detail: "the volume's old copy is being removed, and the disk does not answer; nothing was changed", N: v.view.N, Want: v.view.Want}
			}
		}
	}
}

// leaves marks the removal of the volume's copy until done.
func (v *volume) leaves() (done func()) {
	v.leaving.Store(time.Now().UnixNano())
	return func() { v.leaving.Store(0) }
}

// done gives the turn back after work that may have changed units or the wish.
func (v *volume) done() { v.touched = time.Now(); <-v.turn }

func exitFile(volume string) string { // cmd/blockvolume, lastExitPath
	digest := sha256.Sum256([]byte(volume))
	return ".last-exit-" + hex.EncodeToString(digest[:16]) + ".json"
}

// guardUnknown: without the guards' place nobody knows whether a guard was there,
// so nothing is started. The program does not make the place.
func guardUnknown() (verdict, bool) {
	_, err := os.ReadDir(guardPlace)
	return placeUnknown(err)
}

func placeUnknown(err error) (verdict, bool) {
	if err == nil {
		return verdict{}, false
	}
	return verdict{retry: true, reason: "guard_unknown", detail: fmt.Sprintf("the place of the guards or of this program's notes cannot be read: %v; only the boot makes it: install sw-block.tmpfiles.conf if it is missing, and reboot the server. Do not make it by hand: what was in it would be forgotten", err)}, true
}

// guarded: what cannot be looked for is there.
func guarded(id string) bool {
	_, err := os.Lstat(filepath.Join(guardPlace, id))
	return !errors.Is(err, fs.ErrNotExist)
}

func (n *Node) show(v *volume, view View) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if v.view.State != view.State || v.view.N != view.N || v.view.Reason != view.Reason {
		log.Printf("host: volume %s: %s %s %s", v.id, view.State, view.Reason, view.Unit)
	}
	v.view = view
}

func (v *volume) known(disk string, w wish, state, reason, detail string) View {
	mark, held := held(v.id)
	return View{ID: v.id, Name: w.arg("--named-volume"), Disk: disk, N: *w.N, Want: w.Want, State: state, Reason: reason, Detail: detail,
		Unit: unitName(v.id, *w.N), Address: w.address(), Status: w.arg("--status-addr"), Guard: guarded(v.id), Held: held, Hold: mark, oldCopy: v.old}
}

// notKnown is all that anybody hears while the wish is seen and perhaps not
// safe: no number.
func (v *volume) notKnown(disk string) View {
	return View{ID: v.id, Disk: disk, State: stateNotKnown, Reason: "wish_not_safe", Detail: notSafeText, Guard: guarded(v.id)}
}

const notSafeText = "the volume's wish is seen and not known to be safe on the disk; the program goes on trying; read list until it shows a number, and call again with that one"

// makeSafe: only a wish that is safe on the disk counts. What is READ there is
// written again as a whole, never an old one and never another. Two need no
// write: the one that this program wrote or read as safe, and one that names
// another boot, so nobody has written it in this one and it came from the disk.
func (n *Node) makeSafe(v *volume, d *openDisk, w *aWish) error {
	if v.safe == string(w.raw) {
		return nil
	}
	if bootIDForm.MatchString(w.Boot) && w.Boot != n.boot {
		v.safe = string(w.raw)
		return nil
	}
	n.show(v, v.notKnown(d.permit.ID))
	next := newWish(*w.N, w.Want, w.Args, n.boot)
	if _, err := d.writeWish(v.id, next.bytes(), n.gid); err != nil {
		log.Printf("host: volume %s: its wish is not safe: %v", v.id, err)
		return err
	}
	w.wish, w.raw = next, next.bytes()
	v.safe = string(w.raw)
	return nil
}

// visit is the loop's look at one volume of a disk that has passed. units were
// read at since. What takes time is done beside it: one volume does not hold up
// the others.
func (n *Node) visit(v *volume, d *openDisk, units []aUnit, since time.Time) {
	select {
	case v.turn <- struct{}{}:
	default:
		return // somebody works on it
	}
	mine := true
	defer func() {
		if mine {
			<-v.turn
		}
	}()
	if v.touched.After(since) {
		return // units are older than what was done
	}
	disk := d.permit.ID
	if on := n.disksOf(v.id); len(on) > 1 {
		n.show(v, View{ID: v.id, Disk: on[0], State: stateNotKnown, Reason: "wish_unknown", Detail: twoWishes(v.id, on).detail, Guard: guarded(v.id)})
		return
	}
	w, err := d.readWish(v.id)
	if err != nil {
		n.show(v, View{ID: v.id, Disk: disk, State: stateDown, Reason: "wish_unknown", Detail: fmt.Sprintf("its wish cannot be read: %v; nothing is started and nothing written over it", err), Guard: guarded(v.id)})
		return
	}
	if w.Want == wantGone {
		n.showGone(v, d, w)
		return
	}
	if v.safe != string(w.raw) && !v.write.over() {
		return
	}
	if err := n.makeSafe(v, d, &w); err != nil {
		v.write.failed()
		return
	}
	v.write = pause{}

	beside := func(state, reason string, work func(context.Context)) {
		n.show(v, v.known(disk, w.wish, state, reason, ""))
		mine = false
		n.work.Add(1)
		go func() {
			defer n.work.Add(-1)
			defer n.wake(disk)
			defer v.done()
			work(context.Background())
		}()
	}
	of := slices.DeleteFunc(slices.Clone(units), func(u aUnit) bool { return !isUnitOf(u.name, v.id) })
	n.lookAtUnsaved(v, d, w.wish, of)
	if w.Want == wantStop {
		// A late start of an old number ends by itself: it reads the wish.
		if len(of) == 0 || v.stopped == *w.N {
			v.stopped = *w.N
			if len(of) == 0 && v.tidied != *w.N && v.ask.over() {
				select {
				case n.asking <- struct{}{}:
					beside(stateStopped, "", func(context.Context) {
						defer func() { <-n.asking }()
						n.tidy(v, disk, w.wish)
					})
					return
				default: // the volume's next look
				}
			}
			n.show(v, v.known(disk, w.wish, stateStopped, "", ""))
			return
		}
		beside(stateStopping, "", func(ctx context.Context) { n.stopRuns(ctx, v, disk, w.wish) })
		return
	}
	if u, there := find(of, unitName(v.id, *w.N)); there {
		if u.invocation != "" && v.ready == u.invocation {
			if !w.hasRights() {
				n.show(v, v.known(disk, w.wish, stateServing, "", ""))
				return
			}
			mine = false
			n.work.Add(1)
			go func() {
				defer n.work.Add(-1)
				defer v.done()
				view := v.known(disk, w.wish, stateServing, "", "")
				if s, err := askDoor(context.Background(), w.wish, v.id); err == nil {
					view.Right, view.Door = s.Right, s.Door
				}
				n.show(v, view)
			}()
			return
		}
		mine = false // the process may take its time to answer; the disk's next reading does not wait for it
		n.work.Add(1)
		go func() {
			defer n.work.Add(-1)
			defer v.done()
			if serves(context.Background(), w.wish) {
				v.ready, v.start = u.invocation, pause{}
				n.show(v, v.known(disk, w.wish, stateServing, "", ""))
			} else {
				n.show(v, v.known(disk, w.wish, stateStarting, "", ""))
			}
		}()
		return
	}
	r, _ := d.readExit(w.arg("--named-volume"))
	end := v.judged(n.judgedWithHold(v.id, r, *w.N, guarded(v.id)), *w.N)
	if !end.retry {
		n.show(v, v.known(disk, w.wish, stateDown, end.reason, end.detail))
		return
	}
	bad, unknown := guardUnknown()
	if !unknown {
		bad, unknown = n.closedHere(v.id) // only "nobody knows if it is held" comes here
	}
	if unknown {
		n.show(v, v.known(disk, w.wish, stateStarting, bad.reason, bad.detail))
		return
	}
	if bad := d.stillLeaves(v.id); bad != nil {
		n.show(v, v.known(disk, w.wish, stateDown, bad.reason, bad.detail))
		return
	}
	if v.start.over() && n.takePlace(v.id, units) {
		beside(stateStarting, end.reason, func(ctx context.Context) {
			defer n.freePlace(v.id)
			ctx, cancel := context.WithTimeout(ctx, startLimit)
			defer cancel()
			n.startOnce(ctx, v, disk, w.wish, nil)
			v.start.failed() // until it is seen to serve
		})
		return
	}
	n.show(v, v.known(disk, w.wish, stateStarting, end.reason, end.detail))
}

// takePlace takes one of the startsMax places for a start by the loop. The units
// that are there count too, whoever started them: the program before this one, or
// a call. They are read anew before a place is given, not for each volume that
// waits for one. This is a pace and no ceiling: a call waits for no place, and a
// start that the program before this one asked for is seen when its unit is there.
func (n *Node) takePlace(id string, units []aUnit) bool {
	n.places.Lock()
	defer n.places.Unlock()
	if n.placesTaken(units, uptime()) >= startsMax {
		return false
	}
	units, err := unitsOf(context.Background(), "")
	if err != nil || n.placesTaken(units, uptime()) >= startsMax {
		return false
	}
	n.starting[id] = true
	return true
}

func (n *Node) freePlace(id string) {
	n.places.Lock()
	defer n.places.Unlock()
	delete(n.starting, id)
}

// placesTaken counts the volumes whose start is younger than startLimit and that
// are not seen to serve. An older start goes on and has no place: one bad disk
// must not hold up the others.
func (n *Node) placesTaken(units []aUnit, now time.Duration) int {
	taken := maps.Clone(n.starting)
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, u := range units {
		id := strings.TrimPrefix(u.name, unitPrefix)
		id = id[:max(0, strings.LastIndexByte(id, '-'))]
		if v := n.volumes[id]; now-u.began < startLimit && (v == nil || v.view.State != stateServing) {
			taken[id] = true
		}
	}
	return len(taken)
}

func isUnitOf(unit, id string) bool {
	return len(unit) > len(unitPrefix)+len(id) && unit[len(unitPrefix):len(unitPrefix)+len(id)+1] == id+"-"
}

// judged adds what no record says: a process that ended and wrote none.
func (v *volume) judged(end verdict, number uint64) verdict {
	if end.never && v.silent == number {
		return verdict{reason: "ended_without_record", detail: "its process ended and wrote no record of its exit: see the journal of its unit; a new start call starts it"}
	}
	return end
}

// stopRuns brings a stop to its end: no process of the volume is left.
func (n *Node) stopRuns(ctx context.Context, v *volume, disk string, w wish) Answer {
	ctx, cancel := context.WithTimeout(ctx, stopLimit)
	defer cancel()
	n.show(v, v.known(disk, w, stateStopping, "", ""))
	ended, gone, err := stopAllBut(ctx, v.id, "")
	a := Answer{N: *w.N, Want: w.Want, Address: w.address()}
	if !gone {
		a.Outcome, a.Detail = outAtWork, fmt.Sprintf("a process of the volume is still there; call again with the present number (error: %v)", err)
		return a
	}
	v.stopped = *w.N
	state := stateStopped
	if w.Want == wantGone {
		state = stateGone
	}
	n.show(v, v.known(disk, w, state, "", ""))
	covered, why := savedBy(ended, v.id, n.boot, guarded(v.id), func() *exitRecord {
		return v.lastExit(ctx, func() *exitRecord {
			d, bad := open(disk)
			if bad != nil {
				return nil
			}
			defer d.close()
			r, _ := d.readExit(w.arg("--named-volume"))
			return r
		})
	})
	a.Outcome, a.Covered = outStopped, covered
	a.Detail = "nothing serves the volume here and no new claim is sent. " + why + ". A claim or a restore that was on its way can still land: read the volume's record before you go on, and name what you read"
	return a
}

// startOnce starts the volume's process for the wish, if it is not there, and
// waits until it serves or has ended. The disk is looked at before each start.
func (n *Node) startOnce(ctx context.Context, v *volume, disk string, w wish, at []string) (Answer, verdict) {
	number, unit := *w.N, unitName(v.id, *w.N)
	a := Answer{N: number, Want: w.Want, Address: w.address()}
	late := func(err error) (Answer, verdict) {
		a.Outcome, a.Detail = outAtWork, fmt.Sprintf("the start goes on (%v); read list", err)
		n.show(v, v.known(disk, w, stateStarting, "", ""))
		return a, verdict{retry: true}
	}
	down := func(end verdict) (Answer, verdict) {
		if end.reason == "port_taken" {
			end.detail = "a port of the volume is taken by another program; it is found at " + w.address() + ": " + end.detail
		}
		a.Outcome, a.Reason, a.Detail = outDown, end.reason, end.detail
		if a.Detail == "" {
			a.Detail = "its process ended: " + end.reason
		}
		if !end.retry {
			n.show(v, v.known(disk, w, stateDown, end.reason, end.detail))
		}
		return a, end
	}
	d, bad := open(disk)
	if bad != nil {
		return down(verdict{reason: bad.reason, detail: bad.detail, retry: true})
	}
	permit := d.permit
	_, before := d.readExit(w.arg("--named-volume"))
	d.close()

	if _, gone, err := stopAllBut(ctx, v.id, unit); !gone {
		return late(errors.Join(errors.New("an older process of the volume is still there"), err))
	}
	units, err := unitsOf(ctx, v.id)
	if err != nil {
		return late(err)
	}
	if _, there := find(units, unit); there {
		before = nil
	} else if bad, unknown := guardUnknown(); unknown {
		return down(bad)
	} else if bad, closed := n.closedHere(v.id); closed {
		return down(bad)
	} else if err := n.startUnit(ctx, v.id, number, permit, at); err != nil {
		return down(verdict{reason: "unit_not_started", detail: err.Error(), retry: true})
	}
	for {
		units, err := unitsOf(ctx, v.id)
		if u, there := find(units, unit); there && serves(ctx, w) {
			v.ready, v.start = u.invocation, pause{}
			a.Outcome = outServing
			n.show(v, v.known(disk, w, stateServing, "", ""))
			return a, verdict{}
		} else if err == nil && !there {
			break
		}
		select {
		case <-ctx.Done():
			return late(errors.New("it takes longer than a call waits"))
		case <-time.After(200 * time.Millisecond):
		}
	}
	if d, bad = open(disk); bad != nil {
		return down(verdict{reason: bad.reason, detail: bad.detail, retry: true})
	}
	defer d.close()
	r, now := d.readExit(w.arg("--named-volume"))
	if before != nil && slices.Equal(before, now) {
		r = nil // the record of an earlier run
	}
	end := n.judgedWithHold(v.id, r, number, guarded(v.id))
	if end.never {
		v.silent = number
	}
	return down(v.judged(end, number))
}

// startFor is the start of a call: a try that may pass later is made again while
// the call waits.
func (n *Node) startFor(v *volume, disk string, w wish, at []string) Answer {
	ctx, cancel := context.WithTimeout(context.Background(), startLimit)
	defer cancel()
	n.show(v, v.known(disk, w, stateStarting, "", ""))
	var p pause
	for {
		a, end := n.startOnce(ctx, v, disk, w, at)
		if a.Outcome != outDown || !end.retry {
			return a
		}
		p.failed()
		select {
		case <-ctx.Done():
		case <-time.After(time.Until(p.next)):
			continue
		}
		n.show(v, v.known(disk, w, stateStarting, end.reason, end.detail))
		a.Outcome = outAtWork
		return a
	}
}
