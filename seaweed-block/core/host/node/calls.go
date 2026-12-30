package node

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"regexp"
	"slices"
	"strings"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// Answer answers a call that changes something.
type Answer struct {
	Outcome      string   `json:"outcome"`
	Reason       string   `json:"reason,omitempty"`
	Detail       string   `json:"detail,omitempty"`
	N            uint64   `json:"n,omitempty"`
	Want         string   `json:"want,omitempty"`
	Address      string   `json:"address,omitempty"`
	Covered      string   `json:"covered,omitempty"`
	Server       string   `json:"server,omitempty"`
	Holder       string   `json:"holder,omitempty"` // take-disk: the holder's name of new volumes on it
	Volumes      []string `json:"volumes,omitempty"`
	Right        string   `json:"right,omitempty"`
	Position     *uint64  `json:"position,omitempty"`     // in_store: of the saved state, as in the volume's record; 0 when nothing was ever written
	HostNQN      string   `json:"hostNQN,omitempty"`      // with HostID the name that a host logs in with: never logged, never kept
	DHCHAPSecret string   `json:"dhchapSecret,omitempty"` // of a volume with --nvme-login; as the name
	HostID       string   `json:"hostID,omitempty"`
	Again        bool     `json:"again,omitempty"` // not_done, and agentsync also not_known: the same call may be sent again
}

const (
	outServing  = "serving"
	outStopped  = "stopped"
	outTaken    = "taken"
	outReleased = "released"
	outDropped  = "dropped"
	outRemoved  = "removed" // the wish of a deleted volume
	outAtWork   = "at_work"
	outRefused  = "refused"   // nothing was changed; the number is the old one
	outDown     = "down"      // the wish stands with its new number; the process ended
	outNotKnown = "not_known" // the wish is seen and perhaps not safe; no number is told
)

type startCall struct {
	Volume  string   `json:"volume"`
	Seen    *uint64  `json:"seen"`
	Disk    string   `json:"disk"`
	Name    string   `json:"name"`
	At      uint64   `json:"at,omitempty"` // the generation of the record
	Args    []string `json:"args"`
	Again   bool     `json:"again,omitempty"`
	Restore *restore `json:"restore,omitempty"`
}

// restore is what the caller has read in the record of a volume whose server is
// gone, and the caller's word that this server is off. It is for the process of
// this call: no wish has it, and nothing here compares it with the record.
type restore struct {
	At      uint64  `json:"at"`
	History *uint64 `json:"history"`
	From    string  `json:"from"`
	Fenced  string  `json:"fenced"`
}

// holderForm: systemd reads the arguments of a unit for names that it replaces.
var holderForm = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:@/-]{0,254}$`)

func (r *restore) bad() error {
	switch {
	case r.At == 0 || r.History == nil || !holderForm.MatchString(r.From):
		return errors.New("restore needs at, history and from: the generation, the history and the holder that the volume's record shows")
	case r.Fenced != layout.FencedOff:
		return fmt.Errorf("restore needs fenced: %q, your word that the old server is off and stays off", layout.FencedOff)
	}
	return nil
}

func (r *restore) of(volume string) []string {
	return []string{"--restore", fmt.Sprintf("%s,%d,%d", volume, r.At, *r.History), "--restore-from", r.From, "--restore-fenced", r.Fenced}
}

// said is what is known when a volume serves after a call with a restore. The
// process finds its copy by the history, so it can also be one that another
// call has restored.
func (r *restore) said() string {
	return fmt.Sprintf("the copy on this disk serves. Asked for was a restore at generation %d, history %d of %s; the caller said %q, and nobody has looked. Whether this call restored it is not known: the record's history and generation show it",
		r.At, *r.History, r.From, r.Fenced)
}

type stopCall struct {
	Volume string  `json:"volume"`
	Seen   *uint64 `json:"seen"`
}

// find opens the disk where the volume's wish was seen, and no other one. If no
// disk has shown it, all are read anew. Without a wish: whether that is sure is in
// the *no; disks are those that said so. The disk is the caller's to close.
func (n *Node) find(id string) (d *openDisk, w aWish, disks []string, bad *no) {
	for asked := false; ; asked = true {
		on := n.disksOf(id)
		if len(on) > 1 {
			return nil, aWish{}, nil, twoWishes(id, on)
		}
		if len(on) == 1 {
			if d, w, bad = wishOn(on[0], id); bad == nil || bad.reason != "no_wish" {
				return d, w, nil, bad
			}
			if asked {
				return nil, aWish{}, nil, nof("wish_unknown", "the wish of volume %s on disk %s was there and is gone", id, on[0])
			}
		} else if asked {
			return nil, aWish{}, disks, nof("no_wish", "no disk of this server has a wish for volume %s", id)
		}
		if disks, bad = permits(); bad == nil {
			bad = n.askAll(id, disks)
		}
		if bad != nil {
			return nil, aWish{}, nil, bad
		}
	}
}

func twoWishes(id string, on []string) *no {
	return nof("wish_unknown", "volume %s has a wish on each of the disks %s; nothing is done for it", id, strings.Join(on, ", "))
}

func wishOn(disk, id string) (*openDisk, aWish, *no) {
	d, bad := open(disk)
	if bad != nil {
		return nil, aWish{}, bad
	}
	w, err := d.readWish(id)
	if err == nil {
		return d, w, nil
	}
	d.close()
	if errors.Is(err, fs.ErrNotExist) {
		return nil, aWish{}, nof("no_wish", "disk %s has no wish for volume %s", disk, id)
	}
	return nil, aWish{}, nof("wish_unknown", "the wish of volume %s on disk %s cannot be read: %v", id, disk, err)
}

func badCall(volume string, seen *uint64) error {
	if _, err := layout.ParseVolumeID(volume); err != nil {
		return err
	}
	if seen == nil {
		return errors.New("seen is needed: the number that you have seen, 0 if there is none")
	}
	return nil
}

func (c startCall) bad() error {
	if err := badCall(c.Volume, c.Seen); err != nil {
		return err
	}
	if c.Restore != nil {
		if err := c.Restore.bad(); err != nil {
			return err
		}
	}
	switch first := c.At != 0 || c.Restore != nil; {
	case c.At != 0 && c.Restore != nil:
		return errors.New("at starts a volume that nobody holds, restore one whose server is gone: not both")
	case c.Again && (first || c.Disk != "" || c.Name != "" || c.Args != nil):
		return errors.New("again stands alone with volume and seen")
	case !c.Again && !first:
		return errors.New("one of at (the generation of the volume's record), restore and again is needed")
	case first && (c.Name == "" || !diskIDForm.MatchString(c.Disk)):
		return errors.New("a first start needs the volume's name and the disk's id")
	}
	return nil
}

// write writes a new wish. a is nil if it is safe.
func (n *Node) write(v *volume, d *openDisk, w wish) (a *Answer) {
	n.mu.Lock()
	before := v.view
	n.mu.Unlock()
	n.show(v, v.notKnown(d.permit.ID)) // from its name to the directory's sync nobody hears the number
	seen, err := d.writeWish(v.id, w.bytes(), n.gid)
	if err == nil || seen {
		n.wrote(d.permit.ID, w, v.id)
	}
	switch {
	case err == nil:
		v.safe, v.stopped, v.silent = string(w.bytes()), 0, 0
		v.write, v.start, v.ask, v.old = pause{}, pause{}, pause{}, oldCopy{}
		return nil
	case seen:
		v.write.failed()
		return &Answer{Outcome: outNotKnown, Reason: "wish_not_safe", Detail: fmt.Sprintf("%s (%v)", notSafeText, err)}
	}
	n.show(v, before)
	return &Answer{Outcome: outRefused, Reason: "wish_not_written", Detail: fmt.Sprintf("the new wish could not be written, and nothing was changed: %v", err)}
}

func (n *Node) start(ctx context.Context, c startCall) Answer {
	v := n.volume(c.Volume)
	if a := n.takeFor(ctx, v); a != nil {
		return *a
	}
	defer n.wakeAll()
	defer v.done()
	d, w, disks, bad := n.find(c.Volume)
	if d != nil {
		defer func() { d.close() }()
	}
	var number uint64
	if d != nil {
		if err := n.makeSafe(v, d, &w); err != nil {
			return Answer{Outcome: outNotKnown, Reason: "wish_not_safe", Detail: fmt.Sprintf("%s (%v)", notSafeText, err)}
		}
		number = *w.N
	}
	refused := func(bad *no) Answer {
		return Answer{Outcome: outRefused, Reason: bad.reason, Detail: bad.detail, N: number, Want: w.Want, Address: w.address()}
	}
	if d == nil && (c.Again || bad.reason != "no_wish") {
		return refused(bad)
	}
	if *c.Seen != number {
		return refused(nof("another_number", "the volume's number is %d; you have seen %d", number, *c.Seen))
	}

	// What can be known before the wish is written is asked before it.
	args, at := w.Args, []string(nil)
	kept := false // the room and the ports of a new volume: its wish has them
	if !c.Again {
		theirs, bad := checkArgs(c.Args)
		if bad != nil {
			return refused(bad)
		}
		if _, err := layout.NamedRecordEntry(c.Name); err != nil {
			return refused(nof("not_for_a_call", "name: %v", err))
		}
		if d != nil && d.permit.ID != c.Disk {
			return refused(nof("on_another_disk", "the volume lies on disk %s", d.permit.ID))
		}
		if d != nil && w.arg("--named-volume") != c.Name {
			return refused(nof("another_name", "the volume is known here as %q", w.arg("--named-volume")))
		}
		addresses, holder, size := w.addresses(), w.arg("--server-id"), w.size()
		if gone := w.Want == wantGone; d == nil || gone {
			// The store may take its time, so nothing is held; then what is here is
			// looked at again.
			if size, bad = n.sizeOfNew(ctx, c); bad != nil {
				return refused(bad)
			}
			came, now, asked, bad := n.find(v.id)
			if came != nil {
				came.close()
			}
			switch disks = asked; {
			case came == nil && (gone || bad.reason != "no_wish"):
				return refused(bad)
			case came != nil && (!gone || came.permit.ID != c.Disk || *now.N != number):
				return refused(nof("another_number", "a wish of the volume has come to light while its record was read; look at list again"))
			}
			if gone { // it has no ports any more: as for a new volume every disk is asked
				if disks, bad = permits(); bad == nil {
					bad = n.askAll("", disks)
				}
				if bad != nil {
					return refused(bad)
				}
			} else {
				if bad, unknown := noteUnknown(); unknown {
					return refused(&no{bad.reason, bad.detail}) // the disk's taking may have been cut off
				}
				if d, bad = open(c.Disk); bad != nil {
					return refused(bad)
				}
				holder = d.permit.holder()
				defer func() { d.close() }()
			}
			if bad := n.removalsOn(c.Disk, answerWaits); bad != nil {
				return refused(bad)
			}
			usable, err := usableOf(d.root)
			if err != nil {
				return refused(nof("disk_not_known", "disk %s does not tell its size: %v", c.Disk, err))
			}
			if addresses, bad = n.admit(v.id, c.Disk, gone, size, usable, disks); bad != nil {
				return refused(bad)
			}
			defer func() {
				if !kept {
					n.takeBack(v.id)
				}
			}()
		}
		args, at = n.allArgs(d.permit, holder, c.Name, size, addresses, theirs), []string{"--at", fmt.Sprintf("%s,%d", c.Volume, c.At)}
		if c.Restore != nil {
			at = c.Restore.of(c.Volume)
		}
	}
	disk := d.permit.ID
	units, err := unitsOf(context.Background(), v.id)
	if err != nil {
		return refused(nof("units_not_known", "systemd does not tell which processes of the volume run: %v", err))
	}
	if _, there := find(units, unitName(v.id, number)); there && w.Want == wantRun {
		if !slices.Equal(args, w.Args) {
			return refused(nof("other_arguments", "the volume runs with other arguments; stop it first"))
		}
		d.close()
		a := n.startFor(v, disk, w.wish, nil)
		if c.Restore != nil && a.Outcome == outServing {
			a.Detail = "the volume serves here already; this call restored nothing"
		}
		return a
	}
	next := newWish(number+1, wantRun, args, n.boot)
	name := next.arg("--named-volume")
	if bad, closed := n.closedHere(v.id); closed && len(units) == 0 {
		return refused(&no{bad.reason, bad.detail})
	}
	if bad := n.mayOpen(d, v.id, name, c.Again, answerWaits); bad != nil {
		return refused(bad)
	}
	if len(units) == 0 { // else they are its own
		for _, a := range next.addresses() {
			if err := portFree(a); err != nil {
				return refused(nof("port_taken", "%s, a port of the volume, which is found at %s, cannot be had: %v", a, next.address(), err))
			}
		}
	}
	if w.Want == wantRun && c.Again {
		r, _ := d.readExit(name)
		if v.judged(n.judgedWithHold(v.id, r, number, false), number).retry {
			d.close()
			return n.startFor(v, disk, w.wish, nil) // on its way already: the same number
		}
	}
	if number == 0 {
		if err := d.makePlaces(n.uid, n.gid); err != nil {
			return refused(nof("wish_not_written", "disk %s: %v", disk, err))
		}
	}
	if a := n.write(v, d, next); a != nil {
		if a.Outcome == outRefused {
			return refused(&no{a.Reason, a.Detail})
		}
		kept = true
		return *a
	}
	kept = true
	d.close() // nothing holds the disk while the call waits
	a := n.startFor(v, disk, next, at)
	if c.Restore != nil && a.Outcome == outServing {
		a.Detail = c.Restore.said()
	}
	return a
}

func (n *Node) stop(ctx context.Context, c stopCall) Answer {
	v := n.volume(c.Volume)
	if a := n.takeFor(ctx, v); a != nil {
		return *a
	}
	defer n.wakeAll()
	defer v.done()
	d, w, _, bad := n.find(c.Volume)
	if bad != nil {
		return Answer{Outcome: outRefused, Reason: bad.reason, Detail: bad.detail}
	}
	defer d.close()
	if err := n.makeSafe(v, d, &w); err != nil {
		return Answer{Outcome: outNotKnown, Reason: "wish_not_safe", Detail: fmt.Sprintf("%s (%v)", notSafeText, err)}
	}
	refused := func(reason, detail string) Answer {
		return Answer{Outcome: outRefused, Reason: reason, Detail: detail, N: *w.N, Want: w.Want, Address: w.address()}
	}
	if *c.Seen != *w.N {
		return refused("another_number", fmt.Sprintf("the volume's number is %d; you have seen %d", *w.N, *c.Seen))
	}
	next := w.wish
	if w.Want == wantRun {
		next = newWish(*w.N+1, wantStop, w.Args, n.boot)
		if a := n.write(v, d, next); a != nil {
			if a.Outcome == outRefused {
				return refused(a.Reason, a.Detail)
			}
			return *a
		}
	}
	d.close()
	return n.stopRuns(context.Background(), v, d.permit.ID, next)
}
