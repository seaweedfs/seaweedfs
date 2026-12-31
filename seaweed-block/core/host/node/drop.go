package node

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/host/hold"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// A copy that has served never claims again, so after a detach it is only room that
// is taken. It is removed when nothing can name it again and its data is not needed:
// the record says that exactly this copy was detached, or the platform gives it up.
// In every other case it stays, and list says why.

const (
	// removalPrefix begins the name that a copy gets before its files are deleted.
	// No start opens it, and what has it is deleted, whoever finds it.
	removalPrefix = ".removed-"
	asksMax       = 4 // stopped volumes whose record is asked for at a time, by the loop
)

// oldCopy is the copy of a stopped volume, as list shows it.
type oldCopy struct {
	ID    string `json:"copy,omitempty"`
	Bytes uint64 `json:"copy_bytes,omitempty"` // that it takes on the disk
	Stays string `json:"copy_stays,omitempty"` // why it was not removed
}

type dropCall struct {
	Volume string `json:"volume"`
	Copy   string `json:"copy"`    // the copy that the caller means, as list shows it; none: the volume is deleted, and its wish that says gone goes
	GiveUp bool   `json:"give_up"` // the writes that only this copy may have are given up
}

func (c dropCall) bad() error {
	if _, err := layout.ParseVolumeID(c.Volume); err != nil {
		return err
	}
	if c.Copy == "" && c.GiveUp {
		return errors.New("copy is needed to give it up: its id, as list shows it")
	}
	return nil
}

func (n *Node) dropCopy(ctx context.Context, c dropCall) Answer {
	v := n.volume(c.Volume)
	if a := n.takeFor(ctx, v); a != nil {
		return *a
	}
	defer n.wakeAll()
	defer v.done()
	d, w, disks, bad := n.find(c.Volume)
	if bad != nil {
		if bad.reason == "no_wish" && c.Copy == "" { // an earlier call may have deleted it without a good sync
			if err := syncWishes(disks); err != nil {
				return Answer{Outcome: outNotKnown, Reason: "end_not_safe", Detail: fmt.Sprintf("%s, and a power cut may bring it back: %v; call again", bad.detail, err)}
			}
		}
		return Answer{Outcome: outRefused, Reason: bad.reason, Detail: bad.detail}
	}
	defer d.close()
	if w.Want == wantGone {
		return n.endWish(v, d, w.wish, c.Copy)
	}
	if err := n.makeSafe(v, d, &w); err != nil { // a stop that a power cut takes back is no stop
		return Answer{Outcome: outNotKnown, Reason: "wish_not_safe", Detail: fmt.Sprintf("%s (%v)", notSafeText, err)}
	}
	a := Answer{Outcome: outRefused, N: *w.N, Want: w.Want, Address: w.address()}
	if w.Want != wantStop {
		a.Reason, a.Detail = "in_use", "the volume is wanted to run here; stop it first"
		return a
	}
	why, _ := n.removeCopy(v, d, w.wish, c.Copy, c.GiveUp)
	n.show(v, v.known(d.permit.ID, w.wish, stateStopped, "", ""))
	switch {
	case why == nil:
		a.Outcome, a.Detail = outDropped, "the copy has no name any more and its files are being deleted; until that is over the disk takes no new volume"
	case why.reason == "removal_not_safe":
		a.Outcome, a.Reason, a.Detail = outNotKnown, why.reason, why.detail
	default:
		a.Reason, a.Detail = why.reason, why.detail
	}
	return a
}

// endWish deletes the wish of a deleted volume whose copy is gone. It holds the number
// that the volume's next start here needs, and a deleted volume never starts again.
func (n *Node) endWish(v *volume, d *openDisk, w wish, copy string) Answer {
	disk, name := d.permit.ID, w.arg("--named-volume")
	no := func(why *no) Answer {
		return Answer{Outcome: outRefused, Reason: why.reason, Detail: why.detail, N: *w.N, Want: w.Want}
	}
	if copy != "" {
		return no(nof("copy_not_known", "disk %s has no copy of the volume: it was removed", disk))
	}
	if why := n.removalsOn(disk, answerWaits); why != nil {
		return no(why)
	}
	unlock, err := lockVolume(name)
	if err != nil {
		return no(nof("in_use", "the volume's lock cannot be taken: %v", err))
	}
	defer unlock()
	record, err := n.readRecord(context.Background(), name)
	switch {
	case err != nil:
		return no(nof("record_not_known", "the volume's record cannot be read: %v", err))
	case record.VolumeID.String() != v.id:
		return no(nof("record_not_known", "the record with the volume's name is of volume %s", record.VolumeID))
	case record.State != layout.StateDeleted:
		return no(nof("not_deleted", "the volume's record says %s: the volume can come back here, and then its number goes on", layout.StateName(record.State)))
	}
	dir, err := d.root.OpenRoot(wishDir)
	if err == nil {
		defer dir.Close()
		err = dir.Remove(v.id + ".json")
	}
	if err != nil {
		return no(nof("wish_not_removed", "%v", err))
	}
	n.unwrote(disk, v.id)
	v.safe = ""
	n.show(v, View{})
	if err := syncRoot(dir); err != nil {
		return Answer{Outcome: outNotKnown, Reason: "end_not_safe", Detail: fmt.Sprintf("the volume's wish is deleted, and a power cut may bring it back: %v; call again", err)}
	}
	return Answer{Outcome: outRemoved, Detail: "the volume is deleted, and nothing of it is left on this server"}
}

func syncWishes(disks []string) error {
	for _, id := range disks {
		d, bad := open(id)
		if bad != nil {
			return errors.New(bad.detail)
		}
		dir, err := d.root.OpenRoot(wishDir)
		if err == nil {
			err = errors.Join(syncRoot(dir), dir.Close())
		}
		d.close()
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("disk %s: %w", id, err)
		}
	}
	return nil
}

// showGone shows a volume whose wish says gone. If no name of its removal is there, that
// wish was safe before the name went. Once nothing can come back, it is not read again.
func (n *Node) showGone(v *volume, d *openDisk, w aWish) {
	disk := d.permit.ID
	if d.stillLeaves(v.id) != nil {
		n.show(v, v.notKnown(disk))
		return
	}
	n.mu.Lock()
	v.exposed, v.limit = exposure{}, 0
	over := !n.disks[disk].unsettled()
	if over {
		if n.disks[disk].gone == nil {
			n.disks[disk].gone = map[string]bool{}
		}
		n.disks[disk].gone[v.id] = true
		n.disks[disk].release(v.id) // its room goes back here, and only here while the volume lives
	}
	n.mu.Unlock()
	if !over {
		n.show(v, v.known(disk, w.wish, stateStopped, "at_work", "its old copy was removed, and it is not known yet that nothing of it can come back"))
		return
	}
	n.show(v, v.known(disk, w.wish, stateGone, "", ""))
}

// tidy asks once for each stop whether the copy of the volume can go. While the
// answer is not known it is asked again. The volume has no unit any more.
func (n *Node) tidy(v *volume, disk string, w wish) {
	defer func() { n.show(v, v.known(disk, w, stateStopped, "", "")) }()
	d, bad := open(disk)
	if bad != nil {
		v.ask.failed()
		return
	}
	defer d.close()
	if _, again := n.removeCopy(v, d, w, "", false); again {
		v.ask.failed()
		return
	}
	v.tidied, v.ask = *w.N, pause{}
}

// removeCopy takes the copy of a stopped volume out of its place, or says why it
// stays; again: that may pass. copy: only this one; "": whichever is there. The caller
// has the volume's turn, and the volume's wish says stopped and is safe on the disk.
func (n *Node) removeCopy(v *volume, d *openDisk, w wish, copy string, giveUp bool) (why *no, again bool) {
	name := w.arg("--named-volume")
	unlock, err := lockVolume(name) // a process has it from before its store opens until it is closed
	if lockedByAnother(err) {
		return nof("in_use", "a process of the volume is still there"), true
	}
	if err != nil {
		return nof("copy_not_known", "the volume's lock cannot be taken: %v", err), true
	}
	defer unlock()

	head, bytes, err := d.readCopy(v.id, name)
	if errors.Is(err, errNoCopy) {
		if why := d.stillLeaves(v.id); why != nil {
			return why, true
		}
		why := nof("copy_not_known", "disk %s has no copy of the volume, and that does not prove that none was used", d.permit.ID)
		v.old = oldCopy{Stays: why.reason + ": " + why.detail}
		return why, false
	}
	stays := func(why *no) *no {
		v.old = oldCopy{ID: head.ID, Bytes: bytes, Stays: why.reason + ": " + why.detail}
		return why
	}
	if err != nil {
		return stays(nof("copy_not_known", "the copy cannot be read, so nobody can say which one it is and if it was used: %v", err)), false
	}
	if strings.Contains(head.ID, "/") { // it comes from a file of the volumes' user and becomes a part of a name
		return stays(nof("copy_not_known", "the copy says that it is %q, and that is no copy's name", head.ID)), false
	}
	if copy != "" && copy != head.ID {
		return nof("another_copy", "the copy that is there is %s; you have named %s", head.ID, copy), false
	}
	record, err := n.readRecord(context.Background(), name)
	if why := copyNeeded(head, record, err, v.id, w.arg("--server-id")+"/"+w.arg("--replica-id"), giveUp); why != nil {
		return stays(why), err != nil && !errors.Is(err, layout.ErrHeadAbsent)
	}

	places, err := d.root.OpenRoot(volumeDir)
	if err != nil {
		return stays(nof("copy_not_removed", "%v", err)), true
	}
	defer places.Close()
	to := removalPrefix + v.id + "-" + head.ID
	defer v.leaves()()
	defer n.changing(d.permit.ID)()
	if err := renameNew(places, v.id, to); err != nil {
		return stays(nof("copy_not_removed", "it does not get the name %s: %v", to, err)), !errors.Is(err, fs.ErrExist)
	}
	v.old = oldCopy{}
	if err := syncRoot(places); err != nil { // whoever deletes its files syncs before that again
		return nof("removal_not_safe", "the copy has lost its name, and a power cut may bring it back whole: %v; the program goes on with its removal", err), false
	}
	log.Printf("host: volume %s: its copy %s on disk %s is removed (given up: %t)", v.id, head.ID, d.permit.ID, giveUp)
	if err := hold.Drop(holdPlace, v.id, d.permit.ID); err != nil {
		log.Printf("host: volume %s: the hold of its removed copy stays: %v", v.id, err)
	}
	return nil, false
}

// copyNeeded: why the copy with this head has to stay, by the volume's record; nil:
// nothing can name it again and nobody needs it.
func copyNeeded(c storage.CopyHead, record layout.Head, err error, id, holder string, giveUp bool) *no {
	switch {
	case !c.Used: // a claim or a restore for it may still be on its way, and it has no guest's write
		return nof("copy_never_used", "the copy has never served")
	case err != nil:
		return nof("record_not_known", "the volume's record cannot be read: %v", err)
	case record.VolumeID.String() != id:
		return nof("record_not_known", "the record with the volume's name is of volume %s", record.VolumeID)
	case record.State == layout.StateLive && record.ClaimID == c.ID:
		return nof("copy_named", "the volume's record names this copy: it is the volume")
	case giveUp || layout.DetachedBy(record, layout.HolderID{Epoch: c.Epoch, Holder: holder, ClaimID: c.ID}):
		return nil
	}
	return nof("copy_needed", "the record does not say that this copy was detached, so it may have writes that are nowhere else; to give them up call drop-copy with give_up")
}

var errNoCopy = errors.New("no copy is there")

// readCopy reads which copy of the volume is on the disk, and what it takes there.
// errNoCopy: its directory is not there.
func (d *openDisk) readCopy(id, name string) (head storage.CopyHead, bytes uint64, err error) {
	dir := volumeDir + "/" + id
	if _, err := d.root.Lstat(dir); errors.Is(err, fs.ErrNotExist) {
		return head, 0, errNoCopy
	} else if err != nil {
		return head, 0, err
	}
	err = fs.WalkDir(d.root.FS(), dir, func(_ string, e fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		st, err := e.Info()
		if err == nil {
			bytes += allocated(st)
		}
		return err
	})
	if err != nil {
		return head, 0, err
	}
	file := dir + "/" + name + ".bin"
	if st, err := d.root.Lstat(file); err != nil {
		return head, bytes, err
	} else if !st.Mode().IsRegular() { // a pipe would hold up the opening
		return head, bytes, fmt.Errorf("%s is not a plain file", file)
	}
	head, err = d.headOf(file)
	return head, bytes, err
}

// changing marks the disk while a copy gets the name of a removal; done: a worker that
// looked before the name was there settles nothing.
func (n *Node) changing(disk string) (done func()) {
	change := func(by int, removed uint64) {
		n.mu.Lock()
		defer n.mu.Unlock()
		if d := n.disks[disk]; d != nil {
			d.changing += by
			d.removed += removed
		}
	}
	change(1, 0)
	return func() { change(-1, 1); n.wake(disk) }
}

func (d *disk) unsettled() bool { return d.changing > 0 || d.settled != d.removed }

// mayOpen: a start opens the volume's file, and makes one where there is none; again
// does not. While a removed copy may come back on the disk, only a copy that has
// served is opened: neither a missing nor an unused nor an unreadable one. While the
// name of its own removal is there the volume is not started at all, whatever its wish says.
func (n *Node) mayOpen(d *openDisk, id, name string, again bool, wait time.Duration) *no {
	if bad := d.stillLeaves(id); bad != nil {
		return bad
	}
	file := volumeDir + "/" + id + "/" + name + ".bin"
	st, err := d.root.Lstat(file)
	switch {
	case errors.Is(err, fs.ErrNotExist) && again:
		return nof("no_copy_here", "disk %s has no copy of the volume, and this call only starts one that is there", d.permit.ID)
	case errors.Is(err, fs.ErrNotExist):
		return n.removalsOn(d.permit.ID, wait)
	case err != nil:
		return nof("copy_not_known", "the volume's copy: %v", err)
	case !st.Mode().IsRegular():
		return nof("copy_not_known", "the volume's copy: %s is not a plain file", file)
	}
	if head, err := d.headOf(file); err == nil && head.Used {
		return nil
	}
	return n.removalsOn(d.permit.ID, wait)
}

func (d *openDisk) headOf(file string) (storage.CopyHead, error) {
	f, err := d.root.Open(file)
	if err != nil {
		return storage.CopyHead{}, err
	}
	defer f.Close()
	return storage.ReadCopyHead(f)
}

// removalsOn: a disk that may still have something of a removed copy takes no new
// copy. A disk that was not asked yet, or is just asked, gets a short time.
func (n *Node) removalsOn(disk string, wait time.Duration) *no {
	d := n.lookAt(disk)
	limit := time.NewTimer(wait)
	defer limit.Stop()
	for late := false; ; {
		n.mu.Lock()
		settled, failed, news := !d.unsettled(), !d.sweep.over(), n.news
		n.mu.Unlock()
		if settled {
			return nil
		}
		if late || failed {
			return nof("at_work", "it is not known yet that all removed copies on disk %s are gone for good; until then it takes no new copy", disk)
		}
		select {
		case <-news:
		case <-limit.C:
			late = true
		}
	}
}

// sweep has the disk's worker, one, look for removed copies until it is sure that
// there is none. A disk that hangs holds the worker, and none of the volumes that are
// on the disk. Only the disk's goroutine is here.
func (n *Node) sweep(id string, d *disk) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !d.unsettled() || d.changing > 0 || d.sweeps || !d.sweep.over() {
		return
	}
	d.sweeps = true
	go func() {
		var began uint64
		held, bad := open(id)
		err := errors.New("the disk is not here")
		if bad == nil {
			began, err = settle(func() uint64 { n.mu.Lock(); defer n.mu.Unlock(); return d.removed }, removalPlace{held.root, func(name string) error { return n.endRemoval(held, name) }})
			held.close()
		}
		n.swept(id, d, began, err)
	}()
}

func (n *Node) swept(id string, d *disk, began uint64, err error) {
	n.mu.Lock()
	if d.sweeps = false; err == nil {
		d.settled, d.sweep = began, pause{}
	} else {
		// It is tried again in this boot. On XFS a failed sync of a directory is a failed
		// write of the log and shuts the file system down, so no later one is good by
		// itself. Not known for ext4: the manual names XFS for the data disks.
		d.sweep.failed()
	}
	close(n.news)
	n.news = make(chan struct{})
	n.mu.Unlock()
	if err != nil {
		log.Printf("host: disk %s: what is left of removed copies is not deleted: %v", id, err)
		return
	}
	n.wake(id)
}

// settle deletes what is left of removed copies. It comes to its end only when it saw
// none and THEN a sync was good: no deletion before that can be undone. What it deletes
// it has seen before a good sync: then the name is safe before the first file goes,
// whoever gave it. One that cannot be ended does not keep the others. began: what
// removed was before the last look.
func settle(removed func() uint64, at interface {
	names() ([]string, error)
	sync() error
	remove(name string) error
}) (began uint64, err error) {
	for {
		began = removed()
		names, err := at.names()
		if err != nil {
			return 0, err
		}
		if err := at.sync(); err != nil {
			return 0, err
		}
		if len(names) == 0 {
			return began, nil
		}
		var errs []error
		for _, name := range names {
			errs = append(errs, at.remove(name))
		}
		if err := errors.Join(errs...); err != nil {
			return 0, err
		}
	}
}

// removalPlace is where the copies of a disk are; it is not there before the first.
type removalPlace struct {
	disk *os.Root
	end  func(name string) error
}

func (p removalPlace) names() (names []string, err error) {
	entries, err := fs.ReadDir(p.disk.FS(), volumeDir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), removalPrefix) {
			names = append(names, e.Name())
		}
	}
	return names, err
}

func (p removalPlace) sync() error {
	places, err := p.disk.OpenRoot(volumeDir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer places.Close()
	return syncRoot(places)
}

func (p removalPlace) remove(name string) error { return p.end(name) }

// stillLeaves: a removed copy of the volume still has its name, or nobody can say.
func (d *openDisk) stillLeaves(id string) *no {
	names, err := removalPlace{disk: d.root}.names()
	if err != nil {
		return nof("copy_not_known", "the place of the copies cannot be read: %v", err)
	}
	if slices.ContainsFunc(names, func(name string) bool { return strings.HasPrefix(name, removalPrefix+id+"-") }) {
		return nof("at_work", "the volume's old copy is being removed on disk %s; until that is over it does not start", d.permit.ID)
	}
	return nil
}

// endRemoval ends one removal, in the volume's turn. The name goes last: whoever finds
// it does all of this again, and whoever does not find it has a wish that says gone.
func (n *Node) endRemoval(d *openDisk, name string) error {
	id, _, _ := strings.Cut(strings.TrimPrefix(name, removalPrefix), "-")
	if _, err := layout.ParseVolumeID(id); err != nil {
		return fmt.Errorf("%s is no name of a removal: %w", name, err)
	}
	v := n.volume(id)
	v.turn <- struct{}{}
	defer v.done()
	defer v.leaves()()
	w, err := d.readWish(id)
	wished := !errors.Is(err, fs.ErrNotExist)
	if wished && err != nil {
		return fmt.Errorf("volume %s: its wish cannot be read: %w", id, err)
	}
	if wished && w.Want == wantRun {
		why := "the volume is wanted to run and " + name + " is there; nothing of it is touched"
		v.old = oldCopy{Stays: "copy_not_removed: " + why}
		return fmt.Errorf("volume %s: %s", id, why)
	}
	if err := d.empty(volumeDir + "/" + name); err != nil {
		return err
	}
	switch {
	case wished && w.Want == wantStop:
		n.keep(id, w.wish) // until the next wish is safe
		if a := n.write(v, d, w.wish.gone(n.boot)); a != nil {
			return errors.New(a.Detail)
		}
	case wished:
		if err := n.makeSafe(v, d, &w); err != nil {
			return err
		}
	}
	n.takeBack(id)
	return d.root.Remove(volumeDir + "/" + name)
}

// empty deletes what is in a directory, and is sure of it. The volumes' user may
// write there: what is behind a link is not looked at, also when the link comes
// after the first look.
func (d *openDisk) empty(name string) error {
	st, err := d.root.Lstat(name)
	if err != nil || !st.IsDir() {
		return err
	}
	dir, err := d.root.OpenRoot(name)
	if err != nil {
		return err
	}
	defer dir.Close()
	if now, err := dir.Stat("."); err != nil || !os.SameFile(st, now) {
		return errors.Join(err, fmt.Errorf("%s was changed while it was opened", name))
	}
	entries, err := fs.ReadDir(dir.FS(), ".")
	for _, e := range entries {
		err = errors.Join(err, dir.RemoveAll(e.Name()))
	}
	return errors.Join(err, syncRoot(dir))
}
