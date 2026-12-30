//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// A SERVER IS FULL. A volume that is new on a data disk is taken only if its
// size and those of all volumes with a wish on that disk, 64 MiB more for each,
// and the disk's reserve fit into the file system. The sum counts wishes, not
// files and not free room: a guest that has written nothing yet will.
//
//	no_room            the sum does not fit; both numbers are in the text
//	size_unknown       a wish on the disk has no size
//	store_unavailable  the record, which has the size, was not read
//	another_volume     the name's record is of another volume
//	no_record          the name has no record
//	at_work            it is not known yet that a removed copy is gone for good
//	not_at_version     the record is not what the start names; not_at_restore: a restore
//
// Each is given before anything is written. A volume that has a wish here always
// starts, unless the wish says gone: then it is new here again. The room of a removed
// copy is free when list says gone. The size is in the wish, as an argument that the program sets.
//
// "reserve_bytes" in the set-up is the disk's reserve; these tests set it so that
// a number of volumes fit.

const (
	besideASize = 64 << 20
	sizeInWish  = "--expect-size-bytes"
)

// takes is what the sum has for one volume. All volumes of these tests are equal.
func (h *hosted) takes(t *testing.T) uint64 {
	t.Helper()
	g, ok := h.record(t).Birth()
	if !ok || g.SizeBytes == 0 {
		t.Fatalf("the record of %s has no size", h.name)
	}
	return g.SizeBytes + besideASize
}

// usable is the size of the disk's file system less what only root may take.
func (h *hosted) usable(t *testing.T) uint64 {
	t.Helper()
	var st unix.Statfs_t
	if err := unix.Statfs(h.w.d.at, &st); err != nil {
		t.Fatal(err)
	}
	return (st.Blocks - (st.Bfree - st.Bavail)) * uint64(st.Bsize)
}

// roomFor starts the program again with a reserve that leaves room for n volumes
// and a half.
func (h *hosted) roomFor(t *testing.T, n int) (reserve uint64) {
	t.Helper()
	reserve = h.reserveFor(t, n)
	h.killed(t)
	return reserve
}

// reserveFor is roomFor for a program that does not run.
func (h *hosted) reserveFor(t *testing.T, n int) (reserve uint64) {
	t.Helper()
	room := uint64(n)*h.takes(t) + h.takes(t)/2
	if h.usable(t) < room {
		t.Fatalf("the disk has %d bytes; the test needs %d", h.usable(t), room)
	}
	reserve = h.usable(t) - room
	h.changed(t, hostSetupFile, "reserve_bytes", reserve)
	return reserve
}

// requireNotTaken: a new volume is refused, its record is as it was, and it has left
// nothing on the disk.
func (h *hosted) requireNotTaken(t *testing.T, args map[string]any, reason string) hostAnswer {
	t.Helper()
	a := h.requireRefused(t, "start", args, reason)
	h.requireNoTrace(t)
	return a
}

func (h *hosted) requireNoTrace(t *testing.T) {
	t.Helper()
	h.requireWish(t, 0, "")
	if _, err := os.Lstat(filepath.Join(h.w.d.at, "volumes", h.id.String())); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the refused volume %s has a directory on the disk (%v)", h.name, err)
	}
	if units := unitsOf(t, h.id.String()); len(units) != 0 {
		t.Errorf("the refused volume %s has units: %v", h.name, units)
	}
}

// The second volume does not fit, however little the first has written,
// and also when that one is stopped. With more room the same call is taken.
func TestBlock13Host_AServerIsFull(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	b := h.beside(t, "n2")
	reserve := h.roomFor(t, 1)
	b.sees(h)
	a := h.call(t, "start", h.first(0))
	h.requireServes(t, a, 1)

	no := b.requireNotTaken(t, b.first(0), "no_room")
	for _, number := range []uint64{h.takes(t) + b.takes(t) + reserve, h.usable(t)} {
		if !strings.Contains(no.Detail, fmt.Sprint(number)) {
			t.Errorf("the refusal does not say %d: %s", number, no.Detail)
		}
	}
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a.Address)
	b.requireNotTaken(t, b.first(0), "no_room")
	h.requireServes(t, h.call(t, "start", h.again(2)), 3)

	h.roomFor(t, 2)
	b.sees(h).requireServes(t, b.call(t, "start", b.first(0)), 1)
}

// Room for one, and a second new volume asks when the first was let in and has no
// wish yet: strace keeps the first in the sync of the file that becomes its wish.
func TestBlock13Host_TwoAskForTheLastRoom(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	b := h.beside(t, "n2")
	h.roomFor(t, 1)
	b.sees(h)
	unnamed := filepath.Join(filepath.Dir(h.file()), "."+h.id.String()+".new")
	h.inject(t, syncs, fmt.Sprintf("delay_enter=%d", (30*time.Second).Microseconds()), unnamed)
	first := h.later("start", h.first(0))
	poll(t, 60*time.Second, "the first start never came to its wish", func() bool {
		_, err := os.Lstat(unnamed)
		return err == nil
	})
	b.requireNotTaken(t, b.first(0), "no_room")
	if _, err := os.Lstat(h.file()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the first volume has its wish already (%v): the test does not show what counts before it", err)
	}
	h.requireServes(t, answered(t, first, 3*time.Minute, "the start that was let in"), 1)
	b.requireNotTaken(t, b.first(0), "no_room")
}

// The record moves after the program has read it and before the volume's
// process does. The process refuses, the wish stays, and it counts.
func TestBlock13Host_AVolumeThatItsRecordRefusesTakesRoom(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	b := h.beside(t, "n2")
	h.roomFor(t, 1)
	b.sees(h)
	h.at(t, "hold", startOf(h.id, 1))
	first := h.later("start", h.first(0))
	h.waitHeld(t)
	h.w.deleted(t)
	h.letGo(t)
	if a := answered(t, first, 3*time.Minute, "the start of a volume that is deleted meanwhile"); a.Outcome != "down" || a.N != 1 {
		t.Fatalf("a start whose record moved after the program's reading: %+v; want down, number 1", a)
	}
	b.requireNotTaken(t, b.first(0), "no_room")
}

// The program is killed when the wish is written and no process was
// started. The volume counts, and the same start again is no new volume: it asks
// for no room, also when there is none.
func TestBlock13Host_KilledBetweenTheWishAndTheProcess(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	b := h.beside(t, "n2")
	h.roomFor(t, 1)
	h.at(t, "hold", startOf(h.id, 1))
	h.later("start", h.first(0))
	h.waitHeld(t)
	h.requireWish(t, 1, "run")
	h.dropped(t)
	h.start(t)
	b.sees(h).requireNotTaken(t, b.first(0), "no_room")
	h.roomFor(t, 0)
	h.requireServes(t, h.call(t, "start", h.first(1)), 2)
	b.sees(h).requireNotTaken(t, b.first(0), "no_room")
}

// The wish cannot be written. The room goes back: another volume gets it.
func TestBlock13Host_AWishThatIsNotWrittenTakesNoRoom(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	b, c := h.beside(t, "n2"), h.beside(t, "n3")
	h.roomFor(t, 2)
	b.sees(h)
	c.sees(h)
	a := h.call(t, "start", h.first(0)) // the disk has its places after this
	h.requireServes(t, a, 1)
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a.Address)
	full := h.fill(t)
	b.requireNotTaken(t, b.first(0), "wish_not_written")
	h.remove(t, full)
	c.requireServes(t, c.call(t, "start", c.first(0)), 1)
	b.requireNotTaken(t, b.first(0), "no_room")
}

// Without the record nobody knows the size. A new volume is refused and
// takes no room. A volume that is here is started without the program's asking
// the store for it: its process asks, and is tried again until it is answered. The
// store's front holds the readings of n1's record, and of no other.
func TestBlock13Host_TheRecordHasTheSize(t *testing.T) {
	w, f := newWishedWithFaults(t)
	h := newHosted(t, w, true)
	b, c := h.beside(t, "n2"), h.beside(t, "n3")
	h.roomFor(t, 2)
	b.sees(h)
	c.sees(h)

	record := h.recordBytes(t)
	f.setHoldReads(true)
	asked := time.Now()
	no := h.call(t, "start", h.first(0))
	if no.Outcome != "refused" || no.Reason != "store_unavailable" {
		t.Errorf("a new volume while the store is away: %+v; want refused as store_unavailable", no)
	}
	if took := time.Since(asked); took > 30*time.Second {
		t.Errorf("the refusal took %s; the store is asked once, for 10 s", took)
	}
	h.requireNoTrace(t)
	f.setHoldReads(false)
	if !bytes.Equal(h.recordBytes(t), record) {
		t.Error("the refused start changed the record")
	}

	other := h.first(0)
	other["name"] = b.name
	h.requireNotTaken(t, other, "another_volume")
	other["name"] = "nobody"
	h.requireNotTaken(t, other, "no_record")

	a := h.call(t, "start", h.first(0))
	h.requireServes(t, a, 1)
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a.Address)
	f.setHoldReads(true)
	if on := h.call(t, "start", h.again(2)); on.Outcome != "at_work" || on.N != 3 {
		t.Errorf("a volume that is here, while the store is away: %+v; want at_work, number 3, as before", on)
	}
	f.setHoldReads(false)
	poll(t, 3*time.Minute, "the volume did not come with the store", func() bool { return h.volume(t).State == "serving" })

	b.requireServes(t, b.call(t, "start", b.first(0)), 1) // the last room: none of the looks took it
	c.requireNotTaken(t, c.first(0), "no_room")
}

// deleted deletes the volume n1 at the generation that its record has.
func (w *wished) deleted(t *testing.T) {
	t.Helper()
	p := w.p
	at := fmt.Sprintf("%s,%d", p.id, p.record(t).Gen)
	if out, errOut, code := p.h.run(t, "ops", "chunk", "named-delete", "--chunk-filer", p.env.cluster.filerGRPC, "--chunk-path", p.env.chunkPath, "--name", "n1", "--at", at); code != 0 {
		t.Fatalf("named-delete: exit %d: %s %s", code, out, errOut)
	}
}

func (w *wished) published(t *testing.T) {
	t.Helper()
	p := w.p
	at := fmt.Sprintf("%s,%d", p.id, p.record(t).Gen)
	if out, errOut, code := p.h.run(t, "ops", "chunk", "named-publish", "--chunk-filer", p.env.cluster.filerGRPC, "--chunk-path", p.env.chunkPath, "--name", "n1", "--at", at); code != 0 {
		t.Fatalf("named-publish: exit %d: %s %s", code, out, errOut)
	}
}

// heldElsewhere lets another server take the volume n1 and serve it.
func (w *wished) heldElsewhere(t *testing.T) *daemon {
	t.Helper()
	v := oldServer(t, w, "another-server")
	w.serveAndSave(t, v, keptBytes)
	return v
}

// heldByAThird: a third server takes the volume at the version that its record has
// now, on a disk of its own, and serves it. The second one's copy is an old one.
func (w *wished) heldByAThird(t *testing.T) {
	t.Helper()
	w.p.at = fmt.Sprintf("%s,%d", w.p.id, w.p.record(t).Gen)
	v := w.p.h.start(t, "a-third-server", w.p.h.volume, w.p.args("s8", t.TempDir(), w.a, scheduleOff...)...)
	w.serveAndSave(t, v, keptBytes)
}

// leftElsewhere: another server has served the volume and has given it back.
func (w *wished) leftElsewhere(t *testing.T) {
	t.Helper()
	v := w.heldElsewhere(t)
	if out, errOut, code := w.p.h.run(t, "ops", "chunk", "detach", "--volume", "n1", "--status-addr", w.a.status, "--at", startIncarnation(t, v), "--timeout", "120s"); code != 0 {
		t.Fatalf("the detach on the other server: exit %d: %s %s", code, out, errOut)
	}
	if code := exited(t, v, 30*time.Second, "the other server's process after its detach"); code != 0 {
		t.Fatalf("the other server's process ended with %d:\n%s", code, v.tail(20))
	}
}

// The record is not what the call names, and no start can come of it.
// A wish would keep room that no copy ever gives back. So the same reading refuses
// it, and the last room goes to another volume. A directory of the volume without a
// wish changes nothing in that, and is left as it is.
func TestBlock13Host_ALateCallTakesNoRoom(t *testing.T) {
	exact := func(h *hosted, now layout.Head) map[string]any {
		c := h.first(0)
		c["at"] = now.Gen
		return c
	}
	late := func(h *hosted, _ layout.Head) map[string]any { return h.first(0) }
	// The names are in the store's directories, which weed splits at commas.
	for name, c := range map[string]struct {
		before func(t *testing.T, w *wished)
		call   func(h *hosted, now layout.Head) map[string]any
		state  string
		reason string
		here   func(t *testing.T, h *hosted, dir string) // makes a directory of the volume here
	}{
		"deleted":          {before: func(t *testing.T, w *wished) { w.deleted(t) }, call: exact, state: layout.StateDeleted, reason: "not_at_version"},
		"published":        {before: func(t *testing.T, w *wished) { w.leftElsewhere(t); w.published(t) }, call: exact, state: layout.StatePublished, reason: "not_at_version"},
		"later generation": {before: func(t *testing.T, w *wished) { w.leftElsewhere(t) }, call: late, state: layout.StateDetached, reason: "not_at_version"},
		"live elsewhere":   {before: func(t *testing.T, w *wished) { w.heldElsewhere(t) }, call: late, state: layout.StateLive, reason: "not_at_version"},
		"empty directory": {before: func(t *testing.T, w *wished) { w.heldElsewhere(t) }, call: exact, state: layout.StateLive, reason: "not_at_version",
			here: func(t *testing.T, _ *hosted, dir string) { runTool(t, "mkdir", "-p", dir) }},
		"old copy": {before: func(t *testing.T, w *wished) { w.leftElsewhere(t); w.heldByAThird(t) }, call: exact, state: layout.StateLive, reason: "not_at_version",
			here: func(t *testing.T, h *hosted, dir string) {
				runTool(t, "mkdir", "-p", filepath.Dir(dir))
				runTool(t, "cp", "-a", filepath.Join(h.w.p.base, h.id.String()), dir)
				if _, err := os.Stat(h.copyFile()); err != nil {
					t.Fatalf("the old copy: %v", err)
				}
			}},
		"older restore": {before: func(t *testing.T, w *wished) { w.heldElsewhere(t) }, call: func(h *hosted, now layout.Head) map[string]any {
			c := h.restore(0, now)
			c["restore"].(map[string]any)["at"] = now.Gen - 1
			return c
		}, state: layout.StateLive, reason: "not_at_restore"},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWished(t)
			c.before(t, w)
			h := newHosted(t, w, true)
			b := h.beside(t, "n2")
			h.roomFor(t, 1)
			b.sees(h)
			now := h.record(t)
			if now.State != c.state {
				t.Fatalf("the record is %q; the test needs %q", now.State, c.state)
			}
			if c.here == nil {
				h.requireNotTaken(t, c.call(h, now), c.reason)
			} else {
				dir := filepath.Dir(h.copyFile())
				c.here(t, h, dir)
				runTool(t, "chown", "-R", "daemon:daemon", filepath.Dir(dir)) // as the program has them: a volume's process can read it
				files := filesBelow(t, h.w.d.at)
				h.requireRefused(t, "start", c.call(h, now), c.reason)
				if is := filesBelow(t, h.w.d.at); !slices.Equal(is, files) {
					t.Errorf("the disk has %v now, had %v", is, files)
				}
				h.down(t, "no_wish")
			}
			b.requireServes(t, b.call(t, "start", b.first(0)), 1)
		})
	}
}

// The disk holds more than the sum allows; its reserve was raised. What is
// here starts, also after a reboot, and only a new volume is refused.
func TestBlock13Host_ADiskOverItsSum(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	b, c := h.beside(t, "n2"), h.beside(t, "n3")
	h.roomFor(t, 2)
	b.sees(h)
	a, a2 := h.call(t, "start", h.first(0)), b.call(t, "start", b.first(0))
	h.requireServes(t, a, 1)
	b.requireServes(t, a2, 1)

	h.roomFor(t, 1)
	b.sees(h)
	c.sees(h).requireNotTaken(t, c.first(0), "no_room")
	b.requireStopped(t, b.call(t, "stop", b.seen(1)), 2, a2.Address)
	b.requireServes(t, b.call(t, "start", b.first(2)), 3)
	h.reboot(t, nil)
	poll(t, 2*time.Minute, "the volume does not serve after a reboot of a disk over its sum", func() bool { return h.volume(t).State == "serving" })
	c.sees(h).requireNotTaken(t, c.first(0), "no_room")
}

// withoutSize takes the size out of the volume's wish, as a wish from before this
// rule has none.
func (h *hosted) withoutSize(t *testing.T) {
	t.Helper()
	h.rewritten(t, h.file(), func(b []byte) []byte {
		var m map[string]any
		if err := json.Unmarshal(b, &m); err != nil {
			t.Fatal(err)
		}
		args, _ := m["args"].([]any)
		if i := slices.Index(args, any(sizeInWish)); i >= 0 {
			m["args"] = slices.Delete(args, i, i+2)
		}
		b, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		return b
	})
}

// A wish that tells no size. Nobody guesses, and no call adds it: a new
// volume is refused, with the name of the one in its way, which itself starts.
func TestBlock13Host_AWishWithoutASize(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	b := h.beside(t, "n2")
	a := h.call(t, "start", h.first(0))
	h.requireServes(t, a, 1)
	h.m.kill(t)
	h.withoutSize(t)
	h.start(t)
	refused := func(when string) {
		t.Helper()
		if no := b.sees(h).requireNotTaken(t, b.first(0), "size_unknown"); !strings.Contains(no.Detail, h.id.String()) {
			t.Errorf("%s: the refusal does not name %s: %s", when, h.id, no.Detail)
		}
	}
	refused("it serves")
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a.Address)
	refused("it is stopped")
	h.requireServes(t, h.call(t, "start", h.again(2)), 3)
	h.requireStopped(t, h.call(t, "stop", h.seen(3)), 4, a.Address)
	h.requireServes(t, h.call(t, "start", h.first(4)), 5)
	refused("it was started with all arguments")
	h.reboot(t, nil)
	poll(t, 2*time.Minute, "the volume does not serve after a reboot", func() bool { return h.volume(t).State == "serving" })
	refused("after a reboot")

	back := h.garbled(t, h.file())
	b.requireNotTaken(t, b.first(0), "wish_unknown")
	back()
}

// The copy of a detached volume is removed, and its room is the next one's. The
// volume itself is new here again then: it asks for room, and a no leaves its wish.
func TestBlock13Host_ARemovedCopyGivesItsRoomBack(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	b := h.beside(t, "n2")
	h.roomFor(t, 1)
	b.sees(h)
	a := h.call(t, "start", h.first(0))
	h.requireServes(t, a, 1)
	h.servedOnce(t, a, 6, fill("before-the-sleep"))
	b.requireNotTaken(t, b.first(0), "no_room")
	h.detached(t, 1)
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a.Address)
	h.requireGone(t, 3, "after the sleep")

	other := b.call(t, "start", b.first(0))
	b.requireServes(t, other, 1)
	if other.Address != a.Address {
		t.Errorf("the next volume is at %s; want the lowest free ports, those of the removed one, %s", other.Address, a.Address)
	}
	h.requireRefused(t, "start", h.atRecord(t), "no_room")
	h.roomFor(t, 2)
	b.sees(h)
	h.requireWakes(t, 4, "with room for both")
}

// A sync of the removal is not good, or the program dies in it. The room is taken
// until the job is over; then the last room is one volume's, and not two's.
func TestBlock13Host_ACutRemovalKeepsItsRoom(t *testing.T) {
	for _, c := range []struct {
		name, what string
		at         func(h *hosted) string
	}{
		{"the files", "error=EIO", func(h *hosted) string { return h.removal(t) }},
		{"the wish", "error=EIO", func(h *hosted) string { return h.wishDirectory() }},
		{"the files and a kill", "signal=KILL:when=1", func(h *hosted) string { return h.removal(t) }},
		{"the wish and a kill", "signal=KILL:when=1", func(h *hosted) string { return h.wishDirectory() }},
	} {
		t.Run(c.name, func(t *testing.T) {
			h, _, _ := slept(t)
			b, d := h.beside(t, "n2"), h.beside(t, "n3")
			h.reserveFor(t, 1)
			at := c.at(h)
			if strings.HasPrefix(c.what, "signal") {
				var tracer *daemon
				h.beginUnder(t, func() { tracer = h.inject(t, syncs, c.what, at) })
				h.killedIn(t, tracer, `sync\(`)
				h.start(t)
			} else {
				tracer := h.startInjected(t, syncs, c.what, at)
				poll(t, 60*time.Second, "the control: no such sync came", func() bool { return strings.Contains(tracer.text(t), "sync(") })
				b.sees(h).requireNotTaken(t, b.first(0), "at_work")
				tracer.kill(t)
			}
			h.requireGone(t, 3, "after the disk goes on")
			b.sees(h).requireServes(t, b.call(t, "start", b.first(0)), 1)
			d.sees(h).requireNotTaken(t, d.first(0), "no_room")
			h.requireRefused(t, "start", h.atRecord(t), "no_room")
		})
	}
}

// A wish that says gone, as the next program finds it: it has no size and takes
// nothing. A late start that fits its number and not the record is refused before
// anything is booked, and the last room and the lowest ports are the next volume's.
func TestBlock13Host_AGoneWishTakesNoRoom(t *testing.T) {
	for _, state := range []string{layout.StateDetached, layout.StateDeleted} {
		t.Run(layout.StateName(state), func(t *testing.T) {
			h := newHosted(t, newWished(t), true)
			b := h.beside(t, "n2")
			a := h.call(t, "start", h.first(0))
			h.requireServes(t, a, 1)
			h.servedOnce(t, a, 6, fill("before-the-sleep"))
			h.detached(t, 1)
			h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a.Address)
			h.requireGone(t, 3, "after the sleep")
			late := h.first(3)
			if state == layout.StateDeleted {
				late = h.atRecord(t) // the last version that it had
				h.deleted(t)
			}
			h.roomFor(t, 1)
			b.sees(h)
			was, err := os.ReadFile(h.file())
			if err != nil {
				t.Fatal(err)
			}
			h.requireRefused(t, "start", late, "not_at_version")
			if now, err := os.ReadFile(h.file()); err != nil || !bytes.Equal(now, was) {
				t.Errorf("the refused start changed the wish: %s, %v; it was %s", now, err, was)
			}
			next := b.call(t, "start", b.first(0))
			b.requireServes(t, next, 1)
			if next.Address != a.Address {
				t.Errorf("the next volume is at %s; want %s: the refused start has the lowest ports", next.Address, a.Address)
			}
		})
	}
}
