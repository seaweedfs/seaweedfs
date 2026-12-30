package node

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

const gib = 1 << 30

// withRoom is a node with one disk that was read: these volumes have a wish on it.
func withRoom(reserve uint64, sizes map[string]uint64) *Node {
	n := known("d1")
	n.setup.Reserve = &reserve
	ports := map[string][]int{}
	for id := range sizes {
		ports[id] = nil
	}
	n.enters(n.began("d1"), ports, sizes, nil, nil)
	return n
}

func (n *Node) admits(id string, size, usable uint64) string {
	if _, bad := n.admit(id, "d1", false, size, usable, []string{"d1"}); bad != nil {
		return bad.reason
	}
	return ""
}

func TestTheSumOfAllWishesFits(t *testing.T) {
	const one = gib + besideASize
	n := withRoom(gib, map[string]uint64{volumeA: gib})
	if got := n.admits("new", gib, gib+2*one-1); got != "no_room" {
		t.Errorf("one byte is missing: %q; want no_room", got)
	}
	_, bad := n.admit("new", "d1", false, gib, gib+2*one-1, []string{"d1"})
	for _, number := range []uint64{gib + 2*one, gib + 2*one - 1} {
		if !strings.Contains(bad.detail, fmt.Sprint(number)) {
			t.Errorf("the refusal does not say %d: %s", number, bad.detail)
		}
	}
	if got := n.admits("new", gib, gib+2*one); got != "" {
		t.Errorf("it fits exactly: %q", got)
	}
	// It is counted before its wish is written, and only once after it.
	if got := n.admits("next", gib, gib+3*one-1); got != "no_room" {
		t.Errorf("beside a volume whose wish is not written yet: %q; want no_room", got)
	}
	n.wrote("d1", newWish(1, wantRun, []string{"--nvme-listen", "x:1", sizeArg, fmt.Sprint(gib)}, thisBoot), "new")
	if got := n.admits("next", gib, gib+3*one); got != "" {
		t.Errorf("a volume with its wish written is counted twice: %q", got)
	}
	n.takeBack("next")
	if got := n.admits("other", gib, gib+3*one); got != "" {
		t.Errorf("the room of a wish that was not written is not back: %q", got)
	}
}

// A reading that does not show a wish gives nothing back, and neither does a disk
// that is away for a while.
func TestAReadingGivesNoRoomBack(t *testing.T) {
	const one = gib + besideASize
	n := withRoom(0, map[string]uint64{volumeA: gib})
	n.enters(n.began("d1"), nil, nil, nil, nof("disk_not_here", "away"))
	if got := n.admits("new", gib, 10*one); got != "disk_not_here" {
		t.Errorf("a disk that is away: %q; want disk_not_here", got)
	}
	n.enters(n.began("d1"), map[string][]int{}, map[string]uint64{}, nil, nil)
	if got := n.admits("new", gib, 10*one); got != "at_work" {
		t.Errorf("a disk that is back, and nobody has looked for removed copies: %q; want at_work", got)
	}
	n.settle()
	if got := n.admits("new", gib, 2*one-1); got != "no_room" {
		t.Errorf("a wish that is not seen any more: %q; want no_room", got)
	}
}

func (n *Node) settle() { d := n.disks["d1"]; d.settled = d.removed }

// A reading has seen the wish of a volume, and its end is still to come when the wish of
// that deleted volume is deleted. The reading is done again, so nothing of the volume
// comes back: without a new program the last room and the lowest ports are free, once.
func TestAReadingFromBeforeTheEndOfAWish(t *testing.T) {
	const one = gib + besideASize
	n := withRoom(0, nil)
	n.settle()
	usable, on := uint64(2*one-1), []string{"d1"}
	for round := range 3 { // a charge that stays would add up
		first, bad := n.admit(volumeA, "d1", false, gib, usable, on)
		if bad != nil {
			t.Fatalf("round %d: %+v", round, bad)
		}
		args := []string{sizeArg, fmt.Sprint(gib)}
		for i, a := range first {
			args = append(args, portArgs[i], a)
		}
		w := newWish(1, wantRun, args, thisBoot)
		ports, err := w.ports()
		if err != nil {
			t.Fatal(err)
		}
		n.wrote("d1", w, volumeA)
		n.takeBack(volumeA)
		scans := 0
		n.read(n.disks["d1"], func() reading {
			if scans++; scans > 1 {
				return reading{ports: map[string][]int{}, sizes: map[string]uint64{}}
			}
			root, err := os.OpenRoot(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			seen := reading{held: &openDisk{root: root}, ports: map[string][]int{volumeA: ports}, sizes: map[string]uint64{volumeA: gib}}
			n.unwrote("d1", volumeA)
			return seen
		})
		if scans != 2 {
			t.Errorf("round %d: %d readings; want the one that is out of date and one more", round, scans)
		}
		if on := n.disksOf(volumeA); len(on) != 0 {
			t.Errorf("round %d: the volume is still on %v", round, on)
		}
		next, bad := n.admit("next", "d1", false, gib, usable, on)
		if bad != nil {
			t.Fatalf("round %d: the last room is not free: %+v", round, bad)
		}
		if !slices.Equal(next, first) {
			t.Errorf("round %d: the next volume gets the ports %v; want the lowest, %v", round, next, first)
		}
		if got := n.admits("third", gib, usable); got != "no_room" {
			t.Errorf("round %d: the last room was given twice: %q; want no_room", round, got)
		}
		n.takeBack("next")
	}
}

// The room of a removed copy goes back when its wish says gone and nothing can come
// back, not before; and the volume that comes back is counted once.
func TestTheRoomOfARemovedCopy(t *testing.T) {
	const one = gib + besideASize
	n := withRoom(0, map[string]uint64{volumeA: gib})
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	name := volumeDir + "/" + removalPrefix + volumeA + "-" + thatCopy
	if err := root.MkdirAll(name, 0o700); err != nil {
		t.Fatal(err)
	}
	d := &openDisk{root: root, permit: diskFile{ID: "d1"}}
	gone := aWish{wish: newWish(2, wantRun, []string{"--named-volume", "v1", "--server-id", "h", sizeArg, fmt.Sprint(gib)}, thisBoot).gone(thisBoot)}
	n.changing("d1")()
	want := func(when, reason string) {
		t.Helper()
		if got := n.admits("new", gib, 2*one-1); got != reason {
			t.Errorf("%s: %q; want %q", when, got, reason)
		}
		n.takeBack("new")
	}
	want("while the copy goes", "at_work")
	n.wrote("d1", gone.wish, volumeA)
	n.showGone(n.volume(volumeA), d, gone)
	if err := root.Remove(name); err != nil {
		t.Fatal(err)
	}
	n.showGone(n.volume(volumeA), d, gone)
	want("no sync was good", "at_work")
	n.settle()
	want("nobody has looked at the wish since", "no_room")
	if _, bad := n.admit(volumeA, "d1", true, gib, one, []string{"d1"}); bad != nil {
		t.Errorf("the volume itself comes back: %+v", bad)
	}
	n.takeBack(volumeA)
	n.showGone(n.volume(volumeA), d, gone)
	want("the job is over", "")
	if _, bad := n.admit(volumeA, "d1", false, gib, 9*one, []string{"d1"}); bad == nil || bad.reason != "another_number" {
		t.Errorf("a wish that says gone and that the call has not seen: %+v; want another_number", bad)
	}
}

func TestAWishWithoutASizeIsNoGuess(t *testing.T) {
	n := withRoom(0, map[string]uint64{volumeA: 0})
	_, bad := n.admit("new", "d1", false, gib, 1<<50, []string{"d1"})
	if bad == nil || bad.reason != "size_unknown" || !strings.Contains(bad.detail, volumeA) {
		t.Errorf("%+v; want size_unknown, and %s named", bad, volumeA)
	}
	if len(n.given) != 0 || len(n.booked) != 0 {
		t.Errorf("a refused volume has ports %v or room %v", n.given, n.booked)
	}
}

func TestTheReserveOfADisk(t *testing.T) {
	n := withRoom(0, nil)
	n.setup.Reserve = nil
	const usable = 100 * gib
	fits := uint64(usable - 5*gib - usable/100*3 - besideASize)
	if got := n.admits("new", fits+1, usable); got != "no_room" {
		t.Errorf("a byte above the reserve: %q; want no_room", got)
	}
	if got := n.admits("new", fits, usable); got != "" {
		t.Errorf("up to the reserve: %q", got)
	}
	if got := n.admits("huge", 1<<63-1, usable); got != "no_room" {
		t.Errorf("a size near the end of the numbers: %q; want no_room", got)
	}
}

// A new volume has the size of its record, if that shows what the call names: for a
// start detached at the generation, for a restore live with all that was read.
func TestSizeOfNew(t *testing.T) {
	id, err := layout.ParseVolumeID(volumeA)
	if err != nil {
		t.Fatal(err)
	}
	other, history := id, uint64(0)
	other[0]++
	start := startCall{Volume: volumeA, Name: "n1", At: 7}
	restoreAt := func(gen uint64, from string) startCall {
		return startCall{Volume: volumeA, Name: "n1", Restore: &restore{At: gen, History: &history, From: from, Fenced: layout.FencedOff}}
	}
	for name, c := range map[string]struct {
		of     layout.VolumeID
		state  string
		err    error
		call   startCall
		reason string
	}{
		"detached at the generation":  {id, layout.StateDetached, nil, start, ""},
		"detached at another":         {id, layout.StateDetached, nil, startCall{Volume: volumeA, Name: "n1", At: 6}, "not_at_version"},
		"live":                        {id, layout.StateLive, nil, start, "not_at_version"},
		"being deleted":               {id, layout.StateDeleting, nil, start, "not_at_version"},
		"deleted":                     {id, layout.StateDeleted, nil, start, "not_at_version"},
		"published":                   {id, layout.StatePublished, nil, start, "not_at_version"},
		"a restore":                   {id, layout.StateLive, nil, restoreAt(7, "h/r1"), ""},
		"a restore of an older one":   {id, layout.StateLive, nil, restoreAt(6, "h/r1"), "not_at_restore"},
		"a restore of another holder": {id, layout.StateLive, nil, restoreAt(7, "i/r1"), "not_at_restore"},
		"a restore of a detached one": {id, layout.StateDetached, nil, restoreAt(7, "h/r1"), "not_at_restore"},
		"another volume's":            {other, layout.StateDetached, nil, start, "another_volume"},
		"none":                        {id, layout.StateDetached, fmt.Errorf("%w: n1", layout.ErrHeadAbsent), start, "no_record"},
		"no answer":                   {id, layout.StateDetached, errors.New("no answer"), start, "store_unavailable"},
	} {
		n := known("d1")
		n.recordOf = func(ctx context.Context, _, _, name string) (layout.Head, error) {
			if _, limited := ctx.Deadline(); !limited || name != "n1" {
				t.Errorf("asked for %q, with a limit: %v", name, limited)
			}
			if c.err != nil {
				return layout.Head{}, c.err
			}
			h, err := layout.NamedBirth(c.of, layout.Geometry{SizeBytes: gib, BlockSize: 4096, ChunkBytes: 1 << 20})
			h.Gen, h.State, h.Holder = 7, c.state, "h/r1"
			return h, err
		}
		size, bad := n.sizeOfNew(context.Background(), c.call)
		if bad == nil && (c.reason != "" || size != gib) || bad != nil && (bad.reason != c.reason || size != 0) {
			t.Errorf("%s: %d, %+v; want %q", name, size, bad, c.reason)
		}
	}
}

// The size is carried from wish to wish, and one that has none gets none.
func TestTheWishKeepsItsSize(t *testing.T) {
	n := &Node{setup: Setup{Filer: "f:1", ChunkPath: "/b", Listen: "127.0.0.1"}}
	with := newWish(1, wantRun, n.allArgs(diskFile{}, "", "n1", gib, nil, nil), thisBoot)
	if with.size() != gib {
		t.Errorf("the size in %q is %d", with.Args, with.size())
	}
	without := newWish(1, wantRun, n.allArgs(diskFile{}, "", "n1", 0, nil, nil), thisBoot)
	if without.size() != 0 || slices.Contains(without.Args, sizeArg) {
		t.Errorf("a size out of nowhere: %q", without.Args)
	}
	if _, bad := checkArgs([]string{"--nvme-subsysnqn", "nqn.x", sizeArg, "1"}); bad == nil {
		t.Error("a call may give the size")
	}
}
