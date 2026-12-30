package node

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/host/hold"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

const (
	dropped  = "0123456789abcdef0123456789abcdef"
	thisCopy = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	thatCopy = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

func idOf(t *testing.T, s string) layout.VolumeID {
	t.Helper()
	id, err := layout.ParseVolumeID(s)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func detachedRecord(t *testing.T) layout.Head {
	return layout.Head{VolumeID: idOf(t, dropped), Gen: 9, Epoch: 7, State: layout.StateDetached, Holder: "d1:x/r1", ClaimID: thisCopy, Activity: layout.Activity{Kind: layout.ActIdle}}
}

// Only a used copy that the record does not name may go: by itself when the record
// says that exactly it was detached, else when it is given up. Each part of "exactly
// it" counts.
func TestWhichCopyIsNeeded(t *testing.T) {
	used := storage.CopyHead{ID: thisCopy, Used: true, Epoch: 7}
	record := func(change func(*layout.Head)) layout.Head {
		h := detachedRecord(t)
		change(&h)
		return h
	}
	as := func(state string) layout.Head { return record(func(h *layout.Head) { h.State = state }) }
	for _, c := range []struct {
		name          string
		head          storage.CopyHead
		record        layout.Head
		err           error
		alone, giveUp string // the reason to stay; "" it goes
	}{
		{"detached by it", used, detachedRecord(t), nil, "", ""},
		{"detached by another copy", used, record(func(h *layout.Head) { h.ClaimID = thatCopy }), nil, "copy_needed", ""},
		{"detached by it under another holder", used, record(func(h *layout.Head) { h.Holder = "d2:x/r1" }), nil, "copy_needed", ""},
		{"detached by it in another epoch", used, record(func(h *layout.Head) { h.Epoch = 8 }), nil, "copy_needed", ""},
		{"live on it", used, as(layout.StateLive), nil, "copy_named", "copy_named"},
		{"live on it under another holder", used, record(func(h *layout.Head) { h.State, h.Holder = layout.StateLive, "d2:x/r1" }), nil, "copy_named", "copy_named"},
		{"live on another copy", used, record(func(h *layout.Head) { h.State, h.ClaimID = layout.StateLive, thatCopy }), nil, "copy_needed", ""},
		{"deleted", used, as(layout.StateDeleted), nil, "copy_needed", ""},
		{"never used", storage.CopyHead{ID: thisCopy}, detachedRecord(t), nil, "copy_never_used", "copy_never_used"},
		{"never used and deleted", storage.CopyHead{ID: thisCopy}, as(layout.StateDeleted), nil, "copy_never_used", "copy_never_used"},
		{"the store is away", used, layout.Head{}, errors.New("no answer"), "record_not_known", "record_not_known"},
		{"no record", used, layout.Head{}, layout.ErrHeadAbsent, "record_not_known", "record_not_known"},
		{"another volume has the name", used, record(func(h *layout.Head) { h.VolumeID = idOf(t, thatCopy) }), nil, "record_not_known", "record_not_known"},
	} {
		for giveUp, want := range map[bool]string{false: c.alone, true: c.giveUp} {
			got := ""
			if why := copyNeeded(c.head, c.record, c.err, dropped, "d1:x/r1", giveUp); why != nil {
				got = why.reason
			}
			if got != want {
				t.Errorf("%s, given up: %t: %q; want %q", c.name, giveUp, got, want)
			}
		}
	}
}

// onADisk is a stopped volume with a used copy on a disk that is a directory here.
type onADisk struct {
	n    *Node
	v    *volume
	d    *openDisk
	w    wish
	root string
}

func makeCopy(file string, used bool) error {
	s, err := storage.CreateWALStore(file, 1024, 4096)
	if err == nil {
		err = s.SetLayoutIdentity(thisCopy, true)
	}
	if err == nil && used {
		err = errors.Join(s.SetLayoutIdentity(thisCopy, false), s.FenceChunkStateUpgrade(7))
	}
	if err == nil {
		err = s.Close()
	}
	return err
}

func newOnADisk(t *testing.T, used bool) *onADisk {
	t.Helper()
	if runtime.GOOS != "linux" {
		t.Skip("locks and renames are those of Linux")
	}
	locksWere, holdsWere := lockPlace, holdPlace
	t.Cleanup(func() { lockPlace, holdPlace = locksWere, holdsWere })
	lockPlace, holdPlace = t.TempDir(), t.TempDir()
	at := t.TempDir()
	dir := filepath.Join(at, volumeDir, dropped)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	err := makeCopy(filepath.Join(dir, "v1.bin"), used)
	if err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(at)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	n := known("d1")
	n.disks["d1"].settled, n.disks["d1"].removed = 1, 1
	n.recordOf = func(context.Context, string, string, string) (layout.Head, error) { return detachedRecord(t), nil }
	return &onADisk{n: n, v: n.volume(dropped), d: &openDisk{root: root, permit: diskFile{ID: "d1"}}, root: filepath.Join(at, volumeDir),
		w: newWish(2, wantStop, []string{"--named-volume", "v1", "--server-id", "d1:x", "--replica-id", "r1"}, thisBoot)}
}

// files are all files under the disk's volumes, with their bytes.
func (o *onADisk) files(t *testing.T) map[string]string {
	t.Helper()
	files := map[string]string{}
	err := filepath.WalkDir(o.root, func(path string, e fs.DirEntry, err error) error {
		if err != nil || !e.Type().IsRegular() {
			return err
		}
		b, err := os.ReadFile(path)
		files[strings.TrimPrefix(path, o.root)] = string(b)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

// Whatever lets a copy stay changes nothing on the disk.
func TestACopyStaysAsItIs(t *testing.T) {
	for _, c := range []struct {
		name   string
		unused bool
		copy   string
		giveUp bool
		before func(*testing.T, *onADisk)
		reason string
		again  bool
	}{
		{name: "a process has the lock", giveUp: true, reason: "in_use", again: true, before: func(t *testing.T, o *onADisk) {
			unlock, err := lockVolume("v1")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(unlock)
		}},
		{name: "another copy is meant", copy: thatCopy, giveUp: true, reason: "another_copy"},
		{name: "it was never used", unused: true, copy: thisCopy, giveUp: true, reason: "copy_never_used"},
		{name: "its head is spoiled", copy: thisCopy, giveUp: true, reason: "copy_not_known", before: func(t *testing.T, o *onADisk) {
			if err := os.WriteFile(filepath.Join(o.root, dropped, "v1.bin"), make([]byte, 8192), 0o600); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "the store is away", copy: thisCopy, giveUp: true, reason: "record_not_known", again: true, before: func(_ *testing.T, o *onADisk) {
			o.n.recordOf = func(context.Context, string, string, string) (layout.Head, error) {
				return layout.Head{}, errors.New("no answer")
			}
		}},
		{name: "there is no record", copy: thisCopy, giveUp: true, reason: "record_not_known", before: func(_ *testing.T, o *onADisk) {
			o.n.recordOf = func(context.Context, string, string, string) (layout.Head, error) {
				return layout.Head{}, fmt.Errorf("%w: v1", layout.ErrHeadAbsent)
			}
		}},
		{name: "the name of the removal is taken", copy: thisCopy, reason: "copy_not_removed", before: func(t *testing.T, o *onADisk) {
			if err := os.Mkdir(filepath.Join(o.root, removalPrefix+dropped+"-"+thisCopy), 0o700); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			o := newOnADisk(t, !c.unused)
			if c.before != nil {
				c.before(t, o)
			}
			was := o.files(t)
			why, again := o.n.removeCopy(o.v, o.d, o.w, c.copy, c.giveUp)
			if why == nil || why.reason != c.reason || again != c.again {
				t.Errorf("%+v, again: %t; want %s, again: %t", why, again, c.reason, c.again)
			}
			if !maps.Equal(o.files(t), was) {
				t.Error("the files of the disk are changed")
			}
			if o.v.old.Stays == "" && c.reason != "in_use" && c.reason != "another_copy" {
				t.Errorf("list would not say why the copy stays: %+v", o.v.old)
			}
		})
	}
}

// A removal takes the whole copy out of its place, and the hold about its disk; the
// disk takes no new volume until the files are gone.
func TestACopyIsRemoved(t *testing.T) {
	for _, held := range []string{"", "d1", "d2"} {
		t.Run("a hold about "+held, func(t *testing.T) {
			o := newOnADisk(t, true)
			if held != "" {
				if err := hold.Write(holdPlace, hold.Record{Format: 1, Volume: dropped, Name: "v1", Disk: held, Time: time.Now(), Operation: "sync", Error: "EIO"}); err != nil {
					t.Fatal(err)
				}
			}
			was := o.files(t)
			if why, _ := o.n.removeCopy(o.v, o.d, o.w, "", false); why != nil {
				t.Fatalf("the detached copy stays: %+v", why)
			}
			name := removalPrefix + dropped + "-" + thisCopy
			want := map[string]string{} // the whole copy under the other name: nothing is deleted before that name is safe
			for file, b := range was {
				if rest, ok := strings.CutPrefix(file, "/"+dropped); ok {
					file = "/" + name + rest
				}
				want[file] = b
			}
			if now := o.files(t); !maps.Equal(now, want) {
				t.Errorf("after the removal there is %q; want %q", slices.Sorted(maps.Keys(now)), slices.Sorted(maps.Keys(want)))
			}
			if h, err := hold.Look(holdPlace, dropped); err != nil || (h != nil) != (held == "d2") {
				t.Errorf("the hold is %+v, %v", h, err)
			}
			if o.v.old != (oldCopy{}) {
				t.Errorf("list would still show %+v", o.v.old)
			}
			if bad := o.n.removalsOn("d1", 0); bad == nil || bad.reason != "at_work" {
				t.Errorf("the disk takes a new volume beside the removal: %+v", bad)
			}
			if _, err := settle(func() uint64 { return 0 }, removalPlace{o.d.root, func(name string) error {
				return errors.Join(o.d.empty(volumeDir+"/"+name), o.d.root.Remove(volumeDir+"/"+name))
			}}); err != nil {
				t.Fatal(err)
			}
			if left, err := os.ReadDir(o.root); err != nil || len(left) > 0 {
				t.Errorf("after the deletion there is %v, %v", left, err)
			}
			if why, again := o.n.removeCopy(o.v, o.d, o.w, thisCopy, true); why == nil || why.reason != "copy_not_known" || again {
				t.Errorf("a second removal: %+v, again: %t; want copy_not_known", why, again)
			}
		})
	}
}

// What is left of a removed copy beside a wish that says run belongs to nobody who can
// be asked: it stays as it is. Without a wish it is only deleted.
func TestARemovalBesideAWishThatRuns(t *testing.T) {
	for _, wished := range []bool{true, false} {
		t.Run(fmt.Sprintf("wished: %t", wished), func(t *testing.T) {
			o := newOnADisk(t, true)
			name := removalPrefix + dropped + "-" + thisCopy
			if err := os.Rename(filepath.Join(o.root, dropped), filepath.Join(o.root, name)); err != nil {
				t.Fatal(err)
			}
			wishes := filepath.Join(filepath.Dir(o.root), wishDir)
			if err := os.MkdirAll(wishes, 0o700); err != nil {
				t.Fatal(err)
			}
			file, run := filepath.Join(wishes, dropped+".json"), newWish(3, wantRun, o.w.Args, thisBoot).bytes()
			if wished {
				if err := os.WriteFile(file, run, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			was := o.files(t)
			err := o.n.endRemoval(o.d, name)
			if len(o.v.turn) != 0 || o.v.leaving.Load() != 0 {
				t.Error("the volume's turn is not given back")
			}
			if !wished {
				if left, rerr := os.ReadDir(o.root); err != nil || rerr != nil || len(left) > 0 {
					t.Errorf("without a wish: %v, left: %v, %v", err, left, rerr)
				}
				return
			}
			if err == nil || !maps.Equal(o.files(t), was) || len(was) == 0 {
				t.Errorf("beside a wish that says run: %v, and the files are the same: %t; want an error and no change", err, maps.Equal(o.files(t), was))
			}
			if b, err := os.ReadFile(file); err != nil || string(b) != string(run) {
				t.Errorf("the wish is now %s, %v", b, err)
			}
			if !strings.HasPrefix(o.v.old.Stays, "copy_not_removed: ") {
				t.Errorf("list would say %q", o.v.old.Stays)
			}
		})
	}
}

// aPlace has the names as they are seen, and those that a power cut can bring back.
type aPlace struct {
	seen, safe map[string]bool
	before     func(call string) error // the end of the program, or a fault
}

func (p *aPlace) names() ([]string, error) {
	return slices.Sorted(maps.Keys(p.seen)), p.before("names")
}

func (p *aPlace) sync() error {
	if err := p.before("sync"); err != nil {
		return err
	}
	p.safe = maps.Clone(p.seen)
	return nil
}

func (p *aPlace) remove(name string) error {
	err := p.before("remove")
	if err == nil && !p.safe[name] {
		err = fmt.Errorf("the files of %s are deleted and its name is not safe", name)
	}
	delete(p.seen, name)
	return err
}

// The end is told only when nothing can come back, wherever it was cut off before
// that and whatever failed; and a cut before each call leaves work that the next
// one ends.
func TestOnlyASyncEndsARemoval(t *testing.T) {
	cut := errors.New("cut")
	for _, start := range []struct {
		name       string
		seen, safe []string
	}{
		{"nothing was ever there", nil, nil},
		{"a name that is not safe", []string{"a"}, nil},
		{"two names", []string{"a", "b"}, []string{"a", "b"}},
		{"a deletion that nobody has synced", nil, []string{"a"}},
	} {
		set := func(names []string) map[string]bool {
			m := map[string]bool{}
			for _, name := range names {
				m[name] = true
			}
			return m
		}
		for at := range 12 {
			p, calls := &aPlace{seen: set(start.seen), safe: set(start.safe)}, 0
			p.before = func(string) error {
				if calls++; calls == at {
					return cut
				}
				return nil
			}
			_, err := settle(func() uint64 { return 0 }, p)
			if errors.Is(err, cut) {
				p.seen = maps.Clone(p.safe) // the power goes with it
				_, err = settle(func() uint64 { return 0 }, p)
			}
			if err != nil || len(p.seen)+len(p.safe) > 0 {
				t.Errorf("%s, cut at call %d: %v; seen %v, a power cut brings back %v", start.name, at, err, p.seen, p.safe)
			}
		}
	}
}

// A removal that cannot come to its end does not keep the others, and the disk is not
// told to be done.
func TestOneRemovalDoesNotKeepTheOthers(t *testing.T) {
	stuck := errors.New("it is wanted to run")
	p := &aPlace{seen: map[string]bool{"a": true, "b": true, "c": true}, safe: map[string]bool{}}
	p.before = func(string) error { return nil }
	_, err := settle(func() uint64 { return 0 }, stuckPlace{p, "a", stuck})
	if !errors.Is(err, stuck) || !maps.Equal(p.seen, map[string]bool{"a": true}) {
		t.Errorf("%v, left: %v; want the error of a, and only a left", err, p.seen)
	}
}

type stuckPlace struct {
	*aPlace
	name string
	err  error
}

func (p stuckPlace) remove(name string) error {
	if name == p.name {
		return p.err
	}
	return p.aPlace.remove(name)
}

// A call of a volume whose removal hangs in the disk is told at_work; beside other work
// it waits for its turn, and then a volume that is gone is looked at again.
func TestACallBesideARemovalThatHangs(t *testing.T) {
	n := known("d1")
	v := n.volume(dropped)
	n.disks["d1"].gone = map[string]bool{dropped: true, thisCopy: true}
	v.turn <- struct{}{}
	done := v.leaves()
	v.leaving.Store(time.Now().Add(-2 * answerWaits).UnixNano())
	limited, end := context.WithTimeout(t.Context(), 10*time.Second)
	defer end()
	if a := n.takeFor(limited, v); a == nil || a.Outcome != outRefused || a.Reason != "at_work" {
		t.Fatalf("beside a removal that hangs: %+v; want refused as at_work", a)
	}
	done()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if a := n.takeFor(ctx, v); a == nil || a.Reason != "caller_gone" {
		t.Fatalf("beside other work, and the caller is gone: %+v", a)
	}
	if !n.isGone(n.disks["d1"], dropped) {
		t.Error("a call that had no turn makes the wish be read again")
	}
	<-v.turn
	if a := n.takeFor(t.Context(), v); a != nil {
		t.Fatalf("a free turn is not taken: %+v", a)
	}
	if n.isGone(n.disks["d1"], dropped) || !n.isGone(n.disks["d1"], thisCopy) {
		t.Errorf("after the call these are not read: %v; want only the other volume", n.disks["d1"].gone)
	}
}

// The wish that stays has the next number and says where the volume lies, and has no
// port: those of the removed copy are free for others.
func TestTheWishOfAGoneVolume(t *testing.T) {
	was := newWish(2, wantStop, []string{"--named-volume", "v1", "--server-id", "d1:x", "--replica-id", "r1", "--nvme-listen", "127.0.0.1:21000"}, "boot-1")
	w, err := parseWish(was.gone(thisBoot).bytes())
	if err != nil {
		t.Fatal(err)
	}
	ports, err := w.ports()
	if *w.N != 3 || w.Want != wantGone || w.Boot != thisBoot || w.arg("--named-volume") != "v1" || w.arg("--server-id") != "d1:x" || len(w.Args) != 4 || len(ports) > 0 || err != nil {
		t.Errorf("%s, ports %v, %v", w.bytes(), ports, err)
	}
}

// The disk takes a new copy only after the worker's good end, and not when a copy got
// its new name after the worker's last look.
func TestADiskIsClosedUntilItsWorkerIsSure(t *testing.T) {
	n := known("d1")
	d := n.disks["d1"]
	d.removed = 1 // as lookAt makes it
	closed := func(when string, want bool) {
		t.Helper()
		if bad := n.removalsOn("d1", 0); (bad != nil) != want || want && bad.reason != "at_work" {
			t.Errorf("%s: a new copy is refused with %+v; want refused: %t", when, bad, want)
		}
	}
	closed("before the worker", true)
	n.swept("d1", d, 0, errors.New("no sync"))
	closed("the worker's sync has failed", true)
	n.swept("d1", d, 1, nil)
	closed("the worker is sure", false)
	done := n.changing("d1")
	closed("while a copy gets its new name", true)
	n.swept("d1", d, 1, nil)
	closed("the worker looked before the name was there", true)
	done()
	n.swept("d1", d, 1, nil)
	closed("the worker looked before the name was there, and its end came after", true)
	n.swept("d1", d, 2, nil)
	closed("the worker has seen it", false)
	n.enters(n.began("d1"), nil, nil, nil, nof("disk_not_here", ""))
	closed("the disk was away", true)

	d.sweep = pause{}
	waits := make(chan *no, 1)
	go func() { waits <- n.removalsOn("d1", time.Minute) }()
	n.swept("d1", d, 3, nil)
	if bad := <-waits; bad != nil {
		t.Errorf("a call that waits for the worker: %+v", bad)
	}
}

// The file that the process would open decides, not its directory: a making that was
// cut off leaves an empty one.
func TestOnlyACopyThatIsThereOpensBesideARemoval(t *testing.T) {
	const dir = volumeDir + "/" + dropped
	for _, c := range []struct {
		name                  string
		make                  func(root *os.Root) error
		first, again, settled string // the reason of the no
	}{
		{"nothing", func(*os.Root) error { return nil }, "at_work", "no_copy_here", ""},
		{"an empty directory", func(r *os.Root) error { return r.MkdirAll(dir, 0o700) }, "at_work", "no_copy_here", ""},
		{"a file that is no copy", func(r *os.Root) error {
			return errors.Join(r.MkdirAll(dir, 0o700), r.WriteFile(dir+"/v1.bin", nil, 0o600))
		}, "at_work", "at_work", ""},
		{"a copy that never served", func(r *os.Root) error {
			return errors.Join(r.MkdirAll(dir, 0o700), makeCopy(filepath.Join(r.Name(), dir, "v1.bin"), false))
		}, "at_work", "at_work", ""},
		{"a copy that has served", func(r *os.Root) error {
			return errors.Join(r.MkdirAll(dir, 0o700), makeCopy(filepath.Join(r.Name(), dir, "v1.bin"), true))
		}, "", "", ""},
		{"a copy that has served beside its own removal", func(r *os.Root) error {
			return errors.Join(r.MkdirAll(volumeDir+"/"+removalPrefix+dropped+"-"+thatCopy, 0o700), r.MkdirAll(dir, 0o700), makeCopy(filepath.Join(r.Name(), dir, "v1.bin"), true))
		}, "at_work", "at_work", "at_work"},
		{"a directory in the file's place", func(r *os.Root) error { return r.MkdirAll(dir+"/v1.bin", 0o700) }, "copy_not_known", "copy_not_known", "copy_not_known"},
	} {
		root, err := os.OpenRoot(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		defer root.Close()
		if err := c.make(root); err != nil {
			t.Fatal(err)
		}
		n, d := known("d1"), &openDisk{root: root, permit: diskFile{ID: "d1"}}
		ask := func(when string, again bool, want string) {
			t.Helper()
			got := ""
			if bad := n.mayOpen(d, dropped, "v1", again, 0); bad != nil {
				got = bad.reason
			}
			if got != want {
				t.Errorf("%s, %s: the no is %q; want %q", c.name, when, got, want)
			}
		}
		n.disks["d1"].removed = 1
		ask("a full start beside a removal", false, c.first)
		ask("a restart beside a removal", true, c.again)
		n.disks["d1"].settled = 1
		ask("a full start on a settled disk", false, c.settled)
	}
}

func TestDropCallFields(t *testing.T) {
	n := known()
	for body, want := range map[string]int{
		`{"volume":"` + dropped + `","copy":"","give_up":true}`:                 http.StatusBadRequest,
		`{"volume":"` + dropped + `","give_up":true}`:                           http.StatusBadRequest,
		`{"volume":"x","copy":"` + thisCopy + `"}`:                              http.StatusBadRequest,
		`{"volume":"` + dropped + `","copy":"` + thisCopy + `","give-up":true}`: http.StatusBadRequest,
	} {
		w := httptest.NewRecorder()
		n.handler().ServeHTTP(w, httptest.NewRequestWithContext(context.Background(), "POST", "/drop-copy", strings.NewReader(body)))
		if w.Code != want {
			t.Errorf("%s is answered with %d %s; want %d", body, w.Code, w.Body, want)
		}
	}
}
