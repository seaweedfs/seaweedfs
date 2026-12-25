package mount

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

type savedDirTimes struct {
	inode uint64
	path  util.FullPath
	t     time.Time
}

func recordSaves(saves chan<- savedDirTimes) func(uint64, util.FullPath, time.Time) {
	return func(inode uint64, path util.FullPath, t time.Time) { saves <- savedDirTimes{inode, path, t} }
}

func receiveSave(t *testing.T, saves <-chan savedDirTimes) savedDirTimes {
	t.Helper()
	select {
	case s := <-saves:
		return s
	case <-time.After(5 * time.Second):
		t.Fatal("no directory times were saved")
		return savedDirTimes{}
	}
}

func checkSave(t *testing.T, got savedDirTimes, inode uint64, path util.FullPath, at time.Time) {
	t.Helper()
	if got.inode != inode || got.path != path || !got.t.Equal(at) {
		t.Fatalf("saved inode %d %s at %v, want inode %d %s at %v", got.inode, got.path, got.t, inode, path, at)
	}
}

// The changes a directory has while it waits cost one save, of the latest of
// them, under the name it had then.
func TestDirTimesSavesTheChangesOfADirectoryOnce(t *testing.T) {
	saves := make(chan savedDirTimes, 16)
	d := newDirTimes(recordSaves(saves), time.Hour)
	base := time.Unix(1000, 0)
	for i := range 100 {
		d.touch(7, "/a", base.Add(time.Duration(i)*time.Millisecond))
	}
	d.touch(7, "/b", base) // an earlier change, reported late

	if err := d.saveNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	checkSave(t, receiveSave(t, saves), 7, "/a", base.Add(99*time.Millisecond))
	select {
	case s := <-saves:
		t.Fatalf("saved again: %+v", s)
	default:
	}
	if n := d.unsaved(); n != 0 {
		t.Fatalf("%d left unsaved", n)
	}
}

// The timer saves the directories waiting, one batch at a time: changes made
// while a batch is saved wait for the next one.
func TestDirTimesSavesOneBatchAtATime(t *testing.T) {
	saves := make(chan savedDirTimes, 16)
	release := make(chan struct{})
	d := newDirTimes(func(inode uint64, path util.FullPath, at time.Time) {
		saves <- savedDirTimes{inode, path, at}
		<-release
	}, 10*time.Millisecond)
	t1 := time.Unix(1000, 0)
	t2 := t1.Add(time.Second)

	d.touch(7, "/a", t1)
	checkSave(t, receiveSave(t, saves), 7, "/a", t1)
	d.touch(7, "/a", t2)
	select {
	case s := <-saves:
		t.Fatalf("saved %+v while the batch before was being saved", s)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	checkSave(t, receiveSave(t, saves), 7, "/a", t2)
}

// The mount shows a directory's latest change until its save ends: while it
// waits, and while it is being saved.
func TestDirTimesShowTheLatestChangeUntilItsSaveEnds(t *testing.T) {
	saves := make(chan savedDirTimes, 16)
	release := make(chan struct{})
	d := newDirTimes(func(inode uint64, path util.FullPath, at time.Time) {
		saves <- savedDirTimes{inode, path, at}
		<-release
	}, time.Hour)
	t1 := time.Unix(1000, 0)
	t2 := t1.Add(time.Second)
	check := func(want time.Time, wantFound bool) {
		t.Helper()
		if got, found := d.latest(7); found != wantFound || (found && !got.Equal(want)) {
			t.Fatalf("latest %v %v, want %v %v", got, found, want, wantFound)
		}
	}

	check(time.Time{}, false)
	d.touch(7, "/a", t1)
	check(t1, true)
	done := make(chan error, 1)
	go func() { done <- d.saveNow(context.Background()) }()
	receiveSave(t, saves)
	check(t1, true) // being saved
	d.touch(7, "/a", t2)
	check(t2, true) // a later change waits behind it
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	check(t2, true)
	if err := d.saveNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	receiveSave(t, saves)
	check(time.Time{}, false)
}

// saveNow saves the waiting directories at once and returns only once the
// saves in progress end too: unmount and handover rely on nothing being left.
func TestDirTimesSaveNowWaitsForTheSavesInProgress(t *testing.T) {
	saves := make(chan savedDirTimes, 16)
	release := make(chan struct{})
	d := newDirTimes(func(inode uint64, path util.FullPath, at time.Time) {
		saves <- savedDirTimes{inode, path, at}
		if inode == 1 {
			<-release
		}
	}, 10*time.Millisecond)
	t1 := time.Unix(1000, 0)
	t2 := t1.Add(time.Second)

	d.touch(1, "/a", t1)
	checkSave(t, receiveSave(t, saves), 1, "/a", t1)
	d.touch(2, "/b", t2)
	done := make(chan error, 1)
	go func() { done <- d.saveNow(context.Background()) }()
	checkSave(t, receiveSave(t, saves), 2, "/b", t2)
	select {
	case <-done:
		t.Fatal("saveNow returned while a save was in progress")
	case <-time.After(50 * time.Millisecond):
	}
	if n := d.unsaved(); n == 0 {
		t.Fatal("a save in progress is not counted unsaved")
	}
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("saveNow never returned")
	}
	if n := d.unsaved(); n != 0 {
		t.Fatalf("%d left unsaved", n)
	}
}

// saveNow stops waiting when its context is done; the save goes on and counts
// as unsaved until it ends.
func TestDirTimesSaveNowStopsWaitingWithItsContext(t *testing.T) {
	release := make(chan struct{})
	d := newDirTimes(func(uint64, util.FullPath, time.Time) { <-release }, time.Hour)
	d.touch(1, "/a", time.Unix(1000, 0))
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := d.saveNow(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("saveNow: %v, want the deadline", err)
	}
	if n := d.unsaved(); n != 1 {
		t.Fatalf("%d unsaved, want the one still being saved", n)
	}
	close(release)
	if err := d.saveNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n := d.unsaved(); n != 0 {
		t.Fatalf("%d left unsaved", n)
	}
}

// The change of a directory that was removed is not saved.
func TestDirTimesDropForgetsTheChange(t *testing.T) {
	saves := make(chan savedDirTimes, 16)
	d := newDirTimes(recordSaves(saves), time.Hour)
	d.touch(1, "/a", time.Unix(1000, 0))
	d.touch(2, "/b", time.Unix(1000, 0))
	d.drop(1)
	if _, found := d.latest(1); found {
		t.Fatal("a dropped change is still shown")
	}
	if err := d.saveNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	checkSave(t, receiveSave(t, saves), 2, "/b", time.Unix(1000, 0))
	select {
	case s := <-saves:
		t.Fatalf("saved %+v", s)
	default:
	}
}

// ended reports whether the save a touchNow waits for has ended.
func ended(saved <-chan struct{}) bool {
	select {
	case <-saved:
		return true
	default:
		return false
	}
}

func awaitEnd(t *testing.T, saved <-chan struct{}) {
	t.Helper()
	select {
	case <-saved:
	case <-time.After(5 * time.Second):
		t.Fatal("the wait for the save never ended")
	}
}

// A change that a caller waits for is saved at once. A directory is saved once
// at a time: the changes made meanwhile share the next save, and end their
// waits with it. Other directories are saved alongside.
func TestDirTimesTouchNowSavesADirectoryOnceAtATime(t *testing.T) {
	saves := make(chan savedDirTimes, 16)
	release := make(chan struct{})
	d := newDirTimes(func(inode uint64, path util.FullPath, at time.Time) {
		saves <- savedDirTimes{inode, path, at}
		if inode == 7 {
			<-release
		}
	}, time.Hour)
	at := func(ns int64) time.Time { return time.Unix(1000, ns) }

	first := d.touchNow(7, "/a", at(1))
	checkSave(t, receiveSave(t, saves), 7, "/a", at(1))
	second, third := d.touchNow(7, "/a", at(2)), d.touchNow(7, "/a", at(3))
	awaitEnd(t, d.touchNow(8, "/b", at(4)))
	checkSave(t, receiveSave(t, saves), 8, "/b", at(4))
	if ended(first) || ended(second) || ended(third) {
		t.Fatal("a wait ended before the save")
	}

	release <- struct{}{}
	awaitEnd(t, first)
	checkSave(t, receiveSave(t, saves), 7, "/a", at(3))
	if ended(second) || ended(third) {
		t.Fatal("the save before ended the wait for the next one")
	}
	release <- struct{}{}
	awaitEnd(t, second)
	awaitEnd(t, third)
	if err := d.saveNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(saves) != 0 || d.unsaved() != 0 {
		t.Fatalf("%d more saves, %d left unsaved", len(saves), d.unsaved())
	}
}

// The wait for a change ends with whatever save takes it, and without one when
// the directory is removed.
func TestDirTimesEndTheWaitForAChange(t *testing.T) {
	for name, tc := range map[string]struct {
		take func(d *dirTimes)
		want int64 // the change saved for the wait, if any
	}{
		"saveNow":                 {func(d *dirTimes) { go d.saveNow(context.Background()) }, 2},
		"a later change by touch": {func(d *dirTimes) { d.touch(7, "/a", time.Unix(1000, 3)) }, 3},
		"drop":                    {func(d *dirTimes) { d.drop(7) }, 0},
	} {
		t.Run(name, func(t *testing.T) {
			saves := make(chan savedDirTimes, 16)
			release := make(chan struct{})
			d := newDirTimes(func(inode uint64, path util.FullPath, at time.Time) {
				saves <- savedDirTimes{inode, path, at}
				<-release
			}, time.Hour)
			first := d.touchNow(7, "/a", time.Unix(1000, 1))
			receiveSave(t, saves)
			second := d.touchNow(7, "/a", time.Unix(1000, 2))
			tc.take(d)
			if tc.want == 0 {
				awaitEnd(t, second)
			}
			close(release)
			awaitEnd(t, first)
			awaitEnd(t, second)
			if tc.want != 0 {
				checkSave(t, receiveSave(t, saves), 7, "/a", time.Unix(1000, tc.want))
			}
			if err := d.saveNow(context.Background()); err != nil {
				t.Fatal(err)
			}
			if len(saves) != 0 {
				t.Fatalf("saved %+v", <-saves)
			}
		})
	}
}

// A rename of a directory, or of one above it, renames the name kept for its
// change; a name that only begins the same way stays.
func TestDirTimesMovedFollowsARename(t *testing.T) {
	saves := make(chan savedDirTimes, 16)
	d := newDirTimes(recordSaves(saves), time.Hour)
	at := time.Unix(1000, 0)
	d.touch(1, "/a", at)
	d.touch(2, "/a/b", at)
	d.touch(3, "/ab", at)
	d.moved("/a", "/z")
	if err := d.saveNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	got := map[uint64]util.FullPath{}
	for range 3 {
		s := receiveSave(t, saves)
		got[s.inode] = s.path
	}
	if got[1] != "/z" || got[2] != "/z/b" || got[3] != "/ab" {
		t.Fatalf("saved under %v, want /z, /z/b and /ab", got)
	}
}

// After stop, changes are left to the caller, and those before are saved.
func TestDirTimesStopLeavesLaterChangesToTheCaller(t *testing.T) {
	saves := make(chan savedDirTimes, 16)
	d := newDirTimes(recordSaves(saves), time.Hour)
	t1 := time.Unix(1000, 0)
	if !d.touch(1, "/a", t1) {
		t.Fatal("refused before stop")
	}
	d.stop()
	if d.touch(2, "/b", t1) || d.touch(1, "/a", t1.Add(time.Second)) || d.touchNow(2, "/b", t1) != nil {
		t.Fatal("taken after stop")
	}
	if err := d.saveNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	checkSave(t, receiveSave(t, saves), 1, "/a", t1)
	if n := d.unsaved(); n != 0 {
		t.Fatalf("%d left unsaved", n)
	}
}

// Past dirTimesMaxPending waiting directories, a change to another directory is
// left to the caller to save, while changes to the waiting ones still join them.
func TestDirTimesLeavesDirectoriesPastTheLimitToTheCaller(t *testing.T) {
	var saved atomic.Int32
	d := newDirTimes(func(uint64, util.FullPath, time.Time) { saved.Add(1) }, time.Hour)
	now := time.Now()
	for i := range dirTimesMaxPending {
		if !d.touch(uint64(i+2), "/d", now) {
			t.Fatalf("directory %d of %d refused", i+1, dirTimesMaxPending)
		}
	}
	if d.touch(dirTimesMaxPending+2, "/d", now) {
		t.Fatal("a directory past the limit was taken")
	}
	if !d.touch(2, "/d", now.Add(time.Second)) {
		t.Fatal("a change to a waiting directory was refused")
	}
	if err := d.saveNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n := saved.Load(); n != dirTimesMaxPending {
		t.Fatalf("saved %d directories, want %d", n, dirTimesMaxPending)
	}
	if !d.touch(dirTimesMaxPending+2, "/d", now) {
		t.Fatal("refused after the waiting directories were saved")
	}
}

// With dirTimesMaxSaves saves in progress, touchNow leaves a change to the
// caller to save as well.
func TestDirTimesTouchNowLeavesSavesPastTheLimitToTheCaller(t *testing.T) {
	release := make(chan struct{})
	d := newDirTimes(func(uint64, util.FullPath, time.Time) { <-release }, time.Hour)
	for i := range dirTimesMaxSaves {
		if d.touchNow(uint64(i+2), "/d", time.Now()) == nil {
			t.Fatalf("save %d of %d refused", i+1, dirTimesMaxSaves)
		}
	}
	if d.touchNow(dirTimesMaxSaves+2, "/d", time.Now()) != nil {
		t.Fatal("a save past the limit was taken")
	}
	close(release)
	if err := d.saveNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	if d.touchNow(dirTimesMaxSaves+2, "/d", time.Now()) == nil {
		t.Fatal("refused after the saves ended")
	}
}

// A batch saves dirTimesSavers directories at once, and no more.
func TestDirTimesSavesSeveralDirectoriesAtOnce(t *testing.T) {
	var running, peak atomic.Int32
	release := make(chan struct{})
	d := newDirTimes(func(uint64, util.FullPath, time.Time) {
		n := running.Add(1)
		for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
		}
		<-release
		running.Add(-1)
	}, time.Hour)
	for i := range 3 * dirTimesSavers {
		d.touch(uint64(i+2), "/d", time.Now())
	}
	done := make(chan error, 1)
	go func() { done <- d.saveNow(context.Background()) }()
	deadline := time.Now().Add(5 * time.Second)
	for running.Load() < dirTimesSavers {
		if time.Now().After(deadline) {
			t.Fatalf("%d saves at once, want %d", running.Load(), dirTimesSavers)
		}
		time.Sleep(time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond)
	if p := peak.Load(); p != dirTimesSavers {
		t.Fatalf("up to %d saves at once, want %d", p, dirTimesSavers)
	}
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("saveNow never returned")
	}
}
