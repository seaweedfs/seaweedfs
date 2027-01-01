package node

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

const (
	thisBoot = "11111111-1111-4111-8111-111111111111"
	volumeA  = "0123456789abcdef0123456789abcdef"
)

func TestCheckArgs(t *testing.T) {
	good := []string{"--chunk-snapshot-schedule", "off", "--nvme-login", "-chunk-control-endpoint", "--nvme-subsysnqn=nqn.x"}
	want := []string{"--chunk-snapshot-schedule", "off", "--nvme-login", "--chunk-control-endpoint", "--nvme-subsysnqn", "nqn.x"}
	if got, bad := checkArgs(good); bad != nil || !slices.Equal(got, want) {
		t.Errorf("the allowed arguments: %v, %+v; want %v", got, bad, want)
	}
	for _, c := range []struct {
		reason string
		more   []string
	}{
		{"not_for_a_call", []string{"--server-id", "s9"}},
		{"not_for_a_call", []string{"-server-id=s9"}},
		{"not_for_a_call", []string{"--no-such-flag"}},
		{"not_for_a_call", []string{"space-back"}},                      // a word
		{"not_for_a_call", []string{"--"}},                              // what follows would not be looked at
		{"not_for_a_call", []string{"---space-back"}},                   //
		{"not_for_a_call", []string{"--nvme-ns"}},                       // no value
		{"not_for_a_call", []string{"--nvme-ns", "--at"}},               // a flag as a value
		{"not_for_a_call", []string{"--log-level", "--wish"}},           //
		{"not_for_a_call", []string{"--chunk-capture-interval", "-1s"}}, //
		{"not_for_a_call", []string{"--space-back=/x"}},                 //
	} {
		if _, bad := checkArgs(append(slices.Clone(good), c.more...)); bad == nil || bad.reason != c.reason {
			t.Errorf("%q: %+v; want %s", c.more, bad, c.reason)
		}
	}
	if _, bad := checkArgs(good[:4]); bad == nil || bad.reason != "argument_missing" {
		t.Errorf("no name for the hosts: %+v", bad)
	}
}

// The manual has the same list as the program.
func TestTheManualHasTheAllowedArguments(t *testing.T) {
	b, err := os.ReadFile("../../../docs/operations-manual.md")
	if err != nil {
		t.Fatal(err)
	}
	_, text, _ := strings.Cut(string(b), "**The arguments that a call may give**")
	text, _, _ = strings.Cut(text, "**What the program does by itself.**")
	var names []string
	for _, m := range regexp.MustCompile("`--([a-z0-9-]+)`").FindAllStringSubmatch(text, -1) {
		names = append(names, m[1])
	}
	slices.Sort(names)
	if want := slices.Sorted(maps.Keys(callArgs)); !slices.Equal(names, want) {
		t.Errorf("the manual lists %q; the program allows %q", names, want)
	}
}

func TestJudge(t *testing.T) {
	exit := func(code int, reason, detail string, number uint64, boot string) *exitRecord {
		r := &exitRecord{Code: code, Reason: reason, Detail: detail}
		r.Facts.Number, r.Facts.Boot = number, boot
		return r
	}
	for _, c := range []struct {
		name   string
		r      *exitRecord
		guard  bool
		retry  bool
		reason string
	}{
		{"no record", nil, false, true, ""},
		{"of another number", exit(0, "signal", "", 6, thisBoot), false, true, ""},
		{"of another boot", exit(78, "moved", "", 7, "x"), false, true, ""},
		{"a guard, whatever the record says", exit(75, "opening_stopped", "", 7, thisBoot), true, false, "unclean_end"},
		{"75", exit(75, "named_store_unavailable", "", 7, thisBoot), false, true, "named_store_unavailable"},
		{"78", exit(78, "moved", "", 7, thisBoot), false, false, "moved"},
		{"79", exit(79, "revoked", "", 7, thisBoot), false, false, "revoked"},
		{"74", exit(74, "durability_unknown", "", 7, thisBoot), false, false, "durability_unknown"},
		{"any other", exit(1, "process_failed", "", 7, thisBoot), false, false, "process_failed"},
		{"0", exit(0, "stop_covered", "", 7, thisBoot), false, false, "ended_unasked"},
		{"the claim was never made", exit(78, "named_open_refused", "x: it needs a new start call; nothing", 7, thisBoot), false, false, "needs_new_start_call"},
		{"the copy is gone", exit(78, "named_open_refused", `the record of "n1" is live (holder "h/r1", generation 7) and there is no local copy of it under /d. If that holder is this host, LOOK FOR THE COPY FIRST`, 7, thisBoot), false, false, "no_copy_here"},
		{"the restore's record moved, seen before the copy", exit(78, "named_open_refused", `the record of "n1" is live, volume v at generation 9, history 2, held by "h/r1"; `+layout.NotAtRestore+`: generation 7`, 7, thisBoot), false, false, "not_at_restore"},
		{"the restore's record moved, seen by the opening", exit(78, "opening_refused", layout.ErrNotAtRestore.Error()+" (the restore's version check): the record is live at generation 9", 7, thisBoot), false, false, "not_at_restore"},
		{"the restore's disk has a used copy", exit(78, "opening_refused", "this copy x carries a landed claim (its store is marked) and never claims again; start the restore with a fresh --durable-root", 7, thisBoot), false, false, "old_copy_here"},
		{"another opening is refused", exit(78, "opening_refused", "the record names another copy", 7, thisBoot), false, false, "opening_refused"},
		{"the address is not there yet", exit(1, "nvme_start_failed", "listen tcp 10.0.0.1:21000: bind: cannot assign requested address", 7, thisBoot), false, true, "nvme_start_failed"},
		{"the port", exit(1, "nvme_start_failed", "listen: bind: address already in use", 7, thisBoot), false, false, "port_taken"},
		{"the address of the status is not there yet", exit(1, "status_start_failed", "listen tcp 10.0.0.1:21001: bind: cannot assign requested address", 7, thisBoot), false, true, "status_start_failed"},
		{"a refused volume with that error as its name", exit(78, "named_open_refused", `the record of "cannot assign requested address" is detached: `+layout.NeedsStartCall, 7, thisBoot), false, false, "needs_new_start_call"},
		{"a failed volume with that error as its name", exit(1, "named_open_failed", `named volume "cannot assign requested address" did not open: x`, 7, thisBoot), false, false, "named_open_failed"},
		{"a failed volume with the restore's refusal as its name", exit(1, "named_open_failed", `named volume "`+layout.NotAtRestore+`" did not open: x`, 7, thisBoot), false, false, "named_open_failed"},
		{"a failed volume with the port's error as its name", exit(1, "named_open_failed", `named volume "address already in use" did not open: x`, 7, thisBoot), false, false, "named_open_failed"},
	} {
		if v := judge(c.r, 7, thisBoot, c.guard); v.retry != c.retry || v.reason != c.reason {
			t.Errorf("%s: %+v; want retry %t, %q", c.name, v, c.retry, c.reason)
		}
	}
}

// What a stop says of the store: only the record of the one run that it ended
// counts, and it is not even read where it cannot count.
func TestWhatAStopSays(t *testing.T) {
	of := func(change func(r *exitRecord)) *exitRecord {
		r := &exitRecord{Reason: "stop_covered"}
		r.Facts.Number, r.Facts.Boot, r.Facts.Invocation = 7, "boot-1", "run-1"
		change(r)
		return r
	}
	record := func(reason string) *exitRecord { return of(func(r *exitRecord) { r.Reason = reason }) }
	run := []aUnit{{name: unitName(volumeA, 7), invocation: "run-1"}}
	for _, c := range []struct {
		name  string
		ended []aUnit
		r     *exitRecord
		guard bool
		reads bool
		want  string
		why   string
	}{
		{"its last save is in the store", run, record("stop_covered"), false, true, saidYes, "saved everything"},
		{"its record was given up with all", run, record("named_detached"), false, true, saidYes, "saved everything"},
		{"its last save failed, an earlier one may have had all", run, record("stop_not_committed"), false, true, saidNotKnown, "stop_not_committed"},
		{"its last save may have landed", run, record("stop_outcome_unknown"), false, true, saidNotKnown, "stop_outcome_unknown"},
		{"it ended for another cause", run, record("named_open_refused"), false, true, saidNotKnown, "named_open_refused"},
		{"it wrote no record", run, nil, false, true, saidNotKnown, "no record"},
		{"a run before it, same number", run, of(func(r *exitRecord) { r.Facts.Invocation = "run-0" }), false, true, saidNotKnown, "no record"},
		{"a run before the boot", run, of(func(r *exitRecord) { r.Facts.Boot = "boot-0" }), false, true, saidNotKnown, "no record"},
		{"another number", run, of(func(r *exitRecord) { r.Facts.Number = 6 }), false, true, saidNotKnown, "no record"},
		{"it did not close its store", run, record("stop_covered"), true, false, saidNotKnown, "did not close"},
		{"no process was there", nil, record("stop_covered"), false, false, saidNotKnown, "no process was there"},
		{"two were there", []aUnit{run[0], {name: unitName(volumeA, 6), invocation: "run-0"}}, record("stop_covered"), false, false, saidNotKnown, "not certain"},
		{"systemd tells no run", []aUnit{{name: unitName(volumeA, 7)}}, of(func(r *exitRecord) { r.Facts.Invocation = "" }), false, false, saidNotKnown, "not certain"},
	} {
		reads := false
		got, why := savedBy(c.ended, volumeA, "boot-1", c.guard, func() *exitRecord { reads = true; return c.r })
		if got != c.want || reads != c.reads || !strings.Contains(why, c.why) {
			t.Errorf("%s: covered %q, read %t: %s; want %q, %t, %q", c.name, got, reads, why, c.want, c.reads, c.why)
		}
	}
}

// The disk answers nothing: a stop does not wait for the record, and no second read
// is begun before the first one has ended.
func TestAStopDoesNotWaitForTheRecord(t *testing.T) {
	defer func(d time.Duration) { recordLimit = d }(recordLimit)
	recordLimit = 50 * time.Millisecond
	v, disk := &volume{id: volumeA}, make(chan struct{})
	var reads atomic.Int64
	hangs := func() *exitRecord { reads.Add(1); <-disk; return new(exitRecord) }
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for range 3 {
		if r := v.lastExit(ctx, hangs); r != nil {
			t.Fatal("a record from a disk that does not answer")
		}
	}
	if n := reads.Load(); n != 1 || ctx.Err() != nil {
		t.Fatalf("%d reads hang (%v); want one, and three answers in time", n, ctx.Err())
	}
	close(disk)
	if err := waits.Poll(ctx, "the read that hung ends", time.Millisecond, func(context.Context) (bool, error) { return !v.reading.Load(), nil }); err != nil {
		t.Fatal(err)
	}
	recordLimit = 30 * time.Second
	if r := v.lastExit(ctx, func() *exitRecord { return new(exitRecord) }); r == nil {
		t.Error("the disk answers again, and there is no record")
	}
}

// systemd does not list the units after the stop: nobody knows that no process is
// left, so the stop is not done and says nothing of the store.
func TestAStopWhoseUnitsCannotBeListed(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("needs a shell")
	}
	dir := t.TempDir()
	script := fmt.Sprintf(`#!/bin/sh
cd %q
[ "$1" = stop ] && { : > stopped; exit 0; }
[ -e stopped ] && { echo "no bus" >&2; exit 1; }
printf 'Id=%s\nActiveState=active\nMainPID=7\nInvocationID=run-1\n'
`, dir, unitName(volumeA, 7))
	if err := os.WriteFile(filepath.Join(dir, "systemctl"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	n := uint64(7)
	a := new(Node).stopRuns(context.Background(), &volume{id: volumeA}, "d", wish{N: &n, Want: wantStop})
	if a.Outcome != outAtWork || a.Covered != "" || !strings.Contains(a.Detail, "no bus") {
		t.Errorf("%+v; want at_work with the error, and nothing about the store", a)
	}
	if err := os.Remove(filepath.Join(dir, "stopped")); err != nil {
		t.Errorf("the unit was not stopped: %v", err)
	}
}

func TestListTellsTheStatusAddress(t *testing.T) {
	v, n := &volume{id: volumeA}, uint64(1)
	w := wish{N: &n, Args: []string{"--status-addr", "127.0.0.1:15001"}}
	if got := v.known("d", w, stateServing, "", "").Status; got != "127.0.0.1:15001" {
		t.Errorf("the status address is %q", got)
	}
}

// The refusal of one restore says nothing about an earlier one, whose write can
// still be on its way.
func TestARefusedRestoreClaimsNoMoreThanItKnows(t *testing.T) {
	r := &exitRecord{Code: 78, Reason: "opening_refused", Detail: layout.ErrNotAtRestore.Error()}
	r.Facts.Number, r.Facts.Boot = 7, "b"
	v := judge(r, 7, "b", false)
	if !strings.Contains(v.detail, "an earlier restore can still land") || strings.Contains(strings.ToLower(v.detail), "nothing was restored") {
		t.Errorf("%q; want that an earlier restore can still land, and no word that nothing was restored", v.detail)
	}
}

func TestParseUnits(t *testing.T) {
	out := "MainPID=12\nId=sw-block-vol-" + volumeA + "-3.service\nActiveState=active\nInvocationID=aa\n\n" +
		"MainPID=0\nId=sw-block-vol-" + volumeA + "-2.service\nActiveState=failed\nInvocationID=bb\n\n" +
		"MainPID=0\nId=sw-block-vol-" + volumeA + "-4.service\nActiveState=activating\nInvocationID=\n\n" +
		"MainPID=9\nId=sw-block-vol-" + volumeA + "-5.service\nActiveState=failed\nInvocationID=cc\n"
	var names []string
	for _, u := range parseUnits(out) {
		if !isUnitOf(u.name, volumeA) || isUnitOf(u.name, strings.Repeat("0", 32)) {
			t.Errorf("%s: whose is it?", u.name)
		}
		names = append(names, strings.TrimSuffix(strings.TrimPrefix(u.name, unitPrefix+volumeA+"-"), ".service"))
	}
	if !slices.Equal(names, []string{"3", "4", "5"}) {
		t.Errorf("the units that are there: %v; want 3, 4 and 5, whose process is there", names)
	}
	if parseUnits("") != nil {
		t.Error("nothing is a unit")
	}
}

// Never more than eight starts that are younger than 60 s and do not serve yet.
func TestPlacesTaken(t *testing.T) {
	id := func(i int) string { return fmt.Sprintf("%032x", i) }
	out := ""
	for i, began := range []int{100, 100, 39, 41, 100} { // seconds; it is 100 now
		out += fmt.Sprintf("Id=%s\nActiveState=active\nMainPID=7\nInvocationID=a\nInactiveExitTimestampMonotonic=%d000000\n\n", unitName(id(i), 3), began)
	}
	n := &Node{starting: map[string]bool{id(0): true, id(9): true}, volumes: map[string]*volume{
		id(1): {view: View{State: stateServing}}, id(3): {view: View{State: stateStarting}}}}
	// 0 is there and being started: one place. 1 serves. 2 is too old. 3 and 4,
	// which nobody has looked at yet, take one each. 9 has no unit yet.
	if got := n.placesTaken(parseUnits(out), 100*time.Second); got != 4 {
		t.Errorf("%d places are taken; want 4", got)
	}
	if len(n.starting) != 2 {
		t.Error("counting changed what the loop starts")
	}
}

// Only a sync that failed keeps the note of a taking, not a file that could not be
// made.
func TestFailedSync(t *testing.T) {
	dir, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	if err := writeNew(dir, "missing/file", nil, 0o600, 0); err == nil || failedSync(err) {
		t.Errorf("a file that cannot be made: %v; want an error that is of no sync", err)
	}
	f, err := dir.Create("file")
	if err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	if err := errors.Join(f.Sync(), nil); !failedSync(err) {
		t.Errorf("a sync that fails: %v; want it seen as one", err)
	}
}

// The first making of the permits' place: the note goes if there is no place, and
// stays if there is one that is not known to be safe.
func TestTheNoteOfThePermitsPlace(t *testing.T) {
	if runtime.GOOS != "linux" || os.Geteuid() == 0 {
		t.Skip("needs Linux and a user without rights")
	}
	place, note, notes := permitDir, takingNote, notePlace
	defer func() { permitDir, takingNote, notePlace = place, note, notes }()
	noted := func() bool { _, err := os.Lstat(takingNote); return err == nil }

	dir := t.TempDir()
	takingNote, permitDir = filepath.Join(dir, "host", "taking"), filepath.Join(dir, "closed", "sub", "disks")
	if err := os.Mkdir(filepath.Join(dir, "closed"), 0o500); err != nil { // no name can be made in it
		t.Fatal(err)
	}
	notePlace = filepath.Join(dir, "host")
	if err := makePermitDir(0); err == nil || !strings.Contains(err.Error(), notePlace) || noted() {
		t.Errorf("without the notes' place: %v, note: %t; want an error that names it and no note", err, noted())
	}
	if err := os.Mkdir(notePlace, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := makePermitDir(0); err == nil || noted() {
		t.Errorf("the place cannot be made: %v, note: %t; want an error and no note", err, noted())
	}
	parent := filepath.Join(dir, "parent")
	permitDir = filepath.Join(parent, "disks")
	if err := os.Mkdir(parent, 0o300); err != nil { // a name can be made in it, and it cannot be opened to be synced
		t.Fatal(err)
	}
	defer os.Chmod(parent, 0o700)
	if err := makePermitDir(0); err == nil || !noted() {
		t.Errorf("the place is there and not safe: %v, note: %t; want an error and the note", err, noted())
	}
}

// A restore says all that its sender has read in the record, and that the old
// server is off. Nothing is read or filled in for it.
func TestStartCallWithARestore(t *testing.T) {
	const call = `{"volume":"` + volumeA + `","seen":0,"disk":"d1","name":"n1","args":[],`
	for _, c := range []struct {
		what, rest string
		good       bool
	}{
		{"a restore", `"restore":{"at":7,"history":2,"from":"d9/r1","fenced":"off"}}`, true},
		{"the first history", `"restore":{"at":7,"history":0,"from":"d9/r1","fenced":"off"}}`, true},
		{"no history", `"restore":{"at":7,"from":"d9/r1","fenced":"off"}}`, false},
		{"no generation", `"restore":{"history":2,"from":"d9/r1","fenced":"off"}}`, false},
		{"no old server", `"restore":{"at":7,"history":2,"fenced":"off"}}`, false},
		{"no word about it", `"restore":{"at":7,"history":2,"from":"d9/r1"}}`, false},
		{"links", `"restore":{"at":7,"history":2,"from":"d9/r1","fenced":"links"}}`, false},
		{"another word", `"restore":{"at":7,"history":2,"from":"d9/r1","fenced":"OFF"}}`, false},
		{"one more word", `"restore":{"at":7,"history":2,"from":"d9/r1","fenced":"off","id":"x"}}`, false},
		{"beside at", `"at":7,"restore":{"at":7,"history":2,"from":"d9/r1","fenced":"off"}}`, false},
		{"beside again", `"again":true,"restore":{"at":7,"history":2,"from":"d9/r1","fenced":"off"}}`, false},
		{"only a number", `"restore":7}`, false},
	} {
		var s startCall
		err := decode(strings.NewReader(call+c.rest), &s)
		if err == nil {
			err = s.bad()
		}
		if (err == nil) != c.good {
			t.Errorf("%s: %v; want taken %t", c.what, err, c.good)
		}
	}
	var again startCall
	err := decode(strings.NewReader(`{"volume":"`+volumeA+`","seen":3,"again":true,"restore":{"at":7,"history":2,"from":"d9/r1","fenced":"off"}}`), &again)
	if err == nil {
		err = again.bad()
	}
	if err == nil {
		t.Error("again with a restore is taken")
	}
}

func TestParseWish(t *testing.T) {
	good := newWish(7, wantRun, []string{"--named-volume", "n1"}, thisBoot)
	if w, err := parseWish(good.bytes()); err != nil || *w.N != 7 || w.arg("--named-volume") != "n1" || w.Boot != thisBoot {
		t.Errorf("%s: %+v, %v", good.bytes(), w, err)
	}
	for _, s := range []string{"", `{"n":7,"want":"run"}`, `{"want":"run","args":[]}`, `{"n":7,"want":"x","args":[]}`,
		`{"n":7,"want":"run","args":[],"new":1}`, `{"n":7,"want":"run","args":[]} {}`, `{"n":-1,"want":"run","args":[]}`} {
		if _, err := parseWish([]byte(s)); err == nil {
			t.Errorf("%q is taken as a wish", s)
		}
	}
}

// A value that looks like an argument is none, and the last of two counts, as
// for the volume's process.
func TestTheArgumentsOfAWish(t *testing.T) {
	w := wish{Args: []string{"--named-volume", "--status-addr", "--server-id", "--nvme-login", "--status-addr", "127.0.0.1:1",
		"--restart-note", "--attach-rights", "--chunk-capture-interval", "0", "--chunk-capture-interval", "5m", "--unsaved-limit"}}
	for name, want := range map[string]string{"--named-volume": "--status-addr", "--status-addr": "127.0.0.1:1",
		"--chunk-capture-interval": "5m", "--unsaved-limit": "", "--nvme-listen": ""} {
		if got := w.arg(name); got != want {
			t.Errorf("%s is %q, want %q", name, got, want)
		}
	}
	if w.on("--nvme-login") || !w.on("--attach-rights") || w.on("--space-back") {
		t.Errorf("login %t, rights %t, space back %t; want only the rights", w.on("--nvme-login"), w.on("--attach-rights"), w.on("--space-back"))
	}
}

// A wish that nobody could read again is not written, and the one before stays.
func TestAWishThatIsTooLongIsNotWritten(t *testing.T) {
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err := errors.Join(root.Mkdir(wishDir, 0o755), root.WriteFile(wishDir+"/"+volumeA+".json", []byte("before"), 0o600)); err != nil {
		t.Fatal(err)
	}
	seen, err := (&openDisk{root: root}).writeWish(volumeA, make([]byte, maxFile+1), os.Getegid())
	if seen || err == nil || !strings.Contains(err.Error(), "more than") {
		t.Errorf("seen: %t, %v; want it refused for its length", seen, err)
	}
	if b, err := root.ReadFile(wishDir + "/" + volumeA + ".json"); err != nil || string(b) != "before" {
		t.Errorf("the wish before is %q, %v", b, err)
	}
}

func TestPauseGrowsToAMinute(t *testing.T) {
	var p pause
	if !p.over() {
		t.Error("the first try waits")
	}
	for _, want := range []time.Duration{5, 10, 20, 40, 60, 60} {
		if p.failed(); p.last != want*time.Second || p.over() {
			t.Errorf("the pause is %s; want %d s", p.last, want)
		}
	}
}

// A volume from before has the disk's id alone for its holder. No id can look like
// a whole name, so the two are told apart by the name itself.
func TestAHoldersNameIsNoDisksID(t *testing.T) {
	const number = "0123456789abcdef0123456789abcdef"
	for _, id := range []string{"d1", "d1." + number[:16]} {
		if !diskIDForm.MatchString(id) {
			t.Errorf("%q is no disk's id", id)
		}
		name := diskFile{ID: id, Number: number}.holder()
		if name != id+":"+number[:16] || diskIDForm.MatchString(name) {
			t.Errorf("the holder's name on disk %q is %q; want one that is no disk's id", id, name)
		}
	}
}

// What the program sets itself comes first, so that a later argument with such a
// name could not stand for it, and the wish gives the same addresses back.
func TestAllArgs(t *testing.T) {
	n := &Node{setup: Setup{Filer: "f:1", ChunkPath: "/b", Listen: "10.0.0.1"}}
	addresses := []string{"10.0.0.1:20000", "127.0.0.1:20001", "127.0.0.1:20002", "127.0.0.1:20003"}
	disk := diskFile{ID: "d1", Number: "0123456789abcdef0123456789abcdef", Path: "/srv/d1"}
	w := newWish(1, wantRun, n.allArgs(disk, disk.holder(), "n1", 1<<30, addresses, []string{"--space-back"}), thisBoot)
	if !slices.Equal(w.addresses(), addresses) || w.arg("--server-id") != "d1:0123456789abcdef" || w.arg("--durable-root") != "/srv/d1/volumes" {
		t.Errorf("the arguments: %q", w.Args)
	}
	if !slices.Contains(w.Args, "--allow-external-nvme-bind") {
		t.Error("an address for other machines is not allowed to the process")
	}
	if slices.Contains(n.allArgs(diskFile{}, "", "n1", 1<<30, addresses[1:], nil), "--allow-external-nvme-bind") {
		t.Error("a loopback address needs no permission")
	}
}

// known makes a node whose disks are read by nobody: the test ends the readings.
func known(names ...string) *Node {
	n := &Node{disks: map[string]*disk{}, volumes: map[string]*volume{}, given: map[int]string{}, booked: map[string]booking{}, news: make(chan struct{})}
	n.setup.Listen, n.setup.Ports = "127.0.0.1", [2]int{21000, 65000}
	for _, name := range names {
		n.disks[name] = &disk{bad: nof("disk_not_known", "disk %s was not looked at yet", name), wake: make(chan struct{}, 1),
			ports: map[string][]int{}, written: map[string]uint64{}, sizes: map[string]uint64{}}
	}
	return n
}

func (n *Node) began(name string) *disk {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.disks[name].begun++
	return n.disks[name]
}

func (n *Node) enters(d *disk, ports map[string][]int, sizes map[string]uint64, unread, bad *no) bool {
	return n.enter(d, reading{ports: ports, sizes: sizes, unread: unread, bad: bad})
}

// A reading that began before a call wrote the first wish does not take that
// volume out again; the next one says what is there.
func TestAReadingOlderThanTheWish(t *testing.T) {
	n := known("d1")
	d := n.began("d1")
	n.wrote("d1", newWish(1, wantRun, []string{"--nvme-listen", "x:1"}, thisBoot), volumeA)
	n.enters(d, map[string][]int{}, nil, nil, nil)
	if on := n.disksOf(volumeA); !slices.Equal(on, []string{"d1"}) {
		t.Errorf("a reading from before the wish took the volume out: %q", on)
	}
	n.enters(n.began("d1"), nil, nil, nil, nof("disk_not_here", ""))
	if on := n.disksOf(volumeA); !slices.Equal(on, []string{"d1"}) {
		t.Errorf("the disk is not here and the volume is of no disk: %q", on)
	}
	n.enters(n.began("d1"), map[string][]int{}, nil, nil, nil)
	if on := n.disksOf(volumeA); on != nil {
		t.Errorf("the wish is gone and the volume is still on %q", on)
	}
}

// A call waits for a reading that began after it, of every disk, unless one shows
// the volume.
func TestACallWantsNewReadings(t *testing.T) {
	n := known("d1", "hangs")
	old := n.began("d1") // under way when the call comes
	n.began("hangs")
	want := map[string]uint64{"d1": 2, "hangs": 2}
	n.enters(old, map[string][]int{volumeA: nil}, nil, nil, nil)
	if found, _, silent, _ := n.answered(volumeA, want); found || silent == "" {
		t.Error("a reading from before the call counts")
	}
	n.enters(n.began("d1"), map[string][]int{}, nil, nil, nil)
	if found, _, silent, news := n.answered(volumeA, want); found || silent != "hangs" || news != n.news {
		t.Errorf("one disk has not answered: found %t, waits for %q", found, silent)
	}
	n.enters(n.began("d1"), map[string][]int{volumeA: nil}, nil, nil, nil)
	if found, bad, _, _ := n.answered(volumeA, want); !found || bad != nil {
		t.Errorf("the volume was seen and the call waits for another disk (%+v)", bad)
	}
}

func TestNewPortsNeedEveryDisk(t *testing.T) {
	n := known("d1", "d2")
	disks := []string{"d1", "d2"}
	n.enters(n.began("d1"), map[string][]int{volumeA: nil}, nil, nil, nil)
	for _, bad := range []*no{nof("disk_not_here", "d2 is away"), nof("wish_unknown", "a wish of d2")} {
		if bad.reason == "disk_not_here" {
			n.enters(n.began("d2"), nil, nil, nil, bad)
		} else {
			n.enters(n.began("d2"), map[string][]int{volumeA: nil}, nil, bad, nil)
		}
		if got, why := n.newAddresses("new", disks); why == nil || why.reason != bad.reason || !strings.Contains(why.detail, bad.detail) {
			t.Errorf("%s: %v, %+v", bad.reason, got, why)
		}
	}
	n.enters(n.began("d2"), map[string][]int{}, nil, nil, nil)
	first, bad := n.newAddresses("new", disks)
	if bad != nil {
		t.Fatal(bad)
	}
	n.takeBack("new")
	_, port, _ := net.SplitHostPort(first[0])
	p, _ := strconv.Atoi(port)
	n.enters(n.began("d2"), map[string][]int{volumeA: {p}}, nil, nil, nil)
	if again, bad := n.newAddresses("new", disks); bad != nil || slices.Contains(again, first[0]) {
		t.Errorf("a port of a volume on the second disk is given again: %v, %+v", again, bad)
	}
}

func TestListShowsADiskThatDoesNotAnswer(t *testing.T) {
	n := known("d1", "d2", "d3")
	for name, ago := range map[string]time.Duration{"d1": answerWaits + time.Second, "d2": answerWaits / 2} {
		n.disks[name].since = time.Now().Add(-ago)
	}
	for name, d := range n.disks {
		d.view = diskView{ID: name, State: "here"}
	}
	var states []string
	for _, d := range n.list().Disks {
		states = append(states, d.State)
	}
	if !slices.Equal(states, []string{"not known", "here", "here"}) {
		t.Errorf("list says %q", states)
	}
}

// A disk is here as soon as it was read, and its volumes are looked at after that. Until
// then list says of each that it is not known: one that is missing has no wish.
func TestListHasEveryWishOfADiskThatIsHere(t *testing.T) {
	const volumeB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	n := known("d1")
	n.enter(n.began("d1"), reading{view: diskView{ID: "d1", State: "here"}, ports: map[string][]int{volumeA: nil, volumeB: {21000}}})
	n.show(n.volume(volumeB), View{ID: volumeB, Disk: "d1", N: 2, State: stateServing})
	n.volume(volumeA) // a call waits for it
	l := n.list()
	if len(l.Disks) != 1 || l.Disks[0].State != "here" || len(l.Volumes) != 2 {
		t.Fatalf("%+v; want the disk here with both volumes", l)
	}
	for _, v := range l.Volumes {
		if v.Disk != "d1" || (v.ID == volumeA) != (v.State == stateNotKnown && v.N == 0) || (v.ID == volumeB) != (v.State == stateServing) {
			t.Errorf("%+v; want %s not known and %s as it was seen", v, volumeA, volumeB)
		}
	}
	n.show(n.volume(volumeA), View{ID: volumeA, Disk: "d1", N: 3, Want: wantGone, State: stateGone})
	if l := n.list(); len(l.Volumes) != 2 || l.Volumes[0].State == stateNotKnown || l.Volumes[1].State == stateNotKnown {
		t.Errorf("after the look: %+v; want each once, as it was seen", l.Volumes)
	}
}

// A disk hangs and the other one answers after the call has begun to wait: the
// volume is found at once, whichever disk the call would have waited for. If the
// volume is on neither, that is not known.
func TestAnyReadingWakesTheCall(t *testing.T) {
	for i := range 61 { // the order of the disks is another one each time
		has := i > 0
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			t.Parallel()
			n := known("good", "hangs")
			answer := make(chan *no, 1)
			go func() { answer <- n.askAll(volumeA, []string{"good", "hangs"}) }()
			<-n.disks["hangs"].wake
			<-n.disks["good"].wake
			n.began("hangs")
			ports := map[string][]int{}
			if has {
				ports[volumeA] = nil
			}
			time.AfterFunc(100*time.Millisecond, func() { n.enters(n.began("good"), ports, nil, nil, nil) }) // the call waits by then
			began := time.Now()
			bad := <-answer
			if has && (bad != nil || time.Since(began) > answerWaits/2) {
				t.Errorf("the good disk has the volume; the call got %+v after %s", bad, time.Since(began))
			}
			if !has && (time.Since(began) < answerWaits-time.Second || bad == nil || bad.reason != "disk_not_known" || !strings.Contains(bad.detail, "hangs")) {
				t.Errorf("one disk has not answered: %+v after %s; want disk_not_known with its name, after the whole wait", bad, time.Since(began))
			}
		})
	}
}
