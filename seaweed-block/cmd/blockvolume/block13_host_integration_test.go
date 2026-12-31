//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
)

// ONE PROGRAM PER SERVER STARTS ITS VOLUMES: `sw-block host`. A call takes a
// disk, starts a volume, stops it, or lists what is there. What is wanted of a
// volume is its wish: a file with a number, one higher at each change. A call
// names the number that its sender has seen. By itself the program only
// restarts what is wanted: it never claims, restores or makes a copy.
//
// What these tests take as given:
//
//	/etc/sw-block/host.json    the set-up of the program (hostSetup)
//	/run/sw-block/host.sock    its door: HTTP with JSON, for root only
//	  POST /take-disk {path, id, no_serial}
//	  POST /start     {volume, seen, disk, name, at, args} or {volume, seen, again}
//	  POST /start     {volume, seen, disk, name, args, restore}   block13_host_restore_integration_test.go
//	  POST /stop      {volume, seen}
//	  POST /attach, /save, /wake   block13_host_rights_integration_test.go
//	  GET  /list
//	  200: done; 202: at work; 400: not understood; 503: "not_known", the wish
//	  is seen and not known to be safe, and no number is told; 409: two kinds of
//	  no: "refused", nothing was changed; "down", the wish stands with its new
//	  number and the process has ended
//	/var/lib/sw-block/disks/<disk id>   the permit
//	<disk>/wish/<volume id>.json        the wish; "boot" is the boot that wrote it
//	sw-block-vol-<volume id>-<number>   the unit of one run
//
// Real units, real XFS, the real binaries, a real filer: root only, on a
// disposable host with systemd, SWBLOCK_DISK_MARK_ROW=1.

const (
	hostSetupFile = "/etc/sw-block/host.json"
	hostDoor      = "/run/sw-block/host.sock"
	permitPlace   = "/var/lib/sw-block/disks"
	notePlace     = "/run/sw-block/host"
	takingNote    = notePlace + "/taking"
	hostPorts     = 80 // a volume may need more than one

	startLimitOfHost = 60 * time.Second // a start that is older takes no place
)

type hostSetup struct {
	Format      int    `json:"format"`
	Server      string `json:"server"`
	User        string `json:"user"` // of the volumes' units
	Blockvolume string `json:"blockvolume"`
	Filer       string `json:"chunk_filer"`
	ChunkPath   string `json:"chunk_path"`
	Listen      string `json:"listen"`
	Ports       [2]int `json:"ports"`
	Reserve     uint64 `json:"reserve_bytes"` // 0: the disk of a test is small; block13_host_room_integration_test.go
}

type hostAnswer struct {
	Outcome      string   `json:"outcome"` // serving, stopped, taken, at_work, refused, down, not_known
	Reason       string   `json:"reason"`
	Detail       string   `json:"detail"`
	N            uint64   `json:"n"`
	Want         string   `json:"want"`
	Address      string   `json:"address"`
	Covered      string   `json:"covered"`
	Server       string   `json:"server"`   // take-disk: the server that the mark names
	Holder       string   `json:"holder"`   // take-disk: the holder's name of new volumes on it
	Volumes      []string `json:"volumes"`  // take-disk: the volumes found on the disk
	Right        string   `json:"right"`    // attach, save, wake, agentsync
	Position     *uint64  `json:"position"` // agentsync: of the saved state
	HostNQN      string   `json:"hostNQN"`  // attach, wake: what the host logs in with
	HostID       string   `json:"hostID"`
	DHCHAPSecret string   `json:"dhchapSecret"` // of a volume with a login
	Again        bool     `json:"again"`        // not_done: the same call may be sent again

	code int
	raw  string // the answer as it came
}

type hostVolume struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Disk    string `json:"disk"`
	N       uint64 `json:"n"`
	Want    string `json:"want"`
	State   string `json:"state"`  // serving, starting, stopping, stopped, down, not_known
	Reason  string `json:"reason"` // why it is down
	Unit    string `json:"unit"`
	Address string `json:"address"`
	Guard   bool   `json:"guard"`
	Hold    string `json:"hold"`  // the mark of its hold
	Right   string `json:"right"` // as last seen, if it serves with rights
	Door    string `json:"door"`
}

type hostList struct {
	Server string `json:"server"`
	Disks  []struct {
		ID, Path, State, Holder, Detail string
	} `json:"disks"`
	Volumes []hostVolume `json:"volumes"`

	raw []json.RawMessage // the volumes as they came
}

// hosted is a server with the program, one data disk, and the volume n1.
type hosted struct {
	w     *wished
	of    *testing.T // whose server it is: the program goes on from one part of this test to the next
	id    layout.VolumeID
	name  string
	disk  string // the disk's id
	tools string // the stand-ins for systemd-run and systemctl

	straces int
	setup   hostSetup
	runs    int
	m       *daemon
}

var hostedDisks int

// newHosted has an empty disk; take says whether it is taken.
func newHosted(t *testing.T, w *wished, take bool) *hosted {
	t.Helper()
	if _, err := os.Lstat(hostSetupFile); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("%s is there before the test (%v): this host is not disposable", hostSetupFile, err)
	}
	w.forUnits(t)
	if err := os.MkdirAll(notePlace, 0o700); err != nil { // the boot makes it
		t.Fatal(err)
	}
	hostedDisks++
	h := &hosted{w: w, of: t, id: w.p.id, name: "n1", disk: fmt.Sprintf("test-%d-%d", os.Getpid(), hostedDisks), tools: filepath.Join(t.TempDir(), "tools")}
	port := drawHandoffPorts(t, hostPorts)
	h.setup = hostSetup{Format: 1, Server: "s1", User: "daemon", Blockvolume: w.p.h.volume, Filer: w.p.env.cluster.filerGRPC,
		ChunkPath: w.p.env.chunkPath, Listen: testListenHost(), Ports: [2]int{port, port + hostPorts - 1}}
	h.write(t, hostSetupFile, h.setup)
	t.Cleanup(func() { h.remove(t, hostSetupFile) })
	t.Cleanup(func() { h.remove(t, takingNote) }) // as a reboot does
	t.Cleanup(func() { h.remove(t, h.permit()) })
	// The disk as it comes: a file system and nothing on it.
	for _, p := range []string{w.d.mark(), w.d.root(), filepath.Dir(w.file())} {
		if err := os.Remove(p); err != nil {
			t.Fatal(err)
		}
	}
	runTool(t, "chown", "root:root", w.d.at)
	h.standIns(t)
	h.start(t)
	if take {
		if a := h.call(t, "take-disk", map[string]any{"path": w.d.at, "id": h.disk, "no_serial": true}); a.Outcome != "taken" {
			t.Fatalf("take-disk of an empty disk: %+v", a)
		}
	}
	return h
}

func (h *hosted) permit() string { return filepath.Join(permitPlace, h.disk) }
func (h *hosted) file() string   { return filepath.Join(h.w.d.at, "wish", h.id.String()+".json") }

// beside is another new volume on the same server and disk. What the program
// itself is (m, runs) belongs to h: b is used while that does not change, or
// gets it by sees.
func (h *hosted) beside(t *testing.T, name string) *hosted {
	t.Helper()
	p := h.w.p
	out, errOut, code := p.h.run(t, "ops", "chunk", "named-create", "--chunk-filer", p.env.cluster.filerGRPC, "--chunk-path", p.env.chunkPath, "--name", name, "--size-bytes", "268435456")
	var created struct{ ID, Outcome string }
	if err := json.Unmarshal([]byte(out), &created); err != nil || code != 0 || created.Outcome != "CREATED" {
		t.Fatalf("named-create of %s: exit %d: %s %s", name, code, out, errOut)
	}
	id, err := layout.ParseVolumeID(created.ID)
	if err != nil {
		t.Fatal(err)
	}
	b := *h
	b.id, b.name = id, name
	t.Cleanup(func() { b.end(t) })
	return &b
}

func (h *hosted) sees(o *hosted) *hosted { h.m = o.m; return h }

// end stops what is left of the volume, after the program, and takes away its
// guard as a reboot does.
func (h *hosted) end(t *testing.T) {
	h.m.kill(t)
	for _, u := range unitsOf(t, h.id.String()) {
		_ = exec.Command("systemctl", "stop", u).Run()
	}
	h.remove(t, filepath.Join(guardPlace, h.id.String()))
}

// recordBytes is the volume's record as the store holds it.
func (h *hosted) recordBytes(t *testing.T) []byte {
	t.Helper()
	entry, err := layout.NamedRecordEntry(h.name)
	if err != nil {
		t.Fatal(err)
	}
	e, err := h.w.p.client.LookupEntry(context.Background(), path.Join(h.w.p.env.chunkPath, layout.NamedRecordDir), entry)
	if err != nil {
		t.Fatal(err)
	}
	return append(append([]byte(nil), e.Content...), e.Extended["swb.layout.gen"]...)
}

func (h *hosted) record(t *testing.T) layout.Head {
	t.Helper()
	_, rec, err := h.w.p.cat.OpenNamed(context.Background(), h.name)
	if err != nil {
		t.Fatalf("the record of %s: %v", h.name, err)
	}
	return rec
}

func (h *hosted) write(t *testing.T, path string, v any) {
	t.Helper()
	b, err := json.Marshal(v)
	if err == nil {
		err = os.MkdirAll(filepath.Dir(path), 0o755)
	}
	if err == nil {
		err = os.WriteFile(path, b, 0o600)
	}
	if err != nil {
		t.Fatal(err)
	}
}

func (h *hosted) remove(t *testing.T, path string) {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Error(err)
	}
}

// standIns lie first in the PATH of the program that this test starts, and
// nowhere else. Each notes its call and runs the real tool. The first call that
// matches the pattern in `hold` waits until `held` is taken away, and is dropped
// if there is a file `drop` then; while there is `hold-all` every start waits and
// is counted by a file `all-...`; the first one that matches `hold-after` waits
// when the real tool has ended, whose exit code is in `status` and whose errors
// are in `said`, with the call itself in `asked`: the program that asked may be
// gone. They show the
// order of the calls and nothing about what the units do.
func (h *hosted) standIns(t *testing.T) {
	t.Helper()
	if err := os.Mkdir(h.tools, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"systemd-run", "systemctl"} {
		real, err := exec.LookPath(name)
		if err != nil {
			t.Fatal(err)
		}
		script := fmt.Sprintf(`#!/bin/sh
cd %q || exit 99
call="%s $*"
printf '%%s\n' "$call" >> calls
is() { [ -e "$1" ] && printf '%%s' "$call" | grep -qE -f "$1" && mv "$1" "$1.met" 2>/dev/null; }
if [ -e hold-all ] && [ "${call#systemd-run }" != "$call" ]; then : > "all-$$"; while [ -e hold-all ]; do sleep 0.05; done; fi
wait_here() { : > held; while [ -e held ]; do sleep 0.05; done; }
if is hold; then wait_here; if [ -e drop ]; then rm drop; exit 1; fi; fi
if is hold-after; then %s "$@" 2> said; e=$?; echo $e > status; cat said >&2; printf '%%s' "$call" > asked; wait_here; exit $e; fi
exec %s "$@"
`, h.tools, name, real, real)
		if err := os.WriteFile(filepath.Join(h.tools, name), []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { // nothing waits for ever
		h.remove(t, filepath.Join(h.tools, "held"))
		h.remove(t, filepath.Join(h.tools, "hold-all"))
	})
}

// at arms one of the stand-ins' rules.
func (h *hosted) at(t *testing.T, rule, pattern string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(h.tools, rule), []byte(pattern+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
}

func (h *hosted) waitHeld(t *testing.T) {
	t.Helper()
	poll(t, 60*time.Second, "the call that the test holds never came; the calls: "+h.calls(t), func() bool {
		_, err := os.Lstat(filepath.Join(h.tools, "held"))
		return err == nil
	})
}

func (h *hosted) letGo(t *testing.T) {
	t.Helper()
	if err := os.Remove(filepath.Join(h.tools, "held")); err != nil {
		t.Fatal(err)
	}
}

// dropped kills the program while the test holds its call, which then never
// comes to the real tool.
func (h *hosted) dropped(t *testing.T) {
	t.Helper()
	h.at(t, "drop", "")
	h.m.kill(t)
	h.letGo(t)
}

// toolEnded is the exit code of the real tool behind `hold-after`.
func (h *hosted) toolEnded(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(h.tools, "status"))
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(b))
}

func (h *hosted) calls(t *testing.T) string {
	b, err := os.ReadFile(filepath.Join(h.tools, "calls"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	return string(b)
}

// start starts the program and waits until its door answers.
func (h *hosted) start(t *testing.T) {
	t.Helper()
	h.begin(t, "env", "PATH="+h.tools+":"+os.Getenv("PATH"), h.w.p.h.cli, "host")
	h.opened(t)
}

// startInjected is start with strace there before the program's first kernel
// call: a shell waits until it is, and then becomes the program.
func (h *hosted) startInjected(t *testing.T, calls, what, only string) (tracer *daemon) {
	t.Helper()
	h.startUnder(t, func() { tracer = h.inject(t, calls, what, only) })
	return tracer
}

func (h *hosted) startUnder(t *testing.T, trace func()) {
	t.Helper()
	h.beginUnder(t, trace)
	h.opened(t)
}

// beginUnder is the same for a program that may die before its door is open.
func (h *hosted) beginUnder(t *testing.T, trace func()) {
	t.Helper()
	gate := filepath.Join(h.tools, "gate")
	h.at(t, "gate", "")
	h.begin(t, "sh", "-c", `while [ -e "$0" ]; do sleep 0.05; done; exec env "PATH=$1" "$2" host`, gate, h.tools+":"+os.Getenv("PATH"), h.w.p.h.cli)
	trace()
	h.remove(t, gate)
}

func (h *hosted) begin(t *testing.T, binary string, args ...string) {
	t.Helper()
	h.runs++
	h.m = h.w.p.h.start(h.of, fmt.Sprintf("host-%d", h.runs), binary, args...)
	h.of.Cleanup(func() { h.end(h.of) })
}

func (h *hosted) opened(t *testing.T) {
	t.Helper()
	poll(t, 30*time.Second, "the program's door never opened", func() bool {
		select {
		case <-h.m.done:
			t.Fatalf("`sw-block host` ended (%v); its log ends:\n%s", h.m.err, h.m.tail(20))
		default:
		}
		_, err := h.list()
		return err == nil
	})
}

// killed kills the program and starts it again.
func (h *hosted) killed(t *testing.T) {
	t.Helper()
	h.m.kill(t)
	h.start(t)
}

func atDoor(timeout time.Duration) *http.Client {
	return &http.Client{Timeout: timeout, Transport: &http.Transport{DisableKeepAlives: true,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", hostDoor)
		}}}
}

func (h *hosted) list() (hostList, error) {
	var l hostList
	resp, err := atDoor(20 * time.Second).Get("http://host/list")
	if err != nil {
		return l, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return l, fmt.Errorf("list: %s", resp.Status)
	}
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return l, err
	}
	var raw struct{ Volumes []json.RawMessage }
	err = errors.Join(json.Unmarshal(b, &l), json.Unmarshal(b, &raw))
	l.raw = raw.Volumes
	return l, err
}

func (h *hosted) tryCall(name string, args map[string]any) (hostAnswer, error) {
	var a hostAnswer
	b, err := json.Marshal(args)
	if err != nil {
		return a, err
	}
	resp, err := atDoor(3*time.Minute).Post("http://host/"+name, "application/json", bytes.NewReader(b))
	if err != nil {
		return a, err
	}
	defer resp.Body.Close()
	b, err = io.ReadAll(resp.Body)
	if err == nil {
		err = json.Unmarshal(b, &a)
	}
	a.code, a.raw = resp.StatusCode, string(b)
	return a, err
}

func (h *hosted) call(t *testing.T, name string, args map[string]any) hostAnswer {
	t.Helper()
	a, err := h.tryCall(name, args)
	if err != nil {
		t.Fatalf("%s %v: %v; the program's log ends:\n%s", name, args, err, h.m.tail(20))
	}
	want := map[string]int{"serving": 200, "stopped": 200, "taken": 200, "at_work": 202, "refused": 409, "down": 409, "not_known": 503,
		"attached": 200, "saved": 200, "woken": 200, "in_store": 200, "released": 200, "dropped": 200, "removed": 200, "not_done": 409}[a.Outcome]
	if a.code != want || (want > 400 && (a.Reason == "" || a.Detail == "")) {
		t.Errorf("%s: %+v has status %d; want an outcome that fits it, and a reason and a detail if it is a no", name, a, a.code)
	}
	return a
}

// theirs are the arguments that the platform gives.
var theirs = []string{"--chunk-snapshot-schedule", "off", "--chunk-control-endpoint", "--nvme-subsysnqn", plannedHandoffNQN}

func (h *hosted) first(seen uint64) map[string]any {
	return map[string]any{"volume": h.id.String(), "seen": seen, "disk": h.disk, "name": h.name, "at": 1, "args": theirs}
}

func (h *hosted) again(seen uint64) map[string]any {
	return map[string]any{"volume": h.id.String(), "seen": seen, "again": true}
}

func (h *hosted) seen(n uint64) map[string]any {
	return map[string]any{"volume": h.id.String(), "seen": n}
}

// wishOf reads the wish from the disk, as a start would.
func (h *hosted) wishOf(t *testing.T) (n uint64, want string) {
	t.Helper()
	b, err := os.ReadFile(h.file())
	if errors.Is(err, os.ErrNotExist) {
		return 0, ""
	}
	var v struct {
		N    uint64
		Want string
	}
	if err == nil {
		err = json.Unmarshal(b, &v)
	}
	if err != nil {
		t.Fatal(err)
	}
	return v.N, v.Want
}

func (h *hosted) requireWish(t *testing.T, n uint64, want string) {
	t.Helper()
	if gotN, got := h.wishOf(t); gotN != n || got != want {
		t.Errorf("the wish on the disk has number %d and wants %q; want %d and %q", gotN, got, n, want)
	}
}

func (h *hosted) volume(t *testing.T) hostVolume {
	t.Helper()
	l, err := h.list()
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range l.Volumes {
		if v.ID == h.id.String() {
			return v
		}
	}
	return hostVolume{}
}

// present is what list says when the program has made the volume's wish safe,
// which it does in its own time after its start.
func (h *hosted) present(t *testing.T) hostVolume {
	t.Helper()
	var v hostVolume
	poll(t, 60*time.Second, "list never tells the volume's number", func() bool {
		v = h.volume(t)
		return v.ID != "" && v.State != "not_known"
	})
	return v
}

func unitName(id string, n uint64) string { return fmt.Sprintf("sw-block-vol-%s-%d.service", id, n) }

// unitsOf asks systemd itself which units of the volume are there.
func unitsOf(t *testing.T, id string) []string {
	t.Helper()
	var units []string
	for _, l := range strings.Split(runTool(t, "systemctl", "list-units", "--all", "--plain", "--no-legend", "sw-block-vol-"+id+"-*"), "\n") {
		if f := strings.Fields(l); len(f) > 0 {
			units = append(units, f[0])
		}
	}
	return units
}

// aRun is one run of a unit, as systemd and the kernel know it.
type aRun struct {
	unit, invocation string
	pid              int
}

func runOfUnit(t *testing.T, unit string) (aRun, bool) {
	t.Helper()
	facts := map[string]string{}
	for _, l := range strings.Split(runTool(t, "systemctl", "show", "-p", "MainPID,InvocationID", unit), "\n") {
		k, v, _ := strings.Cut(l, "=")
		facts[k] = v
	}
	pid, err := strconv.Atoi(facts["MainPID"])
	if err != nil {
		t.Fatalf("%s has the main process %q", unit, facts["MainPID"])
	}
	return aRun{unit, facts["InvocationID"], pid}, pid > 0 && facts["InvocationID"] != ""
}

func (h *hosted) running(t *testing.T, n uint64) aRun {
	t.Helper()
	r, ok := runOfUnit(t, unitName(h.id.String(), n))
	if !ok {
		t.Fatalf("no process runs for number %d; the units: %v; the program's log ends:\n%s", n, unitsOf(t, h.id.String()), h.m.tail(20))
	}
	return r
}

// watched holds r's process by a descriptor: a number that is used again does
// not stand for it.
func watched(t *testing.T, r aRun) (gone func() bool) {
	t.Helper()
	fd, err := unix.PidfdOpen(r.pid, 0)
	if err != nil {
		t.Fatalf("the process of %s: %v", r.unit, err)
	}
	t.Cleanup(func() { _ = unix.Close(fd) })
	return func() bool {
		n, err := unix.Poll([]unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}, 0)
		return err == nil && n == 1
	}
}

func (h *hosted) requireSameRun(t *testing.T, was aRun) {
	t.Helper()
	if now, _ := runOfUnit(t, was.unit); now != was {
		t.Errorf("the run of %s is another one now: %+v, was %+v", was.unit, now, was)
	}
}

// requireNothing: no unit, no process that answers, and no process of the
// volume that holds its lock on this host.
func (h *hosted) requireNothing(t *testing.T, address, when string) {
	t.Helper()
	for _, u := range unitsOf(t, h.id.String()) {
		if r, ok := runOfUnit(t, u); ok {
			t.Errorf("%s: %+v runs", when, r)
		}
	}
	if address != "" {
		if c, err := dialNVMeErr(address, plannedHandoffNQN); err == nil {
			c.close()
			t.Errorf("%s: the volume SERVES at %s", when, address)
		}
	}
	f, err := os.Open(filepath.Join(durable.HostVolumeLockDir, h.name+".lock"))
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	// Only the program itself may have it, while it looks at the stopped volume's copy.
	began, looks := time.Now(), 0
	poll(t, 30*time.Second, when+": the volume's lock is not free", func() bool {
		free := func() bool { return unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB) == nil }
		if free() {
			return true
		}
		by := lockedBy(t, f)
		if by == 0 && free() { // given back between the two looks
			return true
		}
		if by == 0 {
			t.Fatalf("%s: the volume's lock is held and /proc/locks does not say by whom", when)
		}
		if by != h.m.proc.Pid {
			t.Fatalf("%s: process %d holds the volume's lock; the program is %d", when, by, h.m.proc.Pid)
		}
		looks++
		return false
	})
	if looks > 0 {
		t.Logf("%s: the program (%d) had the volume's lock for %s more", when, h.m.proc.Pid, time.Since(began).Round(time.Millisecond))
	}
}

// lockedBy is the process that holds the lock of f, 0 if none is found.
func lockedBy(t *testing.T, f *os.File) int {
	t.Helper()
	var st unix.Stat_t
	b, err := os.ReadFile("/proc/locks")
	if err = errors.Join(err, unix.Fstat(int(f.Fd()), &st)); err != nil {
		t.Fatal(err)
	}
	file := fmt.Sprintf("%02x:%02x:%d", unix.Major(uint64(st.Dev)), unix.Minor(uint64(st.Dev)), st.Ino)
	for _, l := range strings.Split(string(b), "\n") {
		w := strings.Fields(l) // 1: FLOCK ADVISORY WRITE <pid> <device>:<inode> 0 EOF
		if len(w) >= 6 && w[1] == "FLOCK" && w[5] == file {
			pid, _ := strconv.Atoi(w[4])
			return pid
		}
	}
	return 0
}

func (h *hosted) requireServes(t *testing.T, a hostAnswer, n uint64) aRun {
	t.Helper()
	if a.Outcome != "serving" || a.N != n || a.Want != "run" || a.Address == "" {
		t.Fatalf("the start is answered with %+v; want serving, number %d, with its address; the program's log ends:\n%s", a, n, h.m.tail(20))
	}
	h.requireWish(t, n, "run")
	c, err := dialNVMeErr(a.Address, plannedHandoffNQN)
	if err != nil {
		t.Fatalf("the start is answered as serving, but %s does not: %v", a.Address, err)
	}
	c.close()
	return h.running(t, n)
}

func (h *hosted) requireStopped(t *testing.T, a hostAnswer, n uint64, address string) {
	t.Helper()
	if a.Outcome != "stopped" || a.N != n || a.Want != "stopped" {
		t.Fatalf("the stop is answered with %+v; want stopped, number %d", a, n)
	}
	says := map[string]string{"yes": "saved everything", "not known": "is not known"}[a.Covered]
	if says == "" || !strings.Contains(a.Detail, says) || !strings.Contains(a.Detail, "read the volume's record before") {
		t.Errorf("the stop does not say what is in the store and that the record is to be read before anybody goes on: %+v", a)
	}
	// The copy of a detached volume goes by itself right after the answer, and then the
	// wish says so with the next number.
	now, want := h.wishOf(t)
	gone := now == n+1 && want == "gone" && h.record(t).State == layout.StateDetached
	if !gone && (now != n || want != "stopped") {
		t.Errorf("the wish on the disk has number %d and wants %q; want %d and stopped, or the next one and gone after a detach", now, want, n)
	}
	h.requireNothing(t, address, "after the answered stop")
}

// requireRefused: a call that is refused shows what is there and changes
// nothing: not the wish, no unit, no process, not the record.
func (h *hosted) requireRefused(t *testing.T, name string, args map[string]any, reason string) hostAnswer {
	t.Helper()
	n, want := h.wishOf(t)
	record, units, calls := h.recordBytes(t), unitsOf(t, h.id.String()), h.starts(t)
	a := h.call(t, name, args)
	if a.Outcome != "refused" || a.Reason != reason || a.N != n || a.Want != want {
		t.Errorf("%s %v is answered with %+v; want refused as %s, with number %d and %q", name, args, a, reason, n, want)
	}
	h.requireWish(t, n, want)
	if now := unitsOf(t, h.id.String()); !slices.Equal(now, units) || h.starts(t) != calls {
		t.Errorf("the refused %s changed the units from %v to %v, or started or stopped one: %s", name, units, now, h.calls(t))
	}
	if !bytes.Equal(h.recordBytes(t), record) {
		t.Errorf("the refused %s changed the record", name)
	}
	return a
}

var startOrStop = regexp.MustCompile(`(?m)^(systemd-run |systemctl (.* )?(stop|kill|start|restart) )`)

// starts is the number of calls that started or stopped a unit.
func (h *hosted) starts(t *testing.T) int { return len(startOrStop.FindAllString(h.calls(t), -1)) }

func startOf(id layout.VolumeID, n uint64) string {
	return fmt.Sprintf(`^systemd-run .*sw-block-vol-%s-%d(\.service)?( |$)`, id, n)
}

func stopOf(id layout.VolumeID, n uint64) string {
	return fmt.Sprintf(`^systemctl (.* )?stop .*sw-block-vol-%s-%d(\.service)?( |$)`, id, n)
}

// later makes a call that the test does not wait for.
func (h *hosted) later(name string, args map[string]any) chan hostAnswer {
	c := make(chan hostAnswer, 1)
	go func() {
		a, err := h.tryCall(name, args)
		if err != nil {
			a.Detail = err.Error()
		}
		c <- a
	}()
	return c
}

func answered(t *testing.T, c chan hostAnswer, timeout time.Duration, what string) hostAnswer {
	t.Helper()
	select {
	case a := <-c:
		return a
	case <-time.After(timeout):
		t.Fatalf("%s: no answer in %s", what, timeout)
		return hostAnswer{}
	}
}

// A call does something once. The same words a second time name an old
// number, and so does a call that was under way while a newer one was done.
func TestBlock13Host_ACallThatComesTwiceOrLateChangesNothing(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	a := h.call(t, "start", h.first(0))
	run := h.requireServes(t, a, 1)
	h.requireRefused(t, "start", h.first(0), "another_number")
	h.requireRefused(t, "stop", h.seen(0), "another_number")
	h.requireSameRun(t, run)

	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a.Address)
	h.requireRefused(t, "stop", h.seen(1), "another_number")
	h.requireRefused(t, "start", h.again(1), "another_number") // would serve again if it were heard
	h.requireNothing(t, a.Address, "after the late start")

	// With the present number, and what is wanted already: the same answer, no
	// new number.
	h.requireStopped(t, h.call(t, "stop", h.seen(2)), 2, a.Address)
	b := h.call(t, "start", h.again(2))
	run = h.requireServes(t, b, 3)
	if b.Address != a.Address {
		t.Errorf("the volume serves at %s; want its first address %s", b.Address, a.Address)
	}
	h.requireRefused(t, "stop", h.seen(1), "another_number")
	if c := h.call(t, "start", h.again(3)); c.N != 3 {
		t.Errorf("a start of a volume that serves, with the present number: %+v; want number 3", c)
	}
	h.requireSameRun(t, run)
	h.requireRefused(t, "stop", h.seen(9), "another_number") // nobody has seen that one
}

// exitOf reads the record of the volume's last exit from the disk.
type exitOfRun struct {
	Code   int
	Reason string
	Facts  exitRun
}

func (h *hosted) exitOf(t *testing.T) (last exitOfRun, ok bool) {
	t.Helper()
	b, err := os.ReadFile(h.exitFile())
	return last, err == nil && json.Unmarshal(b, &last) == nil
}

// The start of number 1 is carried out only after an answered stop. The
// program died while it was on its way, so nobody can take it back. The late
// process runs for real: it reads the wish, ends and has opened nothing.
func TestBlock13Host_ALateStartOpensNothing(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	h.at(t, "hold", startOf(h.id, 1))
	_ = h.later("start", h.first(0))
	h.waitHeld(t)
	h.requireWish(t, 1, "run")
	began := time.Now()
	v := h.volume(t)
	if v.N != 1 || v.State != "starting" || time.Since(began) > 5*time.Second {
		t.Errorf("list while a start is at work, after %s: %+v; want an answer at once, number 1, starting", time.Since(began), v)
	}
	record := h.recordBytes(t)
	h.killed(t) // its loop's own start of number 1 ends: the record is Detached
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, "")
	before := h.w.files(t)

	h.letGo(t)
	var last exitOfRun
	poll(t, 60*time.Second, "no exit record says wish_changed: the late start did not run, and the test shows nothing", func() bool {
		if c, err := dialNVMeErr(v.Address, plannedHandoffNQN); err == nil {
			c.close()
			t.Fatalf("the late start of number 1 SERVES at %s after an answered stop", v.Address)
		}
		last, _ = h.exitOf(t)
		return last.Reason == "wish_changed"
	})
	if last.Code != 78 || last.Facts.InvocationID == "" {
		t.Errorf("the late start ended with %+v; want 78, in a unit", last)
	}
	poll(t, 30*time.Second, "the late start's unit stays", func() bool { return len(unitsOf(t, h.id.String())) == 0 })
	h.requireNothing(t, "", "after the late start")
	h.requireWish(t, 2, "stopped")
	h.requireGuard(t, false, "after the late start")
	if now := h.w.files(t); !slices.Equal(now, before) || !bytes.Equal(h.recordBytes(t), record) {
		t.Errorf("the late start made files (%v, were %v) or changed the record", now, before)
	}
}

func (h *hosted) requireGuard(t *testing.T, want bool, when string) {
	t.Helper()
	_, err := os.Lstat(filepath.Join(guardPlace, h.id.String()))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if (err == nil) != want {
		t.Errorf("%s: %s has a guard: %t; want %t", when, h.name, err == nil, want)
	}
}

// The stop of number 1 is carried out only when number 3 serves already. It
// names the unit of number 1 and so reaches nobody.
func TestBlock13Host_ALateStopDoesNotReachANewerRun(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	a := h.call(t, "start", h.first(0))
	h.requireServes(t, a, 1)
	h.at(t, "hold", stopOf(h.id, 1))
	_ = h.later("stop", h.seen(1))
	h.waitHeld(t)
	h.requireWish(t, 2, "stopped")
	h.killed(t) // the new one stops number 1 by a call of its own
	run := h.requireServes(t, h.call(t, "start", h.again(2)), 3)
	gone := watched(t, run)

	h.at(t, "hold-after", stopOf(h.id, 1)) // the call that is held comes here next
	if _, err := os.Lstat(filepath.Join(h.tools, "asked")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the stop of number 1 was carried out before number 3 served (error: %v): the test shows nothing", err)
	}
	h.letGo(t)
	h.waitHeld(t) // systemd's own tool has run and ended
	said, err := os.ReadFile(filepath.Join(h.tools, "said"))
	if err != nil {
		t.Fatal(err)
	}
	asked, err := os.ReadFile(filepath.Join(h.tools, "asked"))
	if err != nil {
		t.Fatal(err)
	}
	code := h.toolEnded(t)
	t.Logf("%q came after number 3 served; it ended with %s and said %q", asked, code, said)
	h.letGo(t)
	if want := "systemctl stop " + unitName(h.id.String(), 1); string(asked) != want {
		t.Errorf("the late stop is %q; want %q", asked, want)
	}
	if code != "5" || !strings.Contains(string(said), unitName(h.id.String(), 1)+" not loaded") {
		t.Errorf("the late stop ended with %s and said %q; want 5 and that the unit of number 1 is not there", code, said)
	}
	if gone() {
		t.Error("the late stop of number 1 ended the process of number 3")
	}
	h.requireSameRun(t, run)
	c, err := dialNVMeErr(a.Address, plannedHandoffNQN)
	if err != nil {
		t.Fatalf("after the late stop of number 1 the volume does not serve: %v", err)
	}
	c.close()
}

// The process has read the wish twice, found that it says "run" for its own
// number, and has left its guard; it is frozen there, before it opens its store.
// No stop is answered as done while that process is there.
func TestBlock13Host_AStopIsAnsweredAfterTheProcessEnded(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	h.requireServes(t, h.call(t, "start", h.first(0)), 1)
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, "")
	files := h.w.files(t)
	type held struct {
		run    aRun
		freeze string
		err    error
	}
	at := make(chan held, 1)
	stop := h.w.atOpen(t, guardPlace, func(int) error {
		r, ok := runOfUnit(t, unitName(h.id.String(), 3))
		if !ok || r.pid != h.w.opener {
			return nil
		}
		b, err := os.ReadFile(fmt.Sprintf("/proc/%d/cgroup", r.pid))
		// In a group of its own below the unit's: systemd thaws the unit's when it stops it.
		group := "/sys/fs/cgroup" + strings.TrimPrefix(strings.TrimSpace(string(b)), "0::") + "/held"
		freeze := group + "/cgroup.freeze"
		if err == nil {
			err = os.Mkdir(group, 0o755)
		}
		if err == nil {
			err = os.WriteFile(group+"/cgroup.procs", []byte(strconv.Itoa(r.pid)), 0o644)
		}
		if err == nil {
			err = os.WriteFile(freeze, []byte("1"), 0o644)
		}
		select {
		case at <- held{r, freeze, err}:
		default:
		}
		return err
	})
	_ = h.later("start", h.again(2))
	var p held
	select {
	case p = <-at:
	case <-time.After(90 * time.Second):
		t.Fatal("the process of number 3 never came to its guard")
	}
	stop()
	if p.err != nil {
		t.Fatal(p.err)
	}
	frozen := func() bool {
		b, _ := os.ReadFile(filepath.Join(filepath.Dir(p.freeze), "cgroup.events"))
		return strings.Contains(string(b), "frozen 1") && strings.Contains(string(b), "populated 1")
	}
	poll(t, 30*time.Second, "the process was not frozen", frozen)
	thaw := func() { _ = os.WriteFile(p.freeze, []byte("0"), 0o644) }
	t.Cleanup(thaw)
	gone := watched(t, p.run)
	h.requireGuard(t, true, "while the process is frozen") // so it has read and accepted the wish
	h.requireWish(t, 3, "run")
	if now := h.w.files(t); !slices.Equal(now, files) {
		t.Fatalf("the process has made files already (%v, were %v): it is frozen too late", now, files)
	}
	h.killed(t) // the start's call had the volume; the stop comes to a new program

	c := h.later("stop", h.seen(3))
	poll(t, 60*time.Second, "the stop wrote no wish", func() bool { n, want := h.wishOf(t); return n == 4 && want == "stopped" })
	var early *hostAnswer
	select {
	case a := <-c:
		early = &a
	case <-time.After(5 * time.Second):
	}
	if gone() || !frozen() {
		t.Fatal("the frozen process is gone, or goes on, before the test let it go: the test shows nothing")
	}
	if early != nil && (early.Outcome != "at_work" || early.N != 4) {
		t.Errorf("the stop is answered with %+v while the process is there; want no answer, or at_work", *early)
	}
	thaw()
	var a hostAnswer
	if early == nil {
		a = answered(t, c, 2*time.Minute, "the stop after the process could go on")
	}
	if early != nil || a.Outcome == "at_work" {
		a = h.call(t, "stop", h.seen(4)) // the present number brings it to its end
	}
	if !gone() {
		t.Error("the stop is answered as done and the process is there")
	}
	h.requireStopped(t, a, 4, "")
}

// inject lets strace act at the program's next one of these kernel calls: kill it
// before the call does anything, or answer the call with an error. only names the
// call by a path ("": any); strace counts for each thread by itself, so a number
// would not tell the calls apart.
func (h *hosted) inject(t *testing.T, calls, what, only string) (tracer *daemon) {
	t.Helper()
	return h.injectIn(t, h.m.proc.Pid, calls, what, only) // env has become the program itself
}

func (h *hosted) injectIn(t *testing.T, pid int, calls, what, only string) (tracer *daemon) {
	t.Helper()
	args := []string{"-f", "-y", "-s", "300", "-p", strconv.Itoa(pid), "-e", "trace=" + calls, "-e", "inject=" + calls + ":" + what}
	if only != "" {
		args = append(args, "-P", only)
	}
	h.straces++
	tracer = h.w.p.h.start(t, fmt.Sprintf("strace-%d", h.straces), "strace", args...)
	h.traced(t, pid, tracer)
	return tracer
}

// killedIn waits until the program was killed, by the signal and in the call
// that pattern describes: the last one that strace saw.
func (h *hosted) killedIn(t *testing.T, tracer *daemon, pattern string) {
	t.Helper()
	var exit *exec.ExitError
	if err := h.m.wait(60 * time.Second); !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatalf("the program was not killed in %s: %v; it called: %s", pattern, err, h.calls(t))
	}
	if err := tracer.wait(10 * time.Second); err != nil && tracer.line("+++ killed by SIGKILL +++") == "" {
		t.Fatalf("strace did not see the end: %v: %s", err, tracer.tail(5))
	}
	b, err := os.ReadFile(tracer.log)
	if err != nil {
		t.Fatal(err)
	}
	calls := regexp.MustCompile(`(?m)^.*(?:fsync|fdatasync|rename\w*|link\w*)\(.*$`).FindAllString(string(b), -1)
	if len(calls) != 1 || !regexp.MustCompile(pattern).MatchString(calls[0]) {
		t.Fatalf("strace saw the calls %q; want one, %s, in which the program was killed", calls, pattern)
	}
}

// traced waits until every thread of the program has the tracer.
func (h *hosted) traced(t *testing.T, pid int, tracer *daemon) {
	t.Helper()
	poll(t, 30*time.Second, "strace does not follow the program", func() bool {
		select {
		case <-tracer.done:
			t.Fatalf("strace ended: %v: %s", tracer.err, tracer.tail(5))
		default:
		}
		return followed(pid)
	})
}

// followed: every thread of the process has a tracer.
func followed(pid int) bool {
	threads, err := filepath.Glob(fmt.Sprintf("/proc/%d/task/*/status", pid))
	if err != nil || len(threads) == 0 {
		return false
	}
	for _, f := range threads {
		if b, _ := os.ReadFile(f); strings.Contains(string(b), "\nTracerPid:\t0\n") {
			return false
		}
	}
	return true
}

// syncOf and nameOf describe the kernel calls that write a wish.
func (h *hosted) syncOf() string {
	return `f(data)?sync\(\d+<` + regexp.QuoteMeta(filepath.Dir(h.file())) + `/[^>/]+>`
}
func (h *hosted) syncOfDir() string {
	return `f(data)?sync\(\d+<` + regexp.QuoteMeta(filepath.Dir(h.file())) + `>`
}
func (h *hosted) nameOf() string {
	return `rename\w*\(.*` + regexp.QuoteMeta(filepath.Base(h.file())) + `"[^"]*$`
}

const (
	syncs   = "fsync,fdatasync"
	renames = "rename,renameat,renameat2"
)

// The program dies at each step of a start and of a stop, and is started
// again. The step is seen before that: the wish on the disk, and the unit and
// its process as systemd and the kernel know them. Then the platform reads what
// is there and calls again with the present number. Another volume serves
// through all of it.
func TestBlock13Host_KilledAtEachStep(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	other := h.beside(t, "n2")
	otherAt := other.call(t, "start", other.first(0))
	otherRun := other.requireServes(t, otherAt, 1)
	address := h.call(t, "start", h.first(0)).Address
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, address)
	n := uint64(2)

	type step struct {
		name    string
		written bool // the new wish is on the disk
		// cut calls, sees the step, and kills the program there.
		cut func(t *testing.T, call func(), want, unit string, gone func() bool)
	}
	inCall := func(calls, only, pattern string) func(*testing.T, func(), string, string, func() bool) {
		return func(t *testing.T, call func(), _, _ string, gone func() bool) {
			tracer := h.inject(t, calls, "signal=KILL:when=1", only)
			call()
			h.killedIn(t, tracer, pattern)
			if gone != nil && gone() {
				t.Error("the process was stopped before the new wish was safe")
			}
		}
	}
	for _, s := range []step{
		{"before-the-new-wish-is-synced", false, inCall(syncs, "", h.syncOf())},
		{"before-the-new-wish-has-its-name", false, inCall(renames, "", h.nameOf())},
		{"before-the-directory-is-synced", true, inCall(syncs, filepath.Dir(h.file()), h.syncOfDir())},
		{"before-the-unit-is-told", true, func(t *testing.T, call func(), want, unit string, gone func() bool) {
			h.at(t, "hold", unit)
			call()
			h.waitHeld(t)
			h.requireWish(t, n+1, want)
			if want == "run" {
				if r, ok := runOfUnit(t, unitName(h.id.String(), n+1)); ok {
					t.Errorf("%+v runs before the unit was told", r)
				}
			} else if gone() {
				t.Error("the process is gone before its unit was told")
			}
			h.dropped(t)
		}},
		{"after-the-unit-was-told", true, func(t *testing.T, call func(), want, unit string, gone func() bool) {
			h.at(t, "hold-after", unit)
			call()
			h.waitHeld(t)
			if e := h.toolEnded(t); e != "0" {
				t.Fatalf("the real tool ended with %s: the step did not happen", e)
			}
			h.requireWish(t, n+1, want)
			if want == "run" {
				h.running(t, n+1) // with its invocation
			} else {
				poll(t, 60*time.Second, "the unit was told to stop and its process stays", gone)
			}
			h.m.kill(t)
			h.letGo(t)
		}},
	} {
		for _, want := range []string{"run", "stopped"} { // a start of the stopped volume, then a stop of it
			t.Run(want+"-"+s.name, func(t *testing.T) {
				if now, _ := h.wishOf(t); now != n {
					t.Fatalf("the volume has number %d before this step; want %d: the step before failed", now, n)
				}
				name, args, unit := "start", h.again(n), startOf(h.id, n+1)
				var gone func() bool
				if want == "stopped" {
					name, args, unit = "stop", h.seen(n), stopOf(h.id, n)
					gone = watched(t, h.running(t, n))
				}
				s.cut(t, func() { _ = h.later(name, args) }, want, unit, gone)
				if t.Failed() {
					t.FailNow()
				}
				before := map[string]string{"run": "stopped", "stopped": "run"}[want]
				if s.written {
					n++
					h.requireWish(t, n, want) // on the disk, and no program there that could still write it
				} else {
					h.requireWish(t, n, before)
				}
				h.start(t)
				other.sees(h)

				if s.written {
					h.requireRefused(t, name, args, "another_number") // the words of the first call
				} else {
					n++
				}
				present := h.present(t)
				again := map[string]any{"start": h.again(present.N), "stop": h.seen(present.N)}[name].(map[string]any)
				a := h.call(t, name, again)
				if want == "run" {
					h.requireServes(t, a, n)
					if a.Address != address {
						t.Errorf("the volume serves at %s; want %s", a.Address, address)
					}
				} else {
					if !gone() {
						t.Error("the stop is answered and the process of the stopped number is there")
					}
					h.requireStopped(t, a, n, address)
				}
				other.requireSameRun(t, otherRun)
				other.requireWish(t, 1, "run")
			})
		}
	}
	if c, err := dialNVMeErr(otherAt.Address, plannedHandoffNQN); err != nil {
		t.Errorf("the other volume does not serve any more: %v", err)
	} else {
		c.close()
	}
}

// Something fails before the new wish has its name. Nothing was
// changed, and no unit is started or stopped. The error is what strace puts in
// the place of the kernel's answer.
func TestBlock13Host_AWishThatIsNotSafeMovesNoUnit(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	a := h.call(t, "start", h.first(0))
	h.requireServes(t, a, 1)
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a.Address)
	for _, name := range []string{"start", "stop"} {
		for _, c := range []struct{ name, calls, only, pattern string }{
			{"the-file-is-not-synced", syncs, "", h.syncOf()},
			{"it-gets-no-name", renames, "", h.nameOf()},
		} {
			t.Run(name+"-"+c.name, func(t *testing.T) {
				n, want := h.wishOf(t)
				args, starts := h.again(n), h.starts(t)
				var run aRun
				if name == "stop" {
					if want != "run" { // the first of the stops: something to stop
						h.requireServes(t, h.call(t, "start", h.again(n)), n+1)
						n, starts = n+1, h.starts(t)
					}
					args, run = h.seen(n), h.running(t, n)
				}
				tracer := h.inject(t, c.calls, "error=EIO", c.only)
				got := h.call(t, name, args)
				b, err := os.ReadFile(tracer.log)
				if err != nil {
					t.Fatal(err)
				}
				asked := regexp.MustCompile(c.pattern)
				if !slices.ContainsFunc(straceCalls(string(b)), func(s straceCall) bool {
					return s.injected() && asked.MatchString(s.name+"("+s.args+") = "+s.result)
				}) {
					t.Fatalf("no call failed: the test shows nothing; strace: %s", b)
				}
				if got.Outcome != "refused" || got.Reason != "wish_not_written" {
					t.Errorf("%s: %+v; want refused as wish_not_written", name, got)
				}
				if now := h.starts(t); now != starts {
					t.Errorf("a unit was started or stopped for a wish that is not safe: %s", h.calls(t))
				}
				if name == "stop" {
					h.requireSameRun(t, run)
				} else {
					h.requireNothing(t, a.Address, "after the start whose wish is not safe")
				}
				tracer.kill(t)

				// The disk is well again. The platform reads and calls with what it saw.
				h.killed(t)
				v := h.present(t)
				if name == "start" {
					b := h.call(t, "start", h.again(v.N))
					if b.Outcome != "serving" {
						t.Fatalf("a start with the present number: %+v; want serving", b)
					}
					if s := h.call(t, "stop", h.seen(b.N)); s.Outcome != "stopped" {
						t.Fatalf("a stop with the present number: %+v; want stopped", s)
					}
				} else if s := h.call(t, "stop", h.seen(v.N)); s.Outcome != "stopped" {
					t.Fatalf("a stop with the present number: %+v; want stopped", s)
				}
			})
		}
	}
}

// requireNotKnown: the volume's wish is seen and perhaps not on the disk. The
// answer and list say so, and neither tells the number: it is looked for in the
// bytes as they came, so that a field that the test does not know, a text or the
// name of a unit counts too.
func (h *hosted) requireNotKnown(t *testing.T, a hostAnswer, n uint64) {
	t.Helper()
	if a.Outcome != "not_known" || a.Reason != "wish_not_safe" || a.N != 0 || a.Want != "" || h.tells(a.raw, n) {
		t.Errorf("the answer is %s; want not_known, wish_not_safe, and nothing about number %d", a.raw, n)
	}
	h.requireListNotKnown(t, n)
}

func (h *hosted) tells(raw string, n uint64) bool {
	for _, known := range []string{h.w.d.at, h.id.String(), h.disk, testListenHost()} { // they may have such a digit
		raw = strings.ReplaceAll(raw, known, "")
	}
	return regexp.MustCompile(fmt.Sprintf(`\b%d\b`, n)).MatchString(raw)
}

func (h *hosted) requireListNotKnown(t *testing.T, n uint64) {
	t.Helper()
	l, err := h.list()
	if err != nil {
		t.Fatal(err)
	}
	for i, v := range l.Volumes {
		if v.ID != h.id.String() {
			continue
		}
		if v.State != "not_known" || v.Reason != "wish_not_safe" || v.N != 0 || v.Want != "" || h.tells(string(l.raw[i]), n) {
			t.Errorf("list shows %s; want not_known, wish_not_safe, and nothing about number %d", l.raw[i], n)
		}
		return
	}
	t.Error("list does not show the volume whose wish is not safe")
}

// failedSyncs is how often the sync of the wishes' directory failed so far.
func (h *hosted) failedSyncs(t *testing.T, tracer *daemon) int {
	t.Helper()
	b, err := os.ReadFile(tracer.log)
	if err != nil {
		t.Fatal(err)
	}
	return len(regexp.MustCompile(`(?m)^.*`+h.syncOfDir()+`.*\(INJECTED\)`).FindAll(b, -1))
}

func inodeOf(t *testing.T, file string) uint64 {
	t.Helper()
	st, err := os.Stat(file)
	if err != nil {
		t.Fatal(err)
	}
	return st.Sys().(*syscall.Stat_t).Ino
}

// The new wish has its name and the sync of its directory
// fails. The program is not killed. While the error stays it tries again by
// itself, with a new file each time, tells no number and moves no unit. Without
// the error it makes the wish safe and brings the volume to it, without a call.
func TestBlock13Host_AWishThatIsSeenAndNotSafe(t *testing.T) {
	for _, name := range []string{"first-start", "start-again", "stop"} {
		t.Run(name, func(t *testing.T) {
			h := newHosted(t, newWished(t), true)
			var n uint64
			var address string
			var run aRun
			call, args, want := "start", h.first(0), "run"
			if name != "first-start" {
				a := h.call(t, "start", h.first(0))
				n, address, run = 1, a.Address, h.requireServes(t, a, 1)
				call, args, want = "stop", h.seen(1), "stopped"
			}
			if name == "start-again" {
				h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, address)
				n, call, args, want = 2, "start", h.again(2), "run"
			}
			// Its neighbour on the disk is not touched by all this. (It also makes the
			// wishes' directory, which strace looks for.)
			other := h.beside(t, "n2")
			otherAt := other.call(t, "start", other.first(0))
			otherRun := other.requireServes(t, otherAt, 1)
			neighbour := func(when string) {
				t.Helper()
				if v := other.volume(t); v.N != 1 || v.Want != "run" || v.State != "serving" || v.Address != otherAt.Address {
					t.Errorf("%s: list shows %+v for the other volume; want number 1, run, serving at %s", when, v, otherAt.Address)
				}
				other.requireSameRun(t, otherRun)
				other.requireWish(t, 1, "run")
				if c, err := dialNVMeErr(otherAt.Address, plannedHandoffNQN); err != nil {
					t.Errorf("%s: the other volume does not serve: %v", when, err)
				} else {
					c.close()
				}
			}
			record, starts := h.recordBytes(t), h.starts(t)
			tracer := h.inject(t, syncs, "error=EIO", filepath.Dir(h.file()))
			failed := func() int { return h.failedSyncs(t, tracer) }
			h.requireNotKnown(t, h.call(t, call, args), n+1)
			if failed() == 0 {
				t.Fatalf("no sync failed: the test shows nothing; strace: %s", tracer.tail(5))
			}
			h.requireWish(t, n+1, want) // seen by everybody

			tries, file := failed(), inodeOf(t, h.file())
			poll(t, 90*time.Second, "the program does not try again by itself", func() bool { return failed() > tries })
			if now := inodeOf(t, h.file()); now == file {
				t.Error("the program synced the directory again and did not write the wish again: a second sync may say nothing about the first")
			}
			h.requireNotKnown(t, h.call(t, call, args), n+1)
			guess := h.seen(n + 1) // a number that nobody was told
			h.requireNotKnown(t, h.call(t, "stop", guess), n+1)
			h.requireWish(t, n+1, want)
			if h.starts(t) != starts || !bytes.Equal(h.recordBytes(t), record) {
				t.Errorf("a unit was started or stopped, or the record changed, for a wish that is not safe: %s", h.calls(t))
			}
			if name == "stop" {
				h.requireSameRun(t, run)
			} else {
				h.requireNothing(t, address, "while the wish is not safe")
			}
			neighbour("while the wish of this one is not safe")

			var gone func() bool
			if name == "stop" {
				gone = watched(t, run) // now: the stop may come to its end as soon as the wish is safe
			}
			tracer.kill(t) // the directory takes syncs again; the loop waits at most 60 s
			v := h.present(t)
			if v.N != n+1 || v.Want != want {
				t.Errorf("list shows %+v; want number %d, %q", v, n+1, want)
			}
			// The loop goes on by itself now. A no moves nothing, and that can be seen only
			// when the loop has nothing more to do.
			refused := func() {
				t.Helper()
				if name != "start-again" {
					poll(t, 30*time.Second, "a unit of the ended process stays", func() bool { return len(unitsOf(t, h.id.String())) == 0 })
				}
				h.requireRefused(t, call, args, "another_number")
			}
			switch name {
			case "first-start":
				h.down(t, "needs_new_start_call")
				refused()
				h.requireServes(t, h.call(t, "start", h.first(1)), 2)
			case "start-again":
				poll(t, 2*time.Minute, "the loop does not start the volume", func() bool { return h.volume(t).State == "serving" })
				run = h.running(t, n+1)
				refused()
				h.requireSameRun(t, run)
			case "stop":
				poll(t, 2*time.Minute, "the loop does not bring the stop to its end", func() bool { return h.volume(t).State == "stopped" })
				if !gone() {
					t.Error("list says stopped and the process is there")
				}
				refused()
				h.requireWish(t, 2, "stopped")
				h.requireNothing(t, address, "after the stop came to its end")
			}
			neighbour("when this one has come to its wish")
		})
	}
}

// 7i (b): the syncs of one disk fail, then one is held. A volume on another disk
// is stopped and started meanwhile, and list answers. What the volumes of one
// disk share is the wishes' directory, so nothing is asked of a neighbour there.
func TestBlock13Host_ABadDiskDoesNotHoldUpAnother(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	d := h.secondDisk(t, h.disk+"-b")
	other := h.beside(t, "n2")
	w := *h.w
	w.d = d
	other.w, other.disk = &w, h.disk+"-b"
	a := h.call(t, "start", h.first(0))
	h.requireServes(t, a, 1)
	otherAt := other.call(t, "start", other.first(0))
	other.requireServes(t, otherAt, 1)
	n := uint64(1) // of the other volume
	meanwhile := func(wish uint64) {
		t.Helper()
		h.requireListNotKnown(t, wish)
		other.requireStopped(t, other.call(t, "stop", other.seen(n)), n+1, otherAt.Address)
		h.requireListNotKnown(t, wish)
		now := other.call(t, "start", other.again(n+1))
		other.requireServes(t, now, n+2)
		if now.Address != otherAt.Address {
			t.Errorf("the other volume serves at %s; want %s", now.Address, otherAt.Address)
		}
		h.requireListNotKnown(t, wish) // the first disk is still bad
		n += 2
	}

	tracer := h.inject(t, syncs, "error=EIO", filepath.Dir(h.file()))
	h.requireNotKnown(t, h.call(t, "stop", h.seen(1)), 2)
	if h.failedSyncs(t, tracer) == 0 {
		t.Fatal("no sync failed: the test shows nothing")
	}
	meanwhile(2)
	tracer.kill(t)
	poll(t, 2*time.Minute, "the stop does not come to its end", func() bool { return h.volume(t).State == "stopped" })

	const hold = 30 * time.Second
	file, began := inodeOf(t, h.file()), time.Now()
	tracer = h.inject(t, syncs, fmt.Sprintf("delay_enter=%d", hold.Microseconds()), filepath.Dir(h.file()))
	c := h.later("start", h.again(2))
	poll(t, hold/2, "the wish has no new file", func() bool { return inodeOf(t, h.file()) != file })
	var held int
	poll(t, hold/2, "no thread of the program is in the sync of the first disk's wishes", func() bool { held = h.inSyncOfDir(t); return held != 0 })
	meanwhile(3)
	if now := h.inSyncOfDir(t); now != held {
		t.Fatalf("thread %d was in the sync of the first disk's wishes, and after the other volume's stop and start it is %d: the test shows nothing", held, now)
	}
	if took := time.Since(began); took >= hold {
		t.Fatalf("this took %s, the sync may have ended: the test shows nothing", took)
	}
	tracer.kill(t)
	h.requireServes(t, answered(t, c, 3*time.Minute, "the start whose sync was held"), 3)
}

// inSyncOfDir is the thread of the program that is in a sync of the wishes'
// directory at this moment, as the kernel tells it; 0: none.
func (h *hosted) inSyncOfDir(t *testing.T) int {
	t.Helper()
	return h.inSyncOf(t, filepath.Dir(h.file()))
}

func (h *hosted) inSyncOf(t *testing.T, at string) int {
	t.Helper()
	if all := h.allInSyncOf(t, at); len(all) > 0 {
		return all[0]
	}
	return 0
}

func (h *hosted) allInSyncOf(t *testing.T, at string) (all []int) {
	t.Helper()
	proc := fmt.Sprintf("/proc/%d", h.m.proc.Pid)
	threads, err := filepath.Glob(proc + "/task/*/syscall")
	if err != nil || len(threads) == 0 {
		t.Fatalf("the program's threads: %v, %v", threads, err)
	}
	for _, file := range threads {
		b, _ := os.ReadFile(file) // "running", or the call's number and its arguments
		f := strings.Fields(string(b))
		if len(f) < 2 || f[0] != strconv.Itoa(unix.SYS_FSYNC) && f[0] != strconv.Itoa(unix.SYS_FDATASYNC) {
			continue
		}
		fd, err := strconv.ParseUint(f[1], 0, 32)
		if err != nil {
			t.Fatalf("%s: %q", file, b)
		}
		if dir, _ := os.Readlink(fmt.Sprintf("%s/fd/%d", proc, fd)); dir == at {
			thread, _ := strconv.Atoi(filepath.Base(filepath.Dir(file)))
			all = append(all, thread)
		}
	}
	return all
}

// The program dies between the wish's name and the sync of the directory. The
// next one finds the wish and cannot know that it is safe; its own sync fails
// too at first. A program that takes what it sees as safe would act here.
func TestBlock13Host_TheNextProgramDoesNotTrustTheWish(t *testing.T) {
	for _, name := range []string{"start", "stop"} {
		t.Run(name, func(t *testing.T) {
			h := newHosted(t, newWished(t), true)
			a := h.call(t, "start", h.first(0))
			run := h.requireServes(t, a, 1)
			n, args, want, unit := uint64(1), h.seen(1), "stopped", "systemctl"
			if name == "start" {
				h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a.Address)
				n, args, want, unit = 2, h.again(2), "run", "systemd-run"
			}
			dir := filepath.Dir(h.file())
			record, starts := h.recordBytes(t), h.starts(t)
			tracer := h.inject(t, syncs, "signal=KILL:when=1", dir)
			_ = h.later(name, args)
			h.killedIn(t, tracer, h.syncOfDir())
			h.requireWish(t, n+1, want)

			tracer = h.startInjected(t, syncs, "error=EIO", dir)
			poll(t, 30*time.Second, "the next program does not sync the wish that it found", func() bool { return h.failedSyncs(t, tracer) > 0 })
			h.requireNotKnown(t, h.call(t, name, args), n+1)
			tries := h.failedSyncs(t, tracer)
			poll(t, 90*time.Second, "the next program does not try again by itself", func() bool { return h.failedSyncs(t, tracer) > tries })
			h.requireNotKnown(t, h.call(t, name, args), n+1)
			h.requireWish(t, n+1, want)
			if h.starts(t) != starts || !bytes.Equal(h.recordBytes(t), record) {
				t.Errorf("a unit was started or stopped, or the record changed, for a wish that is not safe: %s", h.calls(t))
			}
			if name == "stop" {
				h.requireSameRun(t, run)
			} else {
				h.requireNothing(t, a.Address, "while the wish is not safe")
			}

			// One tracer goes and one comes. If the program tried in between, the
			// steps below would lack it and the test would fail, not pass.
			tracer.kill(t)
			trace := h.follow(t)
			state := map[string]string{"start": "serving", "stop": "stopped"}[name]
			poll(t, 3*time.Minute, "the program does not bring the volume to its wish", func() bool { return h.volume(t).State == state })
			h.requireSteps(t, trace, "file", "name", "dir", unit)
			h.requireWish(t, n+1, want)
			if name == "stop" {
				h.requireNothing(t, a.Address, "after the stop came to its end")
			} else {
				h.running(t, n+1)
			}
		})
	}
}

// A wish that was seen and never safe goes back to the one before. The test
// itself puts the old file back, by hand: a stand-in for a file system that lost
// the rename, and no evidence about a crash. The number that was never told is
// given to another call then, and the very request that was answered with "not
// known" comes once more and is refused.
func TestBlock13Host_AWishThatWasNotSafeGoesBack(t *testing.T) {
	for _, how := range []string{"mounted-again-in-one-boot", "as-a-reboot-leaves-it"} {
		t.Run(how, func(t *testing.T) {
			h := newHosted(t, newWished(t), true)
			a := h.call(t, "start", h.first(0))
			h.requireServes(t, a, 1)
			old, err := os.ReadFile(h.file())
			if err != nil {
				t.Fatal(err)
			}
			tracer := h.inject(t, syncs, "error=EIO", filepath.Dir(h.file()))
			prior := h.seen(1)
			h.requireNotKnown(t, h.call(t, "stop", prior), 2)
			h.requireWish(t, 2, "stopped")

			// back works on the disk at a place that the program does not know.
			back := func() {
				poll(t, 60*time.Second, "somebody keeps the disk", func() bool { return unix.Unmount(h.w.d.at, 0) == nil })
				tracer.kill(t)
				aside := filepath.Join(filepath.Dir(h.w.d.at), "aside")
				if err := os.Mkdir(aside, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := h.w.d.mountOn(aside); err != nil {
					t.Fatal(err)
				}
				err := rewriteInPlace(filepath.Join(aside, "wish", filepath.Base(h.file())), old)
				if err := errors.Join(err, unix.Unmount(aside, 0)); err != nil {
					t.Fatal(err)
				}
				if made := h.w.d.systemDiskFiles(t); len(made) != 0 {
					t.Errorf("while the disk was away the program made %v in its place", made)
				}
				h.w.d.mount(t)
			}
			if how == "as-a-reboot-leaves-it" {
				if old, err = withBoot(old, anotherBoot); err != nil {
					t.Fatal(err)
				}
				h.reboot(t, back)
				poll(t, 2*time.Minute, "the old wish says run and the volume does not serve", func() bool { return h.volume(t).State == "serving" })
			} else {
				runTool(t, "systemctl", "stop", unitName(h.id.String(), 1))
				back()
				h.down(t, "ended_unasked") // by hand, in this boot
			}
			if v := h.present(t); v.N != 1 || v.Want != "run" {
				t.Fatalf("list shows %+v; want the old wish, number 1, run", v)
			}
			h.requireWish(t, 1, "run")

			if how == "as-a-reboot-leaves-it" {
				runTool(t, "systemctl", "stop", unitName(h.id.String(), 1)) // so that a start call has something to do
				h.down(t, "ended_unasked")
			}
			run := h.requireServes(t, h.call(t, "start", h.again(1)), 2)
			h.requireRefused(t, "stop", prior, "another_number") // else it would stop another run than it meant
			h.requireSameRun(t, run)
		})
	}
}

// rewriteInPlace keeps the file's owner and mode.
func rewriteInPlace(file string, b []byte) error {
	f, err := os.OpenFile(file, os.O_WRONLY|os.O_TRUNC, 0)
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	return errors.Join(err, f.Sync(), f.Close())
}

// fill leaves no room for a file's first block on the disk. The big part is only
// reserved, so the host's own disk does not get it.
func (h *hosted) fill(t *testing.T) (file string) {
	t.Helper()
	file = filepath.Join(h.w.d.at, "full")
	f, err := os.OpenFile(file, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	end := int64(0)
	for size := int64(256 << 20); size >= 4096; {
		if err := unix.Fallocate(int(f.Fd()), 0, end, size); err == nil {
			end += size
		} else if errors.Is(err, unix.ENOSPC) {
			size /= 2
		} else {
			t.Fatal(err)
		}
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	probe := filepath.Join(filepath.Dir(h.file()), "probe")
	err = os.WriteFile(probe, []byte("x"), 0o600)
	h.remove(t, probe)
	if !errors.Is(err, unix.ENOSPC) {
		t.Fatalf("a new file on the full disk: %v; want no space left, else the test shows nothing", err)
	}
	return file
}

// The disk is full when the server comes back. The volume that should
// run does: to make its wish safe needs no room. A stop needs a new wish; it is
// refused and the volume goes on, until there is room.
func TestBlock13Host_TheDiskIsFull(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	a := h.call(t, "start", h.first(0))
	h.requireServes(t, a, 1)
	var full string
	h.reboot(t, func() { full = h.fill(t) })
	poll(t, 2*time.Minute, "the volume does not serve after a reboot with a full disk", func() bool { return h.volume(t).State == "serving" })
	run := h.running(t, 1)
	if got := h.requireRefused(t, "stop", h.seen(1), "wish_not_written"); !strings.Contains(got.Detail, "no space left") {
		t.Errorf("the refusal does not give the disk's error: %s", got.Detail)
	}
	h.requireSameRun(t, run)
	if c, err := dialNVMeErr(a.Address, plannedHandoffNQN); err != nil {
		t.Errorf("the volume does not serve after the refused stop: %v", err)
	} else {
		c.close()
	}

	// The program alone is started again: the wish is of another boot, its number
	// stays known. A wish of this boot has to be written again, and cannot be.
	h.killed(t)
	if v := h.present(t); v.N != 1 || v.State != "serving" {
		t.Errorf("list shows %+v; want number 1, serving: this wish was not written in this boot", v)
	}
	h.requireRefused(t, "stop", h.seen(1), "wish_not_written")
	h.requireSameRun(t, run)
	h.remove(t, full)
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a.Address)
	run = h.requireServes(t, h.call(t, "start", h.again(2)), 3)
	full = h.fill(t)
	h.killed(t)
	h.requireNotKnown(t, h.call(t, "stop", h.seen(3)), 3)
	h.requireSameRun(t, run)
	h.requireWish(t, 3, "run")

	h.remove(t, full)
	if v := h.present(t); v.N != 3 || v.Want != "run" || v.State != "serving" {
		t.Errorf("there is room again and list shows %+v; want number 3, run, serving", v)
	}
	h.requireSameRun(t, run)
	h.requireStopped(t, h.call(t, "stop", h.seen(3)), 4, a.Address)
}

// The program saw the error and is killed; the syncs of the next one all
// succeed. That says nothing about the first error, so it writes the wish again
// before it tells the number and before it tells a unit. One more program between
// them is held in the sync of the directory, after the rename: its number is not
// told there either.
func TestBlock13Host_TheNextProgramWritesTheWishAgain(t *testing.T) {
	for _, name := range []string{"start", "stop"} {
		t.Run(name, func(t *testing.T) {
			h := newHosted(t, newWished(t), true)
			a := h.call(t, "start", h.first(0))
			h.requireServes(t, a, 1)
			n, args, want, unit := uint64(1), h.seen(1), "stopped", "systemctl"
			if name == "start" {
				h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a.Address)
				n, args, want, unit = 2, h.again(2), "run", "systemd-run"
			}
			tracer := h.inject(t, syncs, "error=EIO", filepath.Dir(h.file()))
			h.requireNotKnown(t, h.call(t, name, args), n+1)
			if h.failedSyncs(t, tracer) == 0 {
				t.Fatal("no sync failed: the test shows nothing")
			}
			h.m.kill(t)
			h.requireWish(t, n+1, want)
			file := inodeOf(t, h.file())
			wish, err := os.ReadFile(h.file())
			if err != nil {
				t.Fatal(err)
			}

			const hold = 30 * time.Second
			starts, began := h.starts(t), time.Now()
			_ = h.startInjected(t, syncs, fmt.Sprintf("delay_enter=%d", hold.Microseconds()), filepath.Dir(h.file()))
			poll(t, hold/2, "the wish has no new file", func() bool { return inodeOf(t, h.file()) != file })
			h.requireListNotKnown(t, n+1)
			h.requireSameWish(t, wish)
			if h.starts(t) != starts {
				t.Errorf("a unit was started or stopped before the directory was synced: %s", h.calls(t))
			}
			if d := time.Since(began); d >= hold {
				t.Fatalf("this took %s, the sync may have ended: the test shows nothing", d)
			}
			h.m.kill(t)
			file = inodeOf(t, h.file())

			var trace string
			h.startUnder(t, func() { trace = h.follow(t) })
			if v := h.present(t); v.N != n+1 || v.Want != want {
				t.Errorf("list shows %+v; want number %d, %q", v, n+1, want)
			}
			if inodeOf(t, h.file()) == file {
				t.Error("the number is told and the wish is still the file of the program before")
			}
			h.requireSameWish(t, wish)
			state := map[string]string{"start": "serving", "stop": "stopped"}[name]
			poll(t, 3*time.Minute, "the program does not bring the volume to its wish", func() bool { return h.volume(t).State == state })
			h.requireSteps(t, trace, "file", "name", "dir", unit)
			h.requireWish(t, n+1, want)
		})
	}
}

// The wish says in which boot it was written. A wish of another boot came
// from the disk and is not written again; one of this boot, or one that does not
// say it, is written again before its number is told. The volume serves on. The
// test puts the boots in: a reboot is in TestBlock13HostReboot_After.
func TestBlock13Host_TheBootThatWroteTheWish(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	run := h.requireServes(t, h.call(t, "start", h.first(0)), 1)
	if boot := h.bootOfWish(t); boot != bootID(t) {
		t.Fatalf("the wish names the boot %q; want this one", boot)
	}
	for _, c := range []struct {
		name  string
		boot  any
		again bool
	}{
		{"another boot", anotherBoot, false},
		{"this boot", bootID(t), true},
		{"no boot", nil, true},
		{"an empty boot", "", true},
		{"no boot id", "yesterday", true},
	} {
		h.m.kill(t)
		h.setBootOfWish(t, c.boot)
		file := inodeOf(t, h.file())
		wish, err := os.ReadFile(h.file())
		if err != nil {
			t.Fatal(err)
		}
		h.start(t)
		if v := h.present(t); v.N != 1 || v.Want != "run" {
			t.Errorf("%s: list shows %+v; want number 1, run", c.name, v)
		}
		if wrote := inodeOf(t, h.file()) != file; wrote != c.again {
			t.Errorf("%s: the wish was written again: %t; want %t", c.name, wrote, c.again)
		}
		if boot := h.bootOfWish(t); c.again && boot != bootID(t) {
			t.Errorf("%s: the wish that was written again names the boot %q; want this one", c.name, boot)
		}
		h.requireSameWish(t, wish)
		h.requireSameRun(t, run)
	}
}

// aCall is one kernel call of the trace that ended with an answer.
type aCall struct{ text, answer string }

var (
	straceLine = regexp.MustCompile(`^(\d+) +(.*)$`)
	straceTail = regexp.MustCompile(`\) += (\S+).*$`)
)

// answeredCalls puts together the calls that strace shows in two pieces. They
// are in the order of their answers.
func answeredCalls(trace string) (calls []aCall) {
	open := map[string]string{}
	for _, l := range strings.Split(trace, "\n") {
		m := straceLine.FindStringSubmatch(l)
		if m == nil {
			continue
		}
		thread, text := m[1], m[2]
		if first, ok := strings.CutSuffix(text, "<unfinished ...>"); ok {
			open[thread] = first
			continue
		}
		if _, rest, ok := strings.Cut(text, " resumed>"); ok && strings.HasPrefix(text, "<... ") {
			text = open[thread] + rest
		}
		if a := straceTail.FindStringSubmatch(text); a != nil {
			calls = append(calls, aCall{text, a[1]})
		}
	}
	return calls
}

// A power loss after an answer finds the new wish, and no unit is
// started or stopped for a wish that a power loss could take back: the file that
// gets the wish's name was synced, then it has the name, then the directory is
// synced, each with success, and only then a unit is told.
func TestBlock13Host_TheWishIsSyncedBeforeTheUnit(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	trace := h.follow(t)
	a := h.call(t, "start", h.first(0))
	h.requireServes(t, a, 1)
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a.Address)
	h.requireSteps(t, trace, "file", "name", "dir", "systemd-run", "file", "name", "dir", "systemctl")
}

// follow traces the program's syncs, renames and tools into a file.
func (h *hosted) follow(t *testing.T) (trace string) {
	t.Helper()
	h.straces++
	trace = filepath.Join(t.TempDir(), "trace")
	pid := h.m.proc.Pid
	h.traced(t, pid, h.w.p.h.start(t, fmt.Sprintf("strace-%d", h.straces), "strace", "-f", "-y", "-s", "300", "-o", trace, "-p", strconv.Itoa(pid),
		"-e", "trace="+syncs+","+renames+",execve"))
	return trace
}

// requireSteps: the calls that succeeded for this volume's wish and units came
// in this order, and the file that got the wish's name is the synced one.
func (h *hosted) requireSteps(t *testing.T, trace string, want ...string) {
	t.Helper()
	b, err := os.ReadFile(trace)
	if err != nil {
		t.Fatal(err)
	}
	var (
		file   = regexp.MustCompile(`^f(?:data)?sync\(\d+<(` + regexp.QuoteMeta(filepath.Dir(h.file())) + `/[^>/]+)>`)
		name   = regexp.MustCompile(`^rename\w*\(.*?"([^"]+)".*?"([^"]+)"`)
		dir    = regexp.MustCompile(`^` + h.syncOfDir())
		unit   = regexp.MustCompile(`^execve\("` + regexp.QuoteMeta(h.tools) + `/(systemd-run|systemctl)", \[(.*)\]`)
		steps  []string
		synced string
	)
	for _, c := range answeredCalls(string(b)) {
		if c.answer != "0" {
			continue
		}
		if m := file.FindStringSubmatch(c.text); m != nil {
			synced = filepath.Base(m[1])
			steps = append(steps, "file")
		} else if m := name.FindStringSubmatch(c.text); m != nil && filepath.Base(m[2]) == filepath.Base(h.file()) {
			if filepath.Base(m[1]) != synced {
				t.Errorf("%s gets the wish's name; the synced file is %s", m[1], synced)
			}
			steps = append(steps, "name")
		} else if dir.MatchString(c.text) {
			steps = append(steps, "dir")
		} else if m := unit.FindStringSubmatch(c.text); m != nil && strings.Contains(m[2], unitPrefix(h.id)) && (m[1] == "systemd-run" || strings.Contains(m[2], `"stop"`)) {
			steps = append(steps, m[1])
		}
	}
	if !slices.Equal(steps, want) {
		t.Errorf("the successful steps are %v; want %v; the trace:\n%s", steps, want, b)
	}
}

// The same for a taking: the mark is whole and safe on the disk before there is
// a permit, and the permit is safe before the call is answered.
func TestBlock13Host_ATakingIsSafeBeforeItsAnswer(t *testing.T) {
	h := newHosted(t, newWished(t), false)
	trace, pid := filepath.Join(t.TempDir(), "trace"), h.m.proc.Pid
	h.traced(t, pid, h.w.p.h.start(t, "strace-take", "strace", "-f", "-y", "-s", "900", "-o", trace, "-p", strconv.Itoa(pid),
		"-e", "trace="+syncs+",link,linkat,write,sendto"))
	if a := h.call(t, "take-disk", map[string]any{"path": h.w.d.at, "id": h.disk, "no_serial": true}); a.Outcome != "taken" {
		t.Fatalf("take-disk: %+v", a)
	}
	b, err := os.ReadFile(trace)
	if err != nil {
		t.Fatal(err)
	}
	quote := regexp.QuoteMeta
	kinds := []struct {
		name string
		is   *regexp.Regexp
	}{
		{"mark synced", regexp.MustCompile(`^f(data)?sync\(\d+<` + quote(h.w.d.at) + `/[^>/]+>`)},
		{"mark named", regexp.MustCompile(`^link\w*\(.*sw-block-disk\.json"`)},
		{"disk synced", regexp.MustCompile(`^f(data)?sync\(\d+<` + quote(h.w.d.at) + `>`)},
		{"permit synced", regexp.MustCompile(`^f(data)?sync\(\d+<` + quote(permitPlace) + `/[^>/]+>`)},
		{"permit named", regexp.MustCompile(`^link\w*\(.*` + quote(h.disk) + `"`)},
		{"permits synced", regexp.MustCompile(`^f(data)?sync\(\d+<` + quote(permitPlace) + `>`)},
		{"answer", regexp.MustCompile(`^(?:write|sendto)\(\d+<(?:socket|UNIX).*taken`)},
	}
	var steps, want []string
	for _, k := range kinds {
		want = append(want, k.name)
	}
	for _, c := range answeredCalls(string(b)) {
		for _, k := range kinds {
			if (c.answer == "0" || k.name == "answer") && k.is.MatchString(c.text) {
				steps = append(steps, k.name)
			}
		}
	}
	if !slices.Equal(steps, want) {
		t.Errorf("the successful steps of a taking are %v; want %v; the trace:\n%s", steps, want, b)
	}
}

func unitPrefix(id layout.VolumeID) string { return "sw-block-vol-" + id.String() + "-" }

// The first start of a volume is lost after its wish was written and
// before its unit was made; the program comes back, or the server does. By
// itself it claims nothing; a new call with the present number is the way back.
func TestBlock13Host_ALostFirstStartNeedsANewCall(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	h.at(t, "hold", startOf(h.id, 1))
	record := h.recordBytes(t)
	_ = h.later("start", h.first(0))
	h.waitHeld(t)
	h.requireWish(t, 1, "run")
	h.dropped(t)
	for _, back := range []string{"the program is back", "it is back once more"} {
		h.start(t)
		var v hostVolume
		poll(t, 60*time.Second, "list never says that the volume needs a new start call", func() bool {
			v = h.volume(t)
			return v.Reason == "needs_new_start_call"
		})
		if v.State != "down" || v.N != 1 || v.Want != "run" {
			t.Errorf("%s: list shows %+v; want down, number 1, run", back, v)
		}
		h.requireNothing(t, "", back)
		h.requireGuard(t, false, back)
		if !bytes.Equal(h.recordBytes(t), record) || h.record(t).State != layout.StateDetached {
			t.Errorf("%s: the record changed without a call", back)
		}
		if files := h.w.files(t); len(files) != 0 {
			t.Errorf("%s: files were made without a call: %v", back, files)
		}
		h.m.kill(t)
	}
	h.start(t)
	h.requireRefused(t, "start", h.first(0), "another_number")
	h.requireServes(t, h.call(t, "start", h.first(1)), 2)
}

// The store is away during a first start. If it is back while the call
// waits, the call serves with its one number. If not, the call says "at work"
// and its last try ends; from then on it is as when the start is lost.
func TestBlock13Host_TheStoreIsAwayAtAFirstStart(t *testing.T) {
	away := func(t *testing.T) (*hosted, *faultFiler, chan hostAnswer) {
		w, f := newWishedWithFaults(t)
		h := newHosted(t, w, true)
		h.at(t, "hold", startOf(h.id, 1)) // the program has read the record by then; without it, it takes no new volume
		c := h.later("start", h.first(0))
		h.waitHeld(t)
		f.setHoldReads(true)
		h.letGo(t)
		poll(t, 60*time.Second, "no try ended with 75 while the store was away", func() bool {
			last, ok := h.exitOf(t)
			return ok && last.Code == 75 && last.Facts.WishNumber == 1
		})
		return h, f, c
	}
	t.Run("less", func(t *testing.T) {
		h, f, c := away(t)
		f.setHoldReads(false)
		h.requireServes(t, answered(t, c, 2*time.Minute, "a start whose store came back"), 1)
		if tries := h.startsOf(t, 1); len(tries) < 2 {
			t.Errorf("the start was tried %d times; want a second try by the same call", len(tries))
		}
	})
	t.Run("more", func(t *testing.T) {
		h, f, c := away(t)
		if a := answered(t, c, 2*time.Minute, "a start whose store stays away"); a.Outcome != "at_work" || a.N != 1 || a.Want != "run" {
			t.Fatalf("a start whose store stays away: %+v; want at_work, number 1, run", a)
		}
		// A try of the call may still be at work and may claim. The program starts
		// the unit again only after that one has ended.
		poll(t, 2*time.Minute, "the program made no try of its own", func() bool {
			tries := h.startsOf(t, 1)
			return !strings.Contains(tries[len(tries)-1], " --at ")
		})
		f.setHoldReads(false)
		record := h.recordBytes(t)
		if h.record(t).State != layout.StateDetached {
			t.Fatal("a claim landed while the store was away: this is not the case of the test")
		}
		if v := h.down(t, "needs_new_start_call"); v.N != 1 || v.Want != "run" {
			t.Errorf("list shows %+v; want number 1, run", v)
		}
		h.requireNothing(t, "", "after the store came back")
		h.requireGuard(t, false, "after the store came back")
		if files := h.w.files(t); len(files) != 0 || !bytes.Equal(h.recordBytes(t), record) {
			t.Errorf("without a call files were made (%v) or the record changed", files)
		}
		h.requireRefused(t, "start", h.first(0), "another_number")
		h.requireServes(t, h.call(t, "start", h.first(1)), 2)
	})
}

// The server fails while the claim
// of a first start is on its way. The volume's copy is there, and the volume's
// process judges it.
func TestBlock13Host_AServerFailsDuringTheClaim(t *testing.T) {
	block := fill("answered")
	// fails kills the program and the process, and only then the server is back.
	fails := func(t *testing.T, h *hosted) {
		h.m.kill(t)
		r := h.running(t, 1)
		gone := watched(t, r)
		if err := syscall.Kill(r.pid, syscall.SIGKILL); err != nil {
			t.Fatal(err)
		}
		poll(t, 30*time.Second, "the process outlives its kill", gone)
		h.requireGuard(t, true, "after the kill")
		if len(h.w.files(t)) == 0 {
			t.Fatal("there is no copy yet: this is not the case of the test")
		}
	}
	serves := func(t *testing.T, address string, write bool) {
		t.Helper()
		c, err := dialNVMeErr(address, plannedHandoffNQN)
		if err != nil {
			t.Fatalf("the volume does not serve: %v", err)
		}
		defer c.close()
		if write {
			c.write(t, 3, block)
			c.flush(t)
		}
		if got := c.read(t, 3, len(block)); !bytes.Equal(got, block) {
			t.Fatal("the acknowledged block does not read back")
		}
	}
	t.Run("the claim is held back", func(t *testing.T) {
		w, f := newWishedWithFaults(t)
		h := newHosted(t, w, true)
		record := h.recordBytes(t)
		f.arm(faultHoldLate, faultHoldLate, faultHoldLate, faultHoldLate)
		_ = h.later("start", h.first(0))
		poll(t, 90*time.Second, "no claim came to the store", func() bool { return len(f.heldRequests()) > 0 })
		fails(t, h)
		f.arm()
		h.reboot(t, nil)
		h.down(t, "needs_new_start_call")
		h.requireNothing(t, "", "after the reboot")
		if !bytes.Equal(h.recordBytes(t), record) {
			t.Fatal("the record changed without a call")
		}
		a := h.call(t, "start", h.first(1))
		run := h.requireServes(t, a, 2)
		serves(t, a.Address, true)
		was := h.record(t)
		late := f.releaseHeld()
		if len(late) == 0 {
			t.Fatal("no claim was held: the test shows nothing")
		}
		for _, err := range late {
			if err == nil {
				t.Error("the store accepted the first claim after the second one")
			}
		}
		if now := h.record(t); now.Holder != was.Holder || now.Epoch != was.Epoch || now.State != layout.StateLive {
			t.Errorf("after the late claim the record is held by %q in epoch %d; was %q, %d", now.Holder, now.Epoch, was.Holder, was.Epoch)
		}
		h.requireSameRun(t, run)
		serves(t, a.Address, false)
		serves(t, a.Address, true)
	})
	t.Run("the claim landed", func(t *testing.T) {
		w, f := newWishedWithFaults(t)
		h := newHosted(t, w, true)
		f.arm(faultApplyLoseReply)
		_ = h.later("start", h.first(0))
		poll(t, 90*time.Second, "the claim did not land", func() bool { return h.record(t).State == layout.StateLive })
		fails(t, h)
		was := h.record(t)
		h.reboot(t, nil)
		var v hostVolume
		poll(t, 2*time.Minute, "the volume did not come back by itself", func() bool { v = h.volume(t); return v.State == "serving" })
		h.requireServes(t, hostAnswer{Outcome: "serving", N: 1, Want: "run", Address: v.Address}, 1)
		serves(t, v.Address, true)
		if now := h.record(t); now.Epoch != was.Epoch || now.Holder != was.Holder {
			t.Errorf("the record is held by %q in epoch %d; was %q, %d: a restart is no claim", now.Holder, now.Epoch, was.Holder, was.Epoch)
		}
	})
}

// A claim is on its way to the store when the volume is stopped, and lands
// after the answer. Nothing serves and the program does nothing; the record is
// Live, which nobody promised away. A new call serves the copy that is here.
func TestBlock13Host_AClaimThatLandsAfterTheStop(t *testing.T) {
	w, f := newWishedWithFaults(t)
	h := newHosted(t, w, true)
	f.arm(faultHoldLate, faultHoldLate, faultHoldLate, faultHoldLate)
	_ = h.later("start", h.first(0))
	poll(t, 90*time.Second, "no claim came to the store", func() bool { return len(f.heldRequests()) > 0 })
	h.killed(t)
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, "")
	if h.record(t).State != layout.StateDetached {
		t.Fatal("the claim landed before the stop was answered: this is not the case of the test")
	}
	f.arm()
	landed := false
	for _, err := range f.releaseHeld() {
		landed = landed || err == nil
	}
	if !landed || h.record(t).State != layout.StateLive {
		t.Fatalf("the late claim did not land (%t): the test shows nothing", landed)
	}
	starts := h.starts(t)
	h.killed(t) // a new program looks at everything at once
	if v := h.volume(t); v.State != "stopped" || v.N != 2 || v.Want != "stopped" {
		t.Errorf("list shows %+v; want stopped, number 2", v)
	}
	h.requireNothing(t, "", "after the late claim")
	if h.starts(t) != starts {
		t.Errorf("the program did something about the late claim: %s", h.calls(t))
	}
	h.requireGuard(t, false, "after the late claim") // else the next start is refused for that and not by the record

	// A start with the position of before the claim. It stands for one on another
	// server and is none: the same machine without the program, under another name
	// and with another disk. What it shows is that the record refuses it.
	holder := h.holder(t) // the program tells it
	h.m.kill(t)
	h.remove(t, hostSetupFile)
	record, late := h.recordBytes(t), h.record(t)
	if late.Holder != holder+"/r1" {
		t.Fatalf("the late claim is held by %q; want this server's process", late.Holder)
	}
	v := w.p.h.start(t, "elsewhere", w.p.h.volume, w.p.args("s9", w.p.base, w.p.own(), scheduleOff...)...)
	if ended(t, v, w.p.own().nvme) {
		t.Fatal("a start elsewhere at the old position SERVES after the late claim")
	}
	says := fmt.Sprintf(`is live (holder \"%s\", generation %d)`, late.Holder, late.Gen)
	if code, last := exited(t, v, time.Second, "the start elsewhere"), v.line("blockvolume: exiting status="); code != 78 || !strings.Contains(last, "reason=named_open_refused ") || !strings.Contains(last, says) {
		t.Errorf("the start elsewhere ended with %d: %s; want 78, named_open_refused, %s", code, last, says)
	}
	if _, err := os.Lstat(filepath.Join(w.p.base, h.id.String())); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the start elsewhere left a local store there: %v", err)
	}
	if !bytes.Equal(h.recordBytes(t), record) {
		t.Error("the start elsewhere changed the record")
	}
	h.write(t, hostSetupFile, h.setup)
	h.start(t)
	h.requireServes(t, h.call(t, "start", h.again(2)), 3) // here the record is ours
}

// A volume's port is chosen once, from the wishes of all volumes, also of
// the stopped ones, and stays.
func TestBlock13Host_EveryVolumeKeepsItsPort(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	b, c := h.beside(t, "n2"), h.beside(t, "n3")
	one, two := h.later("start", h.first(0)), b.later("start", b.first(0))
	a1, a2 := answered(t, one, 3*time.Minute, "the first of two starts"), answered(t, two, 3*time.Minute, "the second of two starts")
	h.requireServes(t, a1, 1)
	b.requireServes(t, a2, 1)
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a1.Address)
	a3 := c.call(t, "start", c.first(0))
	c.requireServes(t, a3, 1)
	if a1.Address == a2.Address || a1.Address == a3.Address || a2.Address == a3.Address {
		t.Fatalf("two volumes have one address: %s, %s, %s (the first one is stopped)", a1.Address, a2.Address, a3.Address)
	}

	// Another program has the port of the stopped volume.
	ln, err := net.Listen("tcp", a1.Address)
	if err != nil {
		t.Fatal(err)
	}
	if a := h.requireRefused(t, "start", h.again(2), "port_taken"); !strings.Contains(a.Detail, a1.Address) {
		t.Errorf("the refusal does not name %s: %s", a1.Address, a.Detail)
	}
	if v := h.volume(t); v.Address != a1.Address {
		t.Errorf("the volume has another address now: %s; want %s", v.Address, a1.Address)
	}
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}

	// Taken after the program has asked and written the wish: the other no.
	h.at(t, "hold", startOf(h.id, 3))
	late := h.later("start", h.again(2))
	h.waitHeld(t)
	if ln, err = net.Listen("tcp", a1.Address); err != nil {
		t.Fatal(err)
	}
	h.letGo(t)
	if a := answered(t, late, 3*time.Minute, "a start whose port was taken on the way"); a.Outcome != "down" || a.Reason != "port_taken" || a.N != 3 || a.Want != "run" {
		t.Errorf("a start whose port was taken on the way: %+v; want down, port_taken, number 3, run", a)
	}
	h.requireWish(t, 3, "run")
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	now := h.call(t, "start", h.again(3))
	h.requireServes(t, now, 4)
	if now.Address != a1.Address {
		t.Errorf("the port is free again and the volume serves at %s; want %s", now.Address, a1.Address)
	}
}

// The ports that are given are not all known while a wish cannot be read
// or a disk with a permit is not here. No new volume gets one then; a volume
// that has one goes on.
func TestBlock13Host_NoNewPortFromAnIncompleteList(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	b, c := h.beside(t, "n2"), h.beside(t, "n3")
	a1 := h.call(t, "start", h.first(0))
	h.requireServes(t, a1, 1)
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a1.Address)
	a2 := b.call(t, "start", b.first(0))
	b.requireServes(t, a2, 1)

	other := filepath.Join(permitPlace, h.disk+"-away")
	kept, err := os.ReadFile(h.file())
	if err != nil {
		t.Fatal(err)
	}
	n := uint64(1) // of b
	for _, missing := range []struct {
		name, reason, names string
		take, back          func() error
	}{
		{"a wish that cannot be read", "wish_unknown", h.id.String(),
			func() error { return os.WriteFile(h.file(), kept[:len(kept)/2], 0o600) },
			func() error { return h.w.put(string(kept)) }},
		{"a disk that is not here", "disk_not_here", h.disk + "-away",
			func() error {
				return os.WriteFile(other, fmt.Appendf(nil, `{"format":1,"id":"%s-away","number":"1","serial":"","path":%q}`, h.disk, filepath.Join(filepath.Dir(h.w.d.at), "away")), 0o600)
			},
			func() error { return os.Remove(other) }},
	} {
		t.Run(missing.name, func(t *testing.T) {
			t.Cleanup(func() { h.remove(t, other) })
			if err := missing.take(); err != nil {
				t.Fatal(err)
			}
			a := c.call(t, "start", c.first(0))
			if a.Outcome != "refused" || a.Reason != missing.reason || !strings.Contains(a.Detail, missing.names) {
				t.Errorf("a new volume: %+v; want refused as %s, and %s named", a, missing.reason, missing.names)
			}
			c.requireWish(t, 0, "")
			b.requireStopped(t, b.call(t, "stop", b.seen(n)), n+1, a2.Address)
			now := b.call(t, "start", b.again(n+1))
			b.requireServes(t, now, n+2)
			if now.Address != a2.Address {
				t.Errorf("a volume that has a port serves at %s; want %s", now.Address, a2.Address)
			}
			n += 2
			if err := missing.back(); err != nil {
				t.Fatal(err)
			}
		})
	}
	a3 := c.call(t, "start", c.first(0))
	c.requireServes(t, a3, 1)
	if a3.Address == a1.Address || a3.Address == a2.Address {
		t.Errorf("the new volume has %s; the others have %s (stopped) and %s", a3.Address, a1.Address, a2.Address)
	}
}

// exitFile is where the volume's last exit is written.
func (h *hosted) exitFile() string {
	digest := sha256.Sum256([]byte(h.name))
	return filepath.Join(h.w.d.root(), ".last-exit-"+hex.EncodeToString(digest[:16])+".json")
}

// endedInAnotherBoot gives the volume's exit record another boot id: what a
// record says holds the program back in its own boot only.
const anotherBoot = "00000000-0000-4000-8000-000000000000"

func (h *hosted) endedInAnotherBoot(t *testing.T) {
	t.Helper()
	last, ok := h.exitOf(t)
	if !ok || last.Facts.BootID != bootID(t) {
		t.Fatalf("%s: the last exit is %+v (there: %t); want one of this boot, to change it", h.name, last, ok)
	}
	b, err := os.ReadFile(h.exitFile())
	if err == nil {
		err = os.WriteFile(h.exitFile(), bytes.ReplaceAll(b, []byte(last.Facts.BootID), []byte(anotherBoot)), 0o600)
	}
	if err != nil {
		t.Fatal(err)
	}
	if now, ok := h.exitOf(t); !ok || now.Facts.BootID == last.Facts.BootID {
		t.Fatalf("%s: the exit record still names this boot: %+v", h.name, now)
	}
}

// bootOfWish is the boot in which the wish says that it was written.
func (h *hosted) bootOfWish(t *testing.T) string {
	t.Helper()
	var v struct{ Boot string }
	b, err := os.ReadFile(h.file())
	if err == nil {
		err = json.Unmarshal(b, &v)
	}
	if err != nil {
		t.Fatal(err)
	}
	return v.Boot
}

// setBootOfWish changes that in the same file; nil takes it out.
func (h *hosted) setBootOfWish(t *testing.T, boot any) {
	t.Helper()
	b, err := os.ReadFile(h.file())
	if err == nil {
		b, err = withBoot(b, boot)
	}
	if err == nil {
		err = rewriteInPlace(h.file(), b)
	}
	if err != nil {
		t.Fatal(err)
	}
}

// requireSameWish: written again or not, the wish says the same but for its boot.
func (h *hosted) requireSameWish(t *testing.T, was []byte) {
	t.Helper()
	b, err := os.ReadFile(h.file())
	if err != nil {
		t.Fatal(err)
	}
	now, err := withBoot(b, nil)
	old, errOld := withBoot(was, nil)
	if err != nil || errOld != nil || !bytes.Equal(now, old) {
		t.Errorf("the wish is %s now, was %s; want the same but for the boot", b, was)
	}
}

func withBoot(wish []byte, boot any) ([]byte, error) {
	var v map[string]any
	if err := json.Unmarshal(wish, &v); err != nil {
		return nil, err
	}
	if delete(v, "boot"); boot != nil {
		v["boot"] = boot
	}
	return json.Marshal(v)
}

// reboot is what a reboot does to one server: the program and all units go, the
// guard's place is empty, no note for the next start is left, what ended has ended in another boot, the
// wish was written in another boot, and the program is started again. TestBlock13HostReboot_After does
// a real one.
func (h *hosted) reboot(t *testing.T, between func()) {
	t.Helper()
	h.m.kill(t)
	ran := false
	for _, u := range unitsOf(t, h.id.String()) {
		if _, ok := runOfUnit(t, u); ok {
			ran = true
		}
		runTool(t, "systemctl", "stop", u)
	}
	h.remove(t, filepath.Join(guardPlace, h.id.String()))
	h.remove(t, filepath.Join(durable.HostVolumeLockDir, h.id.String()+".note"))
	// A second reboot with no run between has the record of the first. A process
	// that was killed before leaves none.
	if last, ok := h.exitOf(t); ran || ok && last.Facts.BootID != anotherBoot {
		h.endedInAnotherBoot(t)
	}
	if wrote := h.bootOfWish(t); wrote != bootID(t) && wrote != anotherBoot {
		t.Fatalf("the wish names the boot %q; want this one, to change it", wrote)
	}
	h.setBootOfWish(t, anotherBoot)
	if between != nil {
		between()
	}
	h.start(t)
}

// down waits until list says that the volume is down for reason.
func (h *hosted) down(t *testing.T, reason string) hostVolume {
	t.Helper()
	var v hostVolume
	poll(t, 90*time.Second, "list never says that the volume is down for "+reason, func() bool {
		v = h.volume(t)
		return v.State == "down" && v.Reason == reason
	})
	return v
}

// The store is away when the server comes back. Each try ends with 75 and
// is made again after a longer pause; when the store is back, so is the volume,
// without a call.
func TestBlock13Host_TheStoreIsAwayAtBoot(t *testing.T) {
	w, f := newWishedWithFaults(t)
	h := newHosted(t, w, true)
	a := h.call(t, "start", h.first(0))
	h.requireServes(t, a, 1)
	epoch := h.record(t).Epoch
	var before int
	h.reboot(t, func() { f.setHoldReads(true); before = h.starts(t) })
	poll(t, 5*time.Minute, "there were no three tries while the store was away", func() bool { return h.starts(t) >= before+3 })
	poll(t, 2*time.Minute, "the third try does not end", func() bool { // what is asked below is asked between two tries
		_, runs := runOfUnit(t, unitName(h.id.String(), 1))
		return !runs
	})
	if last, ok := h.exitOf(t); !ok || last.Code != 75 {
		t.Errorf("a try while the store is away ended with %+v; want 75", last)
	}
	h.requireNothing(t, a.Address, "while the store is away")
	f.setHoldReads(false)
	poll(t, 3*time.Minute, "the volume did not come back with the store", func() bool { return h.volume(t).State == "serving" })
	h.requireServes(t, hostAnswer{Outcome: "serving", N: 1, Want: "run", Address: a.Address}, 1)
	if now := h.record(t).Epoch; now != epoch {
		t.Errorf("the epoch went from %d to %d: a restart is no claim", epoch, now)
	}
}

// What the program finds after a reboot is
// not the disk it has a permit for, or not the volume's copy. It says what it
// sees, starts nothing, makes nothing, and writes over nothing.
func TestBlock13Host_AfterARebootTheDiskIsNotRight(t *testing.T) {
	for _, c := range []struct {
		name, reason string
		change       func(t *testing.T, h *hosted) (back func())
	}{
		{"the disk is not mounted", "disk_not_here", func(t *testing.T, h *hosted) func() {
			h.w.d.unmount(t)
			return func() { h.w.d.mount(t) }
		}},
		{"the disk is empty", "disk_not_here", func(t *testing.T, h *hosted) func() {
			h.w.d.unmount(t)
			old := h.w.d.loop
			image := filepath.Join(t.TempDir(), "empty.img")
			runTool(t, "truncate", "-s", "2G", image)
			h.w.d.loop = runTool(t, "losetup", "--find", "--show", image)
			t.Cleanup(func() { runTool(t, "losetup", "-d", h.w.d.loop); h.w.d.loop = old })
			t.Cleanup(func() {
				for h.w.d.mounted(t) {
					h.w.d.unmount(t)
				}
			})
			runTool(t, "mkfs.xfs", "-q", "-f", h.w.d.loop)
			h.w.d.mount(t)
			return nil
		}},
		{"the mark has another number", "disk_not_here", func(t *testing.T, h *hosted) func() {
			return h.changed(t, h.w.d.mark(), "number", "another")
		}},
		{"the mark has another id", "disk_not_here", func(t *testing.T, h *hosted) func() {
			return h.changed(t, h.w.d.mark(), "id", "another")
		}},
		{"the permits cannot be read", "disk_not_known", func(t *testing.T, h *hosted) func() {
			return h.garbled(t, h.permit())
		}},
		{"the wish cannot be read", "wish_unknown", func(t *testing.T, h *hosted) func() { return h.garbled(t, h.file()) }},
		{"the volume's copy is gone", "no_copy_here", func(t *testing.T, h *hosted) func() {
			copies, err := filepath.Glob(filepath.Join(h.w.d.root(), "*"))
			if err != nil || len(copies) == 0 {
				t.Fatalf("no copy to move away: %v", err)
			}
			for i, p := range copies { // on the same disk and out of the way; the disk goes with the test
				if err := os.Rename(p, filepath.Join(h.w.d.at, fmt.Sprintf("moved-%d", i))); err != nil {
					t.Fatal(err)
				}
			}
			return nil
		}},
	} {
		t.Run(strings.ReplaceAll(c.name, " ", "-"), func(t *testing.T) {
			h := newHosted(t, newWished(t), true)
			a := h.call(t, "start", h.first(0))
			h.requireServes(t, a, 1)
			var back func()
			var record []byte
			var files map[string]string
			h.reboot(t, func() {
				back = c.change(t, h)
				record, files = h.recordBytes(t), contentsBelow(t, h.w.d.at)
			})
			// The program knows the volume by its wish, so a disk that is not here is
			// all that it can name.
			if strings.HasPrefix(c.reason, "disk_") {
				want := map[string]string{"disk_not_here": "not here", "disk_not_known": "not known"}[c.reason]
				poll(t, 90*time.Second, "list never says that the disk is "+want, func() bool {
					l, err := h.list()
					if err != nil {
						t.Fatal(err)
					}
					return len(l.Disks) == 1 && l.Disks[0].ID == h.disk && l.Disks[0].State == want
				})
			} else {
				h.down(t, c.reason)
			}
			h.requireNothing(t, a.Address, "after the reboot")
			wish, _ := os.ReadFile(h.file())
			if got := h.call(t, "start", h.again(1)); got.Outcome != "refused" || got.Reason != c.reason {
				t.Errorf("a start on what is not right: %+v; want refused as %s", got, c.reason)
			}
			if now, _ := os.ReadFile(h.file()); !bytes.Equal(now, wish) {
				t.Errorf("the refused start changed the wish from %q to %q", wish, now)
			}
			now := contentsBelow(t, h.w.d.at)
			if c.reason == "no_copy_here" { // a process looked for the copy: its exit record is how the program knows
				last, _ := h.exitOf(t)
				if last.Code != 78 || last.Reason != "named_open_refused" || last.Facts.WishNumber != 1 || last.Facts.BootID != bootID(t) {
					t.Errorf("the exit record is %+v; want 78, named_open_refused, of number 1 in this boot", last)
				}
				own := strings.TrimPrefix(h.exitFile(), h.w.d.at+"/")
				delete(now, own)
				delete(files, own)
			}
			if !maps.Equal(now, files) || !bytes.Equal(h.recordBytes(t), record) {
				t.Errorf("files were made, changed or taken away (%v, were %v), or the record changed", now, files)
			}
			if c.reason == "no_copy_here" { // the platform does not know that it served, and claims where it was
				if got := h.call(t, "start", h.first(1)); got.Outcome != "down" || got.Reason != c.reason || got.N != 2 {
					t.Errorf("a claim at the old position: %+v; want down, %s, number 2", got, c.reason)
				}
				h.requireNothing(t, a.Address, "after a claim at the old position")
				if files := h.w.files(t); slices.ContainsFunc(files, func(name string) bool { return !strings.HasPrefix(name, "moved-") }) || !bytes.Equal(h.recordBytes(t), record) {
					t.Errorf("a claim at the old position made files (%v) or changed the record", files)
				}
			}
			if back != nil {
				back()
				h.reboot(t, nil)
				poll(t, 2*time.Minute, "the right disk is back and the volume does not serve", func() bool { return h.volume(t).State == "serving" })
			}
		})
	}
}

// contentsBelow is every file below dir with the digest of its bytes, and every
// directory.
func contentsBelow(t *testing.T, dir string) map[string]string {
	t.Helper()
	all := map[string]string{}
	if err := filepath.WalkDir(dir, func(p string, e os.DirEntry, err error) error {
		if err != nil || p == dir {
			return err
		}
		name := strings.TrimPrefix(p, dir+"/")
		if all[name] = "not a file"; !e.Type().IsRegular() {
			return nil
		}
		f, err := os.Open(p)
		if err != nil {
			return err
		}
		defer f.Close()
		sum := sha256.New()
		_, err = io.Copy(sum, f)
		all[name] = hex.EncodeToString(sum.Sum(nil))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return all
}

// The guards' place is gone, as after a boot that did not make it. Whether a
// guard was there is not known, so nothing is started and the place is not made;
// when it is back, the volume comes by itself.
func TestBlock13Host_TheGuardsPlaceIsGone(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	a := h.call(t, "start", h.first(0))
	h.requireServes(t, a, 1)
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a.Address)

	away := guardPlace + "-away"
	if err := os.Rename(guardPlace, away); err != nil {
		t.Fatal(err)
	}
	back := func() error { return os.Rename(away, guardPlace) }
	t.Cleanup(func() {
		if _, err := os.Lstat(away); err == nil {
			if err := back(); err != nil {
				t.Error(err)
			}
		}
	})
	starts := h.starts(t)
	answer := h.later("start", h.again(2))
	poll(t, 90*time.Second, "list never says guard_unknown", func() bool { return h.volume(t).Reason == "guard_unknown" })
	if a := answered(t, answer, 90*time.Second, "the start without the guards' place"); a.Outcome != "at_work" || a.Reason != "guard_unknown" || a.N != 3 {
		t.Errorf("the start without the guards' place: %+v; want at_work, guard_unknown, number 3", a)
	}
	poll(t, 90*time.Second, "list does not go on to say guard_unknown", func() bool { return h.volume(t).Reason == "guard_unknown" }) // now it is the loop's word
	l, err := h.list()
	if err != nil || len(l.raw) != 1 || !strings.Contains(string(l.raw[0]), guardPlace) || !strings.Contains(string(l.raw[0]), "reboot the server") || strings.Contains(string(l.raw[0]), "systemd-tmpfiles") {
		t.Errorf("list shows %s (%v); want the place and that a reboot is the way out", l.raw, err)
	}
	h.requireNothing(t, a.Address, "without the guards' place")
	if h.starts(t) != starts {
		t.Errorf("a unit was started or stopped without the guards' place: %s", h.calls(t))
	}
	if _, err := os.Lstat(guardPlace); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the program made the guards' place itself (%v)", err)
	}
	h.requireWish(t, 3, "run")

	if err := back(); err != nil {
		t.Fatal(err)
	}
	poll(t, 2*time.Minute, "the place is back and the volume does not come by itself", func() bool { return h.volume(t).State == "serving" })
	h.requireServes(t, hostAnswer{Outcome: "serving", N: 3, Want: "run", Address: a.Address}, 3)
}

// changed gives one field of a file another value, garbled cuts the file in
// two; what they return puts the old bytes back.
func (h *hosted) changed(t *testing.T, file, field string, v any) (back func()) {
	t.Helper()
	return h.rewritten(t, file, func(b []byte) []byte {
		var m map[string]any
		if err := json.Unmarshal(b, &m); err != nil || m[field] == nil {
			t.Fatalf("%s has no %s: %v: %s", file, field, err, b)
		}
		m[field] = v
		b, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		return b
	})
}

func (h *hosted) garbled(t *testing.T, file string) (back func()) {
	t.Helper()
	return h.rewritten(t, file, func(b []byte) []byte { return b[:len(b)/2] })
}

func (h *hosted) rewritten(t *testing.T, file string, change func([]byte) []byte) (back func()) {
	t.Helper()
	old, err := os.ReadFile(file)
	if err == nil {
		err = os.WriteFile(file, change(slices.Clone(old)), 0o600) // the same file: its owner and mode stay
	}
	if err != nil {
		t.Fatal(err)
	}
	return func() {
		if err := os.WriteFile(file, old, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// The door is for root: it has no other check in this version.
func TestBlock13Host_TheDoorIsForRootOnly(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	ask := func(as ...string) (string, error) {
		out, err := exec.Command("setpriv", slices.Concat(as, []string{"curl", "-sS", "--max-time", "10", "--unix-socket", hostDoor, "http://host/list"})...).CombinedOutput()
		return string(out), err
	}
	if out, err := ask("--reuid=0"); err != nil || !strings.Contains(out, h.disk) {
		t.Fatalf("the control: root asks in the same way: %v: %s", err, out)
	}
	for _, user := range []string{"daemon", "nobody"} { // the volumes' own user is not let in either
		if out, err := ask("--reuid="+user, "--regid=nogroup", "--clear-groups"); err == nil || !strings.Contains(out, "ermission denied") && !strings.Contains(out, "connect") {
			t.Errorf("%s asks at the door: %v: %s; want that it cannot connect", user, err, out)
		}
	}
	st, err := os.Stat(hostDoor)
	if err != nil || st.Mode().Perm() != 0o600 || st.Sys().(*syscall.Stat_t).Uid != 0 {
		t.Errorf("the door: %v, %v; want 0600, of root", st, err)
	}
}

// The volumes' user reads its permit and its wish and writes neither; nobody
// else reads them: who can open a permit can lock it and hold up every start.
func TestBlock13Host_WhoMayReadPermitsAndWishes(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	h.requireServes(t, h.call(t, "start", h.first(0)), 1)
	as := func(user, group, test, path string) bool {
		err := exec.Command("setpriv", "--reuid="+user, "--regid="+group, "--clear-groups", "test", test, path).Run()
		var exit *exec.ExitError
		if err != nil && (!errors.As(err, &exit) || exit.ExitCode() != 1) {
			t.Fatalf("test %s %s as %s: %v", test, path, user, err)
		}
		return err == nil
	}
	for path, mode := range map[string]os.FileMode{permitPlace: 0o750, h.permit(): 0o640, filepath.Dir(h.file()): 0o750, h.file(): 0o640} {
		st, err := os.Stat(path)
		if err != nil || st.Mode().Perm() != mode || st.Sys().(*syscall.Stat_t).Uid != 0 {
			t.Errorf("%s: %v, %v; want %o, of root", path, st, err, mode)
		}
		if !as("daemon", "daemon", "-r", path) || as("daemon", "daemon", "-w", path) {
			t.Errorf("%s: the volumes' user must read it and not write it", path)
		}
		if as("nobody", "nogroup", "-r", path) || as("nobody", "nogroup", "-w", path) {
			t.Errorf("%s: another user can read or write it", path)
		}
	}
}

// One program per server, and it alone starts named volumes there.
func TestBlock13Host_OneStarterPerServer(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	a := h.call(t, "start", h.first(0))
	run := h.requireServes(t, a, 1)
	second := h.w.p.h.start(t, "host-second", h.w.p.h.cli, "host")
	if code := exited(t, second, 30*time.Second, "a second program on this server"); code == 0 || !second.has("another `sw-block host` runs on this server") {
		t.Errorf("a second program ended with %d; want an error that names the first one; its log ends:\n%s", code, second.tail(5))
	}
	if _, err := h.list(); err != nil {
		t.Errorf("the first program's door is gone after the second one: %v", err)
	}
	h.requireSameRun(t, run)

	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a.Address)
	before, record := h.w.files(t), h.recordBytes(t)
	v := h.w.byHand(t, "by-hand")
	if served := ended(t, v, h.w.a.nvme); served {
		t.Fatal("a start by hand SERVES on a server that has the program")
	}
	if code := exited(t, v, time.Second, "the start by hand"); code != 78 || !v.has("sw-block host") {
		t.Errorf("the start by hand ended with %d; want 78 and the program named; its log ends:\n%s", code, v.tail(5))
	}
	if now := h.w.files(t); !slices.Equal(now, before) || !bytes.Equal(h.recordBytes(t), record) {
		t.Errorf("the start by hand made files (%v, were %v) or changed the record", now, before)
	}
}

// What the program sets itself is not for the platform to give. What is not on the list of the allowed
// arguments is refused by name, also one that nobody knows.
func TestBlock13Host_WhatACallMayNotSay(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	for _, own := range [][]string{{"--server-id", "s9"}, {"--nvme-listen", "0.0.0.0:4420"}, {"--status-addr", "0.0.0.0:1"}, {"--data-addr", "0.0.0.0:2"},
		{"--ctrl-addr", "0.0.0.0:3"}, {"--durable-root", "/tmp"}, {"--chunk-filer", "other:1"}, {"--chunk-path", "/other"}, {"--named-volume", "other"},
		{"--disk-root", "/tmp"}, {"--wish", "/tmp/w"}, {"-server-id=s9"},
		{"--disk-permit", "/tmp/p,1"}, {"--allow-external-nvme-bind"}, {"--no-such-flag", "1"}, {"--at", h.id.String() + ",1"}} {
		args := h.first(0)
		args["args"] = slices.Concat(theirs, own)
		if a := h.requireRefused(t, "start", args, "not_for_a_call"); !strings.Contains(a.Detail, strings.TrimLeft(strings.Split(own[0], "=")[0], "-")) {
			t.Errorf("the refusal of %v does not name it: %s", own, a.Detail)
		}
	}
	if files := h.w.files(t); len(files) != 0 {
		t.Errorf("the refused starts left files: %v", files)
	}
	a := h.call(t, "start", h.first(0))
	h.requireServes(t, a, 1)
	if holder := h.record(t).Holder; holder != h.holder(t)+"/r1" {
		t.Errorf("the record names the holder %q; want the disk's %q", holder, h.holder(t))
	}
}

// holder is the name that new volumes on h's disk get, as list shows it: the
// disk's id and the first 16 characters of the number in its mark.
func (h *hosted) holder(t *testing.T) string {
	t.Helper()
	var mark struct{ Number string }
	b, err := os.ReadFile(h.w.d.mark())
	if err == nil {
		err = json.Unmarshal(b, &mark)
	}
	if err != nil || len(mark.Number) < 16 {
		t.Fatalf("the disk's number is %q: %v", mark.Number, err)
	}
	want := h.disk + ":" + mark.Number[:16]
	poll(t, 30*time.Second, "list never shows the disk with the holder "+want, func() bool { // a new program has to look at it first
		l, err := h.list()
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range l.Disks {
			if d.ID == h.disk {
				return d.Holder == want
			}
		}
		return false
	})
	return want
}

// Two servers take a disk under the same id: the records of their volumes name
// two holders, and neither takes the other's volume for its own. The two are one
// machine here, one after the other, each with its own disk.
func TestBlock13Host_TwoServersWithTheSameDiskID(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	other := h.beside(t, "n2")
	h.requireServes(t, h.call(t, "start", h.first(0)), 1)
	one, name := h.holder(t), h.record(t).Holder
	if name != one+"/r1" {
		t.Errorf("the first server's volume is held by %q; want %q", name, one+"/r1")
	}
	h.killed(t)
	if now := h.holder(t); now != one {
		t.Errorf("after a new start of the program the disk's holder is %q; was %q", now, one)
	}
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, h.present(t).Address)
	h.requireServes(t, h.call(t, "start", h.again(2)), 3)
	if now := h.record(t).Holder; now != name {
		t.Errorf("after another start the volume is held by %q; was %q", now, name)
	}
	h.requireStopped(t, h.call(t, "stop", h.seen(3)), 4, h.present(t).Address)

	// The second server: none of the first one's disks, permits or guards.
	h.m.kill(t)
	h.remove(t, h.permit())
	d := h.emptyDisk(t, h.disk)
	t.Cleanup(func() { other.end(t) }) // its volume is on the second disk
	w := *h.w
	w.d = d
	h.w, other.w = &w, &w
	h.setup.Server += "-other"
	h.write(t, hostSetupFile, h.setup)
	h.start(t)
	other.sees(h)
	a := h.call(t, "take-disk", map[string]any{"path": d.at, "id": h.disk, "no_serial": true})
	two := h.holder(t)
	if a.Outcome != "taken" || a.Holder != two || two == one {
		t.Fatalf("the second server's take-disk: %+v, list says %q; want taken, the same name twice, and not the first server's %q", a, two, one)
	}
	other.requireServes(t, other.call(t, "start", other.first(0)), 1)
	if now := other.record(t).Holder; now != two+"/r1" {
		t.Errorf("the second server's volume is held by %q; want %q", now, two+"/r1")
	}
	// The first server's volume is not here, and the record says whose it is.
	was := h.recordBytes(t)
	args := h.first(0)
	args["at"] = h.record(t).Gen
	if a := h.requireNotTaken(t, args, "not_at_version"); !strings.Contains(a.Detail, name) {
		t.Errorf("the start of the first server's volume here does not name its holder %q: %s", name, a.Detail)
	}
	if !bytes.Equal(h.recordBytes(t), was) {
		t.Error("that start changed the record")
	}
}

// A volume that was made before the number was in the name keeps its name: it is
// restarted as itself, also after a reboot, and the record's holder and claim stay.
func TestBlock13Host_AVolumeWithTheOldHoldersName(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	held := h.holdUnits(t)
	h.write(t, held(h), "")
	start := h.later("start", h.first(0))
	unit := unitName(h.id.String(), 1)
	poll(t, 60*time.Second, "the unit is not there", func() bool { _, ok := runOfUnit(t, unit); return ok })
	b, err := os.ReadFile(h.file())
	if err != nil {
		t.Fatal(err)
	}
	long := []byte(strconv.Quote(h.holder(t)))
	if bytes.Count(b, long) != 1 {
		t.Fatalf("the wish does not name the holder %s once: %s", long, b)
	}
	if err := rewriteInPlace(h.file(), bytes.Replace(b, long, []byte(strconv.Quote(h.disk)), 1)); err != nil { // as an earlier program wrote it
		t.Fatal(err)
	}
	h.remove(t, held(h))
	h.requireServes(t, answered(t, start, 2*time.Minute, "the first start"), 1)
	was := h.record(t)
	if was.Holder != h.disk+"/r1" {
		t.Fatalf("the control: the volume is held by %q; want the old name %q", was.Holder, h.disk+"/r1")
	}
	h.killed(t)
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, h.present(t).Address)
	h.requireServes(t, h.call(t, "start", h.again(2)), 3)
	same := func(after string) {
		if now := h.record(t); now.Holder != was.Holder || now.ClaimID != was.ClaimID || now.Epoch != was.Epoch {
			t.Errorf("after %s the record is held by %q in epoch %d, claim %s; was %q, %d, %s", after, now.Holder, now.Epoch, now.ClaimID, was.Holder, was.Epoch, was.ClaimID)
		}
	}
	same("a restart")
	h.requireStopped(t, h.call(t, "stop", h.seen(3)), 4, h.present(t).Address)
	whole := h.first(4) // this call gives all arguments again, and the name is not one of them
	whole["at"] = h.record(t).Gen
	h.requireServes(t, h.call(t, "start", whole), 5)
	same("a start call with all arguments")
	h.reboot(t, nil)
	poll(t, 2*time.Minute, "the volume does not serve after a reboot", func() bool { return h.volume(t).State == "serving" })
	same("a reboot")
}

// The refusals of a taking: one mark, never written over; a mark
// without its permit is refused with what is on the disk, and nobody is told to
// format it.
func TestBlock13Host_TakingADisk(t *testing.T) {
	take := func(h *hosted, id string) map[string]any {
		return map[string]any{"path": h.w.d.at, "id": id, "no_serial": true}
	}
	refused := func(t *testing.T, h *hosted, args map[string]any, reason string) hostAnswer {
		t.Helper()
		before, _ := os.ReadFile(h.w.d.mark())
		a := h.call(t, "take-disk", args)
		if a.Outcome != "refused" || a.Reason != reason {
			t.Errorf("take-disk %v: %+v; want refused as %s", args, a, reason)
		}
		if after, _ := os.ReadFile(h.w.d.mark()); !bytes.Equal(before, after) {
			t.Errorf("the refused take-disk changed the mark from %q to %q", before, after)
		}
		if strings.Contains(strings.ToLower(a.Detail), "format") {
			t.Errorf("the refusal speaks of formatting: %s", a.Detail)
		}
		return a
	}
	t.Run("twice-and-under-another-id", func(t *testing.T) {
		h := newHosted(t, newWished(t), true)
		for _, p := range []string{h.w.d.mark(), h.permit()} {
			if st, err := os.Stat(p); err != nil || st.Mode().Perm()&0o022 != 0 {
				t.Errorf("%s: %v, %v; want a file that only its owner may write", p, st, err)
			}
		}
		if a := h.call(t, "take-disk", take(h, h.disk)); a.Outcome != "taken" {
			t.Errorf("the same call again: %+v; want taken", a)
		}
		refused(t, h, take(h, h.disk+"-b"), "disk_has_a_mark")
		elsewhere := filepath.Join(filepath.Dir(h.w.d.at), "elsewhere")
		if err := os.Mkdir(elsewhere, 0o755); err != nil {
			t.Fatal(err)
		}
		runTool(t, "mount", "--bind", h.w.d.at, elsewhere)
		t.Cleanup(func() { runTool(t, "umount", elsewhere) })
		again := take(h, h.disk)
		again["path"] = elsewhere
		if a := refused(t, h, again, "path_differs"); !strings.Contains(a.Detail, elsewhere) || !strings.Contains(a.Detail, h.w.d.at) {
			t.Errorf("the refusal does not show both paths: %s", a.Detail)
		}
	})
	t.Run("no-mount-a-file-and-a-permit-that-is-there", func(t *testing.T) {
		h := newHosted(t, newWished(t), false)
		below := take(h, h.disk)
		below["path"] = filepath.Dir(h.w.d.at)
		refused(t, h, below, "no_mount")
		plain := take(h, h.disk)
		delete(plain, "no_serial")
		refused(t, h, plain, "no_serial") // a loop device tells none
		file := filepath.Join(h.w.d.at, "somebody's")
		h.write(t, file, "data")
		refused(t, h, take(h, h.disk), "disk_not_empty")
		h.remove(t, file)
		h.write(t, h.permit(), map[string]any{"format": 1, "id": h.disk, "number": "1", "serial": "", "path": h.w.d.at})
		refused(t, h, take(h, h.disk), "permit_is_there")
		if _, err := os.Lstat(h.w.d.mark()); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the disk has a mark after refusals only: %v", err)
		}
	})
	t.Run("others-may-write-the-permits", func(t *testing.T) {
		h := newHosted(t, newWished(t), false)
		if err := os.Chmod(permitPlace, 0o777); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(permitPlace, 0o750) })
		refused(t, h, take(h, h.disk), "permits_not_private")
	})
	t.Run("two-at-once", func(t *testing.T) {
		h := newHosted(t, newWished(t), false)
		other := *h
		other.disk = h.disk + "-b"
		t.Cleanup(func() { other.remove(t, other.permit()) })
		one, two := h.later("take-disk", take(h, h.disk)), h.later("take-disk", take(h, other.disk))
		a, b := answered(t, one, time.Minute, "one of two takings"), answered(t, two, time.Minute, "the other taking")
		if (a.Outcome == "taken") == (b.Outcome == "taken") {
			t.Fatalf("two takings of one disk: %+v and %+v; want exactly one taken", a, b)
		}
		id := h.disk
		if b.Outcome == "taken" {
			id = other.disk
		}
		if got := h.field(t, h.w.d.mark(), "id"); got != id {
			t.Errorf("the mark is for %v; want the one that was taken, %s", got, id)
		}
	})
	for _, step := range []struct {
		name, calls string
		only        func(h *hosted) string
		pattern     func(h *hosted) string
		marked      bool
	}{
		{"cut-before-the-mark-is-synced", syncs, func(*hosted) string { return "" },
			func(h *hosted) string { return `sync\(\d+<` + regexp.QuoteMeta(h.w.d.at) + `/[^>/]+>` }, false},
		{"cut-before-the-mark-has-its-name", "link,linkat", func(*hosted) string { return "" },
			func(h *hosted) string { return `link\w*\(.*sw-block-disk\.json"` }, false},
		{"cut-before-the-disk-is-synced", syncs, func(h *hosted) string { return h.w.d.at },
			func(h *hosted) string { return `sync\(\d+<` + regexp.QuoteMeta(h.w.d.at) + `>` }, true},
		{"cut-before-the-permit-has-its-name", "link,linkat", func(h *hosted) string { return h.permit() },
			func(h *hosted) string { return `link\w*\(.*` + regexp.QuoteMeta(h.disk) + `"` }, true},
	} {
		t.Run(step.name, func(t *testing.T) {
			h := newHosted(t, newWished(t), false)
			tracer := h.inject(t, step.calls, "signal=KILL:when=1", step.only(h))
			_ = h.later("take-disk", take(h, h.disk))
			h.killedIn(t, tracer, step.pattern(h))
			_, err := os.Lstat(h.w.d.mark())
			if marked := err == nil; marked != step.marked {
				t.Fatalf("the disk has a mark: %t; want %t: the test did not cut where it says", marked, step.marked)
			}
			h.start(t)
			if !step.marked {
				refused(t, h, take(h, h.disk), "taking_not_safe") // nobody knows how far it came
				h.remove(t, takingNote)                           // as a reboot does
				if a := h.call(t, "take-disk", take(h, h.disk)); a.Outcome != "taken" {
					t.Errorf("the same call after a cut before the mark: %+v; want taken", a)
				}
				return
			}
			a := refused(t, h, take(h, h.disk), "mark_without_permit")
			if a.Server != "s1" || len(a.Volumes) != 0 || !strings.Contains(a.Detail, "this version cannot take") {
				t.Errorf("the refusal: %+v; want the server of the mark, no volumes, and that this version cannot take the disk back", a)
			}
			if a := h.call(t, "start", h.first(0)); a.Outcome != "refused" || a.Reason != "disk_not_here" {
				t.Errorf("a start on a disk without a permit: %+v; want refused", a)
			}
		})
	}
	t.Run("from-another-server-with-volumes", func(t *testing.T) {
		h := newHosted(t, newWished(t), true)
		a := h.call(t, "start", h.first(0))
		h.requireServes(t, a, 1)
		h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a.Address)
		h.m.kill(t)
		h.remove(t, h.permit()) // as on the server that it comes to
		h.changed(t, h.w.d.mark(), "server", "s7")
		h.start(t)
		got := refused(t, h, take(h, h.disk), "mark_without_permit")
		if got.Server != "s7" || !slices.Equal(got.Volumes, []string{h.id.String()}) {
			t.Errorf("the refusal shows server %q and volumes %v; want s7 and %s", got.Server, got.Volumes, h.id)
		}
	})
}

func (h *hosted) field(t *testing.T, file, name string) any {
	t.Helper()
	var m map[string]any
	b, err := os.ReadFile(file)
	if err == nil {
		err = json.Unmarshal(b, &m)
	}
	if err != nil {
		t.Fatal(err)
	}
	return m[name]
}

// What happens to a unit behind the program's back. A kill leaves the guard:
// the volume stays down, also for a new call. A stop by hand ends clean: nobody
// asked for it, so it is not made good without a call, and a call serves.
func TestBlock13Host_AUnitThatEndsByItself(t *testing.T) {
	for _, c := range []struct {
		name, reason string
		end          func(t *testing.T, r aRun)
		guard        bool
	}{
		{"killed", "unclean_end", func(t *testing.T, r aRun) {
			if err := syscall.Kill(r.pid, syscall.SIGKILL); err != nil {
				t.Fatal(err)
			}
		}, true},
		{"stopped-by-hand", "ended_unasked", func(t *testing.T, r aRun) { runTool(t, "systemctl", "stop", r.unit) }, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHosted(t, newWished(t), true)
			a := h.call(t, "start", h.first(0))
			run := h.requireServes(t, a, 1)
			gone, starts := watched(t, run), h.starts(t)
			c.end(t, run)
			poll(t, 2*time.Minute, "the process stays", gone)
			// The same after the program itself was started again: it is the same boot.
			for _, when := range []string{"after its end", "after its end, with the program started again"} {
				h.down(t, c.reason)
				until := time.Now().Add(10 * time.Second)
				poll(t, time.Minute, "", func() bool {
					h.requireNothing(t, a.Address, when)
					return time.Now().After(until) || t.Failed()
				})
				if now := h.starts(t); now != starts {
					t.Errorf("%s: the program started it: %s", when, h.calls(t))
				}
				h.killed(t)
			}
			h.down(t, c.reason)
			h.requireGuard(t, c.guard, "after its end")
			h.requireWish(t, 1, "run")
			if c.guard {
				h.requireRefused(t, "start", h.again(1), "unclean_end")
				return
			}
			h.requireServes(t, h.call(t, "start", h.again(1)), 2)
		})
	}
}

// secondDisk is another empty disk of the server, taken as id.
func (h *hosted) secondDisk(t *testing.T, id string) *dataDisk {
	t.Helper()
	d := h.emptyDisk(t, id)
	if a := h.call(t, "take-disk", map[string]any{"path": d.at, "id": id, "no_serial": true}); a.Outcome != "taken" {
		t.Fatalf("take-disk of the second disk: %+v", a)
	}
	return d
}

// emptyDisk is another empty disk of the server, for id.
func (h *hosted) emptyDisk(t *testing.T, id string) *dataDisk {
	t.Helper()
	d := newDataDisk(t)
	t.Cleanup(func() { h.m.kill(t) }) // before the second disk is unmounted: the program reads it now and then
	for _, p := range []string{d.mark(), d.root()} {
		if err := os.Remove(p); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chmod(filepath.Dir(d.at), 0o755); err != nil { // the test's own directory: the volumes' user goes through it
		t.Fatal(err)
	}
	t.Cleanup(func() { h.remove(t, filepath.Join(permitPlace, id)) })
	return d
}

// A volume has one wish on the whole server.
func TestBlock13Host_OneWishOnTheWholeServer(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	d := h.secondDisk(t, h.disk+"-b")
	a := h.call(t, "start", h.first(0))
	h.requireServes(t, a, 1)
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a.Address)
	before := filesBelow(t, d.at)
	for _, seen := range []uint64{0, 2} {
		args := h.first(seen)
		args["disk"] = h.disk + "-b"
		if a := h.call(t, "start", args); a.Outcome != "refused" || seen == 2 && a.Reason != "on_another_disk" || a.N != 2 {
			t.Errorf("a first start on the second disk with seen %d: %+v; want refused, number 2 (on_another_disk with the present number)", seen, a)
		}
	}
	h.requireWish(t, 2, "stopped")
	if now := filesBelow(t, d.at); !slices.Equal(now, before) {
		t.Errorf("the second disk has %v now, had %v", now, before)
	}
}

// A copy whose wish is gone. The program shows it and leaves it alone.
func TestBlock13Host_ACopyWithoutItsWish(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	a := h.call(t, "start", h.first(0))
	h.requireServes(t, a, 1)
	var files []string
	h.reboot(t, func() { h.remove(t, h.file()); files = filesBelow(t, h.w.d.at) })
	v := h.down(t, "no_wish")
	if v.Disk != h.disk || v.N != 0 {
		t.Errorf("list shows %+v; want the copy on %s with no number", v, h.disk)
	}
	h.requireRefused(t, "start", h.again(0), "no_wish")
	h.requireNothing(t, a.Address, "without a wish")
	if now := filesBelow(t, h.w.d.at); !slices.Equal(now, files) {
		t.Errorf("the disk has %v now, had %v", now, files)
	}
}

// Twelve volumes should run and the store does not answer. Never more than
// eight are on their way in their first 60 s, first while each start is held
// before the real tool, then while each process waits for the store. The next test has the
// starts that take longer.
func TestBlock13Host_EightStartsAtOnce(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	all := []*hosted{h}
	for i := 2; i <= 12; i++ {
		all = append(all, h.beside(t, fmt.Sprintf("n%d", i)))
	}
	for _, v := range all {
		a := v.call(t, "start", v.first(0))
		if a.Outcome != "serving" {
			t.Fatalf("%s: %+v", v.name, a)
		}
	}
	h.allOff(t, all)
	filer := h.w.p.env.cluster.procs["filer"].cmd.Process
	if err := filer.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = filer.Signal(syscall.SIGCONT) })
	h.at(t, "hold-all", "")
	h.start(t)
	held := func() int {
		names, err := filepath.Glob(filepath.Join(h.tools, "all-*"))
		if err != nil {
			t.Fatal(err)
		}
		return len(names)
	}
	poll(t, time.Minute, "eight starts were never on their way", func() bool { return held() >= 8 })
	until := time.Now().Add(5 * time.Second)
	poll(t, time.Minute, "", func() bool { return time.Now().After(until) })
	if n := held(); n != 8 {
		t.Errorf("%d starts are on their way; want 8", n)
	}
	h.remove(t, filepath.Join(h.tools, "hold-all"))
	most := 0
	until = time.Now().Add(30 * time.Second)
	for time.Now().Before(until) { // as often as systemd answers
		n := len(strings.Fields(runTool(t, "sh", "-c", "systemctl list-units --plain --no-legend --state=active,activating 'sw-block-vol-*' | cut -d' ' -f1")))
		most = max(most, n)
	}
	if most != 8 {
		t.Errorf("at most %d processes waited for the store at once; want 8", most)
	}
	if err := filer.Signal(syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	for _, v := range all {
		v.sees(h)
		poll(t, 5*time.Minute, v.name+" does not serve after the store is back", func() bool { return v.volume(t).State == "serving" })
	}
}

// allOff is a reboot of a server with many volumes, without the start after it.
func (h *hosted) allOff(t *testing.T, all []*hosted) {
	t.Helper()
	h.m.kill(t)
	for _, v := range all {
		runTool(t, "systemctl", "stop", unitName(v.id.String(), 1))
		h.remove(t, filepath.Join(guardPlace, v.id.String()))
		v.endedInAnotherBoot(t)
		v.setBootOfWish(t, anotherBoot)
	}
}

// holdUnits puts a shell before the volumes' program: the unit is there and its
// process waits while there is the volume's file from held; then it becomes the
// volume's own process.
func (h *hosted) holdUnits(t *testing.T) (held func(v *hosted) string) {
	t.Helper()
	shell := filepath.Join(h.tools, "blockvolume")
	script := fmt.Sprintf(`#!/bin/sh
w=${2##*/}
while [ -e %q/held-${w%%.json} ]; do sleep 0.1; done
exec %q "$@"
`, h.tools, h.setup.Blockvolume)
	if err := os.WriteFile(shell, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	h.m.kill(t)
	h.setup.Blockvolume = shell
	h.write(t, hostSetupFile, h.setup)
	h.start(t)
	return func(v *hosted) string { return filepath.Join(h.tools, "held-"+v.id.String()) }
}

// startsOf are the calls that started the unit of number n.
func (h *hosted) startsOf(t *testing.T, n uint64) (calls []string) {
	t.Helper()
	unit := regexp.MustCompile(startOf(h.id, n))
	for _, l := range strings.Split(h.calls(t), "\n") {
		if unit.MatchString(l) {
			calls = append(calls, l)
		}
	}
	return calls
}

// onTheWay are the runs of number 1 that are there.
func onTheWay(t *testing.T, of []*hosted) (runs []aRun) {
	t.Helper()
	for _, v := range of {
		if r, ok := runOfUnit(t, unitName(v.id.String(), 1)); ok {
			runs = append(runs, r)
		}
	}
	return runs
}

// Eight starts of one disk take longer than the start limit of 60 s. Their
// places are free again then and not before, so the volumes of another disk
// start; the eight go on and are not started again. Eight is a pace.
func TestBlock13Host_SlowStartsDoNotHoldUpAnotherDisk(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	d := h.secondDisk(t, h.disk+"-b")
	held := h.holdUnits(t)
	slow, others := []*hosted{h}, []*hosted{}
	for i := 2; i <= 8; i++ {
		slow = append(slow, h.beside(t, fmt.Sprintf("n%d", i)))
	}
	for i := 9; i <= 10; i++ {
		v, w := h.beside(t, fmt.Sprintf("n%d", i)), *h.w
		w.d = d
		v.w, v.disk = &w, h.disk+"-b"
		others = append(others, v)
	}
	all := slices.Concat(slow, others)
	for _, v := range all {
		if a := v.call(t, "start", v.first(0)); a.Outcome != "serving" {
			t.Fatalf("%s: %+v", v.name, a)
		}
	}
	h.allOff(t, all)
	for _, v := range slow {
		h.write(t, held(v), "")
	}
	d.unmount(t) // it comes when the places are taken
	began := time.Now()
	h.start(t)
	for _, v := range all {
		v.sees(h)
	}
	poll(t, 30*time.Second, "the eight starts are not on their way", func() bool { return len(onTheWay(t, slow)) == 8 })
	taken, runs := time.Now(), onTheWay(t, slow)
	d.mount(t)
	here := false
	poll(t, 90*time.Second, "", func() bool {
		if early := onTheWay(t, others); len(early) > 0 {
			t.Fatalf("a ninth start %s after the first: %+v; want none before 60 s", time.Since(began), early)
		}
		l, err := h.list()
		if err != nil {
			t.Fatal(err)
		}
		for _, disk := range l.Disks {
			here = here || disk.ID == h.disk+"-b" && disk.State == "here"
		}
		return time.Since(began) > 55*time.Second
	})
	if now := onTheWay(t, slow); !slices.Equal(now, runs) {
		t.Fatalf("at 55 s there are %+v; want the eight of before: %+v", now, runs)
	}
	if !here {
		t.Fatal("the other disk was never here while the places were taken: the test shows nothing")
	}
	poll(t, time.Until(taken.Add(75*time.Second)), "the places of the slow starts are not free again after 60 s", func() bool { return len(onTheWay(t, others)) == 2 })
	for _, v := range others {
		poll(t, time.Minute, v.name+" of the other disk does not serve", func() bool { return v.volume(t).State == "serving" })
	}
	if now := onTheWay(t, slow); !slices.Equal(now, runs) {
		t.Errorf("after 60 s there are %+v; want the eight of before: %+v", now, runs)
	}
	for _, v := range slow {
		if l := v.volume(t); l.State != "starting" || l.N != 1 {
			t.Errorf("list shows %+v for a start that is on its way; want starting, number 1", l)
		}
	}
	for _, v := range slow {
		h.remove(t, held(v))
	}
	for i, v := range slow {
		poll(t, 2*time.Minute, v.name+" does not serve after it could go on", func() bool { return v.volume(t).State == "serving" })
		v.requireSameRun(t, runs[i])
	}
	for _, v := range all {
		if n := len(v.startsOf(t, 1)); n != 2 { // the call's, and one after the reboot
			t.Errorf("%s was started %d times; want 2", v.name, n)
		}
	}
}

// The program is killed while eight starts are on their way. For the next
// one they take the eight places too, until they are 60 s old themselves; it
// starts nothing that is there already.
func TestBlock13Host_KilledWhileEightStart(t *testing.T) {
	t.Run("the next one comes while they are young", func(t *testing.T) { killedWhileEightStart(t, 20*time.Second) })
	t.Run("the next one comes when they are old", func(t *testing.T) { killedWhileEightStart(t, 70*time.Second) })
}

// killedWhileEightStart: the program is killed 20 s after the eight starts, and
// the next one comes back after them.
func killedWhileEightStart(t *testing.T, back time.Duration) {
	h := newHosted(t, newWished(t), true)
	held := h.holdUnits(t)
	all := []*hosted{h}
	for i := 2; i <= 17; i++ {
		all = append(all, h.beside(t, fmt.Sprintf("n%d", i)))
	}
	for _, v := range all {
		if a := v.call(t, "start", v.first(0)); a.Outcome != "serving" {
			t.Fatalf("%s: %+v", v.name, a)
		}
	}
	h.allOff(t, all)
	for _, v := range all {
		h.write(t, held(v), "")
	}
	began := time.Now()
	h.start(t)
	poll(t, 30*time.Second, "the eight starts are not on their way", func() bool { return len(onTheWay(t, all)) >= 8 })
	taken := time.Now()
	first := onTheWay(t, all)
	if len(first) != 8 {
		t.Fatalf("%d starts are on their way; want 8", len(first))
	}
	only := func(until time.Time) {
		t.Helper()
		poll(t, 90*time.Second, "", func() bool {
			if now := onTheWay(t, all); !slices.Equal(now, first) {
				t.Fatalf("%s after the first start there are %+v; want the eight of before and no other: %+v", time.Since(began), now, first)
			}
			return time.Now().After(until)
		})
	}
	only(taken.Add(20 * time.Second))
	h.m.kill(t)
	limit := 75 * time.Second
	if back > startLimitOfHost {
		only(taken.Add(back))
		limit = back + 15*time.Second // at once: the eight take no place
	}
	h.start(t)
	for _, v := range all {
		v.sees(h)
	}
	if back < startLimitOfHost {
		only(began.Add(55 * time.Second))
	}
	poll(t, time.Until(taken.Add(limit)), "the next starts do not come", func() bool { return len(onTheWay(t, all)) >= 16 })
	if n := len(onTheWay(t, all)); n != 16 {
		t.Errorf("%d starts are on their way; want 16: 8 slow ones and 8 new ones", n)
	}
	for _, r := range first {
		h.requireSameRun(t, r)
	}
	for _, v := range all {
		h.remove(t, held(v))
	}
	for _, v := range all {
		poll(t, 3*time.Minute, v.name+" does not serve after it could go on", func() bool { return v.volume(t).State == "serving" })
		if n := len(v.startsOf(t, 1)); n != 2 { // the call's, and one after the reboot
			t.Errorf("%s was started %d times; want 2", v.name, n)
		}
	}
	for _, r := range first {
		h.requireSameRun(t, r)
	}
}

// diskState is what list says of the disk; "": nothing.
func (h *hosted) diskState(t *testing.T) string {
	t.Helper()
	l, err := h.list()
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range l.Disks {
		if d.ID == h.disk {
			return d.State
		}
	}
	return ""
}

// requireUnused: the permit of the disk is there and perhaps not safe. The disk
// is not used: list, a first start and the same taking again.
func (h *hosted) requireUnused(t *testing.T, when string) {
	t.Helper()
	if _, err := os.Lstat(h.permit()); err != nil {
		t.Fatalf("%s: there is no permit (%v): the test shows nothing", when, err)
	}
	record, asked := h.recordBytes(t), len(h.startsOf(t, 1))
	if s := h.diskState(t); s != "not known" {
		t.Errorf("%s: list shows the disk as %q; want not known", when, s)
	}
	if a := h.call(t, "start", h.first(0)); a.Outcome != "refused" || a.Reason != "disk_not_known" {
		t.Errorf("%s: a first start: %+v; want refused, disk_not_known", when, a)
	}
	if a := h.call(t, "take-disk", map[string]any{"path": h.w.d.at, "id": h.disk, "no_serial": true}); a.Outcome != "refused" || a.Reason != "disk_not_known" && a.Reason != "at_work" {
		t.Errorf("%s: the same taking again: %+v; want refused, disk_not_known or at_work", when, a)
	}
	if _, err := os.Lstat(h.file()); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("%s: there is a wish (%v)", when, err)
	}
	if now := len(h.startsOf(t, 1)); now != asked || !bytes.Equal(h.recordBytes(t), record) {
		t.Errorf("%s: a unit was asked for (%d, was %d) or the record changed", when, now, asked)
	}
	h.requireNothing(t, "", when)
}

// A permit has its name before the directory of the
// permits is synced, and a power loss can take it away until then. A note under
// /run says so, and if the taking does not come to its end it stays until the
// next boot.
func TestBlock13Host_APermitThatIsSeenAndNotSafe(t *testing.T) {
	hold := fmt.Sprintf("delay_enter=%d", (3 * time.Minute).Microseconds())
	take := func(h *hosted) map[string]any {
		return map[string]any{"path": h.w.d.at, "id": h.disk, "no_serial": true}
	}
	held := func(t *testing.T, h *hosted) {
		t.Helper()
		poll(t, 30*time.Second, "the sync of the permits' directory is not held", func() bool { return h.inSyncOf(t, permitPlace) != 0 })
	}
	served := func(t *testing.T, h *hosted) {
		t.Helper()
		poll(t, 30*time.Second, "the disk is not used after its taking", func() bool { return h.diskState(t) == "here" })
		h.requireServes(t, h.call(t, "start", h.first(0)), 1)
	}
	// withAnother has a first disk in use, and a second volume for an empty one.
	withAnother := func(t *testing.T) (h, other *hosted) {
		h = newHosted(t, newWished(t), true)
		other = h.beside(t, "n2")
		w := *h.w
		w.d = h.emptyDisk(t, h.disk+"-b")
		other.w, other.disk = &w, h.disk+"-b"
		return h, other
	}
	t.Run("while the taking syncs it", func(t *testing.T) {
		h := newHosted(t, newWished(t), false)
		tracer := h.inject(t, syncs, hold, permitPlace)
		c := h.later("take-disk", take(h))
		held(t, h)
		poll(t, 10*time.Second, "list does not show the disk", func() bool { return h.diskState(t) != "" })
		h.requireUnused(t, "while the sync is held")
		if h.inSyncOf(t, permitPlace) == 0 {
			t.Fatal("the sync has ended: the test shows nothing")
		}
		tracer.kill(t)
		if a := answered(t, c, time.Minute, "a taking whose sync was held"); a.Outcome != "taken" {
			t.Fatalf("a taking whose sync was held: %+v; want taken", a)
		}
		served(t, h)
	})
	t.Run("the sync fails", func(t *testing.T) { // TestBlock13HostReboot_Unsafe goes on to the reboot
		h, other := withAnother(t)
		run := h.requireServes(t, h.call(t, "start", h.first(0)), 1)
		third := *other
		w := *other.w
		w.d = h.emptyDisk(t, h.disk+"-c")
		third.w, third.disk = &w, h.disk+"-c"
		tracer := h.inject(t, syncs, "error=EIO", permitPlace)
		if a := h.call(t, "take-disk", take(other)); a.Outcome != "not_known" || a.Reason != "taking_not_safe" {
			t.Fatalf("a taking whose sync fails: %+v; want not_known, taking_not_safe", a)
		}
		tracer.kill(t) // the next syncs all succeed
		n := uint64(1)
		for _, when := range []string{"while later syncs succeed", "for the next program"} {
			poll(t, 30*time.Second, when+": the disk is not in the list", func() bool { return other.diskState(t) != "" })
			began := time.Now()
			poll(t, 30*time.Second, "", func() bool { return time.Since(began) > 6*time.Second }) // three looks of the program
			other.requireUnused(t, when)
			if a := h.call(t, "take-disk", take(&third)); a.Outcome != "refused" || a.Reason != "taking_not_safe" {
				t.Errorf("%s: the taking of a third disk: %+v; want refused, taking_not_safe", when, a)
			}
			if files := filesBelow(t, third.w.d.at); len(files) != 0 {
				t.Errorf("%s: the refused taking left %v on the third disk", when, files)
			}
			if _, err := os.Lstat(third.w.d.mark()); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("%s: the third disk has a mark (%v)", when, err)
			}
			h.requireSameRun(t, run)
			a := h.call(t, "stop", h.seen(n))
			h.requireStopped(t, a, n+1, a.Address)
			run = h.requireServes(t, h.call(t, "start", h.again(n+1)), n+2)
			n += 2
			if when == "while later syncs succeed" {
				h.killed(t)
				other.sees(h)
			}
		}
	})
	for _, cut := range []struct{ name, calls, what, only, pattern string }{
		{"killed while the sync is held", syncs, hold, permitPlace, ""},
		{"killed at the return of a sync that failed", syncs, "error=EIO:signal=KILL:when=1", permitPlace, `sync\(\d+<` + regexp.QuoteMeta(permitPlace) + `>`},
		{"killed after a good sync", "unlink,unlinkat", "signal=KILL:when=1", takingNote, `unlink\w*\(.*` + regexp.QuoteMeta(takingNote) + `"`},
	} {
		t.Run(cut.name, func(t *testing.T) {
			h, other := withAnother(t)
			run := h.requireServes(t, h.call(t, "start", h.first(0)), 1)
			permit := inodeOf(t, h.permit())
			tracer := h.inject(t, cut.calls, cut.what, cut.only)
			_ = other.later("take-disk", take(other))
			if cut.pattern == "" {
				held(t, h)
				h.m.kill(t)
			} else {
				h.killedIn(t, tracer, cut.pattern)
			}
			h.start(t)
			other.sees(h)
			poll(t, 10*time.Second, "the first disk's volume does not go on at once", func() bool { return h.volume(t).State == "serving" })
			h.requireSameRun(t, run)
			other.requireUnused(t, "for the next program")
			a := h.call(t, "stop", h.seen(1))
			h.requireStopped(t, a, 2, a.Address)
			h.requireServes(t, h.call(t, "start", h.again(2)), 3)
			if inodeOf(t, h.permit()) != permit {
				t.Error("the first disk's permit is another file than before")
			}
			other.requireUnused(t, "later")
		})
	}
	t.Run("the notes' place is gone after a cut", func(t *testing.T) { // and the note with it
		h, other := withAnother(t)
		third, w := *other, *other.w
		w.d = h.emptyDisk(t, h.disk+"-c")
		third.w, third.disk = &w, h.disk+"-c"
		beside := h.beside(t, "n3") // a new volume on the first disk
		run := h.requireServes(t, h.call(t, "start", h.first(0)), 1)
		tracer := h.inject(t, syncs, "signal=KILL:when=1", permitPlace)
		_ = other.later("take-disk", take(other))
		h.killedIn(t, tracer, `sync\(\d+<`+regexp.QuoteMeta(permitPlace)+`>`)
		if _, err := os.Lstat(other.permit()); err != nil {
			t.Fatalf("there is no permit (%v): the test shows nothing", err)
		}
		away := notePlace + "-away"
		if err := os.Rename(notePlace, away); err != nil {
			t.Fatal(err)
		}
		back := func() {
			if _, err := os.Lstat(away); err == nil {
				if err := os.Rename(away, notePlace); err != nil {
					t.Error(err)
				}
			}
		}
		t.Cleanup(back)
		h.start(t)
		poll(t, 30*time.Second, "list does not show the disk with a volume as here", func() bool { return h.diskState(t) == "here" })
		if s := other.diskState(t); s != "not known" {
			t.Errorf("list shows the disk as %q; want not known", s)
		}
		for _, c := range []struct {
			name, call string
			args       map[string]any
		}{
			{"the same taking", "take-disk", take(other)}, {"a third disk", "take-disk", take(&third)},
			{"a first start on the disk", "start", other.first(0)}, {"a first start on the first disk", "start", beside.first(0)},
		} {
			if a := h.call(t, c.call, c.args); a.Outcome != "refused" || a.Reason != "guard_unknown" {
				t.Errorf("%s: %+v; want refused, guard_unknown", c.name, a)
			}
		}
		if _, err := os.Lstat(third.w.d.mark()); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the third disk has a mark (%v)", err)
		}
		for _, v := range []*hosted{other, beside} {
			v.sees(h)
			if _, err := os.Lstat(v.file()); !errors.Is(err, os.ErrNotExist) || len(v.startsOf(t, 1)) != 0 || v.record(t).State != layout.StateDetached {
				t.Errorf("%s has a wish (%v), a unit was asked for, or its record is not as it was", v.name, err)
			}
			v.requireNothing(t, "", "without the notes' place")
		}
		h.requireSameRun(t, run)
		a := h.call(t, "stop", h.seen(1)) // a volume that runs can be stopped
		h.requireStopped(t, a, 2, a.Address)
		back() // with the note in it
		poll(t, 30*time.Second, "list does not say that the disk is not known", func() bool { return other.diskState(t) == "not known" })
		other.requireUnused(t, "the place is back")
	})
	t.Run("the note cannot be made", func(t *testing.T) {
		h := newHosted(t, newWished(t), false)
		away := notePlace + "-away" // the notes of this boot may be lost
		if err := os.Rename(notePlace, away); err != nil {
			t.Fatal(err)
		}
		a := h.call(t, "take-disk", take(h))
		if err := os.Rename(away, notePlace); err != nil {
			t.Fatal(err)
		}
		if a.Outcome != "refused" || a.Reason != "guard_unknown" {
			t.Errorf("a taking without the notes' place: %+v; want refused, guard_unknown", a)
		}
		tracer := h.inject(t, "symlink,symlinkat", "error=ENOSPC", takingNote)
		if a := h.call(t, "take-disk", take(h)); a.Outcome != "refused" || a.Reason != "taking_not_safe" {
			t.Errorf("a taking without its note: %+v; want refused, taking_not_safe", a)
		}
		for _, p := range []string{h.w.d.mark(), h.permit(), takingNote} {
			if _, err := os.Lstat(p); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("the refused taking left %s (%v)", p, err)
			}
		}
		tracer.kill(t)
		if a := h.call(t, "take-disk", take(h)); a.Outcome != "taken" {
			t.Fatalf("the same taking when the note can be made: %+v; want taken", a)
		}
		served(t, h)

		// The one disk has a wish, so it stays known: the first start asks for the
		// place itself.
		beside := h.beside(t, "n2")
		if err := os.Rename(notePlace, away); err != nil {
			t.Fatal(err)
		}
		b := h.call(t, "start", beside.first(0))
		if err := os.Rename(away, notePlace); err != nil {
			t.Fatal(err)
		}
		if b.Outcome != "refused" || b.Reason != "guard_unknown" {
			t.Errorf("a first start without the notes' place: %+v; want refused, guard_unknown", b)
		}
		if _, err := os.Lstat(beside.file()); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the refused start wrote a wish (%v)", err)
		}
	})
}

// The stop says what is in the store, by the record of the run that it ended.
func TestBlock13Host_TheStopSaysWhatIsSaved(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	covered := func(when string, a hostAnswer, n uint64, want, why string) {
		t.Helper()
		h.requireStopped(t, a, n, a.Address)
		if a.Covered != want || !strings.Contains(a.Detail, why) {
			t.Fatalf("%s: covered %q, %s; want %q, %q", when, a.Covered, a.Detail, want, why)
		}
	}
	write := func(address string, block []byte) {
		t.Helper()
		c, err := dialNVMeErr(address, plannedHandoffNQN)
		if err != nil {
			t.Fatal(err)
		}
		defer c.close()
		c.write(t, keptBlock, block)
		c.flush(t)
	}
	a := h.call(t, "start", h.first(0))
	h.requireServes(t, a, 1)
	before := h.record(t).Position
	write(a.Address, keptBytes)
	covered("a stop after a write", h.call(t, "stop", h.seen(1)), 2, "yes", "")
	if now := h.record(t).Position; now <= before {
		t.Errorf("the stop says yes, and the record's position is %d, was %d", now, before)
	}
	covered("a second stop, which ended nothing", h.call(t, "stop", h.seen(2)), 2, "not known", "no process was there")

	a = h.call(t, "start", h.again(2))
	h.requireServes(t, a, 3)
	write(a.Address, lostBytes)
	h.w.p.env.cluster.stopProc(t, "filer")
	covered("a stop without the store", h.call(t, "stop", h.seen(3)), 4, "not known", "ended with stop_")
	h.w.p.env.cluster.restartProc(t, "filer")

	// Everything is saved, and then the last save fails, because it cannot read the
	// record: that does not mean that anything is missing.
	h.requireServes(t, h.call(t, "start", h.again(4)), 5)
	out, errOut, code := h.w.p.env.h.cutRetryingBusy(t, "ops", "chunk", "cut", "--volume", "n1", "--status-addr", h.statusOfWish(t, ""),
		"--at", fmt.Sprintf("%s,%d", h.id, h.record(t).Epoch), "--timeout", "120s")
	if code != 0 {
		t.Fatalf("the save: exit %d: %s %s", code, out, errOut)
	}
	h.w.p.env.cluster.stopProc(t, "filer")
	covered("all was saved and the last save failed", h.call(t, "stop", h.seen(5)), 6, "not known", "ended with stop_not_committed")
	h.w.p.env.cluster.restartProc(t, "filer")

	// Two runs under one number: the first ended with all saved, at a reboot.
	h.reboot(t, nil)
	a = h.call(t, "start", h.again(6))
	h.requireServes(t, a, 7)
	h.reboot(t, nil)
	poll(t, 2*time.Minute, "the volume does not serve after a reboot", func() bool { return h.volume(t).State == "serving" })
	r := h.running(t, 7)
	write(a.Address, keptBytes)
	if err := syscall.Kill(r.pid, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	covered("a stop after a kill", h.call(t, "stop", h.seen(7)), 8, "not known", "")
}

// The disk does not give the record of the exit: the stop is answered all the same,
// and says that it is not known what is in the store.
func TestBlock13Host_AStopDoesNotWaitForTheRecord(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	a := h.call(t, "start", h.first(0))
	h.requireServes(t, a, 1)
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a.Address) // the record is there now
	h.requireServes(t, h.call(t, "start", h.again(2)), 3)
	reads := h.inject(t, "read", fmt.Sprintf("delay_enter=%d", (10*time.Minute).Microseconds()), h.exitFile())
	b := answered(t, h.later("stop", h.seen(3)), time.Minute, "a stop whose record cannot be read")
	if !reads.has(filepath.Base(h.exitFile())) {
		t.Fatal("nobody read the record: the test shows nothing")
	}
	h.requireStopped(t, b, 4, a.Address)
	if b.Covered != "not known" {
		t.Errorf("covered %q; want not known", b.Covered)
	}
	if last, ok := h.exitOf(t); !ok || last.Facts.WishNumber != 3 || last.Reason != "stop_covered" {
		t.Errorf("the record is %+v; want that of number 3, with stop_covered", last)
	}
	reads.kill(t)
	h.requireServes(t, h.call(t, "start", h.again(4)), 5)
}
