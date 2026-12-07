package main

import (
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// fakeDevs makes stateFSDev answer from devs (by cleaned path); a path not
// in devs has no device id. It records every path stated.
func fakeDevs(t *testing.T, devs map[string]uint64) *[]string {
	t.Helper()
	var stated []string
	old := stateFSDev
	stateFSDev = func(dir string) (uint64, bool) {
		stated = append(stated, dir)
		d, ok := devs[filepath.Clean(dir)]
		return d, ok
	}
	t.Cleanup(func() { stateFSDev = old })
	return &stated
}

// captureStderr runs fn with os.Stderr redirected and returns what it wrote.
func captureStderr(t *testing.T, fn func()) string {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close(); _ = w.Close() })
	old := os.Stderr
	os.Stderr = w
	done := make(chan string)
	go func() { b, _ := io.ReadAll(r); done <- string(b) }()
	defer func() { os.Stderr = old }()
	fn()
	w.Close()
	return <-done
}

func TestStateFSCheckModes(t *testing.T) {
	root := filepath.Clean("/")
	auth, life := t.TempDir(), t.TempDir()
	cases := []struct {
		name       string
		mode       string
		authDev    uint64
		lifeDev    uint64
		wantCode   int
		wantPrefix string // "" = no line
		wantNames  []string
	}{
		{"same device warns and continues", "warn", 1, 2, 0, "blockmaster: WARNING reason=state_fs_shared ", []string{"authority store " + strconv.Quote(auth)}},
		{"both stores on root are both named", "warn", 1, 1, 0, "blockmaster: WARNING reason=state_fs_shared ", []string{"authority store " + strconv.Quote(auth), "lifecycle store " + strconv.Quote(life)}},
		{"refuse exits 78", "refuse", 2, 1, exitStateFSShared, "blockmaster: exiting status=78 reason=state_fs_shared ", []string{"lifecycle store " + strconv.Quote(life)}},
		{"separate devices print nothing", "warn", 2, 3, 0, "", nil},
		{"separate devices under refuse print nothing", "refuse", 2, 2, 0, "", nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fakeDevs(t, map[string]uint64{root: 1, filepath.Clean(auth): c.authDev, filepath.Clean(life): c.lifeDev})
			line, code := checkStateFS(c.mode, auth, life)
			if code != c.wantCode {
				t.Fatalf("code %d, want %d (line %q)", code, c.wantCode, line)
			}
			if c.wantPrefix == "" {
				if line != "" {
					t.Fatalf("line %q, want none", line)
				}
				return
			}
			if !strings.HasPrefix(line, c.wantPrefix) || strings.Contains(line, "\n") {
				t.Fatalf("line %q, want one line starting %q", line, c.wantPrefix)
			}
			for _, n := range c.wantNames {
				if !strings.Contains(line, n) {
					t.Fatalf("line %q does not name %q", line, n)
				}
			}
			if !strings.Contains(line, "own filesystem") || !strings.Contains(line, "restart budget") {
				t.Fatalf("line %q does not give the cure", line)
			}
		})
	}
}

func TestStateFSCheckOffStatsNothing(t *testing.T) {
	stated := fakeDevs(t, map[string]uint64{filepath.Clean("/"): 1})
	if line, code := checkStateFS("off", t.TempDir(), ""); line != "" || code != 0 || len(*stated) != 0 {
		t.Fatalf("off: line %q code %d stated %v; want nothing", line, code, *stated)
	}
}

// Only the two stores and / are stated; a store not created yet is read on
// its nearest existing ancestor, where the first start creates it.
func TestStateFSCheckStatsOnlyTheStoresAndRoot(t *testing.T) {
	base := t.TempDir()
	missing := filepath.Join(base, "state", "authority")
	stated := fakeDevs(t, map[string]uint64{filepath.Clean("/"): 1, filepath.Clean(base): 1})
	line, code := checkStateFS("refuse", missing, "")
	if code != exitStateFSShared || !strings.Contains(line, "authority store "+strconv.Quote(missing)) {
		t.Fatalf("line %q code %d; want the missing store refused on its ancestor's device", line, code)
	}
	want := []string{filepath.Clean("/"), filepath.Clean(base)}
	if len(*stated) != len(want) || (*stated)[0] != want[0] || (*stated)[1] != want[1] {
		t.Fatalf("stated %v, want %v", *stated, want)
	}
}

func TestStateFSCheckWithoutADeviceIdSaysNotChecked(t *testing.T) {
	fakeDevs(t, map[string]uint64{})
	line, code := checkStateFS("refuse", t.TempDir(), "")
	if code != 0 || !strings.HasPrefix(line, "blockmaster: state filesystem check: not checked") {
		t.Fatalf("line %q code %d; want not checked and continue", line, code)
	}
}

func TestStateFSCheckFlagValues(t *testing.T) {
	base := []string{"--authority-store", t.TempDir()}
	f, err := parseFlags(base)
	if err != nil || f.stateFSCheck != "warn" {
		t.Fatalf("default: %q %v; want warn", f.stateFSCheck, err)
	}
	for _, v := range []string{"warn", "refuse", "off"} {
		if f, err := parseFlags(append(base, "--state-fs-check", v)); err != nil || f.stateFSCheck != v {
			t.Fatalf("%s: %q %v", v, f.stateFSCheck, err)
		}
	}
	if _, err := parseFlags(append(base, "--state-fs-check", "strict")); err == nil || !strings.Contains(err.Error(), "--state-fs-check") {
		t.Fatalf("strict: err %v; want refused", err)
	}
}

// run: refuse exits 78 before any store opens (the store directory is never
// created); warn logs one line and goes on to the next start step.
func TestRunStateFSCheckRefusesBeforeAnyStoreOpensAndWarnContinues(t *testing.T) {
	base := t.TempDir()
	store := filepath.Join(base, "authority")
	fakeDevs(t, map[string]uint64{filepath.Clean("/"): 1, filepath.Clean(base): 1})
	f, err := parseFlags([]string{"--authority-store", store, "--state-fs-check", "refuse", "--topology", filepath.Join(base, "no-such-topology.yaml")})
	if err != nil {
		t.Fatal(err)
	}
	var code int
	out := captureStderr(t, func() { code = run(f) })
	if code != exitStateFSShared || strings.Count(out, "reason=state_fs_shared") != 1 {
		t.Fatalf("refuse: code %d, stderr %q; want 78 and one line", code, out)
	}
	if _, err := os.Stat(store); !os.IsNotExist(err) {
		t.Fatalf("refuse: the authority store exists after the refusal (%v)", err)
	}
	f.stateFSCheck = "warn"
	out = captureStderr(t, func() { code = run(f) })
	if strings.Count(out, "WARNING reason=state_fs_shared") != 1 || !strings.Contains(out, "no-such-topology.yaml") || code != 2 {
		t.Fatalf("warn: code %d, stderr %q; want one WARNING and the start going on to the topology load", code, out)
	}
}

// fakeStat makes stateFSStat answer err for the paths in errs and exist for
// every other path.
func fakeStat(t *testing.T, errs map[string]error) {
	t.Helper()
	old := stateFSStat
	stateFSStat = func(p string) (os.FileInfo, error) {
		if err, ok := errs[filepath.Clean(p)]; ok {
			return nil, &os.PathError{Op: "stat", Path: p, Err: err}
		}
		return fakeInfo{}, nil
	}
	t.Cleanup(func() { stateFSStat = old })
}

type fakeInfo struct{}

func (fakeInfo) Name() string       { return "" }
func (fakeInfo) Size() int64        { return 0 }
func (fakeInfo) Mode() os.FileMode  { return os.ModeDir }
func (fakeInfo) ModTime() time.Time { return time.Time{} }
func (fakeInfo) IsDir() bool        { return true }
func (fakeInfo) Sys() any           { return nil }

// Only absence walks up to the ancestor. A store that cannot be stated for
// another reason (permission, I/O, a loop) is unknown: not checked, and never
// read on its parent's device, even under refuse. Its absent twin is read on
// the parent and refused.
func TestStateFSCheckOnlyAbsenceReadsTheAncestor(t *testing.T) {
	base := filepath.Clean(t.TempDir())
	store := filepath.Join(base, "authority")
	for _, c := range []struct {
		name     string
		err      error
		wantCode int
		wantLine string
	}{
		{"permission denied is unknown", syscall.EACCES, 0, "blockmaster: state filesystem check: not checked"},
		{"absent is read on the parent", syscall.ENOENT, exitStateFSShared, "blockmaster: exiting status=78 reason=state_fs_shared"},
	} {
		t.Run(c.name, func(t *testing.T) {
			fakeStat(t, map[string]error{store: c.err})
			stated := fakeDevs(t, map[string]uint64{filepath.Clean("/"): 1, base: 1})
			line, code := checkStateFS("refuse", store, "")
			if code != c.wantCode || !strings.HasPrefix(line, c.wantLine) {
				t.Fatalf("line %q code %d (device stats %v); want %q, %d", line, code, *stated, c.wantLine, c.wantCode)
			}
			readParent := len(*stated) == 2 && (*stated)[1] == base
			if readParent != (c.err == syscall.ENOENT) {
				t.Fatalf("device stats %v; the parent is read only for an absent store", *stated)
			}
		})
	}
}

// A store path with a newline stays inside the one quoted line.
func TestStateFSCheckLineStaysOneLine(t *testing.T) {
	odd := filepath.Join(t.TempDir(), "state\nauthority")
	fakeStat(t, nil)
	fakeDevs(t, map[string]uint64{filepath.Clean("/"): 1, filepath.Clean(odd): 1})
	line, _ := checkStateFS("warn", odd, "")
	if strings.Count(line, "\n") != 0 || !strings.Contains(line, strconv.Quote(odd)) {
		t.Fatalf("line %q; want one line with the quoted path", line)
	}
}

// One store on / and the other without a device id: the one line names the
// shared store and the unchecked one, in warn and in refuse; refuse still
// exits on the shared store.
func TestStateFSCheckMixedResultNamesTheUncheckedStore(t *testing.T) {
	base := filepath.Clean(t.TempDir())
	auth, life := filepath.Join(base, "authority"), filepath.Join(base, "lifecycle")
	fakeStat(t, nil)
	fakeDevs(t, map[string]uint64{filepath.Clean("/"): 1, auth: 1})
	for _, c := range []struct {
		mode     string
		wantCode int
		prefix   string
	}{
		{"warn", 0, "blockmaster: WARNING reason=state_fs_shared"},
		{"refuse", exitStateFSShared, "blockmaster: exiting status=78 reason=state_fs_shared"},
	} {
		line, code := checkStateFS(c.mode, auth, life)
		if code != c.wantCode || !strings.HasPrefix(line, c.prefix) || strings.Count(line, "\n") != 0 ||
			!strings.Contains(line, "authority store "+strconv.Quote(auth)+" on the root filesystem") ||
			!strings.Contains(line, "not_checked=lifecycle store "+strconv.Quote(life)) {
			t.Fatalf("%s: line %q code %d; want one line naming the shared authority store and not_checked= the lifecycle store, code %d", c.mode, line, code, c.wantCode)
		}
	}
}
