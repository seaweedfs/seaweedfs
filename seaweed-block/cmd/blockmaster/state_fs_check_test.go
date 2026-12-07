package main

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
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
		{"same device warns and continues", "warn", 1, 2, 0, "blockmaster: WARNING reason=state_fs_shared ", []string{"authority store " + auth}},
		{"both stores on root are both named", "warn", 1, 1, 0, "blockmaster: WARNING reason=state_fs_shared ", []string{"authority store " + auth, "lifecycle store " + life}},
		{"refuse exits 78", "refuse", 2, 1, exitStateFSShared, "blockmaster: exiting status=78 reason=state_fs_shared ", []string{"lifecycle store " + life}},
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
	if code != exitStateFSShared || !strings.Contains(line, "authority store "+missing) {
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
