package main

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestMiniWeedSymlinkParentKeepsSelectedExecutable(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix symlink and child-process fixture")
	}
	t.Setenv("SWB_MINI_FAKE_CHILD", "die-weed")
	bin := fakeBin(t)
	root := t.TempDir()
	for _, dir := range []string{"tools", "releases/v2"} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	selected := filepath.Join(root, "releases", "weed")
	if err := os.Symlink(filepath.Join(bin, "weed"), selected); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "tools", "weed"), []byte("wrong executable"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(root, "releases", "v2"), filepath.Join(root, "tools", "current")); err != nil {
		t.Fatal(err)
	}
	t.Chdir(root)
	rel := "tools/current/../weed"
	want, err := os.Stat(selected)
	if err != nil {
		t.Fatal(err)
	}
	check := func(t *testing.T, path string) {
		t.Helper()
		got, err := os.Stat(path)
		if err != nil || !filepath.IsAbs(path) || !os.SameFile(want, got) {
			t.Fatalf("selected executable changed: path=%q stat=%v", path, err)
		}
	}
	t.Run("fresh", func(t *testing.T) {
		ran := filepath.Join(t.TempDir(), "ran")
		t.Setenv("SWB_MINI_FAKE_RAN", ran)
		c := miniConfig{Dir: filepath.Join(t.TempDir(), "run"), Bin: bin, Weed: rel, NQN: "n", SizeBytes: 1 << 20, Ports: freePorts(t)}
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		out := &syncBuf{}
		_, _ = mini(ctx, c, out, io.Discard)
		data, err := os.ReadFile(filepath.Join(c.Dir, miniRecordFile))
		if err != nil {
			t.Fatalf("did not reach record publication: %v; %s", err, out.String())
		}
		var record miniRecord
		if err := json.Unmarshal(data, &record); err != nil {
			t.Fatal(err)
		}
		check(t, record.Weed)
		if !strings.Contains(out.String(), "+ "+shQuote(record.Weed)+" ") {
			t.Fatalf("selected executable was not launched: %s", out.String())
		}
		if _, err := os.Stat(ran); err != nil {
			t.Fatalf("the selected weed did not run: %v", err)
		}
	})
	t.Run("legacy", func(t *testing.T) {
		dir := t.TempDir()
		if err := writeMiniRecord(dir, miniRecord{Weed: rel, Bin: bin, SizeBytes: 1 << 20, NQN: "n"}); err != nil {
			t.Fatal(err)
		}
		c := miniConfig{Dir: dir}
		weed, err := reuseMiniRecord(&c, "")
		if err != nil {
			t.Fatal(err)
		}
		check(t, weed)
	})
}

func TestMiniRefusesWeedFoundThroughDotInPath(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix PATH lookup")
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "weed"), []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Chdir(dir)
	t.Setenv("PATH", ".")
	c := miniConfig{Dir: filepath.Join(t.TempDir(), "run"), NQN: "n", SizeBytes: 1 << 20, Ports: freePorts(t)}
	code, err := mini(context.Background(), c, io.Discard, io.Discard)
	if code == 0 || err == nil || !strings.Contains(err.Error(), "current directory") {
		t.Fatalf("weed found only through . in PATH: code %d err %v; want a refusal", code, err)
	}
	if _, err := os.Stat(c.Dir); !os.IsNotExist(err) {
		t.Fatalf("refused start created %s: %v", c.Dir, err)
	}
}

func TestMiniReuseAcceptsSameWeedFromAnotherDirectory(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix paths")
	}
	root := t.TempDir()
	for _, d := range []string{"a", "b", "bin"} {
		if err := os.MkdirAll(filepath.Join(root, d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(root, "bin", "weed"), []byte("x"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "bin", "other"), []byte("x"), 0o755); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	recorded := filepath.Join(root, "a") + "/../bin/weed"
	if err := writeMiniRecord(dir, miniRecord{Weed: recorded, Bin: t.TempDir(), SizeBytes: 1 << 20, NQN: "n"}); err != nil {
		t.Fatal(err)
	}
	t.Chdir(filepath.Join(root, "b"))
	weedNow := func(t *testing.T, rel string) (string, error) {
		t.Helper()
		abs, err := miniExecutablePath(rel)
		if err != nil {
			t.Fatal(err)
		}
		c := miniConfig{Dir: dir, Weed: abs, Explicit: map[string]bool{"weed": true}}
		return reuseMiniRecord(&c, abs)
	}
	if weed, err := weedNow(t, "../bin/weed"); err != nil || weed != recorded {
		t.Fatalf("same weed through another cwd: weed %q err %v; want the recorded %q", weed, err, recorded)
	}
	if _, err := weedNow(t, "../bin/other"); err == nil || !strings.Contains(err.Error(), "differs") {
		t.Fatalf("a different executable: err %v; want a refusal", err)
	}
}

func TestMiniStartTraceQuotesPathsWithSpaces(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "my tools")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	out := &syncBuf{}
	r := &miniRun{cfg: miniConfig{Dir: dir}, out: out}
	if _, err := r.start("weed", filepath.Join(dir, "absent"), []string{"mini", "-dir=" + dir}); err == nil {
		t.Fatal("an absent executable started")
	}
	want := "+ " + shQuote(filepath.Join(dir, "absent")) + " mini " + shQuote("-dir="+dir) + "\n"
	if got := out.String(); got != want || !strings.Contains(got, "'") {
		t.Fatalf("start trace %q; want %q", got, want)
	}
}

func TestMiniReuseIgnoresWeedFoundThroughDotInPath(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix PATH lookup")
	}
	bin := fakeBin(t)
	cwd := t.TempDir()
	if err := os.WriteFile(filepath.Join(cwd, "weed"), []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Chdir(cwd)
	t.Setenv("PATH", ".")
	for name, recorded := range map[string]string{"chunk": filepath.Join(bin, "weed"), "walstore": ""} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if err := writeMiniRecord(dir, miniRecord{SizeBytes: 1 << 20, NQN: "n", Bin: bin, Weed: recorded}); err != nil {
				t.Fatal(err)
			}
			ports := freePorts(t)
			l, err := net.Listen("tcp", loopback(ports.NVMe))
			if err != nil {
				t.Fatal(err)
			}
			defer l.Close()
			c := miniConfig{Dir: dir, NQN: "n", SizeBytes: 1 << 20, Ports: ports, Reuse: true, Explicit: map[string]bool{}}
			code, err := mini(context.Background(), c, io.Discard, io.Discard)
			if err == nil || !strings.Contains(err.Error(), "in use") {
				t.Fatalf("--reuse with ./weed only through . in PATH: code %d err %v; want the recorded run (then the busy port)", code, err)
			}
		})
	}
}

// The refusal's hint is a pastable shell word: a relative PATH entry with a
// space ("my tools") prints its --weed path quoted, as mini's other printed
// commands are.
func TestMiniDotWeedHintQuotesAPathWithASpace(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix PATH lookup")
	}
	dir := t.TempDir()
	tools := filepath.Join(dir, "my tools")
	if err := os.MkdirAll(tools, 0o755); err != nil {
		t.Fatal(err)
	}
	nl := string(rune(10))
	if err := os.WriteFile(filepath.Join(tools, "weed"), []byte("#!/bin/sh"+nl+"exit 0"+nl), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Chdir(dir)
	t.Setenv("PATH", "my tools")
	c := miniConfig{Dir: filepath.Join(t.TempDir(), "run"), NQN: "n", SizeBytes: 1 << 20, Ports: freePorts(t)}
	_, err := mini(context.Background(), c, io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "pass --weed './my tools/weed' to use it") {
		t.Fatalf("weed found through a relative PATH entry with a space: %v; want the quoted --weed hint", err)
	}
}
