//go:build subprocess && chunkstore_integration

package main_test

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"
)

// staleRootExitLine is the process's final exit line with a cure.
var staleRootExitLine = regexp.MustCompile(`blockvolume: exiting status=(\d+) reason=(\S+) cure="(.*)"`)

// TestProcedureStartOnARootBehindHEAD: a copy of the holder's local root
// taken at an earlier cut is put back after a later cut and started. The
// process must refuse the root (the stale-root refusal), never serve, and
// exit with the status and reason docs/volume-lifecycle.md names for a root
// that is behind HEAD (78, reason=superseded: no automatic restart) and a
// cure that keeps the directory.
func TestProcedureStartOnARootBehindHEAD(t *testing.T) {
	env := startHandoffEnv(t, 1)
	env.volExtra = []string{"--chunk-capture-interval", "0", "--chunk-snapshot-schedule", "off"}
	b := env.hosts["s1"]
	cut := []string{"ops", "chunk", "cut", "--volume", "v1", "--status-addr", b.status}
	headPosition := func() uint64 {
		out, _ := env.h.command(t, env.chunkShow()...)
		h, err := parseLayoutHead(out)
		if err != nil {
			t.Fatal(err)
		}
		return h.Position
	}

	first := env.start(t, "blockvolume-s1", "s1")
	env.adopt(t, first, "s1")
	env.writeBlock(t, "s1", 0, pattern("behind-head-one!"))
	env.h.command(t, cut...)
	first.term(t, 30*time.Second)
	copied := headPosition()
	backup := filepath.Join(filepath.Dir(b.root), "vol-at-first-cut")
	copyTree(t, b.root, backup)

	second := env.start(t, "blockvolume-s1-again", "s1")
	env.adopt(t, second, "s1")
	env.writeBlock(t, "s1", 1, pattern("behind-head-two!"))
	env.h.command(t, cut...)
	second.term(t, 30*time.Second)
	if later := headPosition(); later <= copied {
		t.Fatalf("HEAD position %d after the second cut; want above the copy's %d", later, copied)
	}

	// Put the earlier copy back; the newer root is moved aside, not removed.
	if err := os.Rename(b.root, b.root+"-newer"); err != nil {
		t.Fatal(err)
	}
	copyTree(t, backup, b.root)

	behind := env.start(t, "blockvolume-s1-behind", "s1")
	end := time.Now().Add(120 * time.Second)
	var failures []string
	for alive := true; alive && time.Now().Before(end); {
		if l := behind.line("adopted as PRIMARY at r1@"); l != "" && env.frontendReadyAt("s1") {
			failures = append(failures, "the root behind HEAD serves: "+l)
			break
		}
		select {
		case <-behind.done:
			alive = false
		case <-time.After(500 * time.Millisecond):
		}
	}
	err := behind.wait(5 * time.Second)
	code := exitCode(err)
	if !behind.has("local root is from an earlier claim") {
		failures = append(failures, "no stale-root refusal in the log")
	}
	l := behind.line("blockvolume: exiting status=")
	m := staleRootExitLine.FindStringSubmatch(l)
	if m == nil {
		failures = append(failures, fmt.Sprintf("no exit line with a cure (exit %d: %v)", code, err))
	} else {
		t.Logf("exit %d, line: %s", code, l)
		if status, _ := strconv.Atoi(m[1]); status != code {
			failures = append(failures, fmt.Sprintf("exit line status %d, process exit %d", status, code))
		}
		if m[1] != "78" || m[2] != "superseded" {
			failures = append(failures, fmt.Sprintf("exit status=%s reason=%s; the documented row is status=78 reason=superseded", m[1], m[2]))
		}
		if !strings.Contains(m[3], "do not delete it") || !strings.Contains(m[3], "move it aside under a new name") {
			failures = append(failures, "the cure does not keep the directory: "+m[3])
		}
	}
	if len(failures) > 0 {
		t.Fatalf("start on a root behind HEAD: %s; its log ends:\n%s", strings.Join(failures, "; "), behind.tail(40))
	}
}

// TestProcedureStartOnAnEmptyRootAtItsOwnEpoch: the holder's data
// directory is replaced by an empty one (an unmounted or wrong directory)
// and the holder starts again at its own epoch. The process must refuse
// the empty root, never serve, and exit 78 reason=missing_local_root with
// the cure (no restart: a restart finds the same empty root).
func TestProcedureStartOnAnEmptyRootAtItsOwnEpoch(t *testing.T) {
	env := startHandoffEnv(t, 1)
	env.volExtra = []string{"--chunk-capture-interval", "0", "--chunk-snapshot-schedule", "off"}
	b := env.hosts["s1"]
	first := env.start(t, "blockvolume-s1", "s1")
	env.adopt(t, first, "s1")
	env.writeBlock(t, "s1", 0, pattern("empty-root-one!!"))
	env.h.command(t, "ops", "chunk", "cut", "--volume", "v1", "--status-addr", b.status)
	first.term(t, 30*time.Second)

	// The data directory is moved aside, not removed; an empty one takes its place.
	if err := os.Rename(b.root, b.root+"-unmounted"); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(b.root, 0o700); err != nil {
		t.Fatal(err)
	}

	empty := env.start(t, "blockvolume-s1-empty", "s1")
	end := time.Now().Add(120 * time.Second)
	var failures []string
	for alive := true; alive && time.Now().Before(end); {
		if env.frontendReadyAt("s1") {
			failures = append(failures, "the empty root serves")
			break
		}
		select {
		case <-empty.done:
			alive = false
		case <-time.After(500 * time.Millisecond):
		}
	}
	err := empty.wait(5 * time.Second)
	code := exitCode(err)
	l := empty.line("blockvolume: exiting status=")
	m := staleRootExitLine.FindStringSubmatch(l)
	if m == nil {
		failures = append(failures, fmt.Sprintf("no exit line with a cure (exit %d: %v)", code, err))
	} else {
		t.Logf("exit %d, line: %s", code, l)
		if status, _ := strconv.Atoi(m[1]); status != code {
			failures = append(failures, fmt.Sprintf("exit line status %d, process exit %d", status, code))
		}
		if m[1] != "78" || m[2] != "missing_local_root" {
			failures = append(failures, fmt.Sprintf("exit status=%s reason=%s; want status=78 reason=missing_local_root", m[1], m[2]))
		}
		if !strings.Contains(m[3], "wrong or unmounted data directory") {
			failures = append(failures, "the cure does not name the directory check: "+m[3])
		}
	}
	if len(failures) > 0 {
		t.Fatalf("start on an empty root at its own epoch: %s; its log ends:\n%s", strings.Join(failures, "; "), empty.tail(40))
	}
}

// copyTree copies the regular files and directories under src to dst, which
// must not exist.
func copyTree(t *testing.T, src, dst string) {
	t.Helper()
	if _, err := os.Stat(dst); err == nil {
		t.Fatalf("copy target %s exists", dst)
	}
	err := filepath.Walk(src, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		to := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(to, info.Mode().Perm())
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		in, err := os.Open(path)
		if err != nil {
			return err
		}
		defer in.Close()
		out, err := os.OpenFile(to, os.O_CREATE|os.O_EXCL|os.O_WRONLY, info.Mode().Perm())
		if err != nil {
			return err
		}
		if _, err := io.Copy(out, in); err != nil {
			out.Close()
			return err
		}
		return out.Close()
	})
	if err != nil {
		t.Fatalf("copy %s to %s: %v", src, dst, err)
	}
}
