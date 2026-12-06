//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"context"
	"fmt"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// sw-block mini starts as any user on a host without /run/sw-block: the
// holder takes its volume lock under --dir and serves, every sw-block and
// weed command mini prints names the binary by its absolute path, and no
// scheduled snapshot runs. A start that fails after --dir was made stops what
// it started and prints the --reuse command for the same --dir.
func TestMiniStartsWithoutRootAndNamesItsBinaries(t *testing.T) {
	assertMiniUnprivileged(t)
	weed := os.Getenv("CHUNKSTORE_WEED")
	if weed == "" {
		t.Fatal("CHUNKSTORE_WEED must name the pinned real SeaweedFS binary")
	}
	var err error
	weed, err = filepath.Abs(weed)
	if err != nil {
		t.Fatal(err)
	}
	// The real startup/output assertion must exercise the production hint,
	// even when CI supplied an ordinary path. Both spaces and apostrophes need
	// POSIX quoting; exec still receives the path as one argument.
	quotedWeed := filepath.Join(t.TempDir(), "weed's tools")
	if err := os.Symlink(weed, quotedWeed); err != nil {
		t.Fatal(err)
	}
	weed = quotedWeed
	bins := os.Getenv("SWBLOCK_TEST_BINS")
	if bins == "" {
		bins = t.TempDir()
		for _, b := range []string{"blockmaster", "blockvolume", "sw-block"} {
			miniGoBuild(t, filepath.Join(bins, b), "github.com/seaweedfs/seaweed-block/cmd/"+b)
		}
	}
	bins, err = filepath.Abs(bins)
	if err != nil {
		t.Fatal(err)
	}
	cli := filepath.Join(bins, "sw-block")
	shift := miniPortShift(t)
	dir := filepath.Join(t.TempDir(), "mini")
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	p := startOwnedMini(t, ctx, cli, "mini", "--dir", dir, "--bin", bins, "--weed", weed, "--port-shift", fmt.Sprint(shift))
	for !strings.Contains(p.output.String(), "sw-block mini: running") {
		select {
		case <-p.done:
			t.Fatalf("mini did not reach running: %v\n%s", p.err, p.output.String())
		case <-ctx.Done():
			t.Fatalf("mini startup expired: %s", p.output.String())
		case <-time.After(20 * time.Millisecond):
		}
	}
	// The running line precedes the hints; await the last hint without reading
	// a buffer concurrently with its writer.
	for !strings.Contains(p.output.String(), miniHintWord(weed)+" shell -master=") {
		select {
		case <-p.done:
			t.Fatalf("mini exited before its hints: %s", p.output.String())
		case <-ctx.Done():
			t.Fatalf("mini hints expired: %s", p.output.String())
		case <-time.After(20 * time.Millisecond):
		}
	}
	if err := miniLockConflict(filepath.Join(dir, "locks", "v1.lock")); err != nil {
		t.Fatalf("serving holder does not own its trial lock: %v", err)
	}
	if err := p.signalLeader(syscall.SIGINT); err != nil {
		t.Fatalf("could not deliver Ctrl-C: %v", err)
	}
	if err := p.join(t, 40*time.Second); err != nil {
		t.Fatalf("mini after Ctrl-C: %v\n%s", err, p.output.String())
	}
	p.assertStopped(t) // before the safety-net cleanup: product shutdown owns this
	t.Logf("sw-block mini output:\n%s", p.output.String())
	if !exists(filepath.Join(dir, "locks", "v1.lock")) {
		t.Fatalf("the holder's lock is not under --dir")
	}
	text := p.output.String()
	if strings.Contains(text, "+ sw-block ") || strings.Contains(text, "  sw-block ") {
		t.Errorf("mini prints a sw-block command without its absolute path")
	}
	for _, want := range []string{"  " + miniHintWord(cli) + " ops workspace show", "  " + miniHintWord(cli) + " ops chunk snapshot", miniHintWord(weed) + " shell -master=", "mini takes no scheduled snapshot", miniHintWord(cli) + " mini --dir "} {
		if !strings.Contains(text, want) {
			t.Errorf("mini's output lacks %q", want)
		}
	}

	// A start that fails after --dir exists names the --reuse command.
	broken := t.TempDir()
	for _, b := range []string{"blockmaster", "sw-block"} {
		if err := os.Symlink(filepath.Join(bins, b), filepath.Join(broken, b)); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(broken, "blockvolume"), []byte("#!/bin/sh"+string(rune(10))+"echo refused >&2; exit 1"+string(rune(10))), 0o755); err != nil {
		t.Fatal(err)
	}
	dir2 := filepath.Join(t.TempDir(), "mini")
	ctx2, cancel2 := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel2()
	p2 := startOwnedMini(t, ctx2, cli, "mini", "--dir", dir2, "--bin", broken, "--weed", weed, "--port-shift", fmt.Sprint(miniPortShift(t)))
	err = p2.join(t, 3*time.Minute+miniShutdownGrace+10*time.Second)
	p2.assertNaturalExit(t)
	b2 := p2.output.String()
	t.Logf("failed start:\n%s", b2)
	if err == nil || !strings.Contains(b2, "start again on it with") || !strings.Contains(b2, miniHintWord(cli)+" mini --dir "+miniHintWord(dir2)+" --reuse") {
		t.Fatalf("a failed start: %v", err)
	}
	for _, binary := range []string{weed, filepath.Join(broken, "blockmaster"), filepath.Join(broken, "blockvolume")} {
		if !strings.Contains(b2, "+ "+miniHintWord(binary)+" ") {
			t.Fatalf("failed-start path did not reach %s: %s", binary, b2)
		}
	}
	p2.assertStopped(t) // rejects a failed start which left weed/master running

}

func miniGoBuild(t *testing.T, out, pkg string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	p := startOwnedMini(t, ctx, "go", "build", "-o", out, pkg)
	if err := p.join(t, 3*time.Minute+miniShutdownGrace+10*time.Second); err != nil {
		t.Fatalf("build %s: %v\n%s", pkg, err, p.output.String())
	}
	p.assertStopped(t)

}

// miniPortShift picks a --port-shift whose every mini port (defaultMiniPorts
// in cmd/sw-block) is claimed host-wide and free now, as the other harnesses'
// ports are, so a parallel process-level shard never binds one of them.
func miniPortShift(t *testing.T) int {
	t.Helper()
	defaults := []int{9180, 9201, 9202, 9203, 4420, 9333, 19333, 9340, 19340, 8888, 18888, 12535, 22535}
	for i := 0; i < 200; i++ {
		shift := 3000 + rand.Intn(6000)
		free := true
		for _, p := range defaults {
			if !claimHostPort(p + shift) {
				free = false
				break
			}
			ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", p+shift))
			if err != nil {
				free = false
				break
			}
			ln.Close()
		}
		if free {
			return shift
		}
	}
	t.Fatal("no --port-shift with every mini port claimed and free")
	return 0
}

func exists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}

// Expected command words follow the printed POSIX-shell contract.
func miniHintWord(s string) string {
	if s != "" && strings.Trim(s, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789@%+=:,./_-") == "" {
		return s
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func miniLockConflict(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if err == syscall.EWOULDBLOCK || err == syscall.EAGAIN {
		return nil
	}
	if err == nil {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		return fmt.Errorf("lock was available")
	}
	return err
}

func TestMiniLockProofRequiresContention(t *testing.T) {
	path := filepath.Join(t.TempDir(), "v1.lock")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := miniLockConflict(path); err == nil {
		t.Fatal("unheld file passed the serving-lock proof")
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	if err := miniLockConflict(path); err != nil {
		t.Fatalf("held lock failed proof: %v", err)
	}
}
