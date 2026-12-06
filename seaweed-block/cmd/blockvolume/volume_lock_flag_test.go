package main

import (
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
)

// The test lock directory override is refused under systemd
// (INVOCATION_ID set), so it cannot reach a shipped unit.
func TestVolumeLockDirTestOnlyRefusedUnderSystemd(t *testing.T) {
	args := append(phase150RequiredBlockvolumeArgs(), "--durable-root="+t.TempDir(), "--durable-impl=walstore", "--volume-lock-dir-test-only="+t.TempDir())
	t.Setenv("INVOCATION_ID", "")
	f, err := parseFlags(args)
	if err != nil || f.volumeLockDirTestOnly == "" {
		t.Fatalf("the test override outside systemd: %+v %v", f.volumeLockDirTestOnly, err)
	}
	t.Setenv("INVOCATION_ID", "0123456789abcdef")
	if _, err := parseFlags(args); err == nil || !strings.Contains(err.Error(), "refused under systemd") {
		t.Fatalf("the test override was accepted under systemd: %v", err)
	}
}

// The test override is hidden from --help.
func TestVolumeLockDirTestOnlyHiddenFromHelp(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	saved := os.Stderr
	t.Cleanup(func() { os.Stderr = saved; _ = w.Close(); _ = r.Close() })
	read := make(chan []byte, 1)
	go func() { b, _ := io.ReadAll(r); read <- b }() // usage exceeds a pipe buffer
	os.Stderr = w
	_, parseErr := parseFlags([]string{"-h"})
	os.Stderr = saved
	_ = w.Close() // release the reader before joining it
	var out []byte
	select {
	case out = <-read:
	case <-time.After(10 * time.Second):
		t.Fatal("usage reader did not finish")
	}
	if parseErr == nil || !strings.Contains(string(out), "-durable-root") {
		t.Fatalf("no usage printed: %v %q", parseErr, out)
	}
	if strings.Contains(string(out), volumeLockDirTestOnlyFlag) {
		t.Fatalf("--help lists the test override:\n%s", out)
	}
}

// Without the override the lock directory stays the host one: the provider
// gets no override, so it uses durable.HostVolumeLockDir.
func TestVolumeLockDirDefaultIsTheHostDirectory(t *testing.T) {
	t.Setenv("INVOCATION_ID", "")
	f, err := parseFlags(append(phase150RequiredBlockvolumeArgs(), "--durable-root="+t.TempDir(), "--durable-impl=walstore"))
	if err != nil {
		t.Fatal(err)
	}
	if f.volumeLockDirTestOnly != "" {
		t.Fatalf("a default start overrides the lock directory: %q", f.volumeLockDirTestOnly)
	}
	if durable.HostVolumeLockDir != "/run/sw-block/locks" {
		t.Fatalf("the host lock directory moved: %s", durable.HostVolumeLockDir)
	}
}

// INV-WS-ONE-PROCESS-PER-HOST-001, the normal start: a start under systemd
// (INVOCATION_ID set, as every shipped unit runs) keeps the host-wide volume
// lock. Without the override it gets no lock directory of its own, so the
// provider uses the host one; with the hidden test-only override it is
// refused, naming the host lock directory it would have bypassed. Only a
// start outside systemd (a test, or mini, which drops INVOCATION_ID from its
// children and keeps data and lock under its --dir) may move the lock.
func TestNormalStartKeepsTheHostVolumeLock(t *testing.T) {
	base := append(phase150RequiredBlockvolumeArgs(), "--durable-root="+t.TempDir(), "--durable-impl=walstore")
	t.Setenv("INVOCATION_ID", "0123456789abcdef")
	f, err := parseFlags(append([]string(nil), base...))
	if err != nil || f.volumeLockDirTestOnly != "" {
		t.Fatalf("a unit start without the override: lock dir %q, err %v; want the host directory", f.volumeLockDirTestOnly, err)
	}
	if durable.HostVolumeLockDir != "/run/sw-block/locks" {
		t.Fatalf("the host lock directory moved: %s", durable.HostVolumeLockDir)
	}
	_, err = parseFlags(append(append([]string(nil), base...), "--"+volumeLockDirTestOnlyFlag+"="+t.TempDir()))
	if err == nil || !strings.Contains(err.Error(), durable.HostVolumeLockDir) {
		t.Fatalf("a unit start with the override: %v; want a refusal naming %s", err, durable.HostVolumeLockDir)
	}
}
