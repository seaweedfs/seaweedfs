//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"context"
	"fmt"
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
	bins := os.Getenv("SWBLOCK_TEST_BINS")
	if bins == "" {
		bins = t.TempDir()
		for _, b := range []string{"blockmaster", "blockvolume", "sw-block"} {
			miniGoBuild(t, filepath.Join(bins, b), "github.com/seaweedfs/seaweed-block/cmd/"+b)
		}
	}
	cli := filepath.Join(bins, "sw-block")
	shift := 3000 + (os.Getpid()*13)%6000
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
	for !strings.Contains(p.output.String(), weed+" shell -master=") {
		select {
		case <-p.done:
			t.Fatalf("mini exited before its hints: %s", p.output.String())
		case <-ctx.Done():
			t.Fatalf("mini hints expired: %s", p.output.String())
		case <-time.After(20 * time.Millisecond):
		}
	}
	_ = p.cmd.Process.Signal(syscall.SIGINT)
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
	for _, want := range []string{"  " + cli + " ops workspace show", "  " + cli + " ops chunk snapshot", weed + " shell -master=", "mini takes no scheduled snapshot", cli + " mini --dir "} {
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
	p2 := startOwnedMini(t, ctx2, cli, "mini", "--dir", dir2, "--bin", broken, "--weed", weed, "--port-shift", fmt.Sprint(shift+1))
	err := p2.join(t, 3*time.Minute+10*time.Second)
	b2 := p2.output.String()
	t.Logf("failed start:\n%s", b2)
	if err == nil || !strings.Contains(b2, "start again on it with") || !strings.Contains(b2, cli+" mini --dir "+dir2+" --reuse") {
		t.Fatalf("a failed start: %v", err)
	}
	for _, binary := range []string{weed, filepath.Join(broken, "blockmaster"), filepath.Join(broken, "blockvolume")} {
		if !strings.Contains(b2, "+ "+binary+" ") {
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
	if err := p.join(t, 3*time.Minute+10*time.Second); err != nil {
		t.Fatalf("build %s: %v\n%s", pkg, err, p.output.String())
	}
	p.assertStopped(t)

}

func exists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}
