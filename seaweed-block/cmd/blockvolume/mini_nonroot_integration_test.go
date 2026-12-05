//go:build subprocess && chunkstore_integration

package main_test

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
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
	t.Logf("uid %d; /run/sw-block exists: %v", os.Getuid(), exists("/run/sw-block"))
	cli := filepath.Join(bins, "sw-block")
	shift := 3000 + (os.Getpid()*13)%6000
	dir := filepath.Join(t.TempDir(), "mini")
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, cli, "mini", "--dir", dir, "--bin", bins, "--weed", weed, "--port-shift", fmt.Sprint(shift))
	cmd.WaitDelay = 20 * time.Second
	var out bytes.Buffer
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stdout, cmd.Stderr = pw, pw
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	pw.Close()
	running := make(chan bool, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		sc := bufio.NewScanner(pr)
		for sc.Scan() {
			out.WriteString(sc.Text() + string(rune(10)))
			if strings.HasPrefix(sc.Text(), "sw-block mini: running") {
				select {
				case running <- true:
				default:
				}
			}
		}
		running <- false
	}()
	ok := <-running
	if !ok {
		<-done
		_ = cmd.Wait()
		t.Fatalf("mini did not reach running:%s%s", string(rune(10)), out.String())
	}
	time.Sleep(2 * time.Second) // let the hints print
	_ = cmd.Process.Signal(syscall.SIGINT)
	werr := cmd.Wait()
	<-done
	t.Logf("sw-block mini output:%s%s", string(rune(10)), out.String())
	if werr != nil {
		t.Fatalf("mini after Ctrl-C: %v", werr)
	}
	if !exists(filepath.Join(dir, "locks", "v1.lock")) {
		t.Fatalf("the holder's lock is not under --dir")
	}
	text := out.String()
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
	c2 := exec.CommandContext(ctx2, cli, "mini", "--dir", dir2, "--bin", broken, "--weed", weed, "--port-shift", fmt.Sprint(shift+1))
	c2.WaitDelay = 20 * time.Second
	b2, err := c2.CombinedOutput()
	t.Logf("failed start:%s%s", string(rune(10)), b2)
	if err == nil || !strings.Contains(string(b2), "start again on it with") || !strings.Contains(string(b2), cli+" mini --dir "+dir2+" --reuse") {
		t.Fatalf("a failed start: %v", err)
	}
}

func miniGoBuild(t *testing.T, out, pkg string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "build", "-o", out, pkg)
	cmd.WaitDelay = 5 * time.Second
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build %s: %v%s%s", pkg, err, string(rune(10)), b)
	}
}

func exists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}
