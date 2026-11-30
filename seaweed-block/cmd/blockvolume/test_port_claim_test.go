//go:build unix

package main_test

import (
	"bufio"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

// claimChild runs this test binary again as a claim helper: mode "hold"
// claims the port, prints "held" (or "refused"), and keeps the claim until
// its stdin closes; mode "try" claims and exits 0 (taken) or 3 (refused).
// The parent never claims, so its own claim map stays empty across -count.
const claimChildEnv = "SWBLOCK_TEST_PORT_CLAIM_CHILD"

func TestMain(m *testing.M) {
	if mode := os.Getenv(claimChildEnv); mode != "" {
		p, _ := strconv.Atoi(os.Getenv("SWBLOCK_TEST_PORT_CLAIM_PORT"))
		switch mode {
		case "hold":
			if !claimHostPort(p) {
				os.Stdout.WriteString("refused\n")
				os.Exit(3)
			}
			os.Stdout.WriteString("held\n")
			_, _ = bufio.NewReader(os.Stdin).ReadString('\n') // until the parent closes stdin
			os.Exit(0)
		case "try":
			if claimHostPort(p) {
				os.Exit(0)
			}
			os.Exit(3)
		}
		os.Exit(2)
	}
	os.Exit(m.Run())
}

// claimEnv is the environment of a claim helper for port p in dir.
func claimEnv(mode, dir string, p int) []string {
	return append(os.Environ(), claimChildEnv+"="+mode, "SWBLOCK_TEST_PORT_CLAIM_PORT="+strconv.Itoa(p), "SWBLOCK_TEST_PORT_CLAIMS="+dir)
}

// tryClaim runs a "try" helper with a local deadline and returns its exit
// code.
func tryClaim(t *testing.T, dir string, p int) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0])
	cmd.Env = claimEnv("try", dir, p)
	err := cmd.Run()
	if ctx.Err() != nil {
		t.Fatalf("the claim helper did not finish: %v", ctx.Err())
	}
	if ee, ok := err.(*exec.ExitError); ok {
		return ee.ExitCode()
	}
	if err != nil {
		t.Fatal(err)
	}
	return 0
}

// holdClaim starts a "hold" helper and waits until it holds the port; the
// returned release closes its stdin and reaps it, within a deadline.
func holdClaim(t *testing.T, dir string, p int) (release func()) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	cmd := exec.CommandContext(ctx, os.Args[0])
	cmd.Env = claimEnv("hold", dir, p)
	in, err := cmd.StdinPipe()
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatal(err)
	}
	released := false
	release = func() {
		if released {
			return
		}
		released = true
		in.Close()
		_ = cmd.Wait() // bounded by ctx: a hung helper is killed at its deadline
		cancel()
	}
	t.Cleanup(release)
	line, err := bufio.NewReader(out).ReadString('\n')
	if err != nil || line != "held\n" {
		release()
		t.Fatalf("the holder did not take the port: %q %v", line, err)
	}
	return release
}

// A port held by one process is refused to another on the same host, and
// taken once the holder has exited.
func TestHostPortClaimKeepsTwoProcessesApart(t *testing.T) {
	dir := t.TempDir()
	const p = 15151
	release := holdClaim(t, dir, p)
	if code := tryClaim(t, dir, p); code != 3 {
		t.Fatalf("a second process took a held port (exit %d)", code)
	}
	release()
	if code := tryClaim(t, dir, p); code != 0 {
		t.Fatalf("the port was not free after its holder exited (exit %d)", code)
	}
}

// A lock file left by another runner user, readable but not writable (0444),
// is still claimable: flock needs no write access. Held, it still keeps a
// second process out.
func TestHostPortClaimOnAReadOnlyLockFile(t *testing.T) {
	dir := t.TempDir()
	const p = 15252
	name := filepath.Join(dir, strconv.Itoa(p)+".lock")
	if err := os.WriteFile(name, nil, 0o444); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(name, 0o444); err != nil {
		t.Fatal(err)
	}
	release := holdClaim(t, dir, p)
	if code := tryClaim(t, dir, p); code != 3 {
		t.Fatalf("a second process took a port held through a read-only lock file (exit %d)", code)
	}
	release()
}
