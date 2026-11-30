//go:build unix

package main_test

import (
	"os"
	"os/exec"
	"strconv"
	"testing"
)

// A port claimed by one process is refused to another on the same host, and
// free again once the first exits. The other process is this test binary
// started again with SWBLOCK_TEST_PORT_CLAIM_CHILD set.
func TestHostPortClaimKeepsTwoProcessesApart(t *testing.T) {
	if os.Getenv("SWBLOCK_TEST_PORT_CLAIM_CHILD") != "" {
		p, _ := strconv.Atoi(os.Getenv("SWBLOCK_TEST_PORT_CLAIM_CHILD"))
		if claimHostPort(p) {
			os.Exit(0)
		}
		os.Exit(3)
	}
	dir := t.TempDir()
	t.Setenv("SWBLOCK_TEST_PORT_CLAIMS", dir)
	const p = 15151
	child := func() int {
		cmd := exec.Command(os.Args[0], "-test.run", "^TestHostPortClaimKeepsTwoProcessesApart$")
		cmd.Env = append(os.Environ(), "SWBLOCK_TEST_PORT_CLAIM_CHILD="+strconv.Itoa(p), "SWBLOCK_TEST_PORT_CLAIMS="+dir)
		err := cmd.Run()
		if ee, ok := err.(*exec.ExitError); ok {
			return ee.ExitCode()
		}
		if err != nil {
			t.Fatal(err)
		}
		return 0
	}
	if code := child(); code != 0 {
		t.Fatalf("a free port was refused to a lone process (exit %d)", code)
	}
	if !claimHostPort(p) {
		t.Fatal("the port was not free after the first process exited")
	}
	if code := child(); code != 3 {
		t.Fatalf("a second process took a port this one holds (exit %d)", code)
	}
	if claimHostPort(p) {
		t.Fatal("this process handed out the same port twice")
	}
}

// A lock file left by another runner user, readable but not writable (0444),
// is still claimable: flock needs no write access. Held, it still keeps a
// second process out.
func TestHostPortClaimOnAReadOnlyLockFile(t *testing.T) {
	if os.Getenv("SWBLOCK_TEST_PORT_CLAIM_CHILD") != "" {
		t.Skip("child mode belongs to TestHostPortClaimKeepsTwoProcessesApart")
	}
	dir := t.TempDir()
	t.Setenv("SWBLOCK_TEST_PORT_CLAIMS", dir)
	const p = 15252
	if err := os.WriteFile(dir+"/"+strconv.Itoa(p)+".lock", nil, 0o444); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir+"/"+strconv.Itoa(p)+".lock", 0o444); err != nil {
		t.Fatal(err)
	}
	if !claimHostPort(p) {
		t.Fatal("a read-only lock file left by another user locks its port out")
	}
	cmd := exec.Command(os.Args[0], "-test.run", "^TestHostPortClaimKeepsTwoProcessesApart$")
	cmd.Env = append(os.Environ(), "SWBLOCK_TEST_PORT_CLAIM_CHILD="+strconv.Itoa(p), "SWBLOCK_TEST_PORT_CLAIMS="+dir)
	err := cmd.Run()
	ee, ok := err.(*exec.ExitError)
	if !ok || ee.ExitCode() != 3 {
		t.Fatalf("a second process took a port held through a read-only lock file: %v", err)
	}
}
