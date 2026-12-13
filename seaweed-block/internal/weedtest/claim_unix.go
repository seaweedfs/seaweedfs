//go:build unix

package weedtest

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"syscall"
)

// hostPortClaims holds, for this test process's life, an exclusive flock on
// one file per port it handed out. Two test processes on one host (two CI
// jobs on one machine, each with its own shards) then never hand out the
// same port: the per-shard slice keeps shards of one job apart, the claim
// keeps jobs apart. The kernel drops a claim when its process exits.
var hostPortClaims struct {
	sync.Mutex
	files    map[int]*os.File
	reported bool // a claim error other than "held" was reported once
}

// testPortClaimDir is the host-wide directory of port claims:
// SWBLOCK_TEST_PORT_CLAIMS, else /tmp/swblock-test-port-claims (not TMPDIR,
// which differs per shard and per job).
func testPortClaimDir() string {
	if d := os.Getenv("SWBLOCK_TEST_PORT_CLAIMS"); d != "" {
		return d
	}
	return "/tmp/swblock-test-port-claims"
}

// Claim takes port p for this process, host-wide; false when another
// process holds it. Only "would block" means held: any other error (the
// directory or file cannot be opened) is reported once, with its path, and
// the port is left to the caller's listen probe, as without claims.
func Claim(p int) bool {
	hostPortClaims.Lock()
	defer hostPortClaims.Unlock()
	if hostPortClaims.files == nil {
		hostPortClaims.files = map[int]*os.File{}
	}
	if _, ok := hostPortClaims.files[p]; ok {
		return false // already handed out by this process
	}
	f, err := flockPortFile(testPortClaimDir(), p)
	switch {
	case err == nil:
		hostPortClaims.files[p] = f
		return true
	case errors.Is(err, syscall.EWOULDBLOCK):
		return false
	default:
		if !hostPortClaims.reported {
			hostPortClaims.reported = true
			fmt.Fprintf(os.Stderr, "test port claims off: %v\n", err)
		}
		return true
	}
}

// Release drops this process's claim on p, so p can be claimed again.
func Release(p int) {
	hostPortClaims.Lock()
	defer hostPortClaims.Unlock()
	if f, ok := hostPortClaims.files[p]; ok {
		f.Close()
		delete(hostPortClaims.files, p)
	}
}

// flockPortFile opens dir/<p>.lock read-only (creating it if needed) and
// takes an exclusive, non-blocking flock on it; the open file holds the
// claim. flock needs no write access, so a lock file another runner user
// created stays claimable.
func flockPortFile(dir string, p int) (*os.File, error) {
	if err := os.MkdirAll(dir, 0o777); err != nil {
		return nil, err
	}
	_ = os.Chmod(dir, 0o777) // shared by every runner user on the host
	name := filepath.Join(dir, fmt.Sprintf("%d.lock", p))
	f, err := os.OpenFile(name, os.O_RDONLY|os.O_CREATE, 0o444)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}
