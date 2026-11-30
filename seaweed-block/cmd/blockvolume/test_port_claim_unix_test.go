//go:build unix

package main_test

import (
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
	files map[int]*os.File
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

// claimHostPort takes port p for this process, host-wide; false when
// another process holds it (or the claim cannot be made).
func claimHostPort(p int) bool {
	hostPortClaims.Lock()
	defer hostPortClaims.Unlock()
	if hostPortClaims.files == nil {
		hostPortClaims.files = map[int]*os.File{}
	}
	if _, ok := hostPortClaims.files[p]; ok {
		return false // already handed out by this process
	}
	f, err := flockPortFile(testPortClaimDir(), p)
	if err != nil {
		return false
	}
	hostPortClaims.files[p] = f
	return true
}

// flockPortFile opens dir/<p>.lock and takes an exclusive, non-blocking
// flock on it; the open file holds the claim.
func flockPortFile(dir string, p int) (*os.File, error) {
	if err := os.MkdirAll(dir, 0o777); err != nil {
		return nil, err
	}
	_ = os.Chmod(dir, 0o777) // shared by every runner user on the host
	f, err := os.OpenFile(filepath.Join(dir, fmt.Sprintf("%d.lock", p)), os.O_RDWR|os.O_CREATE, 0o666)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}
