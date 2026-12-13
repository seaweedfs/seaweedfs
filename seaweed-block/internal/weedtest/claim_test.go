//go:build unix

package weedtest

import (
	"errors"
	"syscall"
	"testing"
)

// A released port can be claimed again, by this process and by another.
func TestReleaseDropsTheClaim(t *testing.T) {
	t.Setenv("SWBLOCK_TEST_PORT_CLAIMS", t.TempDir())
	const p = 1 // a claim is a lock file; no socket is opened
	if !Claim(p) {
		t.Fatal("first claim refused")
	}
	if Claim(p) {
		t.Fatal("a held port was claimed twice")
	}
	if _, err := flockPortFile(testPortClaimDir(), p); !errors.Is(err, syscall.EWOULDBLOCK) {
		t.Fatalf("another claimant took the held port: %v", err)
	}
	Release(p)
	f, err := flockPortFile(testPortClaimDir(), p)
	if err != nil {
		t.Fatalf("the released port is still held: %v", err)
	}
	f.Close()
	if !Claim(p) {
		t.Fatal("this process cannot claim the released port again")
	}
	Release(p)
}
