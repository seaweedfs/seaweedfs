//go:build !unix

package weedtest

// Claim: the process-level tests run on Linux only; elsewhere every port is
// this process's to probe.
func Claim(p int) bool { return true }

func Release(p int) {}
