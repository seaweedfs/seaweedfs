//go:build !unix

package main_test

// claimHostPort: the process-level tests run on Linux only; elsewhere every
// port is this process's to probe.
func claimHostPort(p int) bool { return true }
