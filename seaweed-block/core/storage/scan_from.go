package storage

import "fmt"

// ScanFrom scans store from fromLSN, the first LSN the caller needs
// (INV-REPL-WAL-SCAN-FIRST-LSN-TO-SEND-001). On a WAL-replay store the
// delivered LSNs must run contiguously from fromLSN: an entry above the next
// expected LSN is a gap, refused with a WAL integrity failure before it
// reaches fn. An entry below fromLSN is passed on for the caller's
// already-sent guard. A state-convergence store (BlockStore) synthesizes its
// LSNs and is not checked.
func ScanFrom(store LogicalStorage, fromLSN uint64, fn func(RecoveryEntry) error) error {
	if store.RecoveryMode() != RecoveryModeWALReplay {
		return store.ScanLBAs(fromLSN, fn)
	}
	next := fromLSN
	return store.ScanLBAs(fromLSN, func(e RecoveryEntry) error {
		if e.LSN > next {
			return NewWALIntegrityFailure(nil, fmt.Sprintf(
				"scan from LSN %d delivered LSN %d, want %d", fromLSN, e.LSN, next))
		}
		if e.LSN == next {
			next++
		}
		return fn(e)
	})
}
