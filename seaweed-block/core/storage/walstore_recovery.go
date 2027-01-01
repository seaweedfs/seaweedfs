package storage

// Walstore recovery muscle: per-LSN `wal_replay` sub-mode of the
// `wal_delta` recovery content kind.
//
// Key difference from smartwal: walstore's WAL stores full entry
// data (LBA + LSN + Data per record). Per-LSN replay is faithful —
// data is contemporaneous with LSN; no "data staleness" semantic;
// no per-LBA dedup.

import (
	"context"
	"errors"
	"fmt"
	"os"
)

// ScanLBAs emits RecoveryEntry callbacks for every WAL record with
// LSN >= fromLSN, in LSN-ascending order (the order the entries were
// appended). Returns ErrWALRecycled if the log no longer holds fromLSN:
// the entry has been flushed to extent and its WAL space reused.
//
// Per-LSN: 3 writes to the same LBA in [fromLSN, head] produce 3
// entries (no dedup).
//
// Concurrent live-write + recovery-read is observable from caller;
// walstore's WAL preserves per-LSN data so emitted entries carry
// contemporaneous data — no smartwal-style staleness.
//
// Called by: transport recovery executor wal_replay path.
// Owns: per-call scan buffer; LSN-filter pass.
// Borrows: fn callback — caller retains; ScanLBAs does not retain
// references to fn or to RecoveryEntry.Data past the callback
// return.
func (s *WALStore) ScanLBAs(fromLSN uint64, fn func(RecoveryEntry) error) error {
	s.lifecycleMu.RLock()
	defer s.lifecycleMu.RUnlock()
	if fn == nil {
		return errors.New("storage: walstore ScanLBAs: nil callback")
	}

	// Snapshot store state under lock.
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return errors.New("storage: walstore ScanLBAs after Close")
	}
	s.mu.RUnlock()

	// The v3 source-state gate must precede even an empty scan.
	return s.scanLBAsV3(fromLSN, fn)

}

// WALCapacityBytes exposes the WAL region size for POC retention
// characterization. Provisional API; not part of LogicalStorage.
func (s *WALStore) WALCapacityBytes() uint64 {
	return s.sb.WALSize
}

// CheckpointLSNForPOC exposes the current checkpoint boundary for
// retention-boundary tests. Same value as `CheckpointLSN()` (already
// public for diagnostics) — sibling name documents POC use.
func (s *WALStore) CheckpointLSNForPOC() uint64 {
	return s.CheckpointLSN()
}

// catchUpReadV3 bounds what a scan holds in memory: it reads about so many
// bytes of the log, delivers their entries and reads on.
const catchUpReadV3 = 4 << 20

// scanLBAsV3 is ScanLBAs on a v3 store (the primary's catch-up source). It
// serves every entry that the ring still holds, also those the checkpoint has
// released (heldLogV3), and starts to read near fromLSN.
//
// It reads the trusted v3 chain a part at a time (catchUpReadV3) and delivers
// a part only when that part is checked: it refuses an installing source
// (ErrBaseInstalling); it captures the recovery generation and the descriptor
// before the read, and starts again from a fresh capture if a Recover, reset
// or BASE transition ran meanwhile (a new BASE covers every entry delivered so
// far, so the scan then ends as recycled, and after a Recover that follows a
// delivered part it fails); and the ring must still hold what
// was read, else the writer came round to it and the failure is a typed
// WALRecycled one, as for a fromLSN that the log no longer holds. A chain that
// stops short of the head (the scanner's CRC, binding or truncation stop
// cause) is a typed WAL integrity failure. The entries come from memory, with
// no store lock but lifecycleMu held across the callbacks. A write record is
// one entry; a batch one entry per block.
func (s *WALStore) scanLBAsV3(fromLSN uint64, fn func(RecoveryEntry) error) error {
	v := s.v3
	const attempts = 8
	next := fromLSN
	readGen := uint64(0) // the generation under which the delivered entries were read
capture:
	for attempt := 0; attempt < attempts; attempt++ {
		s.mu.RLock()
		gen := v.recoverGen.Load()
		installEpoch := v.installEpoch
		d, w := v.pub.current(), v.w
		headLSN := s.nextLSN
		held := s.heldFromRLocked()
		s.mu.RUnlock()
		if d.BaseState == BaseInstalling {
			return fmt.Errorf("%w: catch-up from an installing source", ErrBaseInstalling)
		}
		if gen%2 != 0 {
			continue // a recovery or reset is running; capture again
		}
		// A completed BASE authoritatively replaces its prefix; those LSNs
		// need a rebuild even if unused ring bytes stop on nonce binding.
		// Do not downgrade damage in the retained suffix after BaseLSN.
		if d.BaseState == BaseInstalled && next <= d.BaseLSN {
			return NewWALRecycledFailure(ErrWALRecycled, fmt.Sprintf(
				"fromLSN=%d is covered by installed BaseLSN=%d", next, d.BaseLSN))
		}
		if next < min(max(held, 1), headLSN) {
			return NewWALRecycledFailure(ErrWALRecycled, fmt.Sprintf(
				"fromLSN=%d is below LSN %d, the first that the log holds (head %d)", next, held, headLSN))
		}
		if next > fromLSN && gen != readGen {
			// The recovery may have dropped delivered entries, so neither its
			// head nor what it holds from next on continues them.
			return fmt.Errorf("storage: walstore ScanLBAs (v3): a recovery ran after LSN %d was delivered", next-1)
		}
		readGen = gen
		if next >= headLSN {
			return nil
		}
		at, ok := w.heldAtV3(next)
		for ok && next < headLSN {
			if h := v.testScanBeforeRead; h != nil {
				h()
			}
			entries, end, err := readCatchUpV3(s.fd, d, at, next, headLSN)
			if h := v.testScanRead; h != nil {
				h()
			}
			s.mu.RLock()
			now := v.pub.current()
			stable := v.recoverGen.Load() == gen && v.installEpoch == installEpoch &&
				now.Nonce == d.Nonce && now.BaseState == d.BaseState &&
				now.BaseInstallID == d.BaseInstallID && now.BaseCursor == d.BaseCursor
			s.mu.RUnlock()
			if !stable {
				if now.BaseState == BaseInstalling {
					return fmt.Errorf("%w: catch-up source began installing", ErrBaseInstalling)
				}
				continue capture // a transition ran meanwhile: read again from a fresh capture
			}
			if !w.heldWholeV3(at) {
				return NewWALRecycledFailure(ErrWALRecycled, fmt.Sprintf(
					"the log was written over while LSN %d was read (head %d)", next, headLSN))
			}
			if err != nil {
				return err
			}
			for _, e := range entries {
				if err := fn(e); err != nil {
					return err
				}
				next = e.LSN + 1
			}
			at = end
		}
		if next >= headLSN {
			return nil
		}
	}
	return fmt.Errorf("storage: walstore ScanLBAs (v3) did not get a stable capture in %d attempts", attempts)
}

// readCatchUpV3 reads the entries of [next, headLSN) from the record at the
// cursor at on, about catchUpReadV3 bytes of them. end is the cursor to read
// on from. It delivers no entry of a part that does not hold next or has a
// gap, and fails with a WAL integrity failure (and the walk's stop cause).
func readCatchUpV3(fd *os.File, d descriptorV3, at, next, headLSN uint64) (out []RecoveryEntry, end uint64, err error) {
	blockSize := uint64(d.BlockSize)
	limit := uint64(counterMaxV3)
	if d.WALSize <= counterMaxV3-at {
		limit = at + d.WALSize
	}
	missing := uint64(0) // the LSN found instead of next
	full := false        // the part ends here, not the chain
	end, stop, err := walkWALV3(context.Background(), fd, d, at, limit, func(e walEntryV3, end uint64) bool {
		count := uint64(1)
		switch e.Type {
		case walEntryWrite:
		case walEntryWriteBatch:
			count = e.BatchCount
		default:
			return true // padding
		}
		if e.LSN > next {
			missing = e.LSN
			return false
		}
		for i := next - e.LSN; i < count && next < headLSN; i++ {
			out = append(out, RecoveryEntry{LSN: next, LBA: uint32(e.LBA + i), Flags: RecoveryEntryWrite,
				Data: e.Data[i*blockSize : (i+1)*blockSize]})
			next++
		}
		full = end-at >= catchUpReadV3
		return next < headLSN && !full
	})
	switch {
	case err != nil:
		return nil, end, fmt.Errorf("storage: walstore ScanLBAs (v3): %w", err)
	case missing != 0:
		return nil, end, NewWALIntegrityFailure(nil, fmt.Sprintf("v3 catch-up: LSN %d missing before %d", next, missing))
	case next < headLSN && !full:
		return nil, end, NewWALIntegrityFailure(stop, fmt.Sprintf(
			"v3 catch-up stopped at LSN %d, short of the captured head %d", next, headLSN))
	}
	return out, end, nil
}
