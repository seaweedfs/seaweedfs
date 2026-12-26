package durable

import (
	"errors"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// THE BYTES A VOLUME SENDS IN FAILED ATTEMPTS PER HOUR HAVE A STATED BOUND.
// A store that answers and then fails mid-upload (full, throttling, one
// object refused): every attempt is a new session under new object names
// and nothing it sent is reused, so each retry may send the whole changed
// set again. An attempt that failed AFTER SENDING ANY OBJECT waits the timer
// T before the next (the local-room rule); only an attempt that sent NOTHING
// keeps the 1 s to 30 s back-off. The loop's decisions are replayed at its
// 100 ms polls for one simulated hour; every attempt sends the whole changed
// set (64 MiB) and then fails. Bound: one changed set per T (an hour / T + 1
// attempts); 12 per hour at the named default of 5 minutes.
func TestCutPolicy_FailedUploadBytesAreBoundedPerT(t *testing.T) {
	const changed = 64 << 20
	for _, e := range []struct {
		name string
		err  error
	}{
		{"remote unavailable mid-upload", errors.Join(storage.ErrCutUpload, storage.ErrChunkRemoteUnavailable)},
		{"an upload refused", storage.ErrCutUpload},
		{"a save cause after sending", errors.Join(storage.ErrCutCOWAborted, storage.ErrCutSaverCapacity)},
	} {
		for _, c := range []struct {
			name     string
			interval time.Duration
			distance uint64
			bound    time.Duration
		}{
			{"T = 5 min", 5 * time.Minute, 0, 5 * time.Minute},
			{"T = 0, x > 0", 0, 1, chunkLocalRoomRetry},
		} {
			pol := cutPolicy{interval: c.interval, minSpacing: time.Second, backoffMin: time.Second, backoffMax: 30 * time.Second, distance: c.distance}
			s := cutSchedule{lastSuccess: t0}
			if c.interval > 0 {
				s.lastSuccess = t0.Add(-c.interval) // due at once
			}
			var attempts, sent int64
			for now := t0; now.Before(at(time.Hour)); now = now.Add(chunkSchedulePoll) {
				if _, ok := pol.due(s, now, false, c.distance > 0); !ok {
					continue
				}
				attempts++
				sent += changed
				s = pol.afterStaging(s, now, now, e.err, 0, 512) // 512 chunks sent, then the failure
			}
			max := int64(time.Hour/c.bound) + 1
			t.Logf("%s, %s: %d attempts, %d MiB sent in a simulated hour (bound %d attempts)", e.name, c.name, attempts, sent>>20, max)
			if attempts > max {
				t.Fatalf("%s, %s: %d attempts (%d MiB sent) in an hour of failures after sending; want at most %d (one per %s)", e.name, c.name, attempts, sent>>20, max, c.bound)
			}
		}
	}
}

// An attempt that failed having sent NOTHING (the store away: zero bytes)
// keeps the short back-off: 1 s doubling to 30 s, every 30 s after that.
func TestCutPolicy_AFailureThatSentNothingKeepsTheShortBackoff(t *testing.T) {
	pol := cutPolicy{interval: 5 * time.Minute, minSpacing: time.Second, backoffMin: time.Second, backoffMax: 30 * time.Second}
	s := cutSchedule{lastSuccess: t0}
	now := at(time.Second)
	var waits []time.Duration
	for i := 0; i < 7; i++ {
		s = pol.afterStaging(s, now, now, errors.Join(storage.ErrCutUpload, storage.ErrChunkRemoteUnavailable), 0, 0)
		waits = append(waits, s.retryAt.Sub(now))
		now = s.retryAt
	}
	want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second}
	for i := range want {
		if waits[i] != want[i] {
			t.Fatalf("failures with nothing sent waited %v; want %v", waits, want)
		}
	}
}
