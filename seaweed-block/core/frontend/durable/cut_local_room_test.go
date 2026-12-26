package durable

import (
	"errors"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

func localRoomErr() error { return errors.Join(storage.ErrCutCOWAborted, storage.ErrCutLocalRoom) }

// After a local_room abort the next automatic attempt follows the timer T,
// not the 1 s doubling backoff: each attempt stages (and may upload) the
// whole dirty set before it meets the reserve again. With T = 0 and a
// level (x > 0) it waits chunkLocalRoomRetry (5 min). Another save cause
// that sent nothing keeps the doubling backoff.
func TestCutPolicy_ALocalRoomAbortRetriesAtTheTimer(t *testing.T) {
	for _, c := range []struct {
		name     string
		interval time.Duration
		distance uint64
		want     time.Duration
	}{
		{"T = 5 min", 5 * time.Minute, 0, 5 * time.Minute},
		{"T = 5 min, x > 0", 5 * time.Minute, 1, 5 * time.Minute},
		{"T = 0, x > 0", 0, 1, chunkLocalRoomRetry},
	} {
		pol := cutPolicy{interval: c.interval, minSpacing: time.Second, backoffMin: time.Second, backoffMax: 30 * time.Second, distance: c.distance}
		s := pol.afterStaging(cutSchedule{lastSuccess: t0}, at(time.Second), at(2*time.Second), localRoomErr(), 0, 512)
		if got := s.retryAt.Sub(at(2 * time.Second)); got != c.want {
			t.Fatalf("%s: local_room abort retries after %s; want %s", c.name, got, c.want)
		}
		if _, ok := pol.due(s, at(2*time.Second+c.want-chunkSchedulePoll), false, true); ok {
			t.Fatalf("%s: due before the retry", c.name)
		}
	}
	if chunkLocalRoomRetry <= 0 {
		t.Fatal("the T = 0 fallback must be positive")
	}
	pol := cutPolicy{interval: 5 * time.Minute, minSpacing: time.Second, backoffMin: time.Second, backoffMax: 30 * time.Second}
	s := pol.afterStaging(cutSchedule{lastSuccess: t0}, at(time.Second), at(2*time.Second), errors.Join(storage.ErrCutCOWAborted, storage.ErrCutSaverCapacity), 0, 0)
	if got := s.retryAt.Sub(at(2 * time.Second)); got != time.Second {
		t.Fatalf("saver_capacity abort that sent nothing retries after %s; want the 1 s backoff unchanged", got)
	}
}

// The retry cost counted: the loop's decisions replayed at its 100 ms
// polls for one simulated hour, every attempt staging and uploading the
// whole dirty set (64 MiB) and then meeting local_room. The bytes uploaded
// are bounded per T (an hour / 5 min + 1 attempts), not per backoff step.
// Simulated: no disk and no store; the count is the policy's.
func TestCutPolicy_LocalRoomRetryBytesAreBoundedPerT(t *testing.T) {
	const dirty = 64 << 20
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
			s.lastSuccess = t0.Add(-c.interval) // due at once: the first attempt meets the full disk
		}
		var attempts, uploaded int64
		for now := t0; now.Before(at(time.Hour)); now = now.Add(chunkSchedulePoll) {
			if _, ok := pol.due(s, now, false, c.distance > 0); !ok {
				continue
			}
			attempts++
			uploaded += dirty
			s = pol.afterStaging(s, now, now, localRoomErr(), 0, 512)
		}
		max := int64(time.Hour/c.bound) + 1
		t.Logf("%s: %d attempts, %d MiB uploaded in a simulated hour (bound %d attempts)", c.name, attempts, uploaded>>20, max)
		if attempts > max {
			t.Fatalf("%s: %d attempts (%d MiB) in an hour of local_room aborts; want at most %d (one per %s)", c.name, attempts, uploaded>>20, max, c.bound)
		}
	}
}
