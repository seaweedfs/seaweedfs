package lock_manager

import (
	"context"
	"errors"
	"testing"
	"time"
)

type lockAnswer struct {
	token string
	err   error
	took  time.Duration
}

func lockWaitingAsync(dlm *DistributedLockManager, key string, lease, wait time.Duration) <-chan lockAnswer {
	answer := make(chan lockAnswer, 1)
	go func() {
		started := time.Now()
		_, token, _, _, err := dlm.LockWaiting(context.Background(), key, lease, "", "waiter", wait)
		answer <- lockAnswer{token, err, time.Since(started)}
	}()
	return answer
}

// A waiter held for a release takes the lock at it, before the releasing
// holder, asking again at once, can.
func TestLockWaitingTakesTheLockAtItsRelease(t *testing.T) {
	dlm := newSingleDLM(t)
	_, holder, _, _, err := dlm.LockWaiting(context.Background(), "k", 10*time.Second, "", "holder", 0)
	if err != nil {
		t.Fatalf("holder: %v", err)
	}
	answer := lockWaitingAsync(dlm, "k", 10*time.Second, 3*time.Second)
	time.Sleep(100 * time.Millisecond)
	if _, err := dlm.Unlock("k", holder); err != nil {
		t.Fatalf("unlock: %v", err)
	}
	got := <-answer
	if got.err != nil || got.token == "" {
		t.Fatalf("waiter: token %q err %v, want the lock", got.token, got.err)
	}
	if got.took > time.Second {
		t.Fatalf("waiter took the lock after %s, want at its release", got.took)
	}
	if _, _, _, _, err := dlm.LockWaiting(context.Background(), "k", 10*time.Second, "", "holder", 0); !errors.Is(err, LockAlreadyOwned) {
		t.Fatalf("returning holder: %v, want %v", err, LockAlreadyOwned)
	}
}

// A waiter whose holder keeps the lock answers that it is owned at its wait.
func TestLockWaitingAnswersOwnedAtItsWait(t *testing.T) {
	dlm := newSingleDLM(t)
	if _, _, _, _, err := dlm.LockWaiting(context.Background(), "k", 10*time.Second, "", "holder", 0); err != nil {
		t.Fatalf("holder: %v", err)
	}
	got := <-lockWaitingAsync(dlm, "k", 10*time.Second, 200*time.Millisecond)
	if !errors.Is(got.err, LockAlreadyOwned) {
		t.Fatalf("waiter: %v, want %v", got.err, LockAlreadyOwned)
	}
	if got.took < 200*time.Millisecond || got.took > 2*time.Second {
		t.Fatalf("answered after %s, want at its 200ms wait", got.took)
	}
	if len(dlm.releases) != 0 {
		t.Fatalf("%d release watches left behind", len(dlm.releases))
	}
}

// A lease that runs out without a release wakes its waiter too.
func TestLockWaitingTakesAnExpiredLease(t *testing.T) {
	dlm := newSingleDLM(t)
	if _, _, _, _, err := dlm.LockWaiting(context.Background(), "k", time.Second, "", "holder", 0); err != nil {
		t.Fatalf("holder: %v", err)
	}
	got := <-lockWaitingAsync(dlm, "k", 10*time.Second, 4*time.Second)
	if got.err != nil || got.token == "" {
		t.Fatalf("waiter: token %q err %v, want the lock", got.token, got.err)
	}
	if got.took > 2500*time.Millisecond {
		t.Fatalf("waiter took the lock after %s, want soon after the 1s lease ran out", got.took)
	}
}

// Without a wait, and for a renewal, the answer comes at once.
func TestLockWaitingAnswersAtOnce(t *testing.T) {
	dlm := newSingleDLM(t)
	if _, _, _, _, err := dlm.LockWaiting(context.Background(), "k", 10*time.Second, "", "holder", 0); err != nil {
		t.Fatalf("holder: %v", err)
	}
	started := time.Now()
	if _, _, _, _, err := dlm.LockWaiting(context.Background(), "k", 10*time.Second, "", "other", 0); !errors.Is(err, LockAlreadyOwned) {
		t.Fatalf("other: %v, want %v", err, LockAlreadyOwned)
	}
	if _, _, _, _, err := dlm.LockWaiting(context.Background(), "k", 10*time.Second, "stale-token", "other", time.Second); err == nil || errors.Is(err, LockAlreadyOwned) {
		t.Fatalf("renewal with a wrong token: %v, want a token mismatch", err)
	}
	if took := time.Since(started); took > 500*time.Millisecond {
		t.Fatalf("answered after %s, want at once", took)
	}
}

// A waiter stops when its request's context ends.
func TestLockWaitingStopsWithItsContext(t *testing.T) {
	dlm := newSingleDLM(t)
	if _, _, _, _, err := dlm.LockWaiting(context.Background(), "k", 10*time.Second, "", "holder", 0); err != nil {
		t.Fatalf("holder: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	started := time.Now()
	if _, _, _, _, err := dlm.LockWaiting(ctx, "k", 10*time.Second, "", "waiter", 3*time.Second); !errors.Is(err, LockAlreadyOwned) {
		t.Fatalf("waiter: %v, want %v", err, LockAlreadyOwned)
	}
	if took := time.Since(started); took > time.Second {
		t.Fatalf("answered after %s, want when its context ended", took)
	}
}
