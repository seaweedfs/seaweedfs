package dash

import (
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestLoginLimiter(t *testing.T) {
	r := httptest.NewRequest("POST", "/login", nil)
	r.RemoteAddr = "10.0.0.1:1000"
	other := httptest.NewRequest("POST", "/login", nil)
	other.RemoteAddr = "10.0.0.2:1000"
	now := time.Now()

	var l loginLimiter
	key := loginAttemptKey(r, "admin")
	var allowed atomic.Int32
	var wg sync.WaitGroup
	for range 5 * loginAttemptLimit {
		wg.Go(func() {
			if l.take(key, now) {
				allowed.Add(1)
			}
		})
	}
	wg.Wait()
	if allowed.Load() != loginAttemptLimit {
		t.Errorf("%d parallel attempts were allowed, want %d", allowed.Load(), loginAttemptLimit)
	}

	r.RemoteAddr = "10.0.0.1:2000"
	if loginAttemptKey(r, "admin") != key {
		t.Error("another port of the same client is counted separately")
	}
	if !l.take(loginAttemptKey(r, "app-a"), now) || !l.take(loginAttemptKey(other, "admin"), now) {
		t.Error("another username or client is refused too")
	}
	l.giveBack(key)
	if !l.take(key, now) || l.take(key, now) {
		t.Error("giving back one attempt must allow exactly one more")
	}
	if !l.take(key, now.Add(loginAttemptWindow)) {
		t.Error("still refused after the window")
	}
}

func TestLoginLimiterStaysBounded(t *testing.T) {
	var l loginLimiter
	now := time.Now()
	for i := range maxTrackedLogins + 10 {
		var key [32]byte
		key[0], key[1], key[2] = byte(i), byte(i>>8), byte(i>>16)
		l.take(key, now)
	}
	if len(l.attempts) > maxTrackedLogins {
		t.Errorf("tracks %d logins, want at most %d", len(l.attempts), maxTrackedLogins)
	}
}
