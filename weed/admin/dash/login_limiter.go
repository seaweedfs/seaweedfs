package dash

import (
	"crypto/sha256"
	"net"
	"net/http"
	"sync"
	"time"
)

const (
	loginAttemptLimit  = 10
	loginAttemptWindow = time.Minute
	maxTrackedLogins   = 100000
)

type loginAttempts struct {
	count     int
	expiresAt time.Time
}

// loginLimiter bounds the failed logins of one client for one username. An
// attempt is counted before its password is checked, so parallel guesses
// cannot pass the limit together.
type loginLimiter struct {
	mu       sync.Mutex
	attempts map[[sha256.Size]byte]*loginAttempts
}

func loginAttemptKey(r *http.Request, filerGroup, username string) [sha256.Size]byte {
	return sha256.Sum256([]byte(remoteIP(r) + "\x00" + filerGroup + "\x00" + username))
}

// take counts an attempt and returns the window it counts in, or nil when the
// limit is reached.
func (l *loginLimiter) take(key [sha256.Size]byte, now time.Time) *loginAttempts {
	l.mu.Lock()
	defer l.mu.Unlock()

	a := l.attempts[key]
	if a == nil || !now.Before(a.expiresAt) {
		if a == nil {
			l.makeRoom(now)
		}
		a = &loginAttempts{expiresAt: now.Add(loginAttemptWindow)}
		l.attempts[key] = a
	}
	if a.count >= loginAttemptLimit {
		return nil
	}
	a.count++
	return a
}

// giveBack uncounts an attempt whose password could not be checked.
func (l *loginLimiter) giveBack(taken *loginAttempts) {
	l.mu.Lock()
	defer l.mu.Unlock()
	taken.count--
}

func (l *loginLimiter) reset(key [sha256.Size]byte) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.attempts, key)
}

func (l *loginLimiter) makeRoom(now time.Time) {
	if l.attempts == nil {
		l.attempts = make(map[[sha256.Size]byte]*loginAttempts)
	}
	if len(l.attempts) < maxTrackedLogins {
		return
	}
	for key, a := range l.attempts {
		if !now.Before(a.expiresAt) {
			delete(l.attempts, key)
		}
	}
	for key := range l.attempts {
		if len(l.attempts) < maxTrackedLogins {
			return
		}
		delete(l.attempts, key)
	}
}

func remoteIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}
