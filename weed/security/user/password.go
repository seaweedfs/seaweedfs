package user

import (
	"crypto/subtle"
	"fmt"
	"strings"

	"golang.org/x/crypto/bcrypt"
)

// dummyBcryptCompare spends the time of a bcrypt check at the given cost, for
// logins that fail without one. Overridden in tests to observe the calls.
var dummyBcryptCompare = func(cost int, password []byte) {
	hash := fmt.Sprintf("$2a$%02d$N9qo8uLOickgx2ZMRZoMyeIjZAgcfl7p92ldGxad68LJZdL17lhWy", cost)
	_ = bcrypt.CompareHashAndPassword([]byte(hash), password)
}

// hasBcryptPrefix reports whether s starts with a recognized bcrypt identifier.
func hasBcryptPrefix(s string) bool {
	return strings.HasPrefix(s, "$2a$") || strings.HasPrefix(s, "$2b$") || strings.HasPrefix(s, "$2y$")
}

// looksLikeBcryptHash reports whether stored looks like a bcrypt hash
// ($2a$, $2b$ or $2y$, as written by htpasswd -B or mkpasswd -m bcrypt),
// including truncated or trailing-whitespace hashes that carry a $2x$NN$ header.
func looksLikeBcryptHash(stored string) bool {
	if !hasBcryptPrefix(stored) {
		return false
	}
	if len(stored) == 60 {
		return true
	}
	return len(stored) >= 7 &&
		stored[4] >= '0' && stored[4] <= '9' &&
		stored[5] >= '0' && stored[5] <= '9' &&
		stored[6] == '$'
}

// bcryptCost returns the cost of a usable bcrypt hash, or 0 if stored is
// plaintext or a malformed hash.
func bcryptCost(stored string) int {
	if len(stored) != 60 || !looksLikeBcryptHash(stored) {
		return 0
	}
	cost, err := bcrypt.Cost([]byte(stored))
	if err != nil {
		return 0
	}
	return cost
}

// CheckPassword reports whether supplied matches the stored password.
// stored is either a bcrypt hash or, for backward compatibility, plaintext.
// Values that look like a bcrypt hash but are not an exact 60-byte hash fail
// closed rather than falling back to plaintext or letting bcrypt ignore
// trailing bytes.
func CheckPassword(stored string, supplied []byte) bool {
	// An empty stored or supplied password is never a match: a public-key-only
	// user has no password, and equal-length zero slices would otherwise compare equal.
	if len(stored) == 0 || len(supplied) == 0 {
		return false
	}
	if looksLikeBcryptHash(stored) {
		if len(stored) != 60 {
			return false
		}
		return bcrypt.CompareHashAndPassword([]byte(stored), supplied) == nil
	}
	return subtle.ConstantTimeCompare([]byte(stored), supplied) == 1
}
