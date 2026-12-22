package user

import (
	"crypto/subtle"
	"strings"

	"golang.org/x/crypto/bcrypt"
)

// dummyBcryptHash is a valid cost-10 bcrypt hash used to equalize response
// timing when a bcrypt-enabled store rejects an unknown user or empty password.
var dummyBcryptHash = []byte("$2a$10$N9qo8uLOickgx2ZMRZoMyeIjZAgcfl7p92ldGxad68LJZdL17lhWy")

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
