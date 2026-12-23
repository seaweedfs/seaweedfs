package user

import (
	"crypto/subtle"
	"fmt"
	"strings"

	"golang.org/x/crypto/bcrypt"
)

// dummyBcryptHash returns a well-formed hash of the given cost.
func dummyBcryptHash(cost int) string {
	return fmt.Sprintf("$2a$%02d$N9qo8uLOickgx2ZMRZoMyeIjZAgcfl7p92ldGxad68LJZdL17lhWy", cost)
}

// dummyBcryptCompare spends the time of a bcrypt check at the given cost, for
// logins that fail without one. Overridden in tests to observe the calls.
var dummyBcryptCompare = func(cost int, password []byte) {
	_ = bcrypt.CompareHashAndPassword([]byte(dummyBcryptHash(cost)), password)
}

// hasBcryptPrefix reports whether s starts with a recognized bcrypt identifier.
func hasBcryptPrefix(s string) bool {
	return strings.HasPrefix(s, "$2a$") || strings.HasPrefix(s, "$2b$") || strings.HasPrefix(s, "$2y$")
}

// hasBcryptHeader reports whether s starts with an identifier and a two-digit
// cost, as in $2a$10$.
func hasBcryptHeader(s string) bool {
	return hasBcryptPrefix(s) && len(s) >= 7 &&
		s[4] >= '0' && s[4] <= '9' &&
		s[5] >= '0' && s[5] <= '9' &&
		s[6] == '$'
}

// looksLikeBcryptHash reports whether stored is a bcrypt hash or a damaged one:
// it has the full header at any length, or the length of a hash and its identifier.
func looksLikeBcryptHash(stored string) bool {
	return hasBcryptHeader(stored) || (len(stored) == 60 && hasBcryptPrefix(stored))
}

const bcryptAlphabet = "./ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"

// bcryptCost returns the cost of a usable bcrypt hash, or 0 if stored is
// plaintext or a malformed hash. bcrypt.Cost checks neither the exact header
// nor the characters of the salt and digest, so both are checked here.
func bcryptCost(stored string) int {
	if len(stored) != 60 || !hasBcryptHeader(stored) {
		return 0
	}
	cost, err := bcrypt.Cost([]byte(stored))
	if err != nil || strings.Trim(stored[7:], bcryptAlphabet) != "" {
		return 0
	}
	return cost
}

// CheckPassword reports whether supplied matches the stored password.
// stored is either a bcrypt hash or, for backward compatibility, plaintext.
// Values that look like a bcrypt hash but are not a valid 60-byte hash fail
// closed rather than falling back to plaintext or letting bcrypt ignore
// trailing bytes.
func CheckPassword(stored string, supplied []byte) bool {
	// An empty stored or supplied password is never a match: a public-key-only
	// user has no password, and equal-length zero slices would otherwise compare equal.
	if len(stored) == 0 || len(supplied) == 0 {
		return false
	}
	if looksLikeBcryptHash(stored) {
		if bcryptCost(stored) == 0 {
			return false
		}
		return bcrypt.CompareHashAndPassword([]byte(stored), supplied) == nil
	}
	return subtle.ConstantTimeCompare([]byte(stored), supplied) == 1
}
