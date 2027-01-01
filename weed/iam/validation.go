package iam

import (
	"crypto/fips140"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
)

// TemporaryAccessKeyIdPrefix starts the access key ids of sessions, as in AWS.
const TemporaryAccessKeyIdPrefix = "ASIA"

// IsTemporaryAccessKeyId reports whether an access key id has the form of a session's: the
// prefix and 8 bytes in lower-case hex.
func IsTemporaryAccessKeyId(accessKeyId string) bool {
	suffix, ok := strings.CutPrefix(accessKeyId, TemporaryAccessKeyIdPrefix)
	return ok && len(suffix) == 16 && strings.Trim(suffix, "0123456789abcdef") == ""
}

// ValidateCallerSuppliedAccessKeyId checks that a caller-supplied AccessKeyId
// is 4 to 128 ASCII alphanumeric characters, and not one that a session could
// have. Returns nil if valid.
//
// The alphanumeric restriction avoids characters that would break SigV4
// canonicalization (e.g. '/' and '=' appear as delimiters in Credential
// headers), so this is a stricter superset of the rule AWS enforces.
func ValidateCallerSuppliedAccessKeyId(accessKeyId string) error {
	if len(accessKeyId) < 4 || len(accessKeyId) > 128 {
		return fmt.Errorf("AccessKeyId must be 4 to 128 alphanumeric characters")
	}
	for _, r := range accessKeyId {
		if !((r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9')) {
			return fmt.Errorf("AccessKeyId must be 4 to 128 alphanumeric characters")
		}
	}
	if IsTemporaryAccessKeyId(accessKeyId) {
		return fmt.Errorf("AccessKeyId has the form of a session's temporary access key")
	}
	return nil
}

// Fips140MinSecretAccessKeyLength is the shortest SecretAccessKey SigV4 can
// use under GODEBUG=fips140=only. The SigV4 signing key starts as an HMAC keyed
// with "AWS4"+secret, and hmac.New panics there on keys under 14 bytes.
const Fips140MinSecretAccessKeyLength = 10

// fips140Enforced is a variable so tests can apply the fips140=only minimum
// without running the test binary under fips140=only.
var fips140Enforced = fips140.Enforced

// ValidateCallerSuppliedSecretAccessKey checks that a caller-supplied
// SecretAccessKey is 8 to 128 characters, or 10 to 128 under
// GODEBUG=fips140=only, and has no control characters, U+FFFE or U+FFFF, which
// the XML of a response cannot return as they are. Returns nil if valid.
func ValidateCallerSuppliedSecretAccessKey(secretAccessKey string) error {
	if !utf8.ValidString(secretAccessKey) || strings.ContainsFunc(secretAccessKey, func(r rune) bool {
		return unicode.IsControl(r) || r == '\uFFFE' || r == '\uFFFF'
	}) {
		return fmt.Errorf("SecretAccessKey must be UTF-8 without control characters, U+FFFE and U+FFFF")
	}
	if fips140Enforced() {
		if len(secretAccessKey) < Fips140MinSecretAccessKeyLength || len(secretAccessKey) > 128 {
			return fmt.Errorf("SecretAccessKey must be between %d and 128 characters under GODEBUG=fips140=only", Fips140MinSecretAccessKeyLength)
		}
		return nil
	}
	if len(secretAccessKey) < 8 || len(secretAccessKey) > 128 {
		return fmt.Errorf("SecretAccessKey must be between 8 and 128 characters")
	}
	return nil
}

// AccessKeyOwner identifies which entity in an S3ApiConfiguration already owns
// a given AccessKeyId. Returned by FindAccessKeyOwner for collision checks on
// caller-supplied credentials.
type AccessKeyOwner struct {
	// Type is "user" or "service account".
	Type string
	// Name is the identity's Name (for users) or the service account's Id.
	Name string
	// ParentUser is the identity a service account belongs to; empty for users.
	ParentUser string
}

// UserName is the user the key belongs to: the identity itself, or a service account's parent.
func (o *AccessKeyOwner) UserName() string {
	if o.ParentUser != "" {
		return o.ParentUser
	}
	return o.Name
}

// FindAccessKeyOwner scans s3cfg for an identity or service account whose
// credentials already contain accessKeyId. Returns nil if the key is free.
//
// Callers should log Name only at debug level — error responses returned to
// the caller should not include owner identity to avoid information leaks.
func FindAccessKeyOwner(s3cfg *iam_pb.S3ApiConfiguration, accessKeyId string) *AccessKeyOwner {
	if s3cfg == nil || accessKeyId == "" {
		return nil
	}
	for _, ident := range s3cfg.Identities {
		for _, cred := range ident.Credentials {
			if cred.AccessKey == accessKeyId {
				return &AccessKeyOwner{Type: "user", Name: ident.Name}
			}
		}
	}
	for _, sa := range s3cfg.ServiceAccounts {
		if sa.Credential != nil && sa.Credential.AccessKey == accessKeyId {
			return &AccessKeyOwner{Type: "service account", Name: sa.Id, ParentUser: sa.ParentUser}
		}
	}
	return nil
}
