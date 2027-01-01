package credential

import (
	"fmt"
	"regexp"
	"strings"
	"unicode"
)

var (
	PolicyNamePattern = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)
	// ServiceAccountIdPattern matches sa:<parent-user>:<uuid>. The parent-user
	// segment accepts every character allowed in an AWS IAM username
	// (`[\w+=,.@-]+` per
	// https://docs.aws.amazon.com/IAM/latest/APIReference/API_User.html)
	// so service accounts created for users with e.g. `user@example.com`
	// don't fail validation at the persistence layer.
	ServiceAccountIdPattern = regexp.MustCompile(`^sa:[A-Za-z0-9_+=,.@-]+:[a-z0-9-]+$`)
)

// ValidateUserOrGroupName refuses names that cannot be used: the filer store keeps
// a user or group in a file of that name, and never lists one with a '/' in it,
// "." and ".." are dot segments of a URL, and control characters cannot all be
// written in an XML response. A ':' separates the parts of an ARN, and a space
// around a name is dropped where names are compared: "bob:x" and "bob " could
// pass for "bob".
func ValidateUserOrGroupName(name string) error {
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, "/:") || name != strings.TrimSpace(name) || strings.ContainsFunc(name, unicode.IsControl) {
		return fmt.Errorf("%w %q: it must not be empty, \".\" or \"..\", start or end with a space, or contain '/', ':' or control characters", ErrInvalidName, name)
	}
	return nil
}

func ValidatePolicyName(name string) error {
	if !PolicyNamePattern.MatchString(name) {
		return fmt.Errorf("invalid policy name: %s", name)
	}
	return nil
}

func ValidateServiceAccountId(id string) error {
	if id == "" {
		return fmt.Errorf("service account ID cannot be empty")
	}
	if !ServiceAccountIdPattern.MatchString(id) {
		return fmt.Errorf("invalid service account ID: %s (expected format sa:<user>:<uuid>)", id)
	}
	return nil
}
