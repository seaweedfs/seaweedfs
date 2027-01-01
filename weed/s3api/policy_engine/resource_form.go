package policy_engine

import (
	"fmt"
	"slices"
	"strings"
)

// CheckResource returns an error for a Resource or NotResource that no resource can match,
// because it is not an ARN. A wildcard can stand for any part of one, and "*" for all of it.
func CheckResource(resource string) error {
	text, open := resource, false
	if i := strings.IndexAny(resource, "*?"); i >= 0 {
		text, open = resource[:i], true
	}
	if i := strings.Index(text, "${"); i >= 0 {
		text, open = text[:i], true
	}
	parts := strings.SplitN(text, ":", 6)
	for i, want := range []string{"arn", "aws"} {
		if i < len(parts) && parts[i] != want && (i < len(parts)-1 || !open || !strings.HasPrefix(want, parts[i])) {
			return notAnARN(resource)
		}
	}
	if len(parts) < 3 {
		if open {
			return nil
		}
		return notAnARN(resource)
	}
	// The ARNs of other services can lack a colon, as arn:aws:iam::role/name does.
	complete := 6
	if len(parts) > 3 && !slices.Contains([]string{"s3", "s3tables", "s3vectors"}, parts[2]) {
		complete = 5
	}
	if len(parts) < complete && !open || strings.Contains(strings.Join(parts[2:min(complete-1, len(parts))], ":"), "/") {
		return notAnARN(resource)
	}
	// An account is a number, so this is the name of a bucket, with a colon too few before it.
	if len(parts) == 5 && parts[2] == "s3" && strings.Trim(parts[4], "0123456789") != "" {
		return notAnARN(resource)
	}
	return nil
}

func notAnARN(resource string) error {
	return fmt.Errorf("resource %q must be an ARN such as arn:aws:s3:::bucket/key, or *", resource)
}

// NamesResource reports whether a pattern that CheckResource refuses has the name of the
// requested resource, as bucket/key has. Policies stored before the check can have one: a
// Deny applies by that name, and an Allow does not apply. match compares a pattern with a name.
func NamesResource(pattern, requested string, match func(pattern, name string) bool) bool {
	if CheckResource(pattern) == nil {
		return false
	}
	masked := maskVariables(pattern)
	prefix, _, _ := strings.Cut(masked, "/")
	name := strings.TrimLeft(pattern[strings.LastIndex(prefix, ":")+1:], "/")
	parts := strings.SplitN(requested, ":", 6)
	return name != "" && match(name, parts[len(parts)-1])
}

// maskVariables returns a pattern of the same length without the text of its variables.
func maskVariables(pattern string) string {
	return PolicyVariableRegex.ReplaceAllStringFunc(pattern, func(variable string) string {
		return strings.Repeat("_", len(variable))
	})
}
