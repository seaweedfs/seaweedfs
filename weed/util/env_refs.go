package util

import (
	"os"
	"regexp"
	"strings"
)

var envRef = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// ExpandEnvRefs resolves ${VAR} references in a value from a config file. It
// reports false when any reference is malformed or names a variable that is
// unset or empty, leaving the reference in place for the caller to reject.
func ExpandEnvRefs(value string) (string, bool) {
	if !strings.Contains(value, "${") {
		return value, true
	}
	// Every ${ has to open a well-formed reference. A typo like ${MY-VAR} matches
	// nothing, so it would otherwise survive substitution as a literal value.
	if strings.Count(value, "${") != len(envRef.FindAllString(value, -1)) {
		return value, false
	}
	resolved := true
	expanded := envRef.ReplaceAllStringFunc(value, func(ref string) string {
		env, found := os.LookupEnv(ref[2 : len(ref)-1])
		if !found || env == "" {
			resolved = false
			return ref
		}
		return env
	})
	return expanded, resolved
}
