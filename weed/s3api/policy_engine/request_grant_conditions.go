package policy_engine

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
)

// originalGrantConditionsKey prevents clients from forging original grant values through request headers.
type originalGrantConditionsKey struct{}

// IsGrantConditionKey reports whether key is the condition key of one of the five x-amz-grant-* headers.
func IsGrantConditionKey(key string) bool {
	switch key {
	case "s3:x-amz-grant-read", "s3:x-amz-grant-write", "s3:x-amz-grant-read-acp", "s3:x-amz-grant-write-acp", "s3:x-amz-grant-full-control":
		return true
	}
	return false
}

// ParseGrantees reads the value of an x-amz-grant-* header, a comma-separated list of
// grantees, as pairs of type and value. A value can be in quotes, which keep commas and
// equals signs intact, or without, as in the examples of AWS: id=1234. The case of a
// type does not matter.
func ParseGrantees(list string) (grantees [][2]string, ok bool) {
	remaining := strings.TrimSpace(list)
	for {
		name, encoded, found := strings.Cut(remaining, "=")
		if !found {
			return nil, false
		}
		encoded = strings.TrimSpace(encoded)
		var value string
		if strings.HasPrefix(encoded, `"`) {
			decoder := json.NewDecoder(strings.NewReader(encoded))
			if decoder.Decode(&value) != nil {
				return nil, false
			}
			remaining = strings.TrimSpace(encoded[decoder.InputOffset():])
		} else {
			end := strings.IndexByte(encoded, ',')
			if end < 0 {
				end = len(encoded)
			}
			value, remaining = strings.TrimSpace(encoded[:end]), encoded[end:]
		}
		if value == "" {
			return nil, false
		}
		switch strings.ToLower(strings.TrimSpace(name)) {
		case "id":
			name = "id"
		case "emailaddress":
			name = "emailAddress"
		case "uri":
			name = "uri"
		default:
			return nil, false
		}
		grantees = append(grantees, [2]string{name, value})
		if remaining == "" {
			return grantees, true
		}
		if remaining[0] != ',' {
			return nil, false
		}
		remaining = strings.TrimSpace(remaining[1:])
	}
}

// CanonicalGrants returns the value of an x-amz-grant-* header the way it is compared
// with those of policies: every value in quotes, no spaces. Anything else than a list of
// grantees, such as a pattern for any, is returned as it is.
func CanonicalGrants(list string) string {
	grantees, ok := ParseGrantees(list)
	if !ok {
		return list
	}
	var canonical strings.Builder
	// Without HTML escaping, a valid literal character in an account or email still
	// matches the policy.
	encoder := json.NewEncoder(&canonical)
	encoder.SetEscapeHTML(false)
	for i, grantee := range grantees {
		if i > 0 {
			canonical.WriteByte(',')
		}
		canonical.WriteString(grantee[0] + "=")
		if encoder.Encode(grantee[1]) != nil {
			return list
		}
	}
	// The encoder ends each value with a newline, which a value itself has only escaped.
	return strings.ReplaceAll(canonical.String(), "\n", "")
}

// WithCanonicalGrants adds the canonical form of each value to those that a policy has
// for one of the grant condition keys.
func WithCanonicalGrants(values []string) []string {
	all := slices.Clip(values) // the values of the policy stay as they are
	for _, value := range values {
		if canonical := CanonicalGrants(value); canonical != value {
			all = append(all, canonical)
		}
	}
	return all
}

// cloneGrantConditions isolates inputs and results so later mutations cannot change the original complete grant representation.
func cloneGrantConditions(values map[string][]string) map[string][]string {
	if len(values) == 0 {
		return nil
	}
	cloned := make(map[string][]string, len(values))
	for key, grants := range values {
		if IsGrantConditionKey(key) {
			cloned[key] = append([]string(nil), grants...)
		}
	}
	return cloned
}

// WithOriginalGrantConditions saves the complete list before upload normalization to supplement explicit deny checks only.
func WithOriginalGrantConditions(r *http.Request, values map[string][]string) *http.Request {
	return r.WithContext(context.WithValue(r.Context(), originalGrantConditionsKey{}, cloneGrantConditions(values)))
}

// HasOriginalGrantConditions reports whether r has the internal snapshot, and so its grants in canonical form.
func HasOriginalGrantConditions(r *http.Request) bool {
	values, _ := r.Context().Value(originalGrantConditionsKey{}).(map[string][]string)
	return len(values) != 0
}

// OriginalGrantConditionsFromRequest reads the internal snapshot. An operation without one has the headers as they were sent.
func OriginalGrantConditionsFromRequest(r *http.Request) map[string][]string {
	if r == nil {
		return nil
	}
	if HasOriginalGrantConditions(r) {
		values, _ := r.Context().Value(originalGrantConditionsKey{}).(map[string][]string)
		return cloneGrantConditions(values)
	}
	if !setsACL(r) {
		return nil
	}
	var values map[string][]string
	for header, sent := range r.Header {
		if key := "s3:" + strings.ToLower(header); IsGrantConditionKey(key) && strings.Join(sent, "") != "" {
			if values == nil {
				values = make(map[string][]string)
			}
			values[key] = []string{strings.Join(sent, ",")}
		}
	}
	return values
}
