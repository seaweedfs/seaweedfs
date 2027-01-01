package policy_engine

import (
	"net/url"
	"regexp"
	"strings"
)

// maxSubstitutedBytes limits the text that the variables in the values of one condition key
// stand for: the policy has the number of them and the request the length of each.
const maxSubstitutedBytes = 1 << 20

// VariablesTooLong reports whether the variables in the values of one condition key stand for
// more text than that. The values are then not known, whatever the operator is: the condition
// holds in a Deny, and not in an Allow. expand returns the value of a policy variable.
func VariablesTooLong(values []string, expand func(string) string) bool {
	total := 0
	for _, value := range values {
		if !strings.Contains(value, "${") && !strings.Contains(value, "%") {
			continue
		}
		forms := []string{value}
		if strings.ContainsAny(value, "%+") {
			// a copy source is compared decoded too, which can complete the name of a variable
			decoded := encodedCharacters.Replace(value)
			forms = append(forms, decodeEscapes(decoded), decodeEscapes(strings.ReplaceAll(decoded, "+", " ")))
		}
		longest := 0
		for _, form := range forms {
			size := 0
			for _, variable := range PolicyVariableRegex.FindAllString(form, -1) {
				if size += len(expand(variable)); total+size > maxSubstitutedBytes {
					return true
				}
			}
			longest = max(longest, size)
		}
		total += longest
	}
	return false
}

var percentEscape = regexp.MustCompile("%[0-9A-Fa-f]{2}")

// decodeEscapes leaves what is no escape: the parts of a copy source are decoded one by one,
// and one that cannot be does not keep the others as they are.
func decodeEscapes(value string) string {
	return percentEscape.ReplaceAllStringFunc(value, func(escape string) string {
		decoded, _ := url.PathUnescape(escape)
		return decoded
	})
}
