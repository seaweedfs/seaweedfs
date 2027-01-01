package policy_engine

import "net/url"

// maxSubstitutedBytes limits the text that the variables in the values of one condition key
// stand for: the policy has the number of them and the request the length of each.
const maxSubstitutedBytes = 1 << 20

// VariablesTooLong reports whether the variables in the values of one condition key stand for
// more text than that. The values are then not known, whatever the operator is: the condition
// holds in a Deny, and not in an Allow. expand returns the value of a policy variable.
func VariablesTooLong(values []string, expand func(string) string) bool {
	total := 0
	for _, value := range values {
		longest := 0
		// a copy source is compared decoded too, which can complete the name of a variable
		for _, form := range append(percentDecoded(value, url.PathUnescape), percentDecoded(value, url.QueryUnescape)[1:]...) {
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
