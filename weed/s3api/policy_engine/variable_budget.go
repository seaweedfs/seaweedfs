package policy_engine

// maxSubstitutedBytes limits the text that the variables in the values of one condition key
// stand for: the policy has the number of them and the request the length of each.
const maxSubstitutedBytes = 1 << 20

// VariablesTooLong reports whether the variables in the values of one condition key stand for
// more text than that. The values are then not known, whatever the operator is: the condition
// holds in a Deny, and not in an Allow. expand returns the value of a policy variable.
func VariablesTooLong(values []string, expand func(string) string) bool {
	total := 0
	for _, value := range values {
		for _, variable := range PolicyVariableRegex.FindAllString(value, -1) {
			if total += len(expand(variable)); total > maxSubstitutedBytes {
				return true
			}
		}
	}
	return false
}
