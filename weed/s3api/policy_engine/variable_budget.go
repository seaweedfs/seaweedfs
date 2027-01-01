package policy_engine

// maxSubstitutedBytes limits the text that the variables in the values of one condition key
// stand for: the policy has the number of them and the request the length of each.
const maxSubstitutedBytes = 1 << 20

// VariableBudget substitutes the variables in the values of one condition key. With Exceeded,
// the values are not known: the condition then holds in a Deny, and not in an Allow.
type VariableBudget struct {
	expand func(string) string
	used   int
}

func NewVariableBudget(expand func(string) string) *VariableBudget {
	return &VariableBudget{expand: expand}
}

func (b *VariableBudget) Exceeded() bool {
	return b.used > maxSubstitutedBytes
}

// Substitute replaces the variables in a pattern. It returns no text once the budget is exceeded.
func (b *VariableBudget) Substitute(pattern string) string {
	substituted := PolicyVariableRegex.ReplaceAllStringFunc(pattern, func(variable string) string {
		if b.Exceeded() {
			return ""
		}
		value := b.expand(variable)
		if b.used += len(value); b.Exceeded() {
			return ""
		}
		return value
	})
	if b.Exceeded() {
		return ""
	}
	return substituted
}
