package policy_engine

import (
	"slices"
	"strings"
)

// CutVariableDefault splits a variable such as ${aws:username, 'nobody'} into its name and the
// text that stands for it in a request without a value. Without such a text, that is the
// variable itself, which the callers take as one without a value.
func CutVariableDefault(variable string) (name, fallback string) {
	name = variable[len("${") : len(variable)-len("}")]
	if key, text, found := strings.Cut(name, ","); found {
		text = strings.TrimSpace(text)
		if len(text) >= 2 && text[0] == '\'' && text[len(text)-1] == '\'' {
			return strings.TrimSpace(key), text[1 : len(text)-1]
		}
	}
	return name, variable
}

// policyVariables returns what PolicyVariableRegex finds in a pattern, in a fraction of the time.
func policyVariables(pattern string) (variables []string) {
	for {
		start := strings.Index(pattern, "${")
		if start < 0 {
			return variables
		}
		pattern = pattern[start:]
		end := strings.IndexByte(pattern, '}')
		if end < 0 {
			return variables
		}
		if end > len("${") {
			variables = append(variables, pattern[:end+1])
		}
		pattern = pattern[end+1:]
	}
}

// HasMissingVariable reports whether a pattern has a variable that expand gives no value for.
func HasMissingVariable(pattern string, expand func(string) string) bool {
	return slices.ContainsFunc(policyVariables(pattern), func(variable string) bool {
		return expand(variable) == variable
	})
}

// SuppliedValues returns the values of a condition on text or an ARN without those that have a
// variable without a value: as in AWS, nothing is equal to them. usable is false for an Allow
// that a negated operator would then make match.
func SuppliedValues(operator string, values []string, expand func(string) string, deny bool) (supplied []string, usable bool) {
	if !strings.Contains(operator, "String") && !strings.Contains(operator, "Arn") {
		return values, true
	}
	supplied = slices.DeleteFunc(slices.Clone(values), func(value string) bool { return HasMissingVariable(value, expand) })
	return supplied, deny || len(supplied) == len(values) || !strings.Contains(operator, "Not")
}
