package providers

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestMappingRuleComparesCase(t *testing.T) {
	const branch = "repo:corp/app:ref:refs/heads/"
	tests := []struct {
		value string
		claim interface{}
		want  bool
	}{
		{branch + "main", branch + "main", true},
		{branch + "main", branch + "Main", false},
		{branch + "main", branch + "ma\u0130n", false},
		{branch + "release/*", branch + "release/V1", true},
		{branch + "release/*", branch + "Release/v1", false},
		{"*@example.com", "User@example.com", true},
		{"*@example.com", "user@Example.com", false},
		{"Admins", []interface{}{"users", "Admins"}, true},
		{"Admins", []interface{}{"users", "admins"}, false},
		{"Admins", []string{"admins", "Admins"}, true},
		{"team-?", "team-A", true},
		{"team-?", "Team-A", false},
	}
	for _, tc := range tests {
		rule := MappingRule{Claim: "c", Value: tc.value, Role: "arn:aws:iam::role/R"}
		claims := &TokenClaims{Claims: map[string]interface{}{"c": tc.claim}}
		assert.Equal(t, tc.want, rule.Matches(claims), "rule %q, claim %q", tc.value, tc.claim)
	}
}

func TestMappingRuleReportsCaseMismatch(t *testing.T) {
	rule := MappingRule{Claim: "groups", Value: "Reported", Role: "arn:aws:iam::role/R"}
	caseMismatchReported.Delete(rule)
	reported := func() bool {
		_, ok := caseMismatchReported.Load(rule)
		return ok
	}

	assert.False(t, rule.matchValue("other"))
	assert.True(t, rule.matchValue("Reported"))
	assert.False(t, reported())
	assert.False(t, rule.matchValue("reported"))
	assert.True(t, reported())
}
