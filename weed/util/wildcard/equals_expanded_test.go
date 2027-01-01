package wildcard

import (
	"regexp"
	"strings"
	"testing"
)

func TestEqualsExpanded(t *testing.T) {
	vars := regexp.MustCompile(`\$\{([^}]+)\}`)
	values := map[string]string{"${user}": "Ann*", "${empty}": "", "${kelvin}": "\u212a"}
	calls := 0
	expand := func(variable string) string {
		calls++
		return values[variable]
	}
	for _, tc := range []struct {
		pattern, str string
		equal, folds bool
	}{
		{"home/${user}", "home/Ann*", true, true},
		{"home/${user}", "HOME/ann*", false, true},
		{"home/${user}", "home/Anna", false, false},
		{"home/*", "home/a", false, false},
		{"${empty}", "", true, true},
		{"${user}", "", false, false},
		{"${kelvin}${kelvin}", "kk", false, true},
		{"${kelvin}${kelvin}", "k", false, false},
	} {
		if got := EqualsExpanded(tc.pattern, vars, expand, tc.str, false); got != tc.equal {
			t.Errorf("%q equals %q: got %v", tc.pattern, tc.str, got)
		}
		if got := EqualsExpanded(tc.pattern, vars, expand, tc.str, true); got != tc.folds {
			t.Errorf("%q equals %q in any case: got %v", tc.pattern, tc.str, got)
		}
	}
	calls = 0
	if EqualsExpanded(strings.Repeat("${user}", 1000), vars, expand, "Ann", false) || calls > 5 {
		t.Errorf("%d variables were replaced for a text of 3 bytes", calls)
	}
}
