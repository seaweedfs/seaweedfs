package oidc

import (
	"reflect"
	"testing"
)

func TestExtractPrincipalTagsObjectShape(t *testing.T) {
	claims := map[string]interface{}{
		PrincipalTagsClaim: map[string]interface{}{
			"team":  "infra",
			"env":   "prod",
			"empty": "",
			"count": 42.0,
			"lead":  true,
			"none":  nil,
		},
	}
	got := extractPrincipalTags(claims)
	want := map[string]interface{}{"team": "infra", "env": "prod", "empty": "", "count": "42", "lead": "true"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got=%v want=%v", got, want)
	}
}

func TestExtractPrincipalTagsArrayKeepsEveryValue(t *testing.T) {
	claims := map[string]interface{}{
		PrincipalTagsClaim: map[string]interface{}{
			"team":    []interface{}{"infra", "web"},
			"env":     []interface{}{"prod"},
			"numbers": []interface{}{7.0, nil, "x"},
			"none":    []interface{}{},
		},
	}
	got := extractPrincipalTags(claims)
	want := map[string]interface{}{"team": []string{"infra", "web"}, "env": "prod", "numbers": []string{"7", "x"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got=%v want=%v", got, want)
	}
}

func TestExtractPrincipalTagsAbsent(t *testing.T) {
	if got := extractPrincipalTags(map[string]interface{}{}); got != nil {
		t.Fatalf("expected nil for missing claim, got %v", got)
	}
}

func TestExtractPrincipalTagsWrongShape(t *testing.T) {
	claims := map[string]interface{}{PrincipalTagsClaim: "not-an-object"}
	if got := extractPrincipalTags(claims); got != nil {
		t.Fatalf("expected nil for non-object claim, got %v", got)
	}
}

func TestFilterPrincipalTagsAllowlist(t *testing.T) {
	in := map[string]interface{}{"team": "infra", "env": "prod", "secret": "shh"}

	t.Run("empty allowlist denies all", func(t *testing.T) {
		if got := filterPrincipalTags(in, nil); got != nil {
			t.Fatalf("expected nil, got %v", got)
		}
	})

	t.Run("partial allowlist", func(t *testing.T) {
		got := filterPrincipalTags(in, []string{"team", "env"})
		want := map[string]interface{}{"team": "infra", "env": "prod"}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got=%v want=%v", got, want)
		}
	})

	t.Run("allowlist with no matches", func(t *testing.T) {
		if got := filterPrincipalTags(in, []string{"unknown"}); got != nil {
			t.Fatalf("expected nil, got %v", got)
		}
	})

	t.Run("case-insensitive on key", func(t *testing.T) {
		// AWS session tag keys are case-insensitive. An IDP whose claim
		// uses different casing than the operator's allowlist string
		// must still match.
		got := filterPrincipalTags(map[string]interface{}{"Team": "infra"}, []string{"TEAM"})
		want := map[string]interface{}{"Team": "infra"} // original casing preserved on output
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got=%v want=%v", got, want)
		}
	})
}
