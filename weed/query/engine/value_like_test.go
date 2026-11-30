package engine

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
)

func TestValueLikeTreatsRegexCharactersLiterally(t *testing.T) {
	e := &SQLEngine{}
	tests := []struct {
		value, pattern string
		want           bool
	}{
		{"abc", "abc", true},
		{"axxb", "a%b", true},
		{"axb", "a_b", true},
		{"ab", "a_b", false},
		{"abc.def", "abc.def", true},
		{"abcXdef", "abc.def", false},
		{"a", "[a-z]%", false},
		{"[a-z]x", "[a-z]%", true},
		{"aaab", "a+b", false},
		{"a+b", "a+b", true},
		{"foobar", "foo(bar)", false},
		{"foo(bar)", "foo(bar)", true},
		{"a|b", "a|b", true},
		{"a", "a|b", false},
		{"x^y$", "x^y$", true},
		{"v1.2%", "v1.2%", true},
		{"v132", "v1.2%", false},
	}
	for _, tt := range tests {
		got := e.valueLike(&schema_pb.Value{Kind: &schema_pb.Value_StringValue{StringValue: tt.value}}, tt.pattern)
		if got != tt.want {
			t.Errorf("%q LIKE %q = %v, want %v", tt.value, tt.pattern, got, tt.want)
		}
	}
}

func TestValueLikeBackslashEscape(t *testing.T) {
	e := &SQLEngine{}
	tests := []struct {
		value, pattern string
		want           bool
	}{
		{"50%", `50\%`, true},
		{"500", `50\%`, false},
		{"a_b", `a\_b`, true},
		{"axb", `a\_b`, false},
		{`a\b`, `a\\b`, true},
		{"ab", `a\b`, true},
		{`a\`, `a\`, false},
	}
	for _, tt := range tests {
		got := e.valueLike(&schema_pb.Value{Kind: &schema_pb.Value_StringValue{StringValue: tt.value}}, tt.pattern)
		if got != tt.want {
			t.Errorf("%q LIKE %q = %v, want %v", tt.value, tt.pattern, got, tt.want)
		}
	}
}
