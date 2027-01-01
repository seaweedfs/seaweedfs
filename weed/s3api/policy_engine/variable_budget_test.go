package policy_engine

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

// A condition whose variables stand for too much text holds in a Deny, not in an Allow.
func TestConditionWithTooMuchVariableText(t *testing.T) {
	repeated := NewStringOrStringSlice(strings.Repeat("${s3:prefix}", 100))
	listed := NewStringOrStringSlice(slices.Repeat([]string{"${s3:prefix}"}, 100)...)
	for _, tc := range []struct {
		name         string
		condition    PolicyConditions
		holds, other bool // for a short prefix; and if another condition of the statement fails
		unreadable   bool // with a short prefix too
	}{
		{"StringEquals", PolicyConditions{"StringEquals": {"s3:delimiter": repeated}}, false, false, false},
		{"StringEquals with a list", PolicyConditions{"StringEquals": {"s3:delimiter": listed}}, false, false, false},
		{"StringNotEquals", PolicyConditions{"StringNotEquals": {"s3:delimiter": repeated}}, true, false, false},
		{"StringEqualsIgnoreCase", PolicyConditions{"StringEqualsIgnoreCase": {"s3:delimiter": repeated}}, false, false, false},
		{"NumericEquals", PolicyConditions{"NumericEquals": {"s3:max-keys": repeated}}, false, false, true},
		{"IpAddress", PolicyConditions{"IpAddress": {"aws:SourceIp": repeated}}, false, false, true},
		{"StringLike", PolicyConditions{"StringLike": {"s3:delimiter": repeated}}, false, false, false},
		{"StringNotLike", PolicyConditions{"StringNotLike": {"s3:delimiter": listed}}, true, false, false},
		{"ArnLike", PolicyConditions{"ArnLike": {"aws:PrincipalArn": listed}}, false, false, false},
		{"copy source", PolicyConditions{"StringLike": {"s3:x-amz-copy-source": listed}}, false, false, false},
		{"another condition", PolicyConditions{"StringNotEquals": {"s3:delimiter": repeated}, "NumericEquals": {"s3:max-keys": NewStringOrStringSlice("1")}}, false, true, false},
	} {
		for _, effect := range []PolicyEffect{PolicyEffectAllow, PolicyEffectDeny} {
			for _, size := range []int{8, 64 << 10} {
				if size == 8 && tc.unreadable {
					continue
				}
				t.Run(fmt.Sprintf("%s/%s/%d", tc.name, effect, size), func(t *testing.T) {
					contextValues := map[string][]string{
						"s3:prefix":    {"/" + strings.Repeat("a", size)},
						"s3:delimiter": {"/"}, "s3:max-keys": {"1000"}, "aws:SourceIp": {"10.0.0.1"},
						"s3:x-amz-copy-source": {"bucket/key"},
					}
					want := tc.holds
					if size > 1000 {
						want = effect == PolicyEffectDeny && !tc.other
					}
					if got := evaluateConditions(tc.condition, contextValues, nil, nil, nil, effect); got != want {
						t.Errorf("got %v, want %v", got, want)
					}
				})
			}
		}
	}
}

// The limit is for the text in the values of a condition key, however often it is compared:
// with each name of a principal, or for a copy source in more than one form.
func TestConditionWithVariableTextUnderTheLimit(t *testing.T) {
	values := NewStringOrStringSlice(slices.Repeat([]string{"${s3:prefix}/a"}, 100)...)
	contextValues := map[string][]string{
		"s3:prefix":            {strings.Repeat("a", 6<<10)},
		PrincipalArnKey:        {"arn:aws:iam::1:user/a", "arn:aws:iam::1:user/b", "arn:aws:iam::1:user/c"},
		"s3:x-amz-copy-source": {"bucket/key"},
	}
	for _, key := range []string{PrincipalArnKey, "s3:x-amz-copy-source"} {
		for _, operator := range []string{"StringEquals", "StringLike"} {
			for _, effect := range []PolicyEffect{PolicyEffectAllow, PolicyEffectDeny} {
				if evaluateConditions(PolicyConditions{operator: {key: values}}, contextValues, nil, nil, nil, effect) {
					t.Errorf("%s %s %s holds", effect, operator, key)
				}
			}
		}
	}
}

// One long value is compared as before.
func TestConditionWithOneLongValue(t *testing.T) {
	long := strings.Repeat("a", 900<<10)
	contextValues := map[string][]string{"s3:prefix": {long + "/"}, "aws:username": {long}}
	for operator, want := range map[string]bool{"StringEquals": true, "StringLike": true, "StringNotEquals": false} {
		conditions := PolicyConditions{operator: {"s3:prefix": NewStringOrStringSlice("${aws:username}/")}}
		for _, effect := range []PolicyEffect{PolicyEffectAllow, PolicyEffectDeny} {
			if got := evaluateConditions(conditions, contextValues, nil, nil, nil, effect); got != want {
				t.Errorf("%s %s: got %v, want %v", effect, operator, got, want)
			}
		}
	}
}
