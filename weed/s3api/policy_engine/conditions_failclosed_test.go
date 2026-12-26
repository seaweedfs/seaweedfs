package policy_engine

import (
	"testing"
)

func TestEvaluateConditionsFailsClosedOnUnsupportedOperator(t *testing.T) {
	conditions := PolicyConditions{
		"StringEqualsBogus": {
			"aws:username": NewStringOrStringSlice("alice"),
		},
	}
	contextValues := map[string][]string{}
	got := EvaluateConditions(conditions, contextValues, nil, nil)
	if got {
		t.Fatalf("EvaluateConditions returned true for unsupported operator; expected false (fail closed)")
	}
}

// A policy parsed into interface{} can hand an evaluator a null condition
// value; no operator, set-qualified or not, may panic on it.
func TestConditionEvaluatorsTolerateNilValue(t *testing.T) {
	operators := []string{
		"StringEquals", "StringNotEquals", "StringLike", "StringNotLike",
		"StringEqualsIgnoreCase", "StringNotEqualsIgnoreCase",
		"NumericEquals", "NumericNotEquals", "NumericLessThan", "NumericLessThanEquals",
		"NumericGreaterThan", "NumericGreaterThanEquals",
		"DateEquals", "DateNotEquals", "DateLessThan", "DateLessThanEquals",
		"DateGreaterThan", "DateGreaterThanEquals",
		"Bool", "IpAddress", "NotIpAddress",
		"ArnEquals", "ArnNotEquals", "ArnLike", "ArnNotLike", "Null",
	}
	for _, base := range operators {
		for _, operator := range []string{base, "ForAnyValue:" + base, "ForAllValues:" + base} {
			evaluator, err := GetConditionEvaluator(operator)
			if err != nil {
				t.Fatalf("%s: %v", operator, err)
			}
			for _, contextValues := range [][]string{nil, {"x"}} {
				func() {
					defer func() {
						if r := recover(); r != nil {
							t.Errorf("%s with a nil value and context %v panicked: %v", operator, contextValues, r)
						}
					}()
					evaluator.Evaluate(nil, contextValues)
				}()
			}
		}
	}
}

// Each of the six components of an ARN is compared by itself.
func TestArnOperatorsCompareComponents(t *testing.T) {
	const account = "000000000000"
	context := map[string][]string{"aws:PrincipalAccount": {account}, "aws:username": {"dan"}}
	for _, tt := range []struct {
		pattern, arn string
		want         bool
	}{
		{"arn:aws:iam::*:user/dan", "arn:aws:iam::" + account + ":user/dan", true},
		{"arn:aws:iam::*:user/dan", "arn:aws:iam::" + account + ":role/r:user/dan", false},
		{"arn:aws:s3:*:*:trusted/*", "arn:aws:s3:::trusted/a:b", true},
		{"arn:aws:s3:*:*:trusted/*", "arn:aws:s3:::other/key:trusted/x", false},
		{"arn:aws:s3:*:*:trusted/*", "arn:aws:s3:${foo:bar}:bad:trusted/x", false},
		{"arn:aws:iam::${aws:PrincipalAccount}:user/${aws:username}", "arn:aws:iam::" + account + ":user/dan", true},
		{"arn:aws:iam::${aws:PrincipalAccount}:user/${aws:username}", "arn:aws:iam::" + account + ":user/eve", false},
		{"arn:aws:iam::*", "arn:aws:iam::" + account + ":user/dan", true},
		{"*", "arn:aws:iam::" + account + ":user/dan", true},
		{"arn:aws:iam::*:user/*", "dan", false},
	} {
		for operator, want := range map[string]bool{"ArnEquals": tt.want, "ArnLike": tt.want, "ArnNotEquals": !tt.want, "ArnNotLike": !tt.want} {
			context["aws:PrincipalArn"] = []string{tt.arn}
			block := PolicyConditions{operator: {"aws:PrincipalArn": NewStringOrStringSlice(tt.pattern)}}
			if got := EvaluateConditions(block, context, nil, nil); got != want {
				t.Errorf("%s %s on %s: got %v, want %v", operator, tt.pattern, tt.arn, got, want)
			}
		}
	}
}

func TestArnEqualsMatchesWildcards(t *testing.T) {
	const arn = "arn:aws:iam::000000000000:user/dan"
	evaluator, err := GetConditionEvaluator("ArnEquals")
	if err != nil {
		t.Fatal(err)
	}
	if !evaluator.Evaluate("arn:aws:iam::*:user/dan", []string{arn}) {
		t.Error("a wildcard pattern did not match")
	}
	// The value a policy variable expands to is matched literally.
	block := PolicyConditions{"ArnEquals": {"aws:PrincipalArn": NewStringOrStringSlice("arn:aws:iam::*:user/${aws:username}")}}
	context := map[string][]string{"aws:PrincipalArn": {arn}, "aws:username": {"*"}}
	if EvaluateConditions(block, context, nil, nil) {
		t.Error("a wildcard inside a variable's value was treated as a pattern")
	}
}
