package policy_engine

import "testing"

// A condition with an operator that the engine does not have neither makes an
// Allow grant nor takes a Deny out of force. IAM policies have two operators
// that bucket policies do not accept.
func TestStatementWithUnknownOperator(t *testing.T) {
	for _, tc := range []struct {
		conditions  string
		allow, deny bool
	}{
		{`{"StringLik":{"aws:username":"d*"}}`, false, true},
		{`{"ForAnyValue:StringEqual":{"aws:username":"dan"}}`, false, true},
		{`{"BoolIfExist":{"aws:SecureTransport":"false"}}`, false, true},
		{`{"StringLikeIgnoreCaseIfExists":{"aws:username":"D*"}}`, false, true},
		{`{"StringLik":{"aws:username":"d*"},"StringEquals":{"aws:username":"dan"}}`, false, true},
		// the conditions that the engine has still limit the Deny
		{`{"StringLik":{"aws:username":"d*"},"StringEquals":{"aws:username":"eve"}}`, false, false},

		{`{"StringLikeIgnoreCase":{"aws:username":"D*"}}`, true, true},
		{`{"StringLikeIgnoreCase":{"aws:username":["E*","${aws:username}"]}}`, true, true},
		{`{"StringLikeIgnoreCase":{"aws:username":"E*"}}`, false, false},
		{`{"StringNotLikeIgnoreCase":{"aws:username":"D*"}}`, false, false},
		{`{"ForAnyValue:StringNotLikeIgnoreCase":{"aws:username":"E*"}}`, true, true},
		{`{"StringLike":{"aws:username":"D*"}}`, false, false},
		{`{"StringLikeIgnoreCase":{"s3:x-amz-copy-source":"B/KEY*"}}`, true, true},
		{`{"StringLikeIgnoreCase":{"s3:x-amz-copy-source":"b/other"}}`, false, false},
	} {
		t.Run(tc.conditions, func(t *testing.T) {
			evaluate := func(statements string) PolicyEvaluationResult {
				engine := NewPolicyEngine()
				if err := engine.SetBucketPolicy("p", `{"Version":"2012-10-17","Statement":[`+statements+`]}`); err != nil {
					t.Fatal(err)
				}
				return engine.EvaluatePolicy("p", &PolicyEvaluationArgs{Action: "s3:PutObject", Resource: "arn:aws:s3:::b/k",
					Conditions: map[string][]string{"aws:username": {"dan"}, CopySourceKey: {"b/key"}}})
			}
			if got := evaluate(`{"Effect":"Allow","Action":"s3:*","Resource":"*","Condition":`+tc.conditions+`}`) == PolicyResultAllow; got != tc.allow {
				t.Errorf("Allow applies: got %v, want %v", got, tc.allow)
			}
			if got := evaluate(`{"Effect":"Allow","Action":"s3:*","Resource":"*"},
				{"Effect":"Deny","Action":"s3:*","Resource":"*","Condition":`+tc.conditions+`}`) == PolicyResultDeny; got != tc.deny {
				t.Errorf("Deny applies: got %v, want %v", got, tc.deny)
			}
		})
	}
}
