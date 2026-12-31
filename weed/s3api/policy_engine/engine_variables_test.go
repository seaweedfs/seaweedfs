package policy_engine

import (
	"testing"
)

func TestPolicyVariables(t *testing.T) {
	engine := NewPolicyEngine()

	// Policy with variables in Resource and Condition
	policyJSON := `{
		"Version": "2012-10-17",
		"Statement": [
			{
				"Sid": "AllowUserHomeDirectory",
				"Effect": "Allow",
				"Action": "s3:ListBucket",
				"Resource": "arn:aws:s3:::test-bucket",
				"Condition": {
					"StringLike": {
						"s3:prefix": ["${aws:username}/*"]
					}
				}
			},
			{
				"Sid": "AllowUserObjectAccess",
				"Effect": "Allow",
				"Action": ["s3:GetObject", "s3:PutObject"],
				"Resource": ["arn:aws:s3:::test-bucket/${aws:username}/*"]
			}
		]
	}`

	err := engine.SetBucketPolicy("test-bucket", policyJSON)
	if err != nil {
		t.Fatalf("Failed to set bucket policy: %v", err)
	}

	// Case 1: Matching username for resource access
	args := &PolicyEvaluationArgs{
		Action:    "s3:GetObject",
		Resource:  "arn:aws:s3:::test-bucket/johndoe/file.txt",
		Principal: "arn:aws:iam::123456789012:user/johndoe",
		Conditions: map[string][]string{
			"aws:username": {"johndoe"},
		},
	}

	result := engine.EvaluatePolicy("test-bucket", args)
	if result != PolicyResultAllow {
		t.Errorf("Expected Allow for matching username in resource, got %v", result)
	}

	// Case 2: Mismatched username for resource access
	args = &PolicyEvaluationArgs{
		Action:    "s3:GetObject",
		Resource:  "arn:aws:s3:::test-bucket/janedoe/file.txt",
		Principal: "arn:aws:iam::123456789012:user/johndoe",
		Conditions: map[string][]string{
			"aws:username": {"johndoe"},
		},
	}

	result = engine.EvaluatePolicy("test-bucket", args)
	if result != PolicyResultIndeterminate {
		t.Errorf("Expected Indeterminate for mismatched username in resource, got %v", result)
	}

	// Case 3: ListBucket with matching prefix condition
	args = &PolicyEvaluationArgs{
		Action:    "s3:ListBucket",
		Resource:  "arn:aws:s3:::test-bucket",
		Principal: "arn:aws:iam::123456789012:user/johndoe",
		Conditions: map[string][]string{
			"aws:username": {"johndoe"},
			"s3:prefix":    {"johndoe/docs"},
		},
	}

	result = engine.EvaluatePolicy("test-bucket", args)
	if result != PolicyResultAllow {
		t.Errorf("Expected Allow for matching prefix condition, got %v", result)
	}

	// Case 4: ListBucket with mismatched prefix condition
	args = &PolicyEvaluationArgs{
		Action:    "s3:ListBucket",
		Resource:  "arn:aws:s3:::test-bucket",
		Principal: "arn:aws:iam::123456789012:user/johndoe",
		Conditions: map[string][]string{
			"aws:username": {"johndoe"},
			"s3:prefix":    {"janedoe/docs"},
		},
	}

	result = engine.EvaluatePolicy("test-bucket", args)
	if result != PolicyResultIndeterminate {
		t.Errorf("Expected Indeterminate for mismatched prefix condition, got %v", result)
	}
}

func TestEvaluatePolicyForRequestVariables(t *testing.T) {
	engine := NewPolicyEngine()

	// Policy using aws:username
	policyJSON := `{
		"Version": "2012-10-17",
		"Statement": [
			{
				"Effect": "Allow",
				"Action": "s3:GetObject",
				"Resource": "arn:aws:s3:::test-bucket/${aws:username}/*"
			}
		]
	}`

	err := engine.SetBucketPolicy("test-bucket", policyJSON)
	if err != nil {
		t.Fatalf("Failed to set bucket policy: %v", err)
	}

	// We need to mock the request but the EvaluatePolicyForRequest mostly runs on args extraction
	// The key thing is that EvaluatePolicyForRequest should populate "aws:username" from principal

	// Since we cannot easily pass a full http.Request that matches everything, we will test the extraction logic
	// by simulating what EvaluatePolicyForRequest does: calling EvaluatePolicy with populated Conditions

	principal := "arn:aws:iam::123456789012:user/alice"
	// Should extract "alice"

	// Create args manually as if extracted
	args := &PolicyEvaluationArgs{
		Action:    "s3:GetObject",
		Resource:  "arn:aws:s3:::test-bucket/alice/data.txt",
		Principal: principal,
		Conditions: map[string][]string{
			"aws:username": {"alice"},
		},
	}

	result := engine.EvaluatePolicy("test-bucket", args)
	if result != PolicyResultAllow {
		t.Errorf("Expected Allow when aws:username is populated, got %v", result)
	}

	// Now with wrong resource
	args.Resource = "arn:aws:s3:::test-bucket/bob/data.txt"
	result = engine.EvaluatePolicy("test-bucket", args)
	if result != PolicyResultIndeterminate {
		t.Errorf("Expected Indeterminate when resource doesn't match variable, got %v", result)
	}
}

func TestPolicyVariableValuesAreNotWildcards(t *testing.T) {
	engine := NewPolicyEngine()
	policyJSON := `{
		"Version": "2012-10-17",
		"Statement": [
			{
				"Effect": "Allow",
				"Principal": "*",
				"Action": "s3:GetObject",
				"Resource": "arn:aws:s3:::home/${jwt:email}/*"
			},
			{
				"Effect": "Allow",
				"Principal": {"AWS": "arn:aws:iam::123456789012:user/${jwt:preferred_username}"},
				"Action": "s3:PutObject",
				"Resource": "arn:aws:s3:::home/*"
			}
		]
	}`
	if err := engine.SetBucketPolicy("home", policyJSON); err != nil {
		t.Fatalf("Failed to set bucket policy: %v", err)
	}

	tests := []struct {
		name      string
		action    string
		key       string
		principal string
		claims    map[string]interface{}
		want      PolicyEvaluationResult
	}{
		{"owner", "s3:GetObject", "alice@corp.com/secret.txt", "*", map[string]interface{}{"email": "alice@corp.com"}, PolicyResultAllow},
		{"other user", "s3:GetObject", "alice@corp.com/secret.txt", "*", map[string]interface{}{"email": "bob@corp.com"}, PolicyResultIndeterminate},
		{"star email", "s3:GetObject", "alice@corp.com/secret.txt", "*", map[string]interface{}{"email": "*@corp.com"}, PolicyResultIndeterminate},
		{"bare star email", "s3:GetObject", "alice@corp.com/secret.txt", "*", map[string]interface{}{"email": "*"}, PolicyResultIndeterminate},
		{"question mark email", "s3:GetObject", "alice@corp.com/secret.txt", "*", map[string]interface{}{"email": "?lice@corp.com"}, PolicyResultIndeterminate},
		{"literal star owner", "s3:GetObject", "*@corp.com/own.txt", "*", map[string]interface{}{"email": "*@corp.com"}, PolicyResultAllow},
		{"principal owner", "s3:PutObject", "x", "arn:aws:iam::123456789012:user/alice", map[string]interface{}{"preferred_username": "alice"}, PolicyResultAllow},
		{"principal star", "s3:PutObject", "x", "arn:aws:iam::123456789012:user/alice", map[string]interface{}{"preferred_username": "*"}, PolicyResultIndeterminate},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := engine.EvaluatePolicy("home", &PolicyEvaluationArgs{
				Action:    tt.action,
				Resource:  "arn:aws:s3:::home/" + tt.key,
				Principal: tt.principal,
				Claims:    tt.claims,
			})
			if got != tt.want {
				t.Errorf("got %v, want %v", got, tt.want)
			}
		})
	}
}

func TestLikeConditionVariableValuesAreNotWildcards(t *testing.T) {
	prefix := map[string][]string{"s3:prefix": {"alice@corp.com/"}}
	for _, operator := range []string{"StringLike", "ForAnyValue:StringLike", "StringNotLike"} {
		conditions := PolicyConditions{operator: {"s3:prefix": NewStringOrStringSlice("${jwt:email}/*")}}
		for _, email := range []string{"alice@corp.com", "bob@corp.com", "*@corp.com", "*", "?lice@corp.com"} {
			want := email == "alice@corp.com"
			if operator == "StringNotLike" {
				want = !want
			}
			if got := EvaluateConditions(conditions, prefix, nil, map[string]interface{}{"email": email}); got != want {
				t.Errorf("%s email=%q: got %v, want %v", operator, email, got, want)
			}
		}
	}
	arnLike := PolicyConditions{"ArnLike": {"aws:SourceArn": NewStringOrStringSlice("arn:aws:iam::123456789012:user/${jwt:sub}")}}
	source := map[string][]string{"aws:SourceArn": {"arn:aws:iam::123456789012:user/alice"}}
	if EvaluateConditions(arnLike, source, nil, map[string]interface{}{"sub": "*"}) {
		t.Errorf("ArnLike matched another user's ARN through a wildcard sub")
	}
}

// ${*}, ${?} and ${$} in a policy are the characters, not wildcards or variables.
func TestEscapedCharactersAreLiteral(t *testing.T) {
	engine := NewPolicyEngine()
	if err := engine.SetBucketPolicy("b", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject",
		"Resource":["arn:aws:s3:::b/star${*}","arn:aws:s3:::b/mark${?}","arn:aws:s3:::b/${$}{jwt:sub}/*"]}]}`); err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]PolicyEvaluationResult{
		"star*":        PolicyResultAllow,
		"stars":        PolicyResultIndeterminate,
		"mark?":        PolicyResultAllow,
		"marks":        PolicyResultIndeterminate,
		"${jwt:sub}/x": PolicyResultAllow,
		"alice/x":      PolicyResultIndeterminate,
	} {
		if got := engine.EvaluatePolicy("b", &PolicyEvaluationArgs{Action: "s3:GetObject", Resource: "arn:aws:s3:::b/" + key, Principal: "*",
			Claims: map[string]interface{}{"sub": "alice"}}); got != want {
			t.Errorf("%s: %v, want %v", key, got, want)
		}
	}
}
