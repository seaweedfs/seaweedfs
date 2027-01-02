package policy_engine

import (
	"testing"
)

func TestNotResourceWithVariables(t *testing.T) {
	engine := NewPolicyEngine()

	// Policy mirroring the isolation test
	policyJSON := `{
		"Version": "2012-10-17",
		"Statement": [
			{
				"Sid": "AllowOwnFolder",
				"Effect": "Allow",
				"Action": "s3:GetObject",
				"Resource": "arn:aws:s3:::bucket/${aws:username}/*"
			},
			{
				"Sid": "DenyOtherFolders",
				"Effect": "Deny",
				"Action": "s3:GetObject",
				"NotResource": "arn:aws:s3:::bucket/${aws:username}/*"
			}
		]
	}`

	err := engine.SetBucketPolicy("test-bucket", policyJSON)
	if err != nil {
		t.Fatalf("Failed to set bucket policy: %v", err)
	}

	// Case 1: Alice accesses her own folder -> should match Allow, but NOT match Deny statement
	// (because Deny says NotResource is own folder, and she IS accessing her own folder, so NotResource check fails, statement doesn't apply)
	args := &PolicyEvaluationArgs{
		Action:    "s3:GetObject",
		Resource:  "arn:aws:s3:::bucket/alice/data.txt",
		Principal: "arn:aws:iam::123456789012:user/alice",
		Conditions: map[string][]string{
			"aws:username": {"alice"},
		},
	}

	result := engine.EvaluatePolicy("test-bucket", args)
	if result != PolicyResultAllow {
		t.Errorf("Alice should be allowed to her own folder, got %v", result)
	}

	// Case 2: Alice accesses Bob's folder -> should NOT match Allow, and SHOULD match Deny statement
	// (because Deny says NotResource is own folder, and she is NOT accessing her own folder, so NotResource matches, statement applies)
	args = &PolicyEvaluationArgs{
		Action:    "s3:GetObject",
		Resource:  "arn:aws:s3:::bucket/bob/data.txt",
		Principal: "arn:aws:iam::123456789012:user/alice",
		Conditions: map[string][]string{
			"aws:username": {"alice"},
		},
	}

	result = engine.EvaluatePolicy("test-bucket", args)
	if result != PolicyResultDeny {
		t.Errorf("Alice should be denied access to Bob folder, got %v", result)
	}
}

// An Allow whose NotResource variable has no value in the request grants
// nothing, rather than every resource.
func TestNotResourceAllowWithUnresolvedVariable(t *testing.T) {
	engine := NewPolicyEngine()
	policyJSON := `{
		"Version": "2012-10-17",
		"Statement": [{
			"Effect": "Allow",
			"Principal": "*",
			"Action": "s3:GetObject",
			"Resource": "arn:aws:s3:::test-bucket/*",
			"NotResource": "arn:aws:s3:::test-bucket/${jwt:tenant}/*"
		}]
	}`
	if err := engine.SetBucketPolicy("test-bucket", policyJSON); err != nil {
		t.Fatalf("Failed to set bucket policy: %v", err)
	}

	for _, tc := range []struct {
		resource string
		claims   map[string]interface{}
		want     PolicyEvaluationResult
	}{
		{"arn:aws:s3:::test-bucket/tenant-x/key", nil, PolicyResultIndeterminate},
		{"arn:aws:s3:::test-bucket/other/key", nil, PolicyResultIndeterminate},
		{"arn:aws:s3:::test-bucket/tenant-x/key", map[string]interface{}{"tenant": "tenant-x"}, PolicyResultIndeterminate},
		{"arn:aws:s3:::test-bucket/tenant-y/key", map[string]interface{}{"tenant": "tenant-x"}, PolicyResultAllow},
		{"arn:aws:s3:::test-bucket/tenant-y/key", map[string]interface{}{"tenant": []string{"tenant-x"}}, PolicyResultIndeterminate},
		{"arn:aws:s3:::test-bucket/tenant-y/key", map[string]interface{}{"tenant": []interface{}{"tenant-x", "tenant-z"}}, PolicyResultIndeterminate},
	} {
		got := engine.EvaluatePolicy("test-bucket", &PolicyEvaluationArgs{
			Action:    "s3:GetObject",
			Resource:  tc.resource,
			Principal: "arn:aws:iam::123456789012:user/alice",
			Claims:    tc.claims,
		})
		if got != tc.want {
			t.Errorf("%s with claims %v: got %v, want %v", tc.resource, tc.claims, got, tc.want)
		}
	}
}

func TestResourceWildcardMatchesNewlineInKey(t *testing.T) {
	engine := NewPolicyEngine()
	policyJSON := `{
		"Version": "2012-10-17",
		"Statement": [
			{
				"Effect": "Allow",
				"Principal": "*",
				"Action": "s3:GetObject",
				"Resource": "arn:aws:s3:::test-bucket/*"
			},
			{
				"Effect": "Deny",
				"Principal": "*",
				"Action": "s3:GetObject",
				"Resource": "arn:aws:s3:::test-bucket/secret*"
			}
		]
	}`
	if err := engine.SetBucketPolicy("test-bucket", policyJSON); err != nil {
		t.Fatalf("Failed to set bucket policy: %v", err)
	}

	for _, key := range []string{"secretXa.txt", "secret\na.txt", "secret/q\n.txt", "secret\r\na.txt"} {
		args := &PolicyEvaluationArgs{
			Action:    "s3:GetObject",
			Resource:  "arn:aws:s3:::test-bucket/" + key,
			Principal: "*",
		}
		if result := engine.EvaluatePolicy("test-bucket", args); result != PolicyResultDeny {
			t.Errorf("key %q: got %v, want Deny", key, result)
		}
	}
}
