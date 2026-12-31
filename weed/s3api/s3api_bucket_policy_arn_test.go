package s3api

import (
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// TestBuildResourceARN verifies that resource ARNs use the AWS-compatible format
func TestBuildResourceARN(t *testing.T) {
	tests := []struct {
		name     string
		bucket   string
		object   string
		expected string
	}{
		{
			name:     "bucket only",
			bucket:   "my-bucket",
			object:   "",
			expected: "arn:aws:s3:::my-bucket",
		},
		{
			name:     "bucket with slash",
			bucket:   "my-bucket",
			object:   "/",
			expected: "arn:aws:s3:::my-bucket",
		},
		{
			name:     "bucket and object",
			bucket:   "my-bucket",
			object:   "path/to/object.txt",
			expected: "arn:aws:s3:::my-bucket/path/to/object.txt",
		},
		{
			name:     "bucket and object with leading slash",
			bucket:   "my-bucket",
			object:   "/path/to/object.txt",
			expected: "arn:aws:s3:::my-bucket/path/to/object.txt",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := buildResourceARN(tt.bucket, tt.object)
			if result != tt.expected {
				t.Errorf("buildResourceARN(%q, %q) = %q, want %q", tt.bucket, tt.object, result, tt.expected)
			}
		})
	}
}

// TestBuildPrincipalARN verifies that principal ARNs use the AWS-compatible format
func TestBuildPrincipalARN(t *testing.T) {
	tests := []struct {
		name     string
		identity *Identity
		expected string
	}{
		{
			name:     "nil identity (anonymous)",
			identity: nil,
			expected: "*",
		},
		{
			name: "explicit principal ARN",
			identity: &Identity{
				Name:         "test-user",
				PrincipalArn: "arn:aws:iam::123456789012:role/MyRole",
			},
			expected: "arn:aws:iam::123456789012:role/MyRole",
		},
		{
			name: "anonymous user by name",
			identity: &Identity{
				Name: s3_constants.AccountAnonymousId,
				Account: &Account{
					Id: "123456789012",
				},
			},
			expected: "*",
		},
		{
			name: "anonymous user by account ID",
			identity: &Identity{
				Name: "test-user",
				Account: &Account{
					Id: s3_constants.AccountAnonymousId,
				},
			},
			expected: "*",
		},
		{
			name: "identity with account and name",
			identity: &Identity{
				Name: "test-user",
				Account: &Account{
					Id: "123456789012",
				},
			},
			expected: "arn:aws:iam::123456789012:user/test-user",
		},
		{
			name: "identity without account ID",
			identity: &Identity{
				Name: "test-user",
				Account: &Account{
					Id: "",
				},
			},
			expected: fmt.Sprintf("arn:aws:iam::%s:user/test-user", defaultAccountID),
		},
		{
			name: "identity without name",
			identity: &Identity{
				Name: "",
				Account: &Account{
					Id: "123456789012",
				},
			},
			expected: "arn:aws:iam::123456789012:user/unknown",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := buildPrincipalARN(tt.identity, nil)
			if result != tt.expected {
				t.Errorf("buildPrincipalARN() = %q, want %q", result, tt.expected)
			}
		})
	}
}

func TestBucketPolicyConditionsOnPrincipalArn(t *testing.T) {
	const dan = "arn:aws:iam::000000000000:user/dan"
	const eve = "arn:aws:iam::000000000000:user/eve"
	tests := []struct {
		condition        string
		denyDan, denyEve bool
	}{
		{`{"ArnEquals":{"aws:PrincipalArn":"arn:aws:iam::*:user/dan"}}`, true, false},
		{`{"ArnLike":{"aws:PrincipalArn":"arn:aws:iam::*:user/dan"}}`, true, false},
		{`{"StringEquals":{"aws:PrincipalArn":"` + dan + `"}}`, true, false},
		{`{"ArnNotEquals":{"aws:PrincipalArn":"arn:aws:iam::*:user/dan"}}`, false, true},
		{`{"ArnNotLike":{"aws:PrincipalArn":"arn:aws:iam::*:user/dan"}}`, false, true},
		{`{"StringNotLike":{"aws:PrincipalArn":"arn:aws:iam::*:user/dan"}}`, false, true},
	}
	for _, tt := range tests {
		t.Run(tt.condition, func(t *testing.T) {
			e := NewBucketPolicyEngine()
			doc := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::secret/*","Condition":` + tt.condition + `}]}`
			if err := e.engine.SetBucketPolicy("secret", doc); err != nil {
				t.Fatal(err)
			}
			for principal, deny := range map[string]bool{dan: tt.denyDan, eve: tt.denyEve} {
				result := e.engine.EvaluatePolicy("secret", &policy_engine.PolicyEvaluationArgs{
					Action: "s3:GetObject", Resource: "arn:aws:s3:::secret/k", Principal: principal,
					Conditions: principalVariables(principal, nil),
				})
				if denied := result == policy_engine.PolicyResultDeny; denied != deny {
					t.Errorf("%s: denied=%v, want %v", principal, denied, deny)
				}
			}
		})
	}
}

func TestBucketPolicyArnNotLikeOnSessionWithoutAccount(t *testing.T) {
	const session = "arn:aws:sts::assumed-role/readRole/s1"
	const other = "arn:aws:sts::assumed-role/writeRole/s1"
	e := NewBucketPolicyEngine()
	doc := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::secret/*","Condition":{"ArnNotLike":{"aws:PrincipalArn":"arn:aws:sts::assumed-role/readRole/*"}}}]}`
	if err := e.engine.SetBucketPolicy("secret", doc); err != nil {
		t.Fatal(err)
	}
	for principal, deny := range map[string]bool{session: false, other: true} {
		result := e.engine.EvaluatePolicy("secret", &policy_engine.PolicyEvaluationArgs{
			Action: "s3:GetObject", Resource: "arn:aws:s3:::secret/k", Principal: principal,
			Conditions: principalVariables(principal, nil),
		})
		if denied := result == policy_engine.PolicyResultDeny; denied != deny {
			t.Errorf("%s: denied=%v, want %v", principal, denied, deny)
		}
	}
}

// A condition on aws:PrincipalArn that names a user is for the sessions of the user, too.
func TestBucketPolicyConditionsOnPrincipalArnOfASession(t *testing.T) {
	const session = "arn:aws:sts::000000000000:assumed-role/dan/s1"
	claims := map[string]interface{}{s3_constants.SessionOwnersClaim: []string{"arn:aws:iam::000000000000:user/dan"}}
	for _, tt := range []struct {
		condition string
		matches   bool
	}{
		// Named by the user that the session is of, by the session itself, and by another user.
		{`{"ArnEquals":{"aws:PrincipalArn":"arn:aws:iam::*:user/dan"}}`, true},
		{`{"StringEquals":{"aws:principalarn":"arn:aws:iam::000000000000:user/dan"}}`, true},
		{`{"StringEqualsIfExists":{"aws:PrincipalArn":"arn:aws:iam::000000000000:user/dan"}}`, true},
		{`{"ForAllValues:StringEquals":{"aws:PrincipalArn":"arn:aws:iam::000000000000:user/dan"}}`, true},
		{`{"ArnLike":{"aws:PrincipalArn":"arn:aws:sts::*:assumed-role/dan/*"}}`, true},
		{`{"ForAllValues:ArnLike":{"aws:PrincipalArn":"arn:aws:sts::*:assumed-role/dan/*"}}`, true},
		{`{"ArnLike":{"aws:PrincipalArn":"arn:aws:iam::*:user/eve"}}`, false},
		{`{"ArnNotEquals":{"aws:PrincipalArn":"arn:aws:iam::*:user/dan"}}`, false},
		{`{"StringNotEquals":{"aws:PrincipalArn":"arn:aws:iam::000000000000:user/dan"}}`, false},
		{`{"ForAnyValue:StringNotEquals":{"aws:PrincipalArn":"arn:aws:iam::000000000000:user/dan"}}`, false},
		{`{"ArnNotLike":{"aws:PrincipalArn":"arn:aws:sts::*:assumed-role/dan/*"}}`, false},
		{`{"ArnNotLike":{"aws:PrincipalArn":"arn:aws:iam::*:user/eve"}}`, true},
		{`{"Null":{"aws:PrincipalArn":"true"}}`, false},
		{`{"Null":{"aws:PrincipalArn":"false"}}`, true},
		{`{"StringEquals":{"aws:PrincipalArn":"arn:aws:iam::000000000000:user/dan","aws:SecureTransport":"no"}}`, false},
	} {
		t.Run(tt.condition, func(t *testing.T) {
			e := NewBucketPolicyEngine()
			doc := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::secret/*","Condition":` + tt.condition + `}]}`
			if err := e.engine.SetBucketPolicy("secret", doc); err != nil {
				t.Fatal(err)
			}
			result := e.engine.EvaluatePolicy("secret", &policy_engine.PolicyEvaluationArgs{
				Action: "s3:GetObject", Resource: "arn:aws:s3:::secret/k", Principal: session,
				Conditions: principalVariables(session, claims),
			})
			if denied := result == policy_engine.PolicyResultDeny; denied != tt.matches {
				t.Errorf("denied=%v, want %v", denied, tt.matches)
			}
		})
	}
}
