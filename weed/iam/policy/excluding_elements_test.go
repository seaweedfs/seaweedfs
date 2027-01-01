package policy

import (
	"context"
	"encoding/json"
	"testing"
)

// A statement with NotAction or NotPrincipal is for what those do not name, also
// after it was stored.
func TestNotActionAndNotPrincipal(t *testing.T) {
	const (
		user    = "arn:aws:iam::000000000000:user/alice"
		session = "arn:aws:sts::000000000000:assumed-role/app/s1"
		role    = "arn:aws:iam::000000000000:role/app"
	)
	engine := newMemoryPolicyEngine(t)
	for _, tc := range []struct {
		name, effect, elements, principal, action string
		applies                                   bool
	}{
		{"deny other action", "Deny", `"NotAction":"s3:GetObject"`, user, "s3:DeleteObject", true},
		{"deny named action", "Deny", `"NotAction":"s3:GetObject"`, user, "s3:GetObject", false},
		{"deny wildcard action", "Deny", `"NotAction":["iam:*","s3:Get*"]`, user, "s3:getobject", false},
		{"uploading parts is part of PutObject", "Deny", `"NotAction":"s3:PutObject"`, user, "s3:UploadPart", false},
		{"allow other action", "Allow", `"NotAction":"s3:DeleteObject"`, user, "s3:GetObject", true},
		{"allow named action", "Allow", `"NotAction":"s3:DeleteObject"`, user, "s3:DeleteObject", false},
		{"allow every S3 action but one", "Allow", `"NotAction":"s3:DeleteObject"`, user, "s3:*", false},
		{"allow every S3 action", "Allow", `"NotAction":"iam:*"`, user, "s3:*", true},
		{"deny every S3 action but one", "Deny", `"NotAction":"s3:GetObject"`, user, "s3:*", true},
		{"allow with an unknown variable", "Allow", `"NotAction":"s3:${jwt:verb}"`, user, "s3:GetObject", false},
		{"deny with an unknown variable", "Deny", `"NotAction":"s3:${jwt:verb}"`, user, "s3:GetObject", true},

		{"deny other user", "Deny", `"Action":"*","NotPrincipal":{"AWS":"arn:aws:iam::000000000000:user/bob"}`, user, "s3:GetObject", true},
		{"deny named user", "Deny", `"Action":"*","NotPrincipal":{"AWS":["` + user + `"]}`, user, "s3:GetObject", false},
		{"allow other user", "Allow", `"Action":"*","NotPrincipal":{"AWS":"arn:aws:iam::000000000000:user/bob"}`, user, "s3:GetObject", true},
		{"allow named user", "Allow", `"Action":"*","NotPrincipal":{"AWS":"` + user + `"}`, user, "s3:GetObject", false},
		{"allow named user without a type", "Allow", `"Action":"*","NotPrincipal":"` + user + `"`, user, "s3:GetObject", false},
		{"allow user by wildcard", "Allow", `"Action":"*","NotPrincipal":{"AWS":"arn:aws:iam::000000000000:user/al*"}`, user, "s3:GetObject", false},
		{"allow everybody", "Allow", `"Action":"*","NotPrincipal":"*"`, user, "s3:GetObject", false},
		{"allow with an unknown variable", "Allow", `"Action":"*","NotPrincipal":{"AWS":"${jwt:arn}"}`, user, "s3:GetObject", false},
		{"allow named session", "Allow", `"Action":"*","NotPrincipal":{"AWS":"` + session + `"}`, session, "s3:GetObject", false},
		{"allow named role of the session", "Allow", `"Action":"*","NotPrincipal":{"AWS":"` + role + `"}`, session, "s3:GetObject", false},
		{"deny named session", "Deny", `"Action":"*","NotPrincipal":{"AWS":"` + session + `"}`, session, "s3:GetObject", false},
		{"deny named role of the session", "Deny", `"Action":"*","NotPrincipal":{"AWS":"` + role + `"}`, session, "s3:GetObject", true},
		{"deny user beside every service", "Deny", `"Action":"*","NotPrincipal":{"Service":"*"}`, user, "s3:GetObject", true},
		{"deny user by another type", "Deny", `"Action":"*","NotPrincipal":{"Service":"` + user + `"}`, user, "s3:GetObject", true},
	} {
		t.Run(tc.effect+"/"+tc.name, func(t *testing.T) {
			var submitted, stored PolicyDocument
			if err := json.Unmarshal([]byte(`{"Version":"2012-10-17","Statement":{"Effect":"`+tc.effect+`","Resource":"*",`+tc.elements+`}}`), &submitted); err != nil {
				t.Fatal(err)
			}
			data, err := json.Marshal(&submitted)
			if err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(data, &stored); err != nil {
				t.Fatal(err)
			}
			if err := ValidatePolicyDocument(&stored); err != nil {
				t.Fatalf("%s is refused: %v", data, err)
			}
			evalCtx := &EvaluationContext{
				Principal:      tc.principal,
				Action:         tc.action,
				Resource:       "arn:aws:s3:::bucket/key",
				RequestContext: map[string]interface{}{"principal": tc.principal, "aws:PrincipalArn": tc.principal},
			}
			if tc.principal == session {
				evalCtx.SessionOwners = []string{role}
			}
			result, err := engine.EvaluatePolicyDocument(context.Background(), evalCtx, "test", &stored, "")
			if err != nil {
				t.Fatal(err)
			}
			if applies := result.Effect == Effect(tc.effect); applies != tc.applies {
				t.Errorf("applies: got %v, want %v", applies, tc.applies)
			}
		})
	}
}

// A trust policy names what it is for.
func TestTrustPolicyNeedsAction(t *testing.T) {
	if err := ValidateTrustPolicyDocument(&PolicyDocument{
		Version:   "2012-10-17",
		Statement: []Statement{{Effect: "Allow", Principal: "*", NotAction: []string{"s3:GetObject"}}},
	}); err == nil {
		t.Error("a trust policy without Action is accepted")
	}
}
