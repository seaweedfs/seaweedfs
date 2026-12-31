package policy_engine

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

func TestConditionKeyNamesIgnoreCase(t *testing.T) {
	request := map[string][]string{
		"aws:SourceIp": {"10.0.0.1"},
		"aws:Referer":  {"https://example.com/"},
		"aws:username": {"alice"},
		"s3:x-amz-acl": {"public-read"},
	}
	object := map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "Class": []byte("secret")}

	for _, tc := range []struct {
		name      string
		effect    string
		resource  string
		condition string
		want      PolicyEvaluationResult
	}{
		{"deny by address", "Deny", "*", `{"IpAddress": {"aws:SourceIP": "10.0.0.0/8"}}`, PolicyResultDeny},
		{"deny by header", "Deny", "*", `{"StringEquals": {"s3:X-Amz-Acl": "public-read"}}`, PolicyResultDeny},
		{"deny by object tag", "Deny", "*", `{"StringEquals": {"s3:existingobjecttag/Class": "secret"}}`, PolicyResultDeny},
		{"deny by null", "Deny", "*", `{"Null": {"AWS:REFERER": "false"}}`, PolicyResultDeny},
		{"allow by address", "Allow", "*", `{"IpAddress": {"aws:sourceip": "10.0.0.0/8"}}`, PolicyResultAllow},
		{"allow outside an address", "Allow", "*", `{"NotIpAddress": {"aws:sourceip": "10.0.0.0/8"}}`, PolicyResultIndeterminate},
		{"allow by variable", "Allow", "${aws:UserName}/*", `{}`, PolicyResultAllow},
		{"a tag key keeps its case", "Deny", "*", `{"StringEquals": {"s3:ExistingObjectTag/class": "secret"}}`, PolicyResultIndeterminate},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := NewPolicyEngine()
			if err := engine.SetBucketPolicy("b", `{"Version": "2012-10-17", "Statement": [{"Effect": "`+tc.effect+`", "Principal": "*",
				"Action": "s3:*", "Resource": "arn:aws:s3:::b/`+tc.resource+`", "Condition": `+tc.condition+`}]}`); err != nil {
				t.Fatal(err)
			}
			got := engine.EvaluatePolicy("b", &PolicyEvaluationArgs{
				Action: "s3:PutObject", Resource: "arn:aws:s3:::b/alice/key", Principal: "arn:aws:iam::1:user/alice",
				Conditions: request, ObjectEntry: object,
			})
			if got != tc.want {
				t.Errorf("got %v, want %v", got, tc.want)
			}
		})
	}
}

// A deny is decided again, on the tags that the object has, only for a policy
// that is found to name a tag.
func TestHasExistingObjectTagConditionIgnoresCase(t *testing.T) {
	engine := NewPolicyEngine()
	if err := engine.SetBucketPolicy("b", `{"Version": "2012-10-17", "Statement": [{"Effect": "Deny", "Principal": "*", "Action": "s3:*",
		"Resource": "arn:aws:s3:::b/*", "Condition": {"StringEquals": {"s3:existingobjecttag/Class": "secret"}}}]}`); err != nil {
		t.Fatal(err)
	}
	if !engine.HasExistingObjectTagCondition("b", PolicyEffectDeny) {
		t.Error("the deny on an object tag was not found")
	}
}

// Every key that a request can carry is found under another spelling.
func TestCanonicalConditionKeyKnowsTheKeysOfARequest(t *testing.T) {
	r := httptest.NewRequest("PUT", "/b/key?prefix=p&delimiter=/&max-keys=1", nil)
	r.Header.Set("Referer", "https://example.com/")
	r.Header.Set("User-Agent", "test")
	r.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=x")
	r.Header.Set("X-Amz-Tagging", "Team=a")
	r.Header.Set("X-Amz-Object-Lock-Mode", "GOVERNANCE")
	r.Header.Set("X-Amz-Object-Lock-Retain-Until-Date", "2030-01-01T00:00:00Z")
	r.Header.Set("X-Amz-Object-Lock-Legal-Hold", "ON")
	r = r.WithContext(WithExistingObjectTags(r.Context(), map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "Class": []byte("x")}))
	r = r.WithContext(WithRequestVersionId(r.Context(), "v"))
	keys := NewPolicyEngine().ExtractConditionValuesFromRequest(r)
	for key := range ExtractPrincipalVariables("arn:aws:iam::1:user/alice") {
		keys[key] = nil
	}
	for key := range keys {
		name, tagKey, tagged := strings.Cut(key, "/")
		spelled := strings.ToUpper(name)
		if tagged {
			spelled += "/" + tagKey
		}
		if got := CanonicalConditionKey(spelled); got != key {
			t.Errorf("CanonicalConditionKey(%q) = %q, want %q", spelled, got, key)
		}
	}
}
