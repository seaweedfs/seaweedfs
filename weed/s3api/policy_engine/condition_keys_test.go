package policy_engine

import (
	"net/http/httptest"
	"slices"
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

// A policy names a copy source as bucket/key. A client can write the same object in other
// ways, which must not get a copy past a Deny, or keep it from an Allow.
func TestCopySourceIsTheObjectThatIsCopied(t *testing.T) {
	for _, slash := range []string{"", "/"} { // before the bucket in the policy
		engine := NewPolicyEngine()
		if err := engine.SetBucketPolicy("b", strings.ReplaceAll(`{"Version":"2012-10-17","Statement":[
			{"Effect":"Allow","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::b/any/*"},
			{"Effect":"Deny","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::b/any/*","Condition":{"StringLike":{"s3:x-amz-copy-source":"SRC/secret/*"}}},
			{"Effect":"Allow","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::b/one/*","Condition":{"StringEquals":{"s3:x-amz-copy-source":"SRC/a b+c.txt"}}},
			{"Effect":"Allow","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::b/copy/*","Condition":{"Null":{"s3:x-amz-copy-source":"false"}}}]}`, "SRC", slash+"src")); err != nil {
			t.Fatal(err)
		}
		copied := func(key string, sources ...string) bool {
			r := httptest.NewRequest("PUT", "/b/"+key, nil)
			for _, source := range sources {
				r.Header.Add("X-Amz-Copy-Source", source)
			}
			return engine.EvaluatePolicyForRequest("b", key, "PutObject", "*", r) == PolicyResultAllow
		}
		for _, source := range []string{"src/secret/x", "/src/secret/x", "src/%73ecret/x", "src%2Fsecret%2Fx", "%2fsrc%2fsecret/x", "src//secret//x", `src/secret\x`, "src/secret/x?versionId=v"} {
			if copied("any/key", source) {
				t.Errorf("a copy of %s was allowed", source)
			}
		}
		for _, source := range []string{"src/public/x", "src/secret", "other/secret/x"} {
			if !copied("any/key", source) {
				t.Errorf("a copy of %s was denied", source)
			}
		}
		for _, source := range []string{"src/a%20b+c.txt", "/src/a b%2Bc.txt", "src%2Fa%20b%2bc.txt", "src/a%20b+c.txt?versionId=v"} {
			if !copied("one/key", source) {
				t.Errorf("a copy of %s was not allowed", source)
			}
		}
		if copied("copy/key") || !copied("copy/key", "src/x") {
			t.Error("an upload was allowed where only copies are, or a copy was not")
		}
		// The first of several is copied.
		if copied("any/key", "src/secret/x", "src/public/x") || copied("one/key", "src/secret/x", "src/a%20b+c.txt") {
			t.Error("a second copy source got the first one past the policy")
		}
	}
}

// A policy can have the source as a client writes it, also in the value of a variable.
func TestCopySourcePatternsAreWrittenAsClientsDo(t *testing.T) {
	claims := map[string]interface{}{"source": "/src/a b/x", "dir": "/src/a b", "bucket": "src", "wild": "/src/*",
		"https://example.com/source": "src/secret/x", "https://example.com/dir": "/src/secret",
		"source?versionId=v": "src/x"}
	for _, c := range []struct {
		operator, pattern, source string
		want                      bool
	}{
		{"StringLike", "src/a%20b/*", "src/a%20b/x", true},
		{"StringLike", "%2Fsrc%2Fa%20b/*", "/src/a b/x", true},
		{"StringEquals", "/src/a%20b/x", "src/a%20b/x", true},
		{"StringEquals", "src/a%20b/x", "src/a%2520b/x", true},
		{"StringLike", "src/a%20b/*", "src/ab/x", false},
		{"StringLike", "src/100%/*", "src/100%25/x", true},
		{"StringLike", "src/%2A", "src/secret", false},
		{"StringEquals", "src/%2A", "src/%2A", true},
		{"StringLike", "src/a%20b/%2a*", "src/a%20b/%2Ax", true},
		{"StringLike", "src/a%20b/%2a*", "src/a%20b/x", false},
		{"StringLike", "src/%3F", "src/x", false},
		{"StringLike", "src/$%7Bjwt:bucket%7D", "src/src", false},
		{"StringLike", "src//secret/*", "src/secret/x", true},
		{"StringLike", `src\secret/*`, "src//secret/x", true},
		{"StringLike", "src/%24{jwt:bucket}", "src/src", false},
		{"StringEquals", "${jwt:source}", "/src/a%20b/x", true},
		{"StringLike", "${jwt:dir}/*", "src/a%20b/x", true},
		{"StringLike", "/${jwt:bucket}/a%20b/*", "src/a%20b/x", true},
		{"StringLike", "${jwt:wild}", "src/secret", false},
		{"StringLike", "${jwt:wild}", "src/%2A", true},
		{"StringEquals", "${jwt:https://example.com/source}", "/src/secret/x", true},
		{"StringLike", "${jwt:https://example.com/dir}//*", "src/secret/x", true},
		{"StringLike", "src//${jwt:bucket}//*", "src/src/x", true},
		{"StringEquals", "src/x?versionId=null", "src/x?versionId=null", true},
		{"StringEquals", "src/x?versionId=null", "/src/%78?versionId=null", true},
		{"StringEquals", "src/x?versionId=null", "src/x", false},
		{"StringEquals", "src/x?versionId=null", "src/x?versionId=other", false},
		{"StringEquals", "src/x", "src/x?versionId=null", true},
		{"StringEquals", "src/x?versionId=*", "src/x?versionId=null", false},
		{"StringEquals", "src/x?versionId=v", "src/x%3FversionId=v", false},
		{"StringEquals", "src/x%3FversionId=v", "src/x%3FversionId=v", true},
		{"StringLike", "src/x?versionId=*", "src/x", false},
		{"StringLike", "src/a%20b?versionId=*", "src/a b?versionId=null", true},
		{"StringLike", "src/?x?versionId=null", "src/ax?versionId=null", true},
		{"StringEquals", "src/a?b?versionId=null", "src/a?b?versionId=null", true},
		{"StringEquals", "src/x?versionId=n%75ll", "src/x?versionId=null", true},
		{"StringEquals", "src/x?versionId=null&x=y", "src/x?versionId=null", true},
		{"StringEquals", "src/x?versionId=null;", "src/x?versionId=null;", true},
		{"StringEquals", "src/x?versionId=null;", "src/x?versionId=null", false},
		{"StringEquals", "${jwt:source?versionId=v}", "src/x", true},
		{"StringEquals", "${jwt:source?versionId=v}?versionId=null", "src/x?versionId=null", true},
		{"StringEquals", "${jwt:source?versionId=v}?versionId=null", "src/x", false},
		{"StringEquals", "src/x?versionId=NULL", "src/x?versionId=null", false},
		{"StringEqualsIgnoreCase", "SRC/x?versionId=NULL", "src/x?versionId=null", true},
		{"StringEqualsIgnoreCase", "src/x?versionId=NULL", "src/x?versionId=other", false},
		{"StringNotEqualsIgnoreCase", "src/x?versionId=NULL", "src/x?versionId=null", false},
		{"StringNotEquals", "src/x?versionId=null", "src/x?versionId=null", false},
		{"StringNotEquals", "src/x?versionId=null", "src/x", true},
		{"StringNotLike", "src/public/*", "src/public/x?versionId=null", false},
		{"StringNotLike", "src/a%20b/*", "src/a%20b/x", false},
		{"StringNotEquals", "${jwt:source}", "src/a%20b/x", false},
	} {
		r := httptest.NewRequest("PUT", "/b/key", nil)
		r.Header.Set("X-Amz-Copy-Source", c.source)
		conditions := PolicyConditions{c.operator: {CopySourceKey: NewStringOrStringSlice(c.pattern)}}
		if got := EvaluateConditions(conditions, RequestConditionValues(r), nil, claims); got != c.want {
			t.Errorf("%s %s, a copy of %s: %v, want %v", c.operator, c.pattern, c.source, got, c.want)
		}
	}
}

// A policy can match on how a client writes the source. That can refuse a copy, not allow one.
func TestCopySourceHeaderCanRefuseACopy(t *testing.T) {
	claims := map[string]interface{}{"source": "src/a%20b/x", "source?versionId=v": "src/x"}
	for _, c := range []struct {
		effect                    PolicyEffect
		operator, pattern, source string
		want                      bool
	}{
		{PolicyEffectDeny, "StringLike", "*/src/secret/*", "/src/secret/x", true},
		{PolicyEffectDeny, "StringLike", "*versionId=*", "src/x?versionId=v", true},
		{PolicyEffectDeny, "StringLike", "*versionId*", "src/x?versionId=v", true},
		{PolicyEffectDeny, "StringLike", "src/*versionId=old", "src/x?versionId=old", true},
		{PolicyEffectDeny, "StringLike", "*versionId=*", "src/x", false},
		{PolicyEffectDeny, "StringLikeIfExists", "*versionId=*", "src/x?versionId=v", true},
		{PolicyEffectDeny, "ForAnyValue:StringLike", "*versionId=*", "src/x?versionId=v", true},
		{PolicyEffectDeny, "ForAllValues:StringLike", "*versionId=*", "src/x?versionId=v", true},
		{PolicyEffectDeny, "StringLike", "*%20*", "src/a%20b", true},
		{PolicyEffectDeny, "StringEquals", "${jwt:source}", "src/a%20b/x", true},
		{PolicyEffectDeny, "StringEquals", "${jwt:source?versionId=v}", "src/x", true},
		{PolicyEffectDeny, "StringEquals", "src/x?versionId=null;", "src/x?versionId=null;", true},
		{PolicyEffectDeny, "StringEqualsIgnoreCase", "src/x?versionId=NULL", "src/x?versionId=null", true},
		{PolicyEffectDeny, "StringLike", "src/secret/*", "/src/s%65cret/x", true},
		{PolicyEffectDeny, "StringNotLike", "src/*", "/src/x", false},
		{PolicyEffectDeny, "StringNotLike", "src/*", "other/x", true},
		{PolicyEffectDeny, "Null", "true", "src/x", false},
		{PolicyEffectAllow, "StringLike", "*/src/public/*", "other/src/public/x", true},
		{PolicyEffectAllow, "StringLike", "*/src/public/*", "/src/public/x", false},
		{PolicyEffectAllow, "StringNotLike", "*versionId=*", "src/x?versionId=v", false},
		{PolicyEffectAllow, "StringNotLike", "*versionId=*", "src/x", true},
		{PolicyEffectAllow, "StringNotLike", "src/secret/*", "/src/secret/x", false},
	} {
		r := httptest.NewRequest("PUT", "/b/key", nil)
		r.Header.Set("X-Amz-Copy-Source", c.source)
		conditions := PolicyConditions{c.operator: {CopySourceKey: NewStringOrStringSlice(c.pattern)}}
		if got := evaluateConditions(conditions, RequestConditionValues(r), nil, claims, nil, c.effect); got != c.want {
			t.Errorf("%s %s %s, a copy of %s: %v, want %v", c.effect, c.operator, c.pattern, c.source, got, c.want)
		}
	}

	engine := NewPolicyEngine()
	if err := engine.SetBucketPolicy("b", `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::b/*"},
		{"Effect":"Deny","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::b/*","Condition":{"StringLike":{"s3:x-amz-copy-source":"*versionId=*"}}}]}`); err != nil {
		t.Fatal(err)
	}
	for source, want := range map[string]PolicyEvaluationResult{"src/x": PolicyResultAllow, "src/x?versionId=v": PolicyResultDeny} {
		r := httptest.NewRequest("PUT", "/b/key", nil)
		r.Header.Set("X-Amz-Copy-Source", source)
		if got := engine.EvaluatePolicyForRequest("b", "key", "PutObject", "*", r); got != want {
			t.Errorf("a copy of %s: %v, want %v", source, got, want)
		}
	}
}

// The flag that the gateway sets for an administrator is not a claim of a token.
func TestAdminFlagIsNotAClaim(t *testing.T) {
	ctx := make(map[string]interface{})
	AddIdentityClaims(ctx, map[string]interface{}{"is_admin": true})
	if _, exists := ctx["jwt:is_admin"]; exists || ctx["is_admin"] != true {
		t.Errorf("unexpected context %v", ctx)
	}
}

func TestAddIdentityClaims(t *testing.T) {
	for _, tt := range []struct {
		claim       string
		also        map[string]interface{}
		want, unset []string
	}{
		{claim: "email", want: []string{"email", "jwt:email"}},
		{claim: "is_admin", want: []string{"is_admin", "jwt:is_admin"}},
		{claim: "cognito:groups", want: []string{"cognito:groups", "jwt:cognito:groups"}},
		{claim: "custom:dept", want: []string{"custom:dept", "jwt:custom:dept"}},
		{claim: "custom:dept", also: map[string]interface{}{"jwt:custom:dept": "other"}, want: []string{"custom:dept", "jwt:custom:dept"}},
		{claim: "sub", also: map[string]interface{}{"jwt:sub": "other"}, want: []string{"sub", "jwt:sub"}},
		{claim: "jwt:team", want: []string{"jwt:team"}},
		{claim: "jwt:custom:dept", want: []string{"jwt:custom:dept"}},
		{claim: "https://aws.amazon.com/tags", want: []string{"https://aws.amazon.com/tags", "jwt:https://aws.amazon.com/tags"}},
		{claim: "accounts.example.com:sub", want: []string{"accounts.example.com:sub", "jwt:accounts.example.com:sub"}},
		{claim: "aws:PrincipalTag/team", want: []string{"aws:PrincipalTag/team", "jwt:aws:PrincipalTag/team"}},
		{claim: "aws:userid", want: []string{"aws:userid", "jwt:aws:userid"}},
		{claim: "aws:username", want: []string{"aws:username"}},
		{claim: "aws:SourceIdentity", want: []string{"aws:SourceIdentity"}},
		{claim: "aws:MultiFactorAuthPresent", want: []string{"aws:MultiFactorAuthPresent"}},
		{claim: "aws:SourceIp", want: []string{"jwt:aws:SourceIp"}, unset: []string{"aws:SourceIp"}},
		{claim: "AWS:SOURCEIP", want: []string{"jwt:AWS:SOURCEIP"}, unset: []string{"AWS:SOURCEIP"}},
		{claim: "aws:PrincipalAccount", want: []string{"jwt:aws:PrincipalAccount"}, unset: []string{"aws:PrincipalAccount"}},
		{claim: "aws:FederatedProvider", unset: []string{"aws:FederatedProvider"}},
		{claim: "s3:prefix", unset: []string{"s3:prefix"}},
		{claim: "s3tables:namespace", unset: []string{"s3tables:namespace"}},
		{claim: "sts:ExternalId", unset: []string{"sts:ExternalId"}},
	} {
		// The order of a map must not decide.
		for range 20 {
			claims := map[string]interface{}{tt.claim: "value"}
			for name, value := range tt.also {
				claims[name] = value
			}
			ctx := map[string]interface{}{"userAgent": "client"}
			AddIdentityClaims(ctx, claims)
			for _, key := range tt.want {
				if ctx[key] != "value" {
					t.Fatalf("claim %s, also %v: %s is %v", tt.claim, tt.also, key, ctx[key])
				}
			}
			for _, key := range tt.unset {
				if value, found := ctx[key]; found {
					t.Fatalf("claim %s set %s to %v", tt.claim, key, value)
				}
			}
		}
	}

	ctx := map[string]interface{}{"userAgent": "client"}
	AddIdentityClaims(ctx, map[string]interface{}{"userAgent": "claimed"})
	if ctx["userAgent"] != "client" || ctx["jwt:userAgent"] != "claimed" {
		t.Errorf("a claim replaced a value of the request: %v", ctx)
	}
}

// A condition compares each value of a claim that is a list. A policy variable has none of them.
func TestClaimValues(t *testing.T) {
	for _, tt := range []struct {
		claim    interface{}
		values   []string
		variable string
	}{
		{"blue", []string{"blue"}, "blue"},
		{float64(1700000000), []string{"1700000000"}, "1700000000"},
		{0.5, []string{"0.5"}, "0.5"},
		{true, []string{"true"}, "true"},
		{[]string{"a", "b"}, []string{"a", "b"}, "${jwt:claim}"},
		{[]interface{}{"a", float64(1700000000)}, []string{"a", "1700000000"}, "${jwt:claim}"},
	} {
		values := ClaimValues(tt.claim)
		if !slices.Equal(values, tt.values) {
			t.Errorf("%v: values %q, want %q", tt.claim, values, tt.values)
		}
		got := SubstituteVariables("${jwt:claim}", map[string][]string{"jwt:claim": values}, map[string]interface{}{"claim": tt.claim})
		if got != tt.variable {
			t.Errorf("%v: variable %q, want %q", tt.claim, got, tt.variable)
		}
	}
	if values := ClaimValues(nil); len(values) != 0 {
		t.Errorf("a claim without a value has %q", values)
	}
}
