package s3api

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// PutObjectTagging, PutObjectRetention and PutObjectLegalHold carry in the body what the
// policies have conditions on. The handler gets the body all the same.
func TestConditionsOnWhatTheBodySets(t *testing.T) {
	tags := func(keysAndValues ...string) string {
		set := ""
		for i := 0; i < len(keysAndValues); i += 2 {
			set += "<Tag><Key>" + keysAndValues[i] + "</Key><Value>" + keysAndValues[i+1] + "</Value></Tag>"
		}
		return "<Tagging><TagSet>" + set + "</TagSet></Tagging>"
	}
	retention := func(mode string, days int) string {
		until := time.Now().UTC().Add(time.Duration(days) * 24 * time.Hour).Format(time.RFC3339)
		return "<Retention><Mode>" + mode + "</Mode><RetainUntilDate>" + until + "</RetainUntilDate></Retention>"
	}
	legalHold := func(status string) string { return "<LegalHold><Status>" + status + "</Status></LegalHold>" }
	statement := func(effect, action, condition string) string {
		return fmt.Sprintf(`{"Effect":%q,PRINCIPAL"Action":%q,"Resource":"arn:aws:s3:::vault/*","Condition":{%s}}`, effect, action, condition)
	}
	const allowAll = `{"Effect":"Allow",PRINCIPAL"Action":"s3:*","Resource":"arn:aws:s3:::vault/*"},`
	const ok, denied = http.StatusOK, http.StatusForbidden

	for _, tc := range []struct {
		name, statements string
		query            string
		action           Action
		want             map[string]int // by body
	}{
		{"a tag with a value", statement("Allow", "s3:PutObjectTagging", `"StringEquals":{"s3:RequestObjectTag/Project":"X"}`),
			"tagging", s3_constants.ACTION_TAGGING,
			map[string]int{tags("Project", "X"): ok, tags("Project", "Y"): denied, tags("Other", "X"): denied, tags(): denied}},
		{"some tag keys only", statement("Allow", "s3:PutObjectTagging", `"ForAllValues:StringEquals":{"s3:RequestObjectTagKeys":["Owner","CreationDate"]}`),
			"tagging", s3_constants.ACTION_TAGGING,
			map[string]int{tags("Owner", "a"): ok, tags("Owner", "a", "Other", "b"): denied}},
		{"not a tag with a value", allowAll + statement("Deny", "s3:PutObjectTagging", `"StringEquals":{"s3:RequestObjectTag/class":"public"}`),
			"tagging", s3_constants.ACTION_TAGGING,
			map[string]int{tags("class", "secret"): ok, tags("class", "public"): denied, "not XML": ok}},
		{"no more than ten days", allowAll + statement("Deny", "s3:PutObjectRetention", `"NumericGreaterThan":{"s3:object-lock-remaining-retention-days":"10"}`),
			"retention", s3_constants.ACTION_PUT_OBJECT_RETENTION,
			map[string]int{retention("GOVERNANCE", 10): ok, retention("GOVERNANCE", 11): denied, retention("COMPLIANCE", 36500): denied}},
		{"ten days or less", statement("Allow", "s3:PutObjectRetention", `"NumericLessThanEquals":{"s3:object-lock-remaining-retention-days":"10"}`),
			"retention", s3_constants.ACTION_PUT_OBJECT_RETENTION,
			map[string]int{retention("GOVERNANCE", 10): ok, retention("GOVERNANCE", 11): denied}},
		{"no compliance mode", allowAll + statement("Deny", "s3:PutObjectRetention", `"StringEquals":{"s3:object-lock-mode":"COMPLIANCE"}`),
			"retention", s3_constants.ACTION_PUT_OBJECT_RETENTION,
			map[string]int{retention("GOVERNANCE", 1): ok, retention("COMPLIANCE", 1): denied}},
		{"no release of a legal hold", allowAll + statement("Deny", "s3:PutObjectLegalHold", `"StringEquals":{"s3:object-lock-legal-hold":"OFF"}`),
			"legal-hold", s3_constants.ACTION_PUT_OBJECT_LEGAL_HOLD,
			map[string]int{legalHold("ON"): ok, legalHold("OFF"): denied}},
	} {
		for _, policyOf := range []string{"bucket", "bucket, for everyone", "user"} {
			t.Run(tc.name+", policy of the "+policyOf, func(t *testing.T) {
				signer := &iam_pb.Identity{Name: "signer", Credentials: []*iam_pb.Credential{{AccessKey: "access_key_1", SecretKey: "secret_key_1"}}}
				config := &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{signer}}
				iam := &IdentityAccessManagement{policyEngine: NewBucketPolicyEngine()}
				policy := func(principal string) string {
					return `{"Version":"2012-10-17","Statement":[` + strings.ReplaceAll(tc.statements, "PRINCIPAL", principal) + `]}`
				}
				if policyOf != "user" {
					require.NoError(t, iam.policyEngine.engine.SetBucketPolicy("vault", policy(`"Principal":"*",`)))
				} else {
					signer.PolicyNames = []string{"p"}
					config.Policies = []*iam_pb.Policy{{Name: "p", Content: policy("")}}
				}
				require.NoError(t, iam.ReplaceS3ApiConfiguration(config))
				require.True(t, iam.isEnabled())

				for body, want := range tc.want {
					var got string
					serve := iam.Auth(func(w http.ResponseWriter, r *http.Request) {
						read, err := io.ReadAll(r.Body)
						assert.NoError(t, err)
						got = string(read)
					}, tc.action)
					r := mustNewSignedRequest(http.MethodPut, "http://127.0.0.1:8333/vault/o?"+tc.query, int64(len(body)), strings.NewReader(body), t)
					if policyOf == "bucket, for everyone" {
						r = httptest.NewRequest(http.MethodPut, "http://127.0.0.1:8333/vault/o?"+tc.query, strings.NewReader(body))
					}
					r = mux.SetURLVars(r, map[string]string{"bucket": "vault", "object": "o"})
					rec := httptest.NewRecorder()
					serve(rec, r)
					assert.Equal(t, want, rec.Code, body)
					if want == ok {
						assert.Equal(t, body, got)
					}
				}
			})
		}
	}
}

// A body that is not the one that was signed is refused before the handler.
func TestBodyConditionsNeedTheSignedBody(t *testing.T) {
	iam := newSignedPayloadTestIAM(t)
	r := mustNewSignedRequest(http.MethodPut, "http://127.0.0.1:8333/vault/o?legal-hold", 8, strings.NewReader("as sent."), t)
	r.Body = io.NopCloser(strings.NewReader("replaced"))
	r = mux.SetURLVars(r, map[string]string{"bucket": "vault", "object": "o"})
	rec := httptest.NewRecorder()
	iam.Auth(func(http.ResponseWriter, *http.Request) { t.Error("the handler was called") }, s3_constants.ACTION_PUT_OBJECT_LEGAL_HOLD)(rec, r)
	assert.Equal(t, http.StatusBadRequest, rec.Code)
	assert.Contains(t, rec.Body.String(), "XAmzContentSHA256Mismatch")
}

// A body that is too large to be read is refused, whoever sent it.
func TestBodyConditionsNeedTheWholeBody(t *testing.T) {
	signer := &iam_pb.Identity{Name: "signer", Credentials: []*iam_pb.Credential{{AccessKey: "access_key_1", SecretKey: "secret_key_1"}}}
	anonymous := &iam_pb.Identity{Name: s3_constants.AccountAnonymousId}
	for name, identities := range map[string][]*iam_pb.Identity{"anonymous identity": {signer, anonymous}, "no anonymous identity": {signer}} {
		t.Run(name, func(t *testing.T) {
			iam := &IdentityAccessManagement{policyEngine: NewBucketPolicyEngine()}
			require.NoError(t, iam.policyEngine.engine.SetBucketPolicy("vault", `{"Version":"2012-10-17","Statement":[
				{"Effect":"Allow","Principal":"*","Action":"s3:*","Resource":"arn:aws:s3:::vault/*"}]}`))
			require.NoError(t, iam.ReplaceS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: identities}))
			body := strings.Repeat(" ", iamRequestBodyLimit+1) + "<Tagging></Tagging>"
			r := httptest.NewRequest(http.MethodPut, "http://127.0.0.1:8333/vault/o?tagging", strings.NewReader(body))
			r = mux.SetURLVars(r, map[string]string{"bucket": "vault", "object": "o"})
			rec := httptest.NewRecorder()
			iam.Auth(func(http.ResponseWriter, *http.Request) { t.Error("the handler was called") }, s3_constants.ACTION_TAGGING)(rec, r)
			assert.Contains(t, rec.Body.String(), "EntityTooLarge")
		})
	}
}
