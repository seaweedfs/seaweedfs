package s3api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
)

// In the policy of a bucket, its name and name/* are short for the ARNs, and are stored as such.
func TestPutBucketPolicyShortNames(t *testing.T) {
	const bucket = "short-names"
	evaluate := func(stored, resource string) policy_engine.PolicyEvaluationResult {
		engine := policy_engine.NewPolicyEngine()
		require.NoError(t, engine.SetBucketPolicy(bucket, stored))
		return engine.EvaluatePolicy(bucket, &policy_engine.PolicyEvaluationArgs{Action: "s3:GetObject", Resource: "arn:aws:s3:::" + resource, Principal: "*"})
	}
	for _, tt := range []struct {
		resource string // empty if the policy is refused
		given    string
	}{
		{`"arn:aws:s3:::short-names"`, `"short-names"`},
		{`"arn:aws:s3:::short-names/*"`, `"short-names/*"`},
		{`["arn:aws:s3:::short-names","arn:aws:s3:::short-names/*","arn:aws:s3:::short-names/a"]`, `["short-names","short-names/*","arn:aws:s3:::short-names/a"]`},
		{``, `"short-names/a/*"`},
		{``, `"short-name*"`},
		{``, `"/short-names/*"`},
		{``, `"other/*"`},
		{``, `["short-names","other"]`},
	} {
		for effect, verdict := range map[string]policy_engine.PolicyEvaluationResult{"Allow": policy_engine.PolicyResultAllow, "Deny": policy_engine.PolicyResultDeny} {
			for _, element := range []string{"Resource", "NotResource"} {
				policy := func(resource string) string {
					return fmt.Sprintf(`{"Version":"2012-10-17","Statement":[{"Effect":%q,"Principal":"*","Action":"s3:GetObject",%q:%s}]}`, effect, element, resource)
				}
				filerImpl := &ambiguousPutFiler{entries: map[string]*filer_pb.Entry{"/buckets/" + bucket: {Name: bucket, IsDirectory: true}}}
				s3a := newPutTestServer(t, startFakeFiler(t, filerImpl))
				r := mux.SetURLVars(httptest.NewRequest(http.MethodPut, "/"+bucket+"?policy", strings.NewReader(policy(tt.given))), map[string]string{"bucket": bucket})
				rr := httptest.NewRecorder()
				s3a.PutBucketPolicyHandler(rr, r)
				stored := string(filerImpl.entries["/buckets/"+bucket].Extended[BUCKET_POLICY_METADATA_KEY])
				if tt.resource == "" {
					require.Equal(t, http.StatusBadRequest, rr.Code, policy(tt.given))
					require.Contains(t, rr.Body.String(), "must be an ARN", policy(tt.given))
					require.Empty(t, stored)
					continue
				}
				require.Equal(t, http.StatusNoContent, rr.Code, rr.Body.String())
				require.JSONEq(t, policy(tt.resource), stored)
				if element == "Resource" && strings.Contains(tt.resource, "/*") {
					require.Equal(t, verdict, evaluate(stored, bucket+"/a"), stored)
				}
			}
		}
	}
}
