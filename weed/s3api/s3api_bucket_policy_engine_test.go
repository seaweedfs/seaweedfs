package s3api

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func uploadPartRequest() *http.Request {
	r := httptest.NewRequest(http.MethodPut, "/b/o?partNumber=1&uploadId=u", nil)
	r.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=key/20260101/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=0")
	r.Header.Set("User-Agent", "aws-sdk-go-v2/1.36.3")
	r.Header.Set("X-Amz-Content-Sha256", "UNSIGNED-PAYLOAD")
	r.Header.Set("X-Amz-Date", "20260101T000000Z")
	return r
}

// The upload is looked up for a condition on its settings, which a bucket
// without a policy does not have.
func TestEvaluatePolicyOfABucketWithoutOneLooksUpNothing(t *testing.T) {
	bpe := NewBucketPolicyEngine()
	bpe.UploadConditions = func(bucket, object, uploadID string) map[string][]string {
		t.Errorf("looked up the upload %s of %s/%s", uploadID, bucket, object)
		return nil
	}
	for _, principal := range []string{"*", "arn:aws:iam::000000000000:user/u"} {
		if allowed, evaluated, err := bpe.EvaluatePolicy("b", "o", string(s3_constants.ACTION_WRITE), principal, uploadPartRequest(), nil, nil); allowed || evaluated || err != nil {
			t.Errorf("EvaluatePolicy for %s = %t, %t, %v, want no evaluation", principal, allowed, evaluated, err)
		}
	}
}

// A Deny that names the account is for everyone in it, by its id and by the ARN of its
// root. An Allow for the account leaves it to the policies of the callers who has access.
func TestPolicyThatNamesTheAccount(t *testing.T) {
	const id = "111122223333"   // of GetCallerIdentity
	callers := map[string]bool{ // whether they are in the account
		"arn:aws:iam::" + defaultAccountID + ":user/u":                   true,
		"arn:aws:iam::" + id + ":user/u":                                 true,
		"arn:aws:sts::" + defaultAccountID + ":assumed-role/app/session": true,
		"arn:aws:sts::assumed-role/app/session":                          true,  // of a federated user
		"*":                                                              false, // anonymous
	}
	for name, ours := range map[string]bool{defaultAccountID: true, id: true, "999999999999": false} {
		for _, name := range []string{name, "arn:aws:iam::" + name + ":root"} {
			for _, effect := range []string{"Deny", "Allow"} {
				bpe := NewBucketPolicyEngine()
				bpe.AccountID = func() string { return id }
				require.NoError(t, bpe.engine.SetBucketPolicy("b", `{"Version":"2012-10-17","Statement":[{"Effect":"`+effect+`","Principal":{"AWS":["arn:aws:iam::999999999999:user/x","`+name+`"]},"Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"}]}`))
				for caller, member := range callers {
					allowed, evaluated, err := bpe.EvaluatePolicy("b", "o", string(s3_constants.ACTION_READ), caller, httptest.NewRequest(http.MethodGet, "/b/o", nil), nil, nil)
					require.NoError(t, err)
					assert.False(t, allowed, "%s for %s allows %s", effect, name, caller)
					assert.Equal(t, effect == "Deny" && ours && member, evaluated, "%s for %s applies to %s", effect, name, caller)
				}
			}
		}
	}
}

func BenchmarkEvaluatePolicyOfABucketWithoutOne(b *testing.B) {
	bpe, r := NewBucketPolicyEngine(), uploadPartRequest()
	b.ReportAllocs()
	for b.Loop() {
		bpe.EvaluatePolicy("b", "o", string(s3_constants.ACTION_WRITE), "arn:aws:iam::000000000000:user/u", r, nil, nil)
	}
}
