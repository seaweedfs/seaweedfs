package s3api

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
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

func BenchmarkEvaluatePolicyOfABucketWithoutOne(b *testing.B) {
	bpe, r := NewBucketPolicyEngine(), uploadPartRequest()
	b.ReportAllocs()
	for b.Loop() {
		bpe.EvaluatePolicy("b", "o", string(s3_constants.ACTION_WRITE), "arn:aws:iam::000000000000:user/u", r, nil, nil)
	}
}
