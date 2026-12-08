package s3vectors

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

func TestIndexAndBucketReportEnhancedMode(t *testing.T) {
	_, c := newTagClient(t)
	c.setup("vec-bucket", "idx")

	code, body := c.op("", "GetIndex", &GetIndexRequest{VectorBucketName: "vec-bucket", IndexName: "idx"})
	mustStatus(t, "get index", code, body, http.StatusOK)
	var index GetIndexResponse
	if err := json.Unmarshal([]byte(body), &index); err != nil || index.Index == nil {
		t.Fatalf("decode GetIndex %q: %v", body, err)
	}
	if index.Index.IndexMode != "ENHANCED" {
		t.Fatalf("indexMode = %q, want ENHANCED", index.Index.IndexMode)
	}

	code, body = c.op("", "GetVectorBucket", &GetVectorBucketRequest{VectorBucketName: "vec-bucket"})
	mustStatus(t, "get bucket", code, body, http.StatusOK)
	var bucket GetVectorBucketResponse
	if err := json.Unmarshal([]byte(body), &bucket); err != nil || bucket.VectorBucket == nil {
		t.Fatalf("decode GetVectorBucket %q: %v", body, err)
	}
	if bucket.VectorBucket.DefaultIndexMode != "ENHANCED" {
		t.Fatalf("defaultIndexMode = %q, want ENHANCED", bucket.VectorBucket.DefaultIndexMode)
	}

	code, body = c.op("", "ListVectorBuckets", &ListVectorBucketsRequest{})
	mustStatus(t, "list buckets", code, body, http.StatusOK)
	if strings.Contains(body, "defaultIndexMode") {
		t.Fatalf("ListVectorBuckets summaries carry defaultIndexMode, which AWS's do not: %s", body)
	}
}

func TestUpdateIndexModeAcceptsOnlyEnhanced(t *testing.T) {
	s, c := newTagClient(t)
	c.setup("vec-bucket", "idx")

	code, body := c.op("", "UpdateIndexMode", &UpdateIndexModeRequest{VectorBucketName: "vec-bucket", IndexName: "idx", IndexMode: "ENHANCED"})
	mustStatus(t, "ENHANCED by name", code, body, http.StatusOK)
	mustEmpty(t, "UpdateIndexMode", body)
	code, body = c.op("", "UpdateIndexMode", &UpdateIndexModeRequest{IndexArn: s.indexArn("vec-bucket", "idx"), IndexMode: "ENHANCED"})
	mustStatus(t, "ENHANCED by ARN", code, body, http.StatusOK)
	mustEmpty(t, "UpdateIndexMode", body)

	for _, mode := range []string{"CLASSIC", "", "enhanced"} {
		code, body = c.op("", "UpdateIndexMode", &UpdateIndexModeRequest{VectorBucketName: "vec-bucket", IndexName: "idx", IndexMode: mode})
		mustStatus(t, "mode "+mode, code, body, http.StatusBadRequest)
	}
	code, body = c.op("", "UpdateIndexMode", &UpdateIndexModeRequest{VectorBucketName: "vec-bucket", IndexName: "missing", IndexMode: "ENHANCED"})
	mustStatus(t, "missing index", code, body, http.StatusNotFound)
	code, body = c.op("stranger", "UpdateIndexMode", &UpdateIndexModeRequest{VectorBucketName: "vec-bucket", IndexName: "idx", IndexMode: "ENHANCED"})
	mustStatus(t, "stranger", code, body, http.StatusForbidden)
}

func TestPutVectorBucketDefaultIndexModeAcceptsOnlyEnhanced(t *testing.T) {
	s, c := newTagClient(t)
	c.setup("vec-bucket")

	code, body := c.op("", "PutVectorBucketDefaultIndexMode", &PutVectorBucketDefaultIndexModeRequest{VectorBucketName: "vec-bucket", DefaultIndexMode: "ENHANCED"})
	mustStatus(t, "ENHANCED by name", code, body, http.StatusOK)
	mustEmpty(t, "PutVectorBucketDefaultIndexMode", body)
	code, body = c.op("", "PutVectorBucketDefaultIndexMode", &PutVectorBucketDefaultIndexModeRequest{VectorBucketArn: s.vectorBucketArn("vec-bucket"), DefaultIndexMode: "ENHANCED"})
	mustStatus(t, "ENHANCED by ARN", code, body, http.StatusOK)
	mustEmpty(t, "PutVectorBucketDefaultIndexMode", body)

	for _, mode := range []string{"CLASSIC", ""} {
		code, body = c.op("", "PutVectorBucketDefaultIndexMode", &PutVectorBucketDefaultIndexModeRequest{VectorBucketName: "vec-bucket", DefaultIndexMode: mode})
		mustStatus(t, "mode "+mode, code, body, http.StatusBadRequest)
	}
	code, body = c.op("", "PutVectorBucketDefaultIndexMode", &PutVectorBucketDefaultIndexModeRequest{VectorBucketName: "missing-bucket", DefaultIndexMode: "ENHANCED"})
	mustStatus(t, "missing bucket", code, body, http.StatusNotFound)
	code, body = c.op("stranger", "PutVectorBucketDefaultIndexMode", &PutVectorBucketDefaultIndexModeRequest{VectorBucketName: "vec-bucket", DefaultIndexMode: "ENHANCED"})
	mustStatus(t, "stranger", code, body, http.StatusForbidden)
}

// mustEmpty checks a success response AWS specifies with no body.
func mustEmpty(t *testing.T, what, body string) {
	t.Helper()
	if body != "" {
		t.Fatalf("%s body = %q, want none", what, body)
	}
}
