package s3vectors

import (
	"encoding/json"
	"net/http"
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
}
