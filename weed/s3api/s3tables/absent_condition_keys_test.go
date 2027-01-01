package s3tables

import (
	"fmt"
	"testing"
)

// A condition key that the request has no value for is absent, as in bucket policies. It
// is not an empty string.
func TestConditionOnKeyWithoutValue(t *testing.T) {
	const bucket = "arn:aws:s3tables:us-east-1:000000000000:bucket/b"
	without := &PolicyContext{}
	with := &PolicyContext{Namespace: "x", TableName: "x", TableBucketName: "x", SSEAlgorithm: "x", KMSKeyArn: "x", StorageClass: "x"}
	for _, key := range []string{"s3tables:namespace", "s3tables:tableName", "s3tables:tableBucketName",
		"s3tables:SSEAlgorithm", "s3tables:KMSKeyArn", "s3tables:StorageClass", "S3Tables:Namespace"} {
		for _, tc := range []struct {
			operator, value string
			absent, present bool // whether the condition holds without and with a value
		}{
			{"Null", "true", true, false},
			{"Null", "false", false, true},
			{"StringEquals", "x", false, true},
			{"StringEquals", "", false, false},
			{"StringNotEquals", "x", true, false},
			{"StringNotEquals", "", true, true},
			{"StringLike", "*", false, true},
			{"StringNotLike", "*", true, false},
			{"ForAllValues:StringEquals", "x", true, true},
			{"ForAnyValue:StringNotEquals", "y", false, true},
			{"StringEqualsIfExists", "x", true, true},
			{"StringEqualsIfExists", "y", true, false},
			{"StringNotEqualsIfExists", "x", true, false},
			{"ForAnyValue:StringEqualsIfExists", "y", true, false},
		} {
			policy := func(effect string) string {
				return fmt.Sprintf(`{"Statement":[{"Effect":%q,"Principal":"*","Action":"s3tables:*","Resource":"*","Condition":{%q:{%q:%q}}}]}`,
					effect, tc.operator, key, tc.value)
			}
			for ctx, holds := range map[*PolicyContext]bool{without: tc.absent, with: tc.present} {
				if got := CheckPermissionWithContext("GetTableBucket", "reader", "owner", policy("Allow"), bucket, ctx); got != holds {
					t.Errorf("%s with %+v: got %v, want %v", policy("Allow"), *ctx, got, holds)
				}
				if got := CheckPermissionWithContext("GetTableBucket", "owner", "owner", policy("Deny"), bucket, ctx); got == holds {
					t.Errorf("%s with %+v: got %v, want %v", policy("Deny"), *ctx, got, !holds)
				}
			}
		}
	}

	// A tag can have an empty value, which is not the same as no tag.
	policy := `{"Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:*","Resource":"*","Condition":{"Null":{"aws:ResourceTag/env":"false"}}}]}`
	if !CheckPermissionWithContext("GetTableBucket", "reader", "owner", policy, bucket, &PolicyContext{ResourceTags: map[string]string{"env": ""}}) {
		t.Error("a tag with an empty value is taken as absent")
	}
}
