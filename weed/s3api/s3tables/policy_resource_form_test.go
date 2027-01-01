package s3tables

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
)

// A Deny that is stored with a resource that is no ARN applies to what it names, and an
// Allow does not apply.
func TestStoredResourceWithoutARN(t *testing.T) {
	const arn = "arn:aws:s3tables:us-east-1:000000000000:bucket/"
	for _, resource := range []string{"bucket/b/table/t", "b/table/*", "arn:aws:s3tables::bucket/b/table/t", "arn:aws-cn:s3tables:us-east-1:1:bucket/b/table/t"} {
		deny := fmt.Sprintf(`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3tables:GetTable","Resource":%q}]}`, resource)
		assert.True(t, matchesDenyStatement("GetTable", "a", deny, arn+"b/table/t", nil), resource)
		assert.False(t, matchesDenyStatement("GetTable", "a", deny, arn+"c/table/t", nil), resource)
		assert.ErrorContains(t, validatePolicyDocument(deny), "must be an ARN", resource)

		allow := fmt.Sprintf(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:GetTable","Resource":%q}]}`, resource)
		assert.False(t, CheckPermissionWithContext("GetTable", "a", "owner", allow, arn+"b/table/t", nil), resource)
		assert.ErrorContains(t, validatePolicyDocument(allow), "must be an ARN", resource)
	}
}
