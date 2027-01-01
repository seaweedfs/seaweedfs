package s3vectors

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestVectorPolicyResourceWithoutARN(t *testing.T) {
	for _, resource := range []string{"bucket/b", "b/index/*", "arn:aws:s3vectors::bucket/b"} {
		for _, effect := range []string{"Allow", "Deny"} {
			policy := fmt.Sprintf(`{"Version":"2012-10-17","Statement":[{"Effect":%q,"Principal":"*","Action":"s3vectors:GetIndex","Resource":%q}]}`, effect, resource)
			assert.ErrorContains(t, validateVectorPolicy(policy), "must be an ARN", policy)
		}
	}
}
