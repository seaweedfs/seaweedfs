package s3vectors

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

func TestVectorPolicyVariables(t *testing.T) {
	const allow = `{"Effect":"Allow","Principal":"*","Action":"s3vectors:Get${aws:username}","Resource":"*"}`
	policy := `{"Version":"2012-10-17","Statement":[` + allow + `,{"Effect":"Deny","Principal":"*","Action":"s3vectors*","Resource":"*"}]}`
	assert.ErrorContains(t, validateVectorPolicy(policy), "${aws:username}")
	assert.ErrorContains(t, validateVectorPolicy(`{"Version":"2012-10-17","Statement":[`+allow+`]}`), "${aws:username}")

	// A stored one is still known as a policy for vectors by the action with the variable.
	assert.Equal(t, policy, vectorPolicyFromExt(map[string][]byte{s3tables.ExtendedKeyPolicy: []byte(policy)}))
}
