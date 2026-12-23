package s3api

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ValidateS3Credential takes the exact secret of an enabled, unexpired key and
// nothing else.
func TestValidateS3Credential(t *testing.T) {
	const accessKey, secretKey = "AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
	server := func(mutate func(*Identity, *Credential)) *S3ApiServer {
		cred := &Credential{AccessKey: accessKey, SecretKey: secretKey}
		identity := &Identity{Name: "alice", Credentials: []*Credential{cred}}
		if mutate != nil {
			mutate(identity, cred)
		}
		return &S3ApiServer{iam: &IdentityAccessManagement{accessKeyIdent: map[string]*Identity{accessKey: identity}}}
	}

	name, identity, err := server(nil).ValidateS3Credential(accessKey, secretKey)
	require.NoError(t, err)
	assert.Equal(t, "alice", name)
	assert.NotNil(t, identity)

	refused := map[string]struct {
		mutate            func(*Identity, *Credential)
		accessKey, secret string
	}{
		"another key":          {nil, "AKIAOTHER", secretKey},
		"another secret":       {nil, accessKey, "x" + secretKey[1:]},
		"last byte differs":    {nil, accessKey, secretKey[:len(secretKey)-1] + "x"},
		"prefix of the secret": {nil, accessKey, secretKey[:len(secretKey)-1]},
		"secret with a suffix": {nil, accessKey, secretKey + "x"},
		"empty secret":         {nil, accessKey, ""},
		"disabled identity":    {func(i *Identity, _ *Credential) { i.Disabled = true }, accessKey, secretKey},
		"expired credential":   {func(_ *Identity, c *Credential) { c.Expiration = time.Now().Add(-time.Hour).Unix() }, accessKey, secretKey},
		"inactive credential":  {func(_ *Identity, c *Credential) { c.Status = "Inactive" }, accessKey, secretKey},
	}
	for name, tc := range refused {
		t.Run(name, func(t *testing.T) {
			_, _, err := server(tc.mutate).ValidateS3Credential(tc.accessKey, tc.secret)
			assert.Error(t, err)
		})
	}
}
