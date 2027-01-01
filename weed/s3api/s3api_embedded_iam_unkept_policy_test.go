package s3api

import (
	"net/url"
	"testing"

	"github.com/aws/aws-sdk-go/service/iam"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// actionsOnlyStore keeps no inline policy documents, as the gRPC store does.
type actionsOnlyStore struct{ credential.CredentialStore }

// Where no document is kept, what a policy grants is the identity's actions, and
// those hold no conditions and no denials.
func TestInlinePolicyConditionIsNotDropped(t *testing.T) {
	store := &memory.MemoryStore{}
	require.NoError(t, store.Initialize(nil, ""))
	const plain = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::bkt/*"}]}`
	const conditional = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::bkt/*",` +
		`"Condition":{"IpAddress":{"aws:SourceIp":"10.0.0.0/8"}}}]}`
	const denial = `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3vectors:DeleteIndex","Resource":"*"}]}`

	for name, wrapped := range map[string]credential.CredentialStore{
		"store":       actionsOnlyStore{store},
		"propagating": credential.NewPropagatingCredentialStore(actionsOnlyStore{store}, nil, nil),
	} {
		t.Run(name, func(t *testing.T) {
			e := &EmbeddedIamApi{credentialManager: &credential.CredentialManager{Store: wrapped}}
			s3cfg := &iam_pb.S3ApiConfiguration{
				Identities: []*iam_pb.Identity{{Name: "alice"}},
				Groups:     []*iam_pb.Group{{Name: "readers"}},
			}
			values := func(document string) url.Values {
				return url.Values{"UserName": {"alice"}, "GroupName": {"readers"}, "PolicyName": {"p"}, "PolicyDocument": {document}}
			}

			for _, document := range []string{conditional, denial} {
				_, iamErr := e.PutUserPolicy(s3cfg, values(document), func() error { return nil })
				require.NotNil(t, iamErr, document)
				assert.Equal(t, iam.ErrCodeInvalidInputException, iamErr.Code)
				assert.Empty(t, s3cfg.Identities[0].Actions)

				_, iamErr = e.PutGroupPolicy(s3cfg, values(document))
				require.NotNil(t, iamErr, document)
				assert.Equal(t, iam.ErrCodeInvalidInputException, iamErr.Code)
			}

			// the actions say all of a policy without either
			_, iamErr := e.PutUserPolicy(s3cfg, values(plain), func() error { return nil })
			require.Nil(t, iamErr)
			assert.Equal(t, []string{"Read:bkt"}, s3cfg.Identities[0].Actions)

			// no actions stand in for a policy of a group
			_, iamErr = e.PutGroupPolicy(s3cfg, values(plain))
			require.NotNil(t, iamErr)
			assert.Equal(t, iam.ErrCodeInvalidInputException, iamErr.Code)
		})
	}
}
