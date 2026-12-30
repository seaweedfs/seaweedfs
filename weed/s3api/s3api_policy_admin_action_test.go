package s3api

import (
	"context"
	"net/url"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func everyBucketPolicy(resource, cidr string) string {
	condition := ""
	if cidr != "" {
		condition = `,"Condition":{"IpAddress":{"aws:SourceIp":"` + cidr + `"}}`
	}
	return `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"` + resource + `"` + condition + `}]}`
}

// `weed iam` stored the Admin action for managed and group policies too.
func TestAuthorizeIamActionReadsManagedPolicies(t *testing.T) {
	ctx := context.Background()
	s3AndIam := strings.ReplaceAll(everyBucketPolicy("arn:aws:s3:::*", ""), `"Resource"`, `"Sid":"s3","Resource"`)
	s3AndIam = strings.Replace(s3AndIam, `"Statement":[`, `"Statement":[{"Effect":"Allow","Action":"iam:*","Resource":"*"},`, 1)
	for _, tt := range []struct {
		name, document string
		want           s3err.ErrorCode
	}{
		{"s3 on any bucket", everyBucketPolicy("arn:aws:s3:::*", ""), s3err.ErrAccessDenied},
		{"s3 and iam", s3AndIam, s3err.ErrNone},
		{"s3 on any resource, which it made no action of", everyBucketPolicy("*", ""), s3err.ErrNone},
		{"narrower policy", strings.ReplaceAll(everyBucketPolicy("arn:aws:s3:::*", ""), "s3:*", "s3:GetObject"), s3err.ErrNone},
	} {
		for _, via := range []string{"user", "group", "group inline"} {
			t.Run(tt.name+" via "+via, func(t *testing.T) {
				iam := newTestS3ApiServerWithMemoryIAM(t, []*iam_pb.Identity{{Name: "dev"}, {Name: "victim"}}).iam
				cm := iam.credentialManager
				doc, err := policy_engine.ParsePolicy(tt.document)
				require.NoError(t, err)
				require.NoError(t, cm.PutPolicy(ctx, "p", *doc))
				user, err := cm.GetUser(ctx, "dev")
				require.NoError(t, err)
				user.Actions = []string{"Admin"}
				group := &iam_pb.Group{Name: "devs", Members: []string{"dev"}}
				switch via {
				case "user":
					user.PolicyNames = []string{"p"}
				case "group":
					group.PolicyNames = []string{"p"}
				}
				require.NoError(t, cm.UpdateUser(ctx, "dev", user))
				require.NoError(t, cm.CreateGroup(ctx, group))
				if via == "group inline" {
					_, iamErr := NewEmbeddedIamApi(cm, iam, false).ExecuteAction(ctx, url.Values{
						"Action": {"PutGroupPolicy"}, "GroupName": {"devs"}, "PolicyName": {"p"}, "PolicyDocument": {tt.document},
					}, false, "")
					require.Nil(t, iamErr)
				}
				require.NoError(t, iam.LoadS3ApiConfigurationFromCredentialManager())

				dev := iam.lookupByIdentityName("dev")
				require.NotNil(t, dev)
				for _, action := range []string{"CreateUser", "CreateAccessKey"} {
					assert.Equal(t, tt.want, iam.AuthorizeIamAction(iamPostRequest(""), dev, action, "victim"), action)
				}
				assert.Equal(t, s3err.ErrNone, iam.VerifyActionPermission(putObjectRequest(), dev, s3_constants.ACTION_WRITE, "mybucket", "file.txt"), "s3")
			})
		}
	}
}
