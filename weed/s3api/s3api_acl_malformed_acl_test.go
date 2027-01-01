package s3api

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/require"
)

// TestInvalidGrantPermissionIsMalformedACL: an ACL whose grantees are all valid
// but whose grant permission is omitted or unknown is rejected with S3's
// MalformedACLError, the error S3 returns for an AccessControlPolicy that does
// not validate against its schema.
func TestInvalidGrantPermissionIsMalformedACL(t *testing.T) {
	for granteeName, grantee := range validGrantees() {
		for _, permission := range invalidGrantPermissions {
			t.Run(granteeName+"/"+describePermission(permission), func(t *testing.T) {
				result, code := ValidateAndTransferGrants(grantPermissionAccounts{}, []*s3.Grant{
					{Grantee: grantee(), Permission: permission},
				})
				require.Equal(t, s3err.ErrMalformedACL, code)
				require.Nil(t, result)
			})
		}
	}
}

// TestExtractAclBodyWithInvalidPermissionIsMalformedACL is the request-level
// form: PutObjectAcl and PutBucketAcl answer such a body with MalformedACLError.
func TestExtractAclBodyWithInvalidPermissionIsMalformedACL(t *testing.T) {
	bodies := map[string]string{
		"omitted Permission element": aclRequestBody(""),
		"empty Permission element":   aclRequestBody("<Permission></Permission>"),
		"lowercase value":            aclRequestBody("<Permission>read</Permission>"),
		"unknown value":              aclRequestBody("<Permission>READ_WRITE</Permission>"),
		"valid then unknown":         aclRequestBody("<Permission>READ</Permission>", "<Permission>ALL</Permission>"),
	}
	for name, body := range bodies {
		t.Run(name, func(t *testing.T) {
			grants, code := extractAclFromBody(body)
			require.Equal(t, s3err.ErrMalformedACL, code)
			require.Nil(t, grants)
		})
	}
}

func TestAclHasAtMost100Grants(t *testing.T) {
	headers := func(read, write int) ([]*s3.Grant, s3err.ErrorCode) {
		r := httptest.NewRequest(http.MethodPut, "/bucket", http.NoBody)
		r.Header.Set(s3_constants.AmzAclRead, strings.Join(slices.Repeat([]string{`id="alice"`}, read), ","))
		r.Header.Set(s3_constants.AmzAclWrite, strings.Join(slices.Repeat([]string{`id="alice"`}, write), ","))
		_, grants, code := ParseAndValidateAclHeaders(r, grantPermissionAccounts{}, "", "owner-id", "owner-id", false)
		return grants, code
	}
	for name, grant := range map[string]func(n int) ([]*s3.Grant, s3err.ErrorCode){
		"body": func(n int) ([]*s3.Grant, s3err.ErrorCode) {
			return extractAclFromBody(aclRequestBody(slices.Repeat([]string{"<Permission>READ</Permission>"}, n)...))
		},
		"one header":  func(n int) ([]*s3.Grant, s3err.ErrorCode) { return headers(n, 0) },
		"two headers": func(n int) ([]*s3.Grant, s3err.ErrorCode) { return headers(n-1, 1) },
	} {
		t.Run(name, func(t *testing.T) {
			grants, code := grant(maxAclGrants)
			require.Equal(t, s3err.ErrNone, code)
			require.Len(t, grants, maxAclGrants)
			_, code = grant(maxAclGrants + 1)
			require.Equal(t, s3err.ErrMalformedACL, code)
		})
	}
}

func TestAclBodyKeepsOnlyTheValidatedFields(t *testing.T) {
	withFields := func(length int) string {
		long := strings.Repeat("&gt;", length)
		return strings.Replace(aclRequestBody("<Permission>READ</Permission>"), "</Grantee>",
			"<DisplayName>"+long+"</DisplayName><EmailAddress>"+long+"</EmailAddress><URI>"+long+"</URI></Grantee>", 1)
	}
	grants, code := extractAclFromBody(withFields(1000))
	require.Equal(t, s3err.ErrNone, code)
	require.Equal(t, []*s3.Grant{{
		Grantee:    &s3.Grantee{Type: &s3_constants.GrantTypeCanonicalUser, ID: aws.String("alice")},
		Permission: &s3_constants.PermissionRead,
	}}, grants)

	_, code = extractAclFromBody(withFields(maxAclBodyBytes))
	require.Equal(t, s3err.ErrEntityTooLarge, code)
}
