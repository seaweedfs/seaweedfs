package s3api

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// A caller without a key has its client certificate, or is anonymous. Its sessions
// end with the identity that gave it access, as those of a key end with the key.
func TestVendedSessionEndsWithItsUnsignedIdentity(t *testing.T) {
	s3a := vendingServer(t)
	writer := &iam_pb.CertificateMatch{UriSan: "spiffe://example.org/writer"}
	other := &iam_pb.CertificateMatch{SubjectCn: "other"}
	load := func(identities ...*iam_pb.Identity) {
		t.Helper()
		identities = append(identities, sessionUserBoss())
		require.NoError(t, s3a.iam.ReplaceS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: identities}))
	}
	byCertificate := func(certificates ...*iam_pb.CertificateMatch) *iam_pb.Identity {
		return &iam_pb.Identity{Name: "writer", Certificates: certificates, Actions: []string{"Admin"}}
	}
	anonymous := func() *iam_pb.Identity { return &iam_pb.Identity{Name: "anonymous", Actions: []string{"Read"}} }
	load(byCertificate(other, writer), anonymous())

	vendFor := func(r *http.Request) *VendedCredentials {
		t.Helper()
		r = s3_constants.EnsureIdentityHolder(r)
		name, _, errCode := s3a.AuthenticateRequest(r)
		require.Equal(t, s3err.ErrNone, errCode)
		creds, err := s3a.VendTableCredentials(forTable(r.Context()), name, "warehouse", "ns/t", false, 0)
		require.NoError(t, err)
		require.NotNil(t, creds)
		require.Equal(t, s3err.ErrNone, use(t, s3a, creds))
		return creds
	}
	cert := clientCertificate("x", "spiffe://example.org/writer")
	cert.NotAfter = time.Now().Add(20 * time.Minute).Truncate(time.Second)
	withCertificate := vendFor(requestWithClientCertificate(cert, true))
	assert.True(t, withCertificate.Expiration.Equal(cert.NotAfter), "ends at %s, the certificate at %s", withCertificate.Expiration, cert.NotAfter)
	withoutIdentity := vendFor(httptest.NewRequest(http.MethodGet, "http://localhost:8333/", nil))

	renewed := sts.NewSTSSessionClaims("next", "issuer", time.Now().Add(time.Hour)).WithOriginOf(sessionInfo(t, s3a, withCertificate))
	assert.Equal(t, "writer", renewed.BoundIdentity)
	assert.NotEmpty(t, renewed.BoundCertificate)

	disabled := byCertificate(writer)
	disabled.Disabled = true
	disabledAnonymous := anonymous()
	disabledAnonymous.Disabled = true
	for _, tc := range []struct {
		name                       string
		identities                 []*iam_pb.Identity
		certificate, withoutAnyKey s3err.ErrorCode
	}{
		{"the other entry is gone", []*iam_pb.Identity{byCertificate(writer), anonymous()}, s3err.ErrNone, s3err.ErrNone},
		{"its entry is gone", []*iam_pb.Identity{byCertificate(other), anonymous()}, s3err.ErrInvalidAccessKeyID, s3err.ErrNone},
		{"disabled", []*iam_pb.Identity{disabled, disabledAnonymous}, s3err.ErrInvalidAccessKeyID, s3err.ErrInvalidAccessKeyID},
		{"enabled again", []*iam_pb.Identity{byCertificate(writer), anonymous()}, s3err.ErrNone, s3err.ErrNone},
		{"gone", nil, s3err.ErrInvalidAccessKeyID, s3err.ErrInvalidAccessKeyID},
	} {
		load(tc.identities...)
		assert.Equal(t, tc.certificate, use(t, s3a, withCertificate), "certificate identity: %s", tc.name)
		assert.Equal(t, tc.withoutAnyKey, use(t, s3a, withoutIdentity), "anonymous identity: %s", tc.name)
	}
}
