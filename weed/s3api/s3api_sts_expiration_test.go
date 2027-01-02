package s3api

import (
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/require"
)

// inOtherZone runs the test as on a server whose time zone is not UTC.
func inOtherZone(t *testing.T) {
	saved := time.Local
	t.Cleanup(func() { time.Local = saved })
	time.Local = time.FixedZone("UTC+05:30", 5*3600+30*60)
}

func requireUTC(t *testing.T, expiration string) {
	t.Helper()
	at, err := time.Parse("2006-01-02T15:04:05Z", expiration)
	require.NoError(t, err)
	require.True(t, at.After(time.Now()) && at.Before(time.Now().Add(13*time.Hour)), expiration)
}

func TestSTSExpirationIsUTC(t *testing.T) {
	inOtherZone(t)
	const accessKey, secretKey = "AKIAEXPIRATION000001", "expiration-secret-key"
	manager := newTestSTSIntegrationManager(t)
	manager.SetUserStore(&mockUserStore{})
	iam := &IdentityAccessManagement{iamIntegration: NewS3IAMIntegration(manager, "")}
	require.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{{
		Name:        "test",
		Credentials: []*iam_pb.Credential{{AccessKey: accessKey, SecretKey: secretKey}},
		Actions:     []string{"Admin"},
	}}}))
	handlers := NewSTSHandlers(manager.GetSTSService(), iam)

	for _, form := range []url.Values{
		{"Action": {"AssumeRole"}, "RoleSessionName": {"session"}},
		{"Action": {"GetFederationToken"}, "Name": {"federated"}},
	} {
		form.Set("Version", "2011-06-15")
		body := form.Encode()
		req, err := newTestRequest(http.MethodPost, "http://sts.seaweedfs.test/", int64(len(body)), strings.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		require.NoError(t, signRequestV4(req, accessKey, secretKey))
		rec := httptest.NewRecorder()
		handlers.HandleSTSRequest(rec, req)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var resp struct {
			AssumeRole STSCredentials `xml:"AssumeRoleResult>Credentials"`
			Federation STSCredentials `xml:"GetFederationTokenResult>Credentials"`
		}
		require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), &resp))
		requireUTC(t, resp.AssumeRole.Expiration+resp.Federation.Expiration)
	}
}
