package s3api

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// vendingServer is an S3ApiServer whose catalog role trusts the vendor, with
// the identity of newSharedIdentityIAM (one identity, two keys).
func vendingServer(t *testing.T) *S3ApiServer {
	t.Helper()
	mgr := newTestIAMManager(t)
	require.NoError(t, mgr.CreateRole(context.Background(), "", "IcebergTableAccess", &integration.RoleDefinition{
		RoleName: "IcebergTableAccess",
		TrustPolicy: &policy.PolicyDocument{
			Version: "2012-10-17",
			Statement: []policy.Statement{{
				Effect:    "Allow",
				Principal: map[string]interface{}{"Federated": icebergVendedCredentialsProvider},
				Action:    []string{"sts:AssumeRoleWithCredentials"},
			}},
		},
	}))
	iam := newSharedIdentityIAM()
	iam.SetIAMIntegration(NewS3IAMIntegration(mgr, ""))
	iam.vendedRecordLive = func(context.Context, string) s3err.ErrorCode { return s3err.ErrNone }
	s3a := &S3ApiServer{iam: iam}
	s3a.SetIcebergCredentialRole("arn:aws:iam::role/IcebergTableAccess", 3600)
	return s3a
}

// forTable is ctx of a request for the table ns.t, whose credentials the tests
// of other rules vend.
func forTable(ctx context.Context) context.Context {
	return s3tables.WithVendedRecord(ctx, "warehouse", []string{"ns"}, "t", time.Now(), "")
}

// vend mints table credentials for principal as if its request had been
// signed with accessKey ("" for a request that recorded none); a non-empty
// secret marks the credential as a stored identity's, as a verifier would.
func vend(t *testing.T, s3a *S3ApiServer, principal, accessKey, secret string) *VendedCredentials {
	t.Helper()
	ctx := context.Background()
	if accessKey != "" {
		ctx = s3_constants.SetAccessKeyIdInContext(ctx, accessKey)
	}
	if secret != "" {
		ctx = s3_constants.SetStoredAccessKeyIdInContext(ctx, accessKey, secret)
	}
	creds, err := s3a.VendTableCredentials(forTable(ctx), principal, "warehouse", "ns/t", false, 0)
	require.NoError(t, err)
	require.NotNil(t, creds)
	return creds
}

// use validates a vended session the way a data-path request carrying it is
// validated.
func use(t *testing.T, s3a *S3ApiServer, creds *VendedCredentials) s3err.ErrorCode {
	t.Helper()
	r, err := newTestRequest("GET", "https://example.com/warehouse/ns/t/data/f.parquet", 0, nil)
	require.NoError(t, err)
	_, _, errCode := s3a.iam.validateSTSSessionToken(r, creds.SessionToken, creds.AccessKeyID)
	return errCode
}

func sessionInfo(t *testing.T, s3a *S3ApiServer, creds *VendedCredentials) *sts.SessionInfo {
	t.Helper()
	info, err := s3a.stsService().ValidateSessionToken(context.Background(), creds.SessionToken)
	require.NoError(t, err)
	return info
}

func TestVendedSessionEndsWithItsAccessKey(t *testing.T) {
	s3a := vendingServer(t)
	sessionA := vend(t, s3a, "shared-user", sharedKeyA, sharedSecretA)
	sessionB := vend(t, s3a, "shared-user", sharedKeyB, sharedSecretB)
	require.Equal(t, s3err.ErrNone, use(t, s3a, sessionA), "control: the session works while its key does")
	require.Equal(t, s3err.ErrNone, use(t, s3a, sessionB))

	identity := s3a.iam.nameToIdentity["shared-user"]
	identity.Credentials[0].Status = iamAccessKeyStatusInactive
	assert.Equal(t, s3err.ErrInvalidAccessKeyID, use(t, s3a, sessionA), "key A deactivated")
	assert.Equal(t, s3err.ErrNone, use(t, s3a, sessionB), "the session vended through key B keeps working")

	identity.Credentials[0].Status = iamAccessKeyStatusActive
	assert.Equal(t, s3err.ErrNone, use(t, s3a, sessionA), "key A reactivated")

	identity.Credentials[0].Expiration = time.Now().Add(-time.Minute).Unix()
	assert.Equal(t, s3err.ErrInvalidAccessKeyID, use(t, s3a, sessionA), "key A expired")
	identity.Credentials[0].Expiration = 0

	identity.Credentials = identity.Credentials[1:]
	assert.Equal(t, s3err.ErrInvalidAccessKeyID, use(t, s3a, sessionA), "key A deleted")
	assert.Equal(t, s3err.ErrNone, use(t, s3a, sessionB), "the session vended through key B keeps working")
}

func TestVendedSessionEndsWithItsIdentity(t *testing.T) {
	s3a := vendingServer(t)
	session := vend(t, s3a, "shared-user", sharedKeyA, sharedSecretA)
	require.Equal(t, s3err.ErrNone, use(t, s3a, session))

	s3a.iam.nameToIdentity["shared-user"].Disabled = true
	assert.Equal(t, s3err.ErrInvalidAccessKeyID, use(t, s3a, session), "identity disabled")
	s3a.iam.nameToIdentity["shared-user"].Disabled = false
	assert.Equal(t, s3err.ErrNone, use(t, s3a, session), "identity enabled again")

	delete(s3a.iam.nameToIdentity, "shared-user")
	assert.Equal(t, s3err.ErrInvalidAccessKeyID, use(t, s3a, session), "identity deleted")
}

// A caller that is not a stored identity (a caller signing with another STS
// session's key, an OIDC user, a request that recorded no key) still gets
// credentials, unbound as before: binding them would refuse every request
// made with them.
func TestVendedSessionIsBoundOnlyForAStoredIdentitysKey(t *testing.T) {
	s3a := vendingServer(t)
	control := sessionInfo(t, s3a, vend(t, s3a, "shared-user", sharedKeyA, sharedSecretA))
	assert.Equal(t, sharedKeyA, control.SourceAccessKeyId, "control")
	assert.Equal(t, sharedKeyA, control.BoundAccessKeyId, "control")

	for _, tc := range []struct{ principal, key, why string }{
		{"47ad4828c45b3f337bc3146081ba8f0f", "ASIATEMPORARYKEY0001", "an STS session's subject and temporary key"},
		{"shared-user", "ASIATEMPORARYKEY0001", "an STS session whose subject names a stored identity"},
		{"alice@example.com", "", "an OIDC user"},
		{"shared-user", "", "no recorded key"},
	} {
		session := vend(t, s3a, tc.principal, tc.key, "")
		info := sessionInfo(t, s3a, session)
		assert.Equal(t, tc.key, info.SourceAccessKeyId, tc.why)
		assert.Empty(t, info.BoundAccessKeyId, tc.why)
		assert.Equal(t, s3err.ErrNone, use(t, s3a, session), tc.why)
	}
}

// Tokens minted before the binding existed record the caller's key under the
// audit claim only. Validating them as bound would end live table credentials
// at upgrade — a chained STS caller's key can never resolve to a stored
// credential. They stay valid until expiry, as they always did.
func TestLegacyVendedSessionStaysUnbound(t *testing.T) {
	iam := newSharedIdentityIAM()
	iam.iamIntegration = &MockIAMIntegration{
		validateSessionFunc: func(ctx context.Context, token string) (*sts.SessionInfo, error) {
			return &sts.SessionInfo{
				SessionId:         "sid",
				AssumedRoleUser:   "arn:aws:sts::assumed-role/Reader/session",
				Principal:         "arn:aws:sts::assumed-role/Reader/session",
				IdentityProvider:  icebergVendedCredentialsProvider,
				ExternalUserId:    "someone-not-in-the-identity-table",
				SourceAccessKeyId: "ASIATEMPORARYKEY0001",
				Credentials:       &sts.Credentials{AccessKeyId: "ASIALEGACY", SecretAccessKey: "secret"},
				ExpiresAt:         time.Now().Add(time.Hour),
			}, nil
		},
	}
	r, err := newTestRequest("GET", "https://example.com/bucket/f.parquet", 0, nil)
	require.NoError(t, err)
	_, _, errCode := iam.validateSTSSessionToken(r, "token", "ASIALEGACY")
	assert.Equal(t, s3err.ErrNone, errCode)
}

// A key re-created under the same id with a different secret does not revive
// sessions bound to the deleted original: the fingerprint recorded at mint
// time no longer matches.
func TestRecreatedKeyDoesNotReviveVendedSession(t *testing.T) {
	s3a := vendingServer(t)
	session := vend(t, s3a, "shared-user", sharedKeyA, sharedSecretA)
	require.Equal(t, s3err.ErrNone, use(t, s3a, session))

	identity := s3a.iam.nameToIdentity["shared-user"]
	identity.Credentials[0] = &Credential{AccessKey: sharedKeyA, SecretKey: "recreated-secret"}
	assert.Equal(t, s3err.ErrInvalidAccessKeyID, use(t, s3a, session), "same id, different secret")

	identity.Credentials[0] = &Credential{AccessKey: sharedKeyA, SecretKey: sharedSecretA}
	assert.Equal(t, s3err.ErrNone, use(t, s3a, session), "the identical credential is indistinguishable")
}

// A session for a stored identity stays bound even when the key no longer
// resolves at vend time — revoked between the request's authentication and
// the vend, or held by a different identity now. The session dies on its
// first request instead of living unbound until it expires.
func TestVendedSessionStaysBoundWhenTheKeyIsGoneAtVend(t *testing.T) {
	s3a := vendingServer(t)

	identity := s3a.iam.nameToIdentity["shared-user"]
	identity.Credentials = identity.Credentials[1:] // sharedKeyA revoked mid-request
	session := vend(t, s3a, "shared-user", sharedKeyA, sharedSecretA)
	assert.Equal(t, sharedKeyA, sessionInfo(t, s3a, session).SourceAccessKeyId, "still bound")
	assert.Equal(t, s3err.ErrInvalidAccessKeyID, use(t, s3a, session), "the dead key's session is refused")
}

// A session of a role (web identity, AssumeRole) is not bound to a key unless
// the catalog vended it.
func TestOtherSessionsAreNotBoundToAKey(t *testing.T) {
	iam := newSharedIdentityIAM()
	iam.iamIntegration = &MockIAMIntegration{
		validateSessionFunc: func(ctx context.Context, token string) (*sts.SessionInfo, error) {
			return &sts.SessionInfo{
				SessionId:         "sid",
				AssumedRoleUser:   "arn:aws:sts::assumed-role/Reader/session",
				Principal:         "arn:aws:sts::assumed-role/Reader/session",
				IdentityProvider:  "oidc-provider",
				ExternalUserId:    "someone-not-in-the-identity-table",
				SourceAccessKeyId: "AKIAGONE",
				Credentials:       &sts.Credentials{AccessKeyId: "ASIAWEBID", SecretAccessKey: "secret"},
				ExpiresAt:         time.Now().Add(time.Hour),
			}, nil
		},
	}
	r, err := newTestRequest("GET", "https://example.com/bucket/f.parquet", 0, nil)
	require.NoError(t, err)
	_, _, errCode := iam.validateSTSSessionToken(r, "token", "ASIAWEBID")
	assert.Equal(t, s3err.ErrNone, errCode)
}

// The check on the request path is one read-locked map lookup and a scan of
// one identity's keys.
func BenchmarkSessionKeyLive(b *testing.B) {
	iam := newSharedIdentityIAM()
	for i := 0; i < 1000; i++ {
		name := fmt.Sprintf("user-%04d", i)
		iam.nameToIdentity[name] = &Identity{Name: name, Credentials: []*Credential{{AccessKey: name}}}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if iam.sessionKeyLive("shared-user", sharedKeyB, "") != s3err.ErrNone {
			b.Fatal("refused")
		}
	}
}

// A caller whose own credential expires (an STS session's key) gets a session
// that ends no later than that credential, or none when less than the
// shortest STS session remains.
func TestVendedSessionEndsWithTheCallersCredential(t *testing.T) {
	s3a := vendingServer(t)
	vendExpiring := func(remaining time.Duration) (*VendedCredentials, time.Time) {
		r := s3_constants.EnsureIdentityHolder(httptest.NewRequest(http.MethodGet, "/", nil))
		ctx := s3_constants.SetAccessKeyIdInContext(r.Context(), "ASIATEMPORARYKEY0001")
		expiresAt := time.Now().Add(remaining).Truncate(time.Second)
		s3_constants.RecordCredentialExpiration(ctx, expiresAt.Unix())
		creds, err := s3a.VendTableCredentials(forTable(ctx), "47ad4828c45b3f337bc3146081ba8f0f", "warehouse", "ns/t", false, 0)
		require.NoError(t, err)
		return creds, expiresAt
	}

	creds, expiresAt := vendExpiring(20 * time.Minute)
	require.NotNil(t, creds)
	assert.True(t, creds.Expiration.Equal(expiresAt), "session ends at %v, the caller's credential at %v", creds.Expiration, expiresAt)
	assert.Equal(t, s3err.ErrNone, use(t, s3a, creds))

	creds, expiresAt = vendExpiring(3 * time.Hour)
	require.NotNil(t, creds)
	assert.WithinDuration(t, time.Now().Add(time.Hour), creds.Expiration, 5*time.Second, "the configured duration applies when the caller outlives it")

	creds, _ = vendExpiring(10 * time.Minute)
	assert.Nil(t, creds, "less than the shortest STS session remains")
}

// A catalog token may be all that its client has, so it gets a session until the
// token ends, also when that is soon.
func TestVendedSessionEndsWithTheCatalogToken(t *testing.T) {
	s3a := vendingServer(t)
	now := time.Now()
	for name, tc := range map[string]struct{ token, key, want time.Duration }{
		"token ends soon":        {token: 5 * time.Minute, want: 5 * time.Minute},
		"token ends later":       {token: 3 * time.Hour, want: time.Hour},
		"credential ends first":  {token: 40 * time.Minute, key: 30 * time.Minute, want: 30 * time.Minute},
		"token before the other": {token: 5 * time.Minute, key: 30 * time.Minute, want: 5 * time.Minute},
	} {
		r := s3_constants.EnsureIdentityHolder(httptest.NewRequest(http.MethodGet, "/", nil))
		ctx := r.Context()
		s3_constants.RecordCatalogTokenExpiration(ctx, now.Add(tc.token).Unix())
		if tc.key > 0 {
			s3_constants.RecordCredentialExpiration(ctx, now.Add(tc.key).Unix())
		}
		creds, err := s3a.VendTableCredentials(forTable(ctx), "alice", "warehouse", "ns/t", false, 0)
		require.NoError(t, err, name)
		require.NotNil(t, creds, name)
		assert.WithinDuration(t, now.Add(tc.want), creds.Expiration, 5*time.Second, name)
		assert.Equal(t, s3err.ErrNone, use(t, s3a, creds), name)
	}
}

// A vend the caller shortened below 900 s needs only the catalog's floor of
// the caller's credential to remain.
func TestShortenedVendFitsTheCallersRemainingCredential(t *testing.T) {
	s3a := vendingServer(t)
	s3a.SetIcebergCredentialMinDuration(60)
	vendExpiring := func(remaining time.Duration, requestedSeconds int64) *VendedCredentials {
		r := s3_constants.EnsureIdentityHolder(httptest.NewRequest(http.MethodGet, "/", nil))
		ctx := s3_constants.SetAccessKeyIdInContext(r.Context(), "ASIATEMPORARYKEY0001")
		s3_constants.RecordCredentialExpiration(ctx, time.Now().Add(remaining).Unix())
		creds, err := s3a.VendTableCredentials(forTable(ctx), "47ad4828c45b3f337bc3146081ba8f0f", "warehouse", "ns/t", false, requestedSeconds)
		require.NoError(t, err)
		return creds
	}

	creds := vendExpiring(10*time.Minute, 120)
	require.NotNil(t, creds, "a 120 s session fits in the 10 minutes left")
	assert.WithinDuration(t, time.Now().Add(120*time.Second), creds.Expiration, 5*time.Second)
	assert.Equal(t, s3err.ErrNone, use(t, s3a, creds))

	creds = vendExpiring(90*time.Second, 120)
	require.NotNil(t, creds, "the floor of 60 s fits in the 90 s left")
	assert.WithinDuration(t, time.Now().Add(90*time.Second), creds.Expiration, 5*time.Second, "capped at the caller's credential")

	assert.Nil(t, vendExpiring(30*time.Second, 120), "less than the catalog's floor remains")
	assert.Nil(t, vendExpiring(10*time.Minute, 0), "a vend at the configured duration keeps the 900 s threshold")
}

// The catalog's role is trusted under the conditions of its trust policy, for
// the request that asks for the credentials.
func TestVendingFollowsTheConditionsOfTheTrustPolicy(t *testing.T) {
	s3a := vendingServer(t)
	manager := s3a.iam.iamIntegration.(*S3IAMIntegration).GetIAMManager()
	vendTo := func(address string) error {
		var err error
		r := httptest.NewRequest(http.MethodGet, "/v1/warehouse/namespaces/ns/tables/t", nil)
		r.RemoteAddr = address + ":1234"
		s3a.WithTrustConditions(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			_, err = s3a.VendTableCredentials(forTable(r.Context()), "caller", "warehouse", "ns/t", false, 0)
		})).ServeHTTP(httptest.NewRecorder(), r)
		return err
	}
	for _, tt := range []struct {
		operator, key, value string
		inside, outside      bool
	}{
		{"IpAddress", "aws:SourceIp", "192.0.2.0/24", true, false},
		{"IpAddressIfExists", "aws:SourceIp", "192.0.2.0/24", true, false},
		{"NumericLessThanEquals", "sts:DurationSeconds", "3600", true, true},
		{"NumericLessThanEquals", "sts:DurationSeconds", "900", false, false},
		{"StringLike", "sts:RoleSessionName", "*", true, true},
	} {
		require.NoError(t, manager.CreateRole(context.Background(), "", "IcebergTableAccess", &integration.RoleDefinition{
			RoleName: "IcebergTableAccess",
			TrustPolicy: &policy.PolicyDocument{
				Version: "2012-10-17",
				Statement: []policy.Statement{{
					Effect:    "Allow",
					Principal: map[string]interface{}{"Federated": icebergVendedCredentialsProvider},
					Action:    []string{"sts:AssumeRoleWithCredentials"},
					Condition: map[string]map[string]interface{}{tt.operator: {tt.key: tt.value}},
				}},
			},
		}))
		assert.Equal(t, tt.inside, vendTo("192.0.2.1") == nil, "%s %s %s, from inside", tt.operator, tt.key, tt.value)
		assert.Equal(t, tt.outside, vendTo("198.51.100.1") == nil, "%s %s %s, from outside", tt.operator, tt.key, tt.value)
	}
}

// A vended session is one of the role it was issued for, like those of AssumeRole: it ends
// when the role is deleted, and is not one of a role made later under the name.
func TestVendedSessionEndsWithItsRole(t *testing.T) {
	ctx := context.Background()
	s3a := vendingServer(t)
	mgr := s3a.iam.iamManager()
	role, err := mgr.GetRole(ctx, "IcebergTableAccess")
	require.NoError(t, err)
	require.NoError(t, mgr.CreatePolicy(ctx, "", "tables", &policy.PolicyDocument{
		Version:   "2012-10-17",
		Statement: []policy.Statement{{Effect: "Allow", Action: []string{"s3:*"}, Resource: []string{"arn:aws:s3:::warehouse/*"}}},
	}))
	role.AttachedPolicies = []string{"tables"}
	require.NoError(t, mgr.CreateRole(ctx, "", role.RoleName, role))

	session := vend(t, s3a, "shared-user", sharedKeyA, sharedSecretA)
	assert.Equal(t, role.RoleId, sessionInfo(t, s3a, session).RoleId)
	allowed := func(creds *VendedCredentials) bool {
		ok, _ := mgr.IsActionAllowed(ctx, &integration.ActionRequest{
			Principal:    sessionInfo(t, s3a, creds).Principal,
			Action:       "s3:GetObject",
			Resource:     "arn:aws:s3:::warehouse/ns/t/data/f.parquet",
			SessionToken: creds.SessionToken,
		})
		return ok
	}
	require.True(t, allowed(session))

	require.NoError(t, mgr.DeleteRole(ctx, role.RoleName))
	assert.False(t, allowed(session), "the role is deleted")

	role.RoleId = ""
	require.NoError(t, mgr.CreateRole(ctx, "", role.RoleName, role))
	assert.False(t, allowed(session), "the role is another one of the same name")
	assert.True(t, allowed(vend(t, s3a, "shared-user", sharedKeyA, sharedSecretA)))
}

func TestVendedSessionFollowsTheMaxSessionDurationOfTheRole(t *testing.T) {
	s3a := vendingServer(t)
	s3a.SetIcebergCredentialRole("arn:aws:iam::role/IcebergTableAccess", 7200)
	require.Equal(t, int64(7200), vendLifetime(t, s3a, 0), "the role has no limit")

	require.NoError(t, s3a.iam.iamManager().UpdateRole(context.Background(), "IcebergTableAccess", func(role *integration.RoleDefinition) (*integration.RoleDefinition, error) {
		role.MaxSessionDuration = 3600
		return role, nil
	}))
	assert.Equal(t, int64(3600), vendLifetime(t, s3a, 0), "configured")
	assert.Equal(t, int64(3600), vendLifetime(t, s3a, 5400), "requested")
	assert.Equal(t, int64(1200), vendLifetime(t, s3a, 1200), "shorter")

	// The trust policy sees what was asked for, as with AssumeRole.
	require.NoError(t, s3a.iam.iamManager().UpdateRole(context.Background(), "IcebergTableAccess", func(role *integration.RoleDefinition) (*integration.RoleDefinition, error) {
		role.TrustPolicy.Statement[0].Condition = map[string]map[string]interface{}{"NumericEquals": {"sts:DurationSeconds": "7200"}}
		return role, nil
	}))
	assert.Equal(t, int64(3600), vendLifetime(t, s3a, 0), "a condition on the duration")
	require.NoError(t, s3a.iam.iamManager().UpdateRole(context.Background(), "IcebergTableAccess", func(role *integration.RoleDefinition) (*integration.RoleDefinition, error) {
		role.TrustPolicy.Statement[0].Condition = nil
		return role, nil
	}))

	s3a.SetIcebergCredentialRole("arn:aws:iam::role/IcebergTableAccess", 0)
	s3a.stsService().Config.TokenDuration = sts.FlexibleDuration{Duration: 2 * time.Hour}
	assert.Equal(t, int64(3600), vendLifetime(t, s3a, 0), "default")
}
