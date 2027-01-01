package s3api

import (
	"context"
	"encoding/base64"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

const (
	firstFilerKey  = "first-filer-signing-key-000000000000"
	secondFilerKey = "second-filer-signing-key-00000000000"
	thirdFilerKey  = "third-filer-signing-key-000000000000"
)

// filerKeyServer issues sessions as a gateway that was started with key and the IAM
// config in configPath.
func filerKeyServer(t *testing.T, configPath, key, previousKey string) *S3ApiServer {
	return filerKeyServerOn(t, configPath, "localhost:8888", key, previousKey)
}

func filerKeyServerOn(t *testing.T, configPath string, filer pb.ServerAddress, key, previousKey string) *S3ApiServer {
	t.Helper()
	manager, err := loadIAMManagerFromConfig(configPath, func() string { return string(filer) }, func() string { return key })
	require.NoError(t, err)
	manager.SetUserStore(&mockUserStore{})
	ctx := context.Background()
	require.NoError(t, manager.CreatePolicy(ctx, "", "Read", &policy.PolicyDocument{
		Version:   "2012-10-17",
		Statement: []policy.Statement{{Effect: "Allow", Action: []string{"s3:GetObject", "sts:GetFederationToken", "sts:AssumeRole"}, Resource: []string{"*"}}},
	}))
	require.NoError(t, manager.CreateRole(ctx, "", "IcebergTableAccess", &integration.RoleDefinition{
		RoleName: "IcebergTableAccess",
		TrustPolicy: &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{
			Effect:    "Allow",
			Principal: map[string]interface{}{"Federated": icebergVendedCredentialsProvider},
			Action:    []string{"sts:AssumeRoleWithCredentials"},
		}}},
	}))
	iam := &IdentityAccessManagement{iamIntegration: NewS3IAMIntegration(manager, "")}
	iam.vendedRecordLive = func(context.Context, string) s3err.ErrorCode { return s3err.ErrNone }
	require.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{sessionUserDev()}}))
	s3a := &S3ApiServer{
		option:      &S3ApiServerOption{IamConfig: configPath},
		iam:         iam,
		filerClient: wdclient.NewFilerClient([]pb.ServerAddress{filer}, grpc.WithTransportCredentials(insecure.NewCredentials()), ""),
		filerGuard:  security.NewGuard(nil, key, 10, "", 60, previousKey, ""),
		stsHandlers: NewSTSHandlers(manager.GetSTSService(), iam),
	}
	s3a.SetIcebergCredentialRole("arn:aws:iam::role/IcebergTableAccess", 3600)
	s3a.applySTSSigningKeys()
	return s3a
}

// reloadFilerKeys is what a reload of security.toml with other keys does.
func reloadFilerKeys(t *testing.T, s3a *S3ApiServer, key, previousKey string) {
	t.Helper()
	require.True(t, s3a.filerGuard.UpdateSigningKeys(key, 10, "", 60, previousKey, ""))
	s3a.applySTSSigningKeys()
}

func TestSessionsFollowTheReloadedFilerKey(t *testing.T) {
	memoryStores := writeTempIamConfig(t, `{"policy":{"defaultEffect":"Deny","storeType":"memory"}}`)
	s3a := filerKeyServer(t, memoryStores, firstFilerKey, "")
	h := s3a.stsHandlers
	requireUse := func(want s3err.ErrorCode, sessions map[string]STSCredentials, when string) {
		t.Helper()
		for name, session := range sessions {
			if name == "table" {
				assert.Equal(t, want, use(t, s3a, &VendedCredentials{AccessKeyID: session.AccessKeyId, SessionToken: session.SessionToken}), "%s: %s", when, name)
				continue
			}
			assert.Equal(t, want, readWithSession(t, h, session), "%s: %s", when, name)
		}
	}
	issue := func() map[string]STSCredentials {
		vended := vend(t, s3a, "dev", "devkey", "devsecret")
		return map[string]STSCredentials{
			"self":       requestSession(t, h, sessionDevKey, assumeSelf),
			"federation": requestSession(t, h, sessionDevKey, federate),
			"table":      {AccessKeyId: vended.AccessKeyID, SessionToken: vended.SessionToken},
		}
	}

	first := issue()
	requireUse(s3err.ErrNone, first, "first key")

	reloadFilerKeys(t, s3a, secondFilerKey, firstFilerKey)
	second := issue()
	requireUse(s3err.ErrNone, first, "first key is the previous one")
	requireUse(s3err.ErrNone, second, "second key")

	// A gateway that starts with this pair of keys accepts the same sessions.
	restarted := filerKeyServer(t, memoryStores, secondFilerKey, firstFilerKey)
	for _, sessions := range []map[string]STSCredentials{first, second} {
		assert.Equal(t, s3err.ErrNone, readWithSession(t, restarted.stsHandlers, sessions["self"]), "after a restart")
	}

	reloadFilerKeys(t, s3a, secondFilerKey, "")
	requireUse(s3err.ErrInvalidAccessKeyID, first, "first key is gone")
	requireUse(s3err.ErrNone, second, "only the second key")

	reloadFilerKeys(t, s3a, thirdFilerKey, "")
	requireUse(s3err.ErrInvalidAccessKeyID, second, "second key is gone")
	requireUse(s3err.ErrNone, issue(), "third key")
}

// A filer key that is too short for sessions gives way to the key that the filer
// keeps, whether a gateway starts with it or gets it by a reload.
func TestSessionsWithAFilerKeyThatIsTooShort(t *testing.T) {
	if len(GetSSES3KeyManager().GetMasterKey()) > 0 {
		t.Skip("an SSE-S3 master key takes precedence")
	}
	filer := &stsKeyTestFiler{entries: map[string]*filer_pb.Entry{}}
	address := pb.ServerAddress(startSTSKeyTestFiler(t, filer))
	memoryStores := writeTempIamConfig(t, `{"policy":{"defaultEffect":"Deny","storeType":"memory"}}`)
	gateway := func(key string) *S3ApiServer {
		return filerKeyServerOn(t, memoryStores, address, key, "")
	}
	started, reloaded := gateway("short"), gateway(firstFilerKey)
	before := requestSession(t, reloaded.stsHandlers, sessionDevKey, assumeSelf)

	reloadFilerKeys(t, reloaded, "short", firstFilerKey)
	assert.Equal(t, s3err.ErrNone, readWithSession(t, reloaded.stsHandlers, before), "signed with the previous key")
	for _, issuer := range []*S3ApiServer{started, reloaded} {
		session := requestSession(t, issuer.stsHandlers, sessionDevKey, assumeSelf)
		for _, s3a := range []*S3ApiServer{started, reloaded} {
			assert.Equal(t, s3err.ErrNone, readWithSession(t, s3a.stsHandlers, session))
		}
	}

	reloadFilerKeys(t, reloaded, "short", "")
	assert.Equal(t, s3err.ErrInvalidAccessKeyID, readWithSession(t, reloaded.stsHandlers, before), "the previous key is gone")

	// Nothing is signed with the short key, so as the previous one it has no sessions.
	reloadFilerKeys(t, reloaded, secondFilerKey, "short")
	_, previousKey := reloaded.stsService().SigningKeys()
	assert.Empty(t, previousKey)
}

// A filer key that is taken out leaves a gateway with the key it would start with.
func TestSessionsWhenTheFilerKeyIsTakenOut(t *testing.T) {
	if len(GetSSES3KeyManager().GetMasterKey()) > 0 {
		t.Skip("an SSE-S3 master key takes precedence")
	}
	filer := &stsKeyTestFiler{entries: map[string]*filer_pb.Entry{}}
	address := pb.ServerAddress(startSTSKeyTestFiler(t, filer))
	started, reloaded := filerKeyServerOn(t, "", address, "", ""), filerKeyServerOn(t, "", address, firstFilerKey, "")
	before := requestSession(t, reloaded.stsHandlers, sessionDevKey, assumeSelf)
	reloadFilerKeys(t, reloaded, "", "")
	assert.Equal(t, s3err.ErrInvalidAccessKeyID, readWithSession(t, reloaded.stsHandlers, before))
	session := requestSession(t, reloaded.stsHandlers, sessionDevKey, assumeSelf)
	assert.Equal(t, s3err.ErrNone, readWithSession(t, started.stsHandlers, session))

	// With an IAM config a gateway does not start without a key, so a reload keeps the one it has.
	configured := filerKeyServerOn(t, writeTempIamConfig(t, `{"policy":{"defaultEffect":"Deny","storeType":"memory"}}`), address, firstFilerKey, "")
	session = requestSession(t, configured.stsHandlers, sessionDevKey, assumeSelf)
	reloadFilerKeys(t, configured, "", "")
	assert.Equal(t, s3err.ErrNone, readWithSession(t, configured.stsHandlers, session))
}

// Without another key to go to, a reload changes nothing.
func TestReloadOfAShortFilerKeyWithoutAFiler(t *testing.T) {
	if len(GetSSES3KeyManager().GetMasterKey()) > 0 {
		t.Skip("an SSE-S3 master key takes precedence")
	}
	filer := &stsKeyTestFiler{entries: map[string]*filer_pb.Entry{defaultKEKPath: {Name: SSES3KEKFileName, Content: []byte("wrapped")}}}
	memoryStores := writeTempIamConfig(t, `{"policy":{"defaultEffect":"Deny","storeType":"memory"}}`)
	s3a := filerKeyServerOn(t, memoryStores, pb.ServerAddress(startSTSKeyTestFiler(t, filer)), firstFilerKey, "")
	session := requestSession(t, s3a.stsHandlers, sessionDevKey, assumeSelf)
	reloadFilerKeys(t, s3a, "short", "")
	assert.Equal(t, s3err.ErrNone, readWithSession(t, s3a.stsHandlers, session))

	_, err := loadIAMManagerFromConfig(memoryStores, func() string { return string(s3a.filerClient.GetCurrentFiler()) }, func() string { return "short" })
	assert.ErrorContains(t, err, "jwt.filer_signing.key has 5 characters")
}

func TestReloadKeepsTheSigningKeyOfTheConfigFile(t *testing.T) {
	config := fmt.Sprintf(`{"sts":{"signingKey":%q},"policy":{"defaultEffect":"Deny","storeType":"memory"}}`,
		base64.StdEncoding.EncodeToString([]byte("signing-key-of-the-iam-config-file")))
	s3a := filerKeyServer(t, writeTempIamConfig(t, config), firstFilerKey, "")
	session := requestSession(t, s3a.stsHandlers, sessionDevKey, assumeSelf)
	reloadFilerKeys(t, s3a, secondFilerKey, "")
	assert.Equal(t, s3err.ErrNone, readWithSession(t, s3a.stsHandlers, session))
}

// The token and the secret key of a session are signed with the same key, whenever
// the reload comes.
func TestSessionsIssuedDuringAReload(t *testing.T) {
	memoryStores := writeTempIamConfig(t, `{"policy":{"defaultEffect":"Deny","storeType":"memory"}}`)
	s3a := filerKeyServer(t, memoryStores, firstFilerKey, secondFilerKey)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 50; i++ {
			s3a.filerGuard.UpdateSigningKeys(secondFilerKey, 10, "", 60, firstFilerKey, "")
			s3a.applySTSSigningKeys()
			s3a.filerGuard.UpdateSigningKeys(firstFilerKey, 10, "", 60, secondFilerKey, "")
			s3a.applySTSSigningKeys()
		}
	}()
	for running := true; running; {
		select {
		case <-done:
			running = false
		default:
		}
		session := requestSession(t, s3a.stsHandlers, sessionDevKey, federate)
		require.Equal(t, s3err.ErrNone, readWithSession(t, s3a.stsHandlers, session))
	}
}
