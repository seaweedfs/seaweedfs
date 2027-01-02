package s3api

import (
	"context"
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/ldap"
	"github.com/seaweedfs/seaweedfs/weed/iam/ldap/ldaptest"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A role's trust policy sees the request that asks for the role. A key that
// the request has is not missing, so an ...IfExists condition compares it.
func TestAssumeRole_TrustPolicyConditionsOnTheRequest(t *testing.T) {
	ctx := context.Background()
	manager := newTestSTSIntegrationManager(t)
	iam := &IdentityAccessManagement{iamIntegration: NewS3IAMIntegration(manager, "")}
	require.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{
		{Name: "dev", Credentials: []*iam_pb.Credential{{AccessKey: "devkey", SecretKey: "devsecret"}}, Actions: []string{"Read"}},
	}}))
	handlers := NewSTSHandlers(manager.GetSTSService(), iam)

	for _, tt := range []struct {
		operator, key, value string
		parameter, sent      string // sent with the request, besides the role
		want                 int
	}{
		{"IpAddress", "aws:SourceIp", "192.0.2.0/24", "", "", http.StatusOK},
		{"IpAddress", "aws:SourceIp", "198.51.100.0/24", "", "", http.StatusForbidden},
		{"IpAddressIfExists", "aws:SourceIp", "192.0.2.0/24", "", "", http.StatusOK},
		{"IpAddressIfExists", "aws:SourceIp", "198.51.100.0/24", "", "", http.StatusForbidden},
		{"NotIpAddress", "aws:SourceIp", "192.0.2.0/24", "", "", http.StatusForbidden},
		{"BoolIfExists", "aws:SecureTransport", "true", "", "", http.StatusForbidden},

		{"StringEquals", "sts:ExternalId", "abc", "ExternalId", "abc", http.StatusOK},
		{"StringEquals", "sts:externalid", "abc", "ExternalId", "abc", http.StatusOK},
		{"StringEquals", "sts:ExternalId", "abc", "ExternalId", "abd", http.StatusForbidden},
		{"StringEquals", "sts:ExternalId", "abc", "", "", http.StatusForbidden},
		{"StringEqualsIfExists", "sts:ExternalId", "abc", "ExternalId", "abd", http.StatusForbidden},
		{"StringEqualsIfExists", "sts:ExternalId", "abc", "", "", http.StatusOK},

		{"StringLike", "sts:RoleSessionName", "job-*", "RoleSessionName", "job-1", http.StatusOK},
		{"StringLike", "sts:RoleSessionName", "job-*", "RoleSessionName", "other", http.StatusForbidden},
		{"NumericLessThanEquals", "sts:DurationSeconds", "3600", "DurationSeconds", "3600", http.StatusOK},
		{"NumericLessThanEquals", "sts:DurationSeconds", "3600", "DurationSeconds", "7200", http.StatusForbidden},

		{"StringEquals", "aws:username", "dev", "", "", http.StatusOK},
		{"StringEqualsIfExists", "aws:username", "other", "", "", http.StatusForbidden},
		{"StringEquals", "aws:PrincipalAccount", defaultAccountID, "", "", http.StatusOK},
		{"StringEqualsIfExists", "aws:PrincipalAccount", "111122223333", "", "", http.StatusForbidden},
	} {
		t.Run(strings.Join([]string{tt.operator, tt.key, tt.value, tt.sent}, " "), func(t *testing.T) {
			require.NoError(t, manager.CreateRole(ctx, "", "worker", &integration.RoleDefinition{
				RoleName: "worker",
				TrustPolicy: &policy.PolicyDocument{
					Version: "2012-10-17",
					Statement: []policy.Statement{{
						Effect: "Allow", Principal: "*", Action: []string{"sts:AssumeRole"},
						Condition: map[string]map[string]interface{}{tt.operator: {tt.key: tt.value}},
					}},
				},
			}))
			parameters := url.Values{
				"Action": {"AssumeRole"}, "Version": {"2011-06-15"}, "RoleSessionName": {"session"},
				"RoleArn": {"arn:aws:iam::" + defaultAccountID + ":role/worker"},
			}
			if tt.parameter != "" {
				parameters.Set(tt.parameter, tt.sent)
			}
			body := parameters.Encode()
			req, err := newTestRequest(http.MethodPost, "http://sts.seaweedfs.test/", int64(len(body)), strings.NewReader(body))
			require.NoError(t, err)
			req.RemoteAddr = "192.0.2.1:1234"
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			require.NoError(t, signRequestV4(req, "devkey", "devsecret"))
			rec := httptest.NewRecorder()
			handlers.HandleSTSRequest(rec, req)
			assert.Equal(t, tt.want, rec.Code, rec.Body.String())
		})
	}
}

// To a trust policy the session a user assumed for itself is the user. The
// session of a role or of a federated user has no aws:username, whoever got it.
func TestAssumeRole_TrustPolicySeesTheUserOfASession(t *testing.T) {
	ctx := context.Background()
	manager := newTestSTSIntegrationManager(t)
	manager.SetUserStore(&mockUserStore{users: map[string]*iam_pb.Identity{}})
	iam := &IdentityAccessManagement{iamIntegration: NewS3IAMIntegration(manager, "")}
	require.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{
		{Name: "dev", Credentials: []*iam_pb.Credential{{AccessKey: "devkey", SecretKey: "devsecret"}}, Actions: []string{"Admin"}},
	}}))
	handlers := NewSTSHandlers(manager.GetSTSService(), iam)
	call := func(caller STSCredentials, parameters url.Values, answer interface{}) int {
		parameters.Set("Version", "2011-06-15")
		body := parameters.Encode()
		req, err := newTestRequest(http.MethodPost, "http://sts.seaweedfs.test/", int64(len(body)), strings.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		if caller.SessionToken != "" {
			req.Header.Set("X-Amz-Security-Token", caller.SessionToken)
		}
		require.NoError(t, signRequestV4(req, caller.AccessKeyId, caller.SecretAccessKey))
		rec := httptest.NewRecorder()
		handlers.HandleSTSRequest(rec, req)
		if rec.Code == http.StatusOK {
			require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), answer))
		}
		return rec.Code
	}
	assume := func(caller STSCredentials, roleArn string) (int, STSCredentials) {
		parameters := url.Values{"Action": {"AssumeRole"}, "RoleSessionName": {"other"}}
		if roleArn != "" {
			parameters.Set("RoleArn", roleArn)
		}
		var resp AssumeRoleResponse
		return call(caller, parameters, &resp), resp.Result.Credentials
	}

	const roles = "arn:aws:iam::" + defaultAccountID + ":role/"
	allow := policy.Statement{Effect: "Allow", Principal: "*", Action: []string{"sts:AssumeRole"}}
	require.NoError(t, manager.CreateRole(ctx, "", "open", &integration.RoleDefinition{
		RoleName: "open", TrustPolicy: &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{allow}},
	}))
	dev := STSCredentials{AccessKeyId: "devkey", SecretAccessKey: "devsecret"}
	code, session := assume(dev, "")
	require.Equal(t, http.StatusOK, code)
	code, roleSession := assume(dev, roles+"open")
	require.Equal(t, http.StatusOK, code)
	var federated GetFederationTokenResponse
	require.Equal(t, http.StatusOK, call(dev, url.Values{"Action": {"GetFederationToken"}, "Name": {"partner"}}, &federated))
	named := func(effect, operator, user string) policy.Statement {
		return policy.Statement{Effect: effect, Principal: "*", Action: []string{"sts:AssumeRole"},
			Condition: map[string]map[string]interface{}{operator: {"aws:username": user}}}
	}
	for name, tt := range map[string]struct {
		statements []policy.Statement
		dev, other int
	}{
		"Allow for dev":              {[]policy.Statement{named("Allow", "StringEquals", "dev")}, http.StatusOK, http.StatusForbidden},
		"Allow for another":          {[]policy.Statement{named("Allow", "StringEquals", "other")}, http.StatusForbidden, http.StatusForbidden},
		"Allow for another IfExists": {[]policy.Statement{named("Allow", "StringEqualsIfExists", "other")}, http.StatusForbidden, http.StatusOK},
		"Deny for dev":               {[]policy.Statement{allow, named("Deny", "StringEquals", "dev")}, http.StatusForbidden, http.StatusOK},
		"Deny for another":           {[]policy.Statement{allow, named("Deny", "StringEquals", "other")}, http.StatusOK, http.StatusOK},
	} {
		require.NoError(t, manager.CreateRole(ctx, "", "worker", &integration.RoleDefinition{
			RoleName: "worker", TrustPolicy: &policy.PolicyDocument{Version: "2012-10-17", Statement: tt.statements},
		}))
		for _, caller := range []struct {
			name        string
			credentials STSCredentials
			want        int
		}{{"dev", dev, tt.dev}, {"a session of dev", session, tt.dev}, {"a role session of dev", roleSession, tt.other}, {"a federated user of dev", federated.Result.Credentials, tt.other}} {
			got, _ := assume(caller.credentials, roles+"worker")
			assert.Equal(t, caller.want, got, "%s, asked by %s", name, caller.name)
		}
	}
}

// The trust policy knows which LDAP provider authenticated the user, by its name, next
// to the user and the request.
func TestAssumeRoleWithLDAPIdentity_TrustPolicySeesTheProvider(t *testing.T) {
	ctx := context.Background()
	manager := newTestSTSIntegrationManager(t)
	directory := ldaptest.StartDirectory(t)
	for _, name := range []string{"staff", "partner"} {
		provider := ldap.NewLDAPProvider(name)
		require.NoError(t, provider.Initialize(&ldap.LDAPConfig{Server: directory, BaseDN: "dc=example,dc=org", UserFilter: "(uid=%s)"}))
		t.Cleanup(func() { provider.Close() })
		require.NoError(t, manager.RegisterIdentityProvider(provider))
	}
	handlers := NewSTSHandlers(manager.GetSTSService(), &IdentityAccessManagement{iamIntegration: NewS3IAMIntegration(manager, "")})

	type block = map[string]map[string]interface{}
	statement := func(effect string, principal interface{}, condition block) policy.Statement {
		return policy.Statement{Effect: effect, Principal: principal, Action: []string{"sts:AssumeRole"}, Condition: condition}
	}
	federated := func(name string) map[string]interface{} { return map[string]interface{}{"Federated": name} }
	anyUser := map[string]interface{}{"AWS": "*"}
	alice := map[string]interface{}{"AWS": "arn:aws:iam::" + defaultAccountID + ":user/alice"}
	allow := statement("Allow", anyUser, nil)
	const ok, no = http.StatusOK, http.StatusForbidden

	for name, tt := range map[string]struct {
		statements     []policy.Statement
		staff, partner int
	}{
		"Allow for every user":              {[]policy.Statement{allow}, ok, ok},
		"Allow for the local user":          {[]policy.Statement{statement("Allow", alice, nil)}, no, no},
		"Allow for the local user's name":   {[]policy.Statement{statement("Allow", "*", block{"StringEquals": {"aws:username": "alice"}})}, no, no},
		"Allow for the local user's ARN":    {[]policy.Statement{statement("Allow", "*", block{"ArnLike": {"aws:PrincipalArn": "arn:aws:iam::*:user/*"}})}, no, no},
		"Allow for a user of the provider":  {[]policy.Statement{statement("Allow", federated("staff"), block{"StringEquals": {"ldap:username": "alice"}})}, ok, no},
		"Allow for another user of it":      {[]policy.Statement{statement("Allow", federated("staff"), block{"StringEquals": {"ldap:username": "bob"}})}, no, no},
		"Allow for every provider":          {[]policy.Statement{statement("Allow", federated("*"), nil)}, ok, ok},
		"Allow for a provider":              {[]policy.Statement{statement("Allow", federated("staff"), nil)}, ok, no},
		"Allow if the provider is":          {[]policy.Statement{statement("Allow", "*", block{"StringEquals": {"aws:FederatedProvider": "staff"}})}, ok, no},
		"Allow if the provider is not":      {[]policy.Statement{statement("Allow", "*", block{"StringNotEquals": {"aws:FederatedProvider": "partner"}})}, ok, no},
		"Allow without a provider":          {[]policy.Statement{statement("Allow", "*", block{"Null": {"aws:FederatedProvider": "true"}})}, no, no},
		"Deny for a provider":               {[]policy.Statement{allow, statement("Deny", federated("partner"), nil)}, ok, no},
		"Deny for the local user":           {[]policy.Statement{allow, statement("Deny", alice, nil)}, no, no},
		"Allow for all but the local user":  {[]policy.Statement{statement("Allow", "*", block{"ArnNotLike": {"aws:PrincipalArn": "arn:aws:iam::*:user/alice"}})}, no, no},
		"Deny if the provider is":           {[]policy.Statement{allow, statement("Deny", "*", block{"StringEquals": {"aws:FederatedProvider": "partner"}})}, ok, no},
		"Deny for the user":                 {[]policy.Statement{allow, statement("Deny", "*", block{"StringEquals": {"aws:username": "alice"}})}, no, no},
		"Deny for who is not a user":        {[]policy.Statement{allow, statement("Deny", "*", block{"Null": {"aws:PrincipalArn": "true"}})}, ok, ok},
		"Deny for the other users":          {[]policy.Statement{allow, statement("Deny", "*", block{"StringNotEquals": {"aws:username": "alice"}})}, ok, ok},
		"Deny for the address":              {[]policy.Statement{allow, statement("Deny", "*", block{"IpAddress": {"aws:SourceIp": "192.0.2.0/24"}})}, no, no},
		"Deny for another address":          {[]policy.Statement{allow, statement("Deny", "*", block{"IpAddress": {"aws:SourceIp": "198.51.100.0/24"}})}, ok, ok},
		"Deny without TLS":                  {[]policy.Statement{allow, statement("Deny", "*", block{"Bool": {"aws:SecureTransport": "false"}})}, no, no},
		"Deny after a date":                 {[]policy.Statement{allow, statement("Deny", "*", block{"DateGreaterThan": {"aws:CurrentTime": "2020-01-01T00:00:00Z"}})}, no, no},
		"Deny for the session's name":       {[]policy.Statement{allow, statement("Deny", "*", block{"StringLike": {"sts:RoleSessionName": "job-*"}})}, no, no},
		"Deny for sessions that are longer": {[]policy.Statement{allow, statement("Deny", "*", block{"NumericGreaterThan": {"sts:DurationSeconds": "900"}})}, no, no},
	} {
		require.NoError(t, manager.CreateRole(ctx, "", "worker", &integration.RoleDefinition{
			RoleName: "worker", TrustPolicy: &policy.PolicyDocument{Version: "2012-10-17", Statement: tt.statements},
		}))
		for provider, want := range map[string]int{"staff": tt.staff, "partner": tt.partner} {
			req := httptest.NewRequest(http.MethodPost, "http://sts.seaweedfs.test/", strings.NewReader(url.Values{
				"Action": {"AssumeRoleWithLDAPIdentity"}, "RoleSessionName": {"job-1"}, "DurationSeconds": {"1800"},
				"RoleArn":          {"arn:aws:iam::" + defaultAccountID + ":role/worker"},
				"LDAPProviderName": {provider}, "LDAPUsername": {"alice"}, "LDAPPassword": {"password"},
			}.Encode()))
			req.RemoteAddr = "192.0.2.1:1234"
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			rec := httptest.NewRecorder()
			handlers.HandleSTSRequest(rec, req)
			assert.Equal(t, want, rec.Code, "%s, by %s: %s", name, provider, rec.Body.String())
		}
	}
}
