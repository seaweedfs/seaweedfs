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
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A role's trust policy is the authority on who may assume it, so a non-admin
// caller can assume a role its trust policy admits without holding the Admin
// action or an identity-side sts:AssumeRole grant (which legacy static
// identities cannot express).
func TestAssumeRole_NonAdminCallerAuthorizedByTrustPolicy(t *testing.T) {
	ctx := context.Background()
	manager := newTestSTSIntegrationManager(t)
	manager.SetSessionRevocationStore(integration.NewMemorySessionRevocationStore())

	require.NoError(t, manager.CreatePolicy(ctx, "", "WarehouseAccess", &policy.PolicyDocument{
		Version: "2012-10-17",
		Statement: []policy.Statement{{
			Effect:   "Allow",
			Action:   []string{"s3:*"},
			Resource: []string{"arn:aws:s3:::*", "arn:aws:s3:::*/*"},
		}},
	}))
	require.NoError(t, manager.CreatePolicy(ctx, "", "DenyAssumeRole", &policy.PolicyDocument{
		Version: "2012-10-17",
		Statement: []policy.Statement{{
			Effect:   "Deny",
			Action:   []string{"sts:AssumeRole"},
			Resource: []string{"*"},
		}},
	}))

	const accessKey, secretKey = "lakekeeperkey", "lakekeepersecret"
	const denyAccessKey, denySecretKey = "deniedkey", "deniedsecret"
	iam := &IdentityAccessManagement{iamIntegration: NewS3IAMIntegration(manager, "")}
	require.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{
			{
				Name:        "lakekeeper",
				Credentials: []*iam_pb.Credential{{AccessKey: accessKey, SecretKey: secretKey}},
				Actions:     []string{"Read", "Write", "List", "Tagging"},
			},
			{
				Name:        "lakekeeper-denied",
				Credentials: []*iam_pb.Credential{{AccessKey: denyAccessKey, SecretKey: denySecretKey}},
				Actions:     []string{"Read", "Write", "List", "Tagging"},
				PolicyNames: []string{"DenyAssumeRole"},
			},
			{
				Name:    "warehouse-admin",
				Actions: []string{"Admin"},
			},
		},
		ServiceAccounts: []*iam_pb.ServiceAccount{{
			Id:         "sa:lakekeeper:readonly",
			ParentUser: "lakekeeper",
			Actions:    []string{"Read"},
			Credential: &iam_pb.Credential{AccessKey: "lakekeeperreadkey", SecretKey: "lakekeeperreadsecret"},
		}, {
			Id:         "sa:warehouse-admin:sts",
			ParentUser: "warehouse-admin",
			Actions:    []string{"Read", "sts:AssumeRole", "sts:GetFederationToken"},
			Credential: &iam_pb.Credential{AccessKey: "adminstskey", SecretKey: "adminstssecret"},
		}},
	}))
	stsHandlers := NewSTSHandlers(manager.GetSTSService(), iam)

	assume := func(t *testing.T, ak, sk, roleName string) *httptest.ResponseRecorder {
		t.Helper()
		body := url.Values{
			"Action":          {"AssumeRole"},
			"Version":         {"2011-06-15"},
			"RoleArn":         {"arn:aws:iam::" + defaultAccountID + ":role/" + roleName},
			"RoleSessionName": {"lakekeeper-session"},
		}.Encode()
		req, err := newTestRequest(http.MethodPost, "http://sts.seaweedfs.test/", int64(len(body)), strings.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		require.NoError(t, signRequestV4(req, ak, sk))
		rec := httptest.NewRecorder()
		stsHandlers.handleAssumeRole(rec, req)
		return rec
	}

	// assumeWithSessionCreds chains: it signs an AssumeRole request with temporary
	// session credentials and forwards the session token (role chaining).
	assumeWithSessionCreds := func(t *testing.T, creds STSCredentials, roleName string) *httptest.ResponseRecorder {
		t.Helper()
		body := url.Values{
			"Action":          {"AssumeRole"},
			"Version":         {"2011-06-15"},
			"RoleArn":         {"arn:aws:iam::" + defaultAccountID + ":role/" + roleName},
			"RoleSessionName": {"chained"},
		}.Encode()
		req, err := newTestRequest(http.MethodPost, "http://sts.seaweedfs.test/", int64(len(body)), strings.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("X-Amz-Security-Token", creds.SessionToken)
		require.NoError(t, signRequestV4(req, creds.AccessKeyId, creds.SecretAccessKey))
		rec := httptest.NewRecorder()
		stsHandlers.handleAssumeRole(rec, req)
		return rec
	}

	t.Run("trust policy admits the caller", func(t *testing.T) {
		require.NoError(t, manager.CreateRole(ctx, "", "OpenWarehouse", &integration.RoleDefinition{
			RoleName: "OpenWarehouse",
			TrustPolicy: &policy.PolicyDocument{
				Version:   "2012-10-17",
				Statement: []policy.Statement{{Effect: "Allow", Principal: "*", Action: []string{"sts:AssumeRole"}}},
			},
			AttachedPolicies: []string{"WarehouseAccess"},
		}))

		rec := assume(t, accessKey, secretKey, "OpenWarehouse")
		require.Equal(t, http.StatusOK, rec.Code, "non-admin caller should assume a role its trust policy admits: %s", rec.Body.String())

		var resp AssumeRoleResponse
		require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), &resp))
		require.NotEmpty(t, resp.Result.Credentials.SessionToken)

		session, err := manager.GetSTSService().ValidateSessionToken(ctx, resp.Result.Credentials.SessionToken)
		require.NoError(t, err)
		assert.Equal(t, []string{"WarehouseAccess"}, session.Policies, "session is scoped to the role, not the caller")
	})

	t.Run("trust policy admits a specific principal", func(t *testing.T) {
		require.NoError(t, manager.CreateRole(ctx, "", "NamedWarehouse", &integration.RoleDefinition{
			RoleName: "NamedWarehouse",
			TrustPolicy: &policy.PolicyDocument{
				Version: "2012-10-17",
				Statement: []policy.Statement{{
					Effect:    "Allow",
					Principal: map[string]interface{}{"AWS": "arn:aws:iam::" + defaultAccountID + ":user/lakekeeper"},
					Action:    []string{"sts:AssumeRole"},
				}},
			},
			AttachedPolicies: []string{"WarehouseAccess"},
		}))

		rec := assume(t, accessKey, secretKey, "NamedWarehouse")
		require.Equal(t, http.StatusOK, rec.Code, "caller named by the trust policy should be admitted: %s", rec.Body.String())
	})

	t.Run("trust policy rejects the caller", func(t *testing.T) {
		require.NoError(t, manager.CreateRole(ctx, "", "PrivateWarehouse", &integration.RoleDefinition{
			RoleName: "PrivateWarehouse",
			TrustPolicy: &policy.PolicyDocument{
				Version: "2012-10-17",
				Statement: []policy.Statement{{
					Effect:    "Allow",
					Principal: map[string]interface{}{"AWS": "arn:aws:iam::" + defaultAccountID + ":user/someone-else"},
					Action:    []string{"sts:AssumeRole"},
				}},
			},
			AttachedPolicies: []string{"WarehouseAccess"},
		}))

		rec := assume(t, accessKey, secretKey, "PrivateWarehouse")
		assert.Equal(t, http.StatusForbidden, rec.Code, "caller not named by the trust policy must be denied")
	})

	t.Run("identity policy explicit deny wins over trust policy", func(t *testing.T) {
		require.NoError(t, manager.CreateRole(ctx, "", "DenyTestWarehouse", &integration.RoleDefinition{
			RoleName: "DenyTestWarehouse",
			TrustPolicy: &policy.PolicyDocument{
				Version:   "2012-10-17",
				Statement: []policy.Statement{{Effect: "Allow", Principal: "*", Action: []string{"sts:AssumeRole"}}},
			},
			AttachedPolicies: []string{"WarehouseAccess"},
		}))

		// Caller is admitted by the trust policy but has an attached identity
		// policy that explicitly denies sts:AssumeRole; the deny must win.
		rec := assume(t, denyAccessKey, denySecretKey, "DenyTestWarehouse")
		assert.Equal(t, http.StatusForbidden, rec.Code, "explicit identity-side deny must block AssumeRole even when the trust policy admits the caller")
	})

	t.Run("restricted service account cannot assume its parent's roles", func(t *testing.T) {
		require.NoError(t, manager.CreateRole(ctx, "", "ParentWarehouse", &integration.RoleDefinition{
			RoleName: "ParentWarehouse",
			TrustPolicy: &policy.PolicyDocument{
				Version: "2012-10-17",
				Statement: []policy.Statement{{
					Effect:    "Allow",
					Principal: map[string]interface{}{"AWS": "arn:aws:iam::" + defaultAccountID + ":user/lakekeeper"},
					Action:    []string{"sts:AssumeRole"},
				}},
			},
			AttachedPolicies: []string{"WarehouseAccess"},
		}))
		rec := assume(t, accessKey, secretKey, "ParentWarehouse")
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

		rec = assume(t, "lakekeeperreadkey", "lakekeeperreadsecret", "ParentWarehouse")
		assert.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
	})

	t.Run("restricted service account cannot mint a session for its parent", func(t *testing.T) {
		for _, action := range []string{"AssumeRole", "GetFederationToken"} {
			body := url.Values{"Action": {action}, "Version": {"2011-06-15"}, "RoleSessionName": {"self"}, "Name": {"self"}}.Encode()
			req, err := newTestRequest(http.MethodPost, "http://sts.seaweedfs.test/", int64(len(body)), strings.NewReader(body))
			require.NoError(t, err)
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			require.NoError(t, signRequestV4(req, "adminstskey", "adminstssecret"))
			rec := httptest.NewRecorder()
			if action == "AssumeRole" {
				stsHandlers.handleAssumeRole(rec, req)
			} else {
				stsHandlers.handleGetFederationToken(rec, req)
			}
			assert.Equal(t, http.StatusForbidden, rec.Code, "%s: %s", action, rec.Body.String())
		}
	})

	t.Run("session policy explicit deny blocks role chaining", func(t *testing.T) {
		require.NoError(t, manager.CreateRole(ctx, "", "ChainWarehouse", &integration.RoleDefinition{
			RoleName: "ChainWarehouse",
			TrustPolicy: &policy.PolicyDocument{
				Version:   "2012-10-17",
				Statement: []policy.Statement{{Effect: "Allow", Principal: "*", Action: []string{"sts:AssumeRole"}}},
			},
			AttachedPolicies: []string{"WarehouseAccess"},
		}))
		chainArn := "arn:aws:iam::" + defaultAccountID + ":role/ChainWarehouse"

		// First hop succeeds, with a session policy that denies sts:AssumeRole.
		denySession := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"sts:AssumeRole","Resource":"*"}]}`
		body := url.Values{
			"Action":          {"AssumeRole"},
			"Version":         {"2011-06-15"},
			"RoleArn":         {chainArn},
			"RoleSessionName": {"hop1"},
			"Policy":          {denySession},
		}.Encode()
		req, err := newTestRequest(http.MethodPost, "http://sts.seaweedfs.test/", int64(len(body)), strings.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		require.NoError(t, signRequestV4(req, accessKey, secretKey))
		rec := httptest.NewRecorder()
		stsHandlers.handleAssumeRole(rec, req)
		require.Equal(t, http.StatusOK, rec.Code, "first hop should succeed: %s", rec.Body.String())
		var hop1 AssumeRoleResponse
		require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), &hop1))
		require.NotEmpty(t, hop1.Result.Credentials.SessionToken)

		// Second hop reuses the session credentials to chain-assume; the session
		// policy's explicit deny must block it even though the trust policy admits.
		rec2 := assumeWithSessionCreds(t, hop1.Result.Credentials, "ChainWarehouse")
		assert.Equal(t, http.StatusForbidden, rec2.Code, "session policy explicit deny must block role chaining: %s", rec2.Body.String())
	})

	t.Run("revoked chained session cannot assume", func(t *testing.T) {
		require.NoError(t, manager.CreateRole(ctx, "", "RevokeWarehouse", &integration.RoleDefinition{
			RoleName: "RevokeWarehouse",
			TrustPolicy: &policy.PolicyDocument{
				Version:   "2012-10-17",
				Statement: []policy.Statement{{Effect: "Allow", Principal: "*", Action: []string{"sts:AssumeRole"}}},
			},
			AttachedPolicies: []string{"WarehouseAccess"},
		}))

		rec := assume(t, accessKey, secretKey, "RevokeWarehouse")
		require.Equal(t, http.StatusOK, rec.Code, "first hop should succeed: %s", rec.Body.String())
		var hop1 AssumeRoleResponse
		require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), &hop1))

		// Revoke the session, then chaining with it must be blocked.
		session, err := manager.GetSTSService().ValidateSessionToken(ctx, hop1.Result.Credentials.SessionToken)
		require.NoError(t, err)
		require.NotEmpty(t, session.SessionId)
		require.NoError(t, manager.RevokeSession(ctx, session.SessionId, session.ExpiresAt, "test"))

		rec2 := assumeWithSessionCreds(t, hop1.Result.Credentials, "RevokeWarehouse")
		assert.Equal(t, http.StatusForbidden, rec2.Code, "a revoked session must not be able to chain-assume")
	})
}

// A trust policy that names the account, as most examples of AWS do, lets those of its
// users and roles assume the role whose own policies allow that.
func TestAssumeRole_TrustedAccount(t *testing.T) {
	ctx := context.Background()
	manager := newTestSTSIntegrationManager(t)
	const roleArn = "arn:aws:iam::" + defaultAccountID + ":role/deploy"
	allow := func(resource string) *policy.PolicyDocument {
		return &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{
			Effect: "Allow", Action: []string{"sts:AssumeRole"}, Resource: []string{resource},
		}}}
	}
	require.NoError(t, manager.CreatePolicy(ctx, "", "AssumeDeploy", allow(roleArn)))
	require.NoError(t, manager.CreatePolicy(ctx, "", "AssumeDeployAsListed", allow("arn:aws:iam:::role/deploy")))
	require.NoError(t, manager.CreatePolicy(ctx, "", "AssumeOther", allow("arn:aws:iam::"+defaultAccountID+":role/other")))
	require.NoError(t, manager.CreatePolicy(ctx, "", "AssumeElsewhere", allow("arn:aws:iam::999999999999:role/*")))
	require.NoError(t, manager.CreatePolicy(ctx, "", "ReadOnly", &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{
		Effect: "Allow", Action: []string{"s3:Get*"}, Resource: []string{"*"},
	}}}))
	require.NoError(t, manager.CreatePolicy(ctx, "", "DenyAssumeRole", &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{
		Effect: "Deny", Action: []string{"sts:AssumeRole"}, Resource: []string{"*"},
	}}}))
	// Conditions on what the request asks for: the sessions here have the name "session".
	for name, condition := range map[string]map[string]map[string]interface{}{
		"AssumeDeployAsSession": {"StringEquals": {"sts:RoleSessionName": "session"}},
		"AssumeDeployAsOther":   {"StringEqualsIfExists": {"sts:RoleSessionName": "other"}},
	} {
		document := allow(roleArn)
		document.Statement[0].Condition = condition
		require.NoError(t, manager.CreatePolicy(ctx, "", name, document))
	}
	for name, sessionName := range map[string]string{"DenyAllButSession": "session", "DenyAllButOther": "other"} {
		document := allow(roleArn)
		document.Statement[0].Effect = "Deny"
		document.Statement[0].Condition = map[string]map[string]interface{}{"StringNotEquals": {"sts:RoleSessionName": sessionName}}
		require.NoError(t, manager.CreatePolicy(ctx, "", name, document))
	}
	root := map[string]interface{}{"AWS": "arn:aws:iam::" + defaultAccountID + ":root"}
	everybody := map[string]interface{}{"AWS": "*"}
	statement := func(effect string, principal interface{}) policy.Statement {
		return policy.Statement{Effect: effect, Principal: principal, Action: []string{"sts:AssumeRole"}}
	}
	for name, statements := range map[string][]policy.Statement{
		"deploy": {statement("Allow", root)},
		"closed": {statement("Allow", everybody), statement("Deny", root)},
		"chain":  {statement("Allow", everybody)},
	} {
		role := &integration.RoleDefinition{RoleName: name, TrustPolicy: &policy.PolicyDocument{Version: "2012-10-17", Statement: statements}}
		if name == "chain" {
			role.AttachedPolicies = []string{"AssumeDeploy"}
		}
		require.NoError(t, manager.CreateRole(ctx, "", name, role))
	}

	iam := &IdentityAccessManagement{iamIntegration: NewS3IAMIntegration(manager, "")}
	config := &iam_pb.S3ApiConfiguration{Policies: []*iam_pb.Policy{
		{Name: "AllS3", Content: `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"arn:aws:s3:::*"}]}`},
		{Name: "AssumeDeployToo", Content: `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sts:AssumeRole","Resource":"` + roleArn + `"}]}`},
	}}
	for name, identity := range map[string]*iam_pb.Identity{
		"admin":    {Actions: []string{"Admin"}},
		"legacy":   {Actions: []string{"Read", "Write", "List", "Tagging"}},
		"granted":  {Actions: []string{"Read", "sts:AssumeRole"}},
		"allowed":  {PolicyNames: []string{"AssumeDeploy"}},
		"listed":   {PolicyNames: []string{"AssumeDeployAsListed"}},
		"other":    {PolicyNames: []string{"AssumeOther"}},
		"foreign":  {PolicyNames: []string{"AssumeElsewhere"}},
		"readonly": {PolicyNames: []string{"ReadOnly"}},
		"denied":   {Actions: []string{"Admin"}, PolicyNames: []string{"DenyAssumeRole"}},

		"allowed-with-this-name":       {PolicyNames: []string{"AssumeDeployAsSession"}},
		"allowed-with-another-name":    {PolicyNames: []string{"AssumeDeployAsOther"}},
		"denied-with-any-other-name":   {PolicyNames: []string{"AssumeDeploy", "DenyAllButSession"}},
		"denied-with-all-but-one-name": {PolicyNames: []string{"AssumeDeploy", "DenyAllButOther"}},

		// The IAM API gives a user the Admin action for a policy with s3:*.
		"all-of-s3":              {Actions: []string{"Admin"}, PolicyNames: []string{"AllS3"}},
		"all-of-s3-and-the-role": {Actions: []string{"Admin"}, PolicyNames: []string{"AllS3", "AssumeDeployToo"}},
	} {
		identity.Name = name
		identity.Credentials = []*iam_pb.Credential{{AccessKey: name + "key", SecretKey: name + "secret"}}
		config.Identities = append(config.Identities, identity)
	}
	require.NoError(t, iam.loadS3ApiConfiguration(config))
	stsHandlers := NewSTSHandlers(manager.GetSTSService(), iam)
	assumeArn := func(t *testing.T, creds STSCredentials, arn string) *httptest.ResponseRecorder {
		body := url.Values{
			"Action": {"AssumeRole"}, "Version": {"2011-06-15"}, "RoleSessionName": {"session"}, "RoleArn": {arn},
		}.Encode()
		req, err := newTestRequest(http.MethodPost, "http://sts.seaweedfs.test/", int64(len(body)), strings.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		if creds.SessionToken != "" {
			req.Header.Set("X-Amz-Security-Token", creds.SessionToken)
		}
		require.NoError(t, signRequestV4(req, creds.AccessKeyId, creds.SecretAccessKey))
		rec := httptest.NewRecorder()
		stsHandlers.handleAssumeRole(rec, req)
		return rec
	}
	assume := func(t *testing.T, creds STSCredentials, roleName string) *httptest.ResponseRecorder {
		return assumeArn(t, creds, "arn:aws:iam::"+defaultAccountID+":role/"+roleName)
	}

	statuses := map[string]int{
		"admin": http.StatusOK, "granted": http.StatusOK, "allowed": http.StatusOK, "listed": http.StatusOK,
		"legacy": http.StatusForbidden, "other": http.StatusForbidden, "foreign": http.StatusForbidden,
		"readonly": http.StatusForbidden, "denied": http.StatusForbidden,
		"allowed-with-this-name": http.StatusOK, "allowed-with-another-name": http.StatusForbidden,
		"denied-with-any-other-name": http.StatusOK, "denied-with-all-but-one-name": http.StatusForbidden,
		"all-of-s3": http.StatusForbidden, "all-of-s3-and-the-role": http.StatusOK,
	}
	for name, status := range statuses {
		t.Run(name, func(t *testing.T) {
			creds := STSCredentials{AccessKeyId: name + "key", SecretAccessKey: name + "secret"}
			// It does not matter how the request spells the ARN of the role.
			for _, arn := range []string{roleArn, "arn:aws:iam:::role/deploy", "arn:aws:iam::999999999999:role/deploy"} {
				rec := assumeArn(t, creds, arn)
				assert.Equal(t, status, rec.Code, "%s, which trusts the account: %s", arn, rec.Body)
			}
			rec := assume(t, creds, "closed")
			assert.Equal(t, http.StatusForbidden, rec.Code, "a role that denies the account: %s", rec.Body)
		})
	}
	for _, name := range []string{"admin", "all-of-s3", "all-of-s3-and-the-role"} {
		t.Run("the session for itself of "+name, func(t *testing.T) {
			rec := assumeArn(t, STSCredentials{AccessKeyId: name + "key", SecretAccessKey: name + "secret"}, "")
			require.Equal(t, http.StatusOK, rec.Code, "%s", rec.Body)
			var resp AssumeRoleResponse
			require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), &resp))
			rec = assume(t, resp.Result.Credentials, "deploy")
			assert.Equal(t, statuses[name], rec.Code, "%s", rec.Body)
		})
	}
	t.Run("the session of a role", func(t *testing.T) {
		rec := assume(t, STSCredentials{AccessKeyId: "legacykey", SecretAccessKey: "legacysecret"}, "chain")
		require.Equal(t, http.StatusOK, rec.Code, "%s", rec.Body)
		var resp AssumeRoleResponse
		require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), &resp))
		rec = assume(t, resp.Result.Credentials, "deploy")
		assert.Equal(t, http.StatusOK, rec.Code, "the policies of its role allow it: %s", rec.Body)
	})
}

func TestCallerPrincipalArn(t *testing.T) {
	h := &STSHandlers{}
	assert.Equal(t, "arn:aws:iam::"+defaultAccountID+":user/lakekeeper",
		h.callerPrincipalArn(&Identity{Name: "lakekeeper"}),
		"synthesizes the canonical user ARN when one is not set")
	assert.Equal(t, "arn:aws:sts::111122223333:assumed-role/Warehouse/sess",
		h.callerPrincipalArn(&Identity{Name: "lakekeeper", PrincipalArn: "arn:aws:sts::111122223333:assumed-role/Warehouse/sess"}),
		"keeps an explicit principal ARN")
}
