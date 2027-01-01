package s3api

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A provider of the IAM config file, in either of the lists it may be in, keeps
// its settings when providers change through the IAM API.
func TestConfigFileOIDCProviderKeepsItsRoleMapping(t *testing.T) {
	ctx := context.Background()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	idp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/.well-known/jwks.json" {
			http.NotFound(w, r)
			return
		}
		json.NewEncoder(w).Encode(map[string]interface{}{"keys": []map[string]interface{}{{
			"kty": "RSA", "kid": "key-1", "use": "sig", "alg": "RS256", "e": "AQAB",
			"n": base64.RawURLEncoding.EncodeToString(key.PublicKey.N.Bytes()),
		}}})
	}))
	defer idp.Close()

	corp := map[string]interface{}{
		"name": "corp", "type": "oidc", "enabled": true,
		"config": map[string]interface{}{
			"issuer": idp.URL, "clientId": "app", "clientIds": []string{"cli"},
			"roleMapping": map[string]interface{}{"rules": []map[string]interface{}{
				{"claim": "groups", "value": "admins", "role": "arn:aws:iam::role/Admins"},
			}},
		},
	}
	for _, list := range []string{"sts.providers", "providers"} {
		for _, accountID := range []string{"", "111122223333"} {
			t.Run(list+" account "+accountID, func(t *testing.T) {
				stsConfig := map[string]interface{}{"accountId": accountID}
				config := map[string]interface{}{
					"sts": stsConfig,
					"roles": []map[string]interface{}{{
						"roleName": "Admins",
						"trustPolicy": map[string]interface{}{
							"Version": "2012-10-17",
							"Statement": []map[string]interface{}{{
								"Effect":    "Allow",
								"Principal": map[string]interface{}{"Federated": "corp"},
								"Action":    []string{"sts:AssumeRoleWithWebIdentity"},
							}},
						},
					}},
				}
				if list == "providers" {
					config["providers"] = []interface{}{corp}
				} else {
					stsConfig["providers"] = []interface{}{corp}
				}
				content, err := json.Marshal(config)
				require.NoError(t, err)
				configPath := filepath.Join(t.TempDir(), "iam.json")
				require.NoError(t, os.WriteFile(configPath, content, 0600))
				mgr, err := loadIAMManagerFromConfig(configPath, func() string { return "localhost:8888" }, func() string { return "config-file-oidc-signing-key" })
				require.NoError(t, err)

				assume := func(group string) error {
					token := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
						"iss": idp.URL, "sub": "user", "aud": "app", "groups": []string{group},
						"iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix(),
					})
					token.Header["kid"] = "key-1"
					signed, err := token.SignedString(key)
					require.NoError(t, err)
					_, err = mgr.AssumeRoleWithWebIdentity(ctx, &sts.AssumeRoleWithWebIdentityRequest{
						RoleArn: "arn:aws:iam::" + accountID + ":role/Admins", RoleSessionName: "s", WebIdentityToken: signed,
					})
					return err
				}
				record := func(issuer string) *integration.OIDCProviderRecord {
					rec, err := integration.PrepareOIDCProviderRecord(accountID, issuer, []string{"app"}, nil)
					require.NoError(t, err)
					return rec
				}
				check := func(when string) {
					assert.ErrorContains(t, assume("guests"), "role mapping", when)
					assert.NoError(t, assume("admins"), when)
				}

				check("at startup")
				require.NoError(t, mgr.CreateOIDCProvider(ctx, record("https://partner.example")))
				check("after another provider was created")

				corpRecord := record(idp.URL)
				assert.ErrorIs(t, mgr.CreateOIDCProvider(ctx, corpRecord), integration.ErrOIDCProviderAlreadyExists)
				assert.ErrorIs(t, mgr.RemoveClientIDFromOIDCProvider(ctx, corpRecord.ARN, "app"), integration.ErrOIDCProviderStatic)
				assert.ErrorIs(t, mgr.DeleteOIDCProvider(ctx, corpRecord.ARN), integration.ErrOIDCProviderStatic)
				check("after the refused changes")

				recs, err := mgr.ListOIDCProviders(ctx)
				require.NoError(t, err)
				require.Len(t, recs, 2)
				assert.Equal(t, corpRecord.ARN, recs[0].ARN, "the list is sorted by ARN")
				assert.Equal(t, []string{"app", "cli"}, recs[0].ClientIDs)
			})
		}
	}
}
