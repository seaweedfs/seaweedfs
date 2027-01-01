package iamapi

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/stretchr/testify/require"
)

// The address that a policy asks for is the one of the client, as on the S3 servers.
func TestStandaloneIamSourceIpBehindTrustedProxy(t *testing.T) {
	for _, tc := range []struct {
		name, whiteList, client string
		want                    int
	}{
		{"client in the range", "127.0.0.1", "10.1.2.3", http.StatusOK},
		{"client outside of the range", "127.0.0.1", "192.0.2.7", http.StatusForbidden},
		{"proxy is not trusted", "", "10.1.2.3", http.StatusForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("WEED_S3_TRUSTED_PROXIES_WHITE_LIST", tc.whiteList)
			eventFiler, _, address := startIamEventFiler(t)
			server, cm := newStandaloneTestServer(t, credential.StoreTypeMemory, address)

			ctx := context.Background()
			statement := policy_engine.PolicyStatement{
				Effect:   policy_engine.PolicyEffectAllow,
				Action:   policy_engine.NewStringOrStringSlice("iam:ListUsers"),
				Resource: policy_engine.NewStringOrStringSlicePtr("*"),
				Condition: policy_engine.PolicyConditions{
					"IpAddress": {"aws:SourceIp": policy_engine.NewStringOrStringSlice("10.0.0.0/8")},
				},
			}
			require.NoError(t, cm.CreatePolicy(ctx, "from-inside", policy_engine.PolicyDocument{Version: "2012-10-17", Statement: []policy_engine.PolicyStatement{statement}}))
			require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{
				Name:        "lister",
				PolicyNames: []string{"from-inside"},
				Credentials: []*iam_pb.Credential{{AccessKey: "AKIATESTFAKELISTER001", SecretKey: "testListerSecretFake000000000000000000000"}},
			}))
			require.NoError(t, cm.CreateUser(ctx, followAdmin()))
			eventFiler.changes <- filer.IamConfigDirectory + "/identities"
			waitForListUsers(t, server.URL, http.StatusOK)

			body := url.Values{"Action": {"ListUsers"}}.Encode()
			req, err := http.NewRequest(http.MethodPost, server.URL+"/", strings.NewReader(body))
			require.NoError(t, err)
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			req.Header.Set("X-Forwarded-For", tc.client)
			require.NoError(t, v4.NewSigner().SignHTTP(ctx,
				aws.Credentials{AccessKeyID: "AKIATESTFAKELISTER001", SecretAccessKey: "testListerSecretFake000000000000000000000"},
				req, fmt.Sprintf("%x", sha256.Sum256([]byte(body))), "iam", "us-east-1", time.Now()))
			resp, err := http.DefaultClient.Do(req)
			require.NoError(t, err)
			resp.Body.Close()
			require.Equal(t, tc.want, resp.StatusCode)
		})
	}
}
