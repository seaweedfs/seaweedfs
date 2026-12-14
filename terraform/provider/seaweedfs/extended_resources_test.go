package seaweedfs

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

func TestS3TablesRequestUsesS3TablesSigningScope(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodPut || req.URL.Path != "/buckets" {
			t.Errorf("request = %s %s, want PUT /buckets", req.Method, req.URL.Path)
		}
		if !strings.Contains(req.Header.Get("Authorization"), "/s3tables/aws4_request") {
			t.Errorf("Authorization scope = %q, want s3tables service", req.Header.Get("Authorization"))
		}
		body, err := io.ReadAll(req.Body)
		if err != nil {
			t.Errorf("read request body: %v", err)
			return
		}
		var request struct {
			Name   string            `json:"name"`
			Format string            `json:"format"`
			Tags   map[string]string `json:"tags"`
		}
		if err := json.Unmarshal(body, &request); err != nil {
			t.Errorf("decode request body: %v", err)
			return
		}
		if request.Name != "lake" || request.Format != "ICEBERG" || request.Tags["env"] != "test" {
			t.Errorf("request body = %#v", request)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"arn":"arn:aws:s3tables:us-east-1:123456789012:bucket/lake"}`))
	}))
	defer server.Close()

	client, err := newIAMClient(iamClientConfig{
		Endpoint:  server.URL,
		Region:    "us-east-1",
		AccessKey: "test-key",
		SecretKey: "test-secret",
	})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	arn, err := client.CreateS3TableBucket(context.Background(), "lake", "ICEBERG", map[string]string{"env": "test"})
	if err != nil {
		t.Fatalf("create table bucket: %v", err)
	}
	if arn != "arn:aws:s3tables:us-east-1:123456789012:bucket/lake" {
		t.Fatalf("ARN = %q", arn)
	}
}

func TestS3TablesJSONNotFoundErrorsAreRecognized(t *testing.T) {
	t.Parallel()

	err := parseAPIError(http.StatusNotFound, []byte(`{"__type":"com.amazonaws.s3tables#NoSuchTable","message":"not found"}`))
	if !isNoSuchS3TablesEntityError(err) {
		t.Fatalf("expected S3 Tables not-found error, got %v", err)
	}
}

func TestIAMGroupAndRoleClientResponses(t *testing.T) {
	t.Parallel()

	trustPolicy := `{"Version":"2012-10-17","Statement":[]}`
	encodedTrustPolicy := url.QueryEscape(trustPolicy)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, err := io.ReadAll(req.Body)
		if err != nil {
			t.Errorf("read request body: %v", err)
			return
		}
		values, err := url.ParseQuery(string(body))
		if err != nil {
			t.Errorf("parse IAM request: %v", err)
			return
		}
		switch values.Get("Action") {
		case "GetGroup":
			_, _ = fmt.Fprint(w, `<GetGroupResponse><GetGroupResult><Group><GroupName>operators</GroupName></Group><Users><member><UserName>alice</UserName></member><member><UserName>bob</UserName></member></Users></GetGroupResult></GetGroupResponse>`)
		case "GetRole":
			_, _ = fmt.Fprintf(w, `<GetRoleResponse><GetRoleResult><Role><RoleName>reader</RoleName><Arn>arn:aws:iam:::role/reader</Arn><AssumeRolePolicyDocument>%s</AssumeRolePolicyDocument><MaxSessionDuration>3600</MaxSessionDuration></Role></GetRoleResult></GetRoleResponse>`, encodedTrustPolicy)
		default:
			t.Errorf("unexpected IAM action %q", values.Get("Action"))
		}
	}))
	defer server.Close()

	client, err := newIAMClient(iamClientConfig{
		Endpoint:  server.URL,
		Region:    "us-east-1",
		AccessKey: "test-key",
		SecretKey: "test-secret",
	})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	group, err := client.GetGroup(context.Background(), "operators")
	if err != nil {
		t.Fatalf("get group: %v", err)
	}
	if group.Name != "operators" || len(group.Users) != 2 || group.Users[1].Name != "bob" {
		t.Fatalf("group response = %#v", group)
	}
	role, err := client.GetRole(context.Background(), "reader")
	if err != nil {
		t.Fatalf("get role: %v", err)
	}
	if role.Name != "reader" || role.AssumeRolePolicy != trustPolicy || role.MaxSessionDuration != 3600 {
		t.Fatalf("role response = %#v", role)
	}
}

func TestIAMImportIDParsers(t *testing.T) {
	t.Parallel()

	if name, err := parseIAMImportID("reader-role"); err != nil || name != "reader-role" {
		t.Fatalf("parse IAM ID = %q, %v", name, err)
	}
	if _, err := iamPolicyNameFromARN("arn:aws:iam:::policy/"); err == nil {
		t.Fatal("expected invalid empty policy name error")
	}
	if name, err := iamPolicyNameFromARN("arn:aws:iam:::policy/ReadOnly"); err != nil || name != "ReadOnly" {
		t.Fatalf("parse policy ARN = %q, %v", name, err)
	}
}

func TestExpirationToUnix(t *testing.T) {
	t.Parallel()

	unix, err := expirationToUnix("2030-01-02T03:04:05Z")
	if err != nil {
		t.Fatalf("expirationToUnix() error = %v", err)
	}
	if unix != "1893553445" {
		t.Fatalf("expiration = %s, want 1893553445", unix)
	}
	if _, err := expirationToUnix("not-a-time"); err == nil {
		t.Fatal("expected malformed expiration error")
	}
}

func TestDecodeIAMDocument(t *testing.T) {
	t.Parallel()

	raw := `{"Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/a+b/100%/*"}]}`
	for name, document := range map[string]string{
		"raw JSON":      raw,
		"path escaped":  url.PathEscape(raw),
		"query escaped": strings.ReplaceAll(url.QueryEscape(raw), "+", "%20"),
	} {
		decoded, err := decodeIAMDocument(document)
		if err != nil {
			t.Fatalf("%s: decode: %v", name, err)
		}
		if decoded != raw {
			t.Fatalf("%s: decoded %q, want %q", name, decoded, raw)
		}
	}
}

func TestValidateOIDCProviderSettings(t *testing.T) {
	valid := []string{"abc"}
	if err := validateOIDCProviderSettings("https://issuer.example", valid, valid); err != nil {
		t.Fatalf("valid settings rejected: %v", err)
	}
	for name, err := range map[string]error{
		"empty thumbprint":  validateOIDCProviderSettings("https://issuer.example", valid, []string{"", "abc"}),
		"empty client id":   validateOIDCProviderSettings("https://issuer.example", []string{"", "abc"}, valid),
		"no thumbprints":    validateOIDCProviderSettings("https://issuer.example", valid, nil),
		"padded url":        validateOIDCProviderSettings(" https://issuer.example", valid, valid),
		"padded thumbprint": validateOIDCProviderSettings("https://issuer.example", valid, []string{"abc "}),
	} {
		if err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}
