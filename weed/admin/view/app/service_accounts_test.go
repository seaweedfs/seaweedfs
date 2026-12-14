package app

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/admin/dash"
)

func TestServiceAccountsCLIExampleUsesS3Endpoint(t *testing.T) {
	tests := []struct {
		endpoint string
		want     string
	}{
		{endpoint: "https://s3.example.com", want: "export AWS_ENDPOINT_URL=https://s3.example.com<"},
		{endpoint: "https://proxy.example.com/s3;v1", want: "export AWS_ENDPOINT_URL=&#39;https://proxy.example.com/s3;v1&#39;<"},
		{endpoint: "", want: "export AWS_ENDPOINT_URL=http://localhost:8333<"},
	}
	for _, tt := range tests {
		var buf bytes.Buffer
		if err := ServiceAccounts(dash.ServiceAccountsData{S3Endpoint: tt.endpoint}).Render(context.Background(), &buf); err != nil {
			t.Fatalf("render with endpoint %q: %v", tt.endpoint, err)
		}
		got := buf.String()
		if !strings.Contains(got, tt.want) {
			t.Errorf("endpoint %q: page is missing %q", tt.endpoint, tt.want)
		}
		if tt.endpoint != "" && strings.Contains(got, "localhost:8333") {
			t.Errorf("endpoint %q: page still shows localhost:8333", tt.endpoint)
		}
	}
}
