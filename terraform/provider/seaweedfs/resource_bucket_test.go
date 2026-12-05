package seaweedfs

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-go/tftypes"
)

func TestBucketCreateDoesNotAdoptTakenBucket(t *testing.T) {
	ctx := context.Background()
	client := testIAMClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
		}
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`<Error><Code>BucketAlreadyExists</Code><Message>taken</Message></Error>`))
	})
	r := &bucketResource{client: client, data: &providerData{}}
	plan, state := testResourcePlan(ctx, r, map[string]tftypes.Value{
		"bucket": tftypes.NewValue(tftypes.String, "photos"),
	})
	resp := resource.CreateResponse{State: state}
	r.Create(ctx, resource.CreateRequest{Plan: plan}, &resp)
	if !resp.Diagnostics.HasError() || !strings.Contains(resp.Diagnostics.Errors()[0].Detail(), "terraform import") {
		t.Fatalf("diagnostics = %v, want an import hint", resp.Diagnostics)
	}
}
