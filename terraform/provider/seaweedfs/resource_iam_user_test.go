package seaweedfs

import (
	"context"
	"net/http"
	"testing"

	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-go/tftypes"
)

func TestIAMUserCreateRejectsExistingUser(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name        string
		failFirst   bool
		wantSummary string
	}{
		{name: "collision on first attempt", wantSummary: "IAM user already exists"},
		{name: "retried create that may have committed", failFirst: true, wantSummary: "IAM user creation outcome unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			creates := 0
			client := testIAMClient(t, func(w http.ResponseWriter, r *http.Request) {
				_ = r.ParseForm()
				switch r.Form.Get("Action") {
				case "CreateUser":
					creates++
					if tc.failFirst && creates == 1 {
						w.WriteHeader(http.StatusInternalServerError)
						_, _ = w.Write([]byte(`<ErrorResponse><Error><Code>ServiceFailure</Code><Message>timeout</Message></Error></ErrorResponse>`))
						return
					}
					w.WriteHeader(http.StatusConflict)
					_, _ = w.Write([]byte(`<ErrorResponse><Error><Code>EntityAlreadyExists</Code><Message>exists</Message></Error></ErrorResponse>`))
				default:
					t.Errorf("unexpected action %s", r.Form.Get("Action"))
				}
			})
			r := &iamUserResource{client: client, data: &providerData{}}
			plan, state := testResourcePlan(ctx, r, map[string]tftypes.Value{
				"name": tftypes.NewValue(tftypes.String, "alice"),
				"path": tftypes.NewValue(tftypes.String, "/"),
			})
			resp := resource.CreateResponse{State: state}
			r.Create(ctx, resource.CreateRequest{Plan: plan}, &resp)
			if !resp.Diagnostics.HasError() || resp.Diagnostics.Errors()[0].Summary() != tc.wantSummary {
				t.Fatalf("diagnostics = %v, want error %q", resp.Diagnostics, tc.wantSummary)
			}
			if !resp.State.Raw.IsNull() {
				var got iamUserResourceModel
				resp.Diagnostics.Append(resp.State.Get(ctx, &got)...)
				if got.Name.ValueString() != "" {
					t.Fatalf("state adopted user %q", got.Name.ValueString())
				}
			}
		})
	}
}
