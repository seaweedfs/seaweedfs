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
		name          string
		failFirst     bool
		wantError     bool
		wantStateName string
	}{
		{name: "collision on first attempt", wantError: true},
		{name: "retried create that already committed", failFirst: true, wantStateName: "alice"},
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
				case "GetUser":
					_, _ = w.Write([]byte(`<GetUserResponse><GetUserResult><User><Path>/</Path><UserName>alice</UserName><UserId>uid-1</UserId><Arn>arn:aws:iam:::user/alice</Arn></User></GetUserResult></GetUserResponse>`))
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
			if resp.Diagnostics.HasError() != tc.wantError {
				t.Fatalf("diagnostics = %v, want error %v", resp.Diagnostics, tc.wantError)
			}
			var got iamUserResourceModel
			if !resp.State.Raw.IsNull() {
				resp.Diagnostics.Append(resp.State.Get(ctx, &got)...)
			}
			if got.Name.ValueString() != tc.wantStateName {
				t.Fatalf("state name = %q, want %q", got.Name.ValueString(), tc.wantStateName)
			}
		})
	}
}
