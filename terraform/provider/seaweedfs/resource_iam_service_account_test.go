package seaweedfs

import (
	"context"
	"net/http"
	"testing"

	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-go/tftypes"
)

func TestIAMServiceAccountUpdateOmitsUnchangedExpiration(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name           string
		planExpiration string
		wantSent       bool
		wantValue      string
	}{
		{name: "unchanged", planExpiration: "2020-01-01T00:00:00Z"},
		{name: "same instant in another zone", planExpiration: "2020-01-01T01:00:00+01:00"},
		{name: "cleared", planExpiration: "", wantSent: true, wantValue: ""},
		{name: "changed", planExpiration: "2040-01-01T00:00:00Z", wantSent: true, wantValue: "2208988800"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sent, sentValue := false, ""
			client := testIAMClient(t, func(w http.ResponseWriter, r *http.Request) {
				_ = r.ParseForm()
				switch r.Form.Get("Action") {
				case "UpdateServiceAccount":
					_, sent = r.PostForm["Expiration"]
					sentValue = r.PostForm.Get("Expiration")
					_, _ = w.Write([]byte(`<UpdateServiceAccountResponse></UpdateServiceAccountResponse>`))
				case "GetServiceAccount":
					_, _ = w.Write([]byte(`<GetServiceAccountResponse><GetServiceAccountResult><ServiceAccount><ServiceAccountId>sa:alice:1</ServiceAccountId><ParentUser>alice</ParentUser><Description>new</Description><AccessKeyId>AK</AccessKeyId><Status>Active</Status><Expiration>2020-01-01T00:00:00Z</Expiration></ServiceAccount></GetServiceAccountResult></GetServiceAccountResponse>`))
				default:
					t.Errorf("unexpected action %s", r.Form.Get("Action"))
				}
			})
			r := &iamServiceAccountResource{client: client, data: &providerData{}}
			common := map[string]tftypes.Value{
				"id":                 tftypes.NewValue(tftypes.String, "sa:alice:1"),
				"service_account_id": tftypes.NewValue(tftypes.String, "sa:alice:1"),
				"parent_user":        tftypes.NewValue(tftypes.String, "alice"),
				"status":             tftypes.NewValue(tftypes.String, "Active"),
				"access_key_id":      tftypes.NewValue(tftypes.String, "AK"),
				"secret_key":         tftypes.NewValue(tftypes.String, "secret"),
			}
			stateValues := map[string]tftypes.Value{
				"description": tftypes.NewValue(tftypes.String, "old"),
				"expiration":  tftypes.NewValue(tftypes.String, "2020-01-01T00:00:00Z"),
			}
			planValues := map[string]tftypes.Value{
				"description": tftypes.NewValue(tftypes.String, "new"),
				"expiration":  tftypes.NewValue(tftypes.String, tc.planExpiration),
			}
			for k, v := range common {
				stateValues[k] = v
				planValues[k] = v
			}
			plan, _ := testResourcePlan(ctx, r, planValues)
			state := testResourceState(ctx, r, stateValues)
			resp := resource.UpdateResponse{State: state}
			r.Update(ctx, resource.UpdateRequest{Plan: plan, State: state}, &resp)
			if resp.Diagnostics.HasError() {
				t.Fatalf("update: %v", resp.Diagnostics)
			}
			if sent != tc.wantSent || sentValue != tc.wantValue {
				t.Fatalf("Expiration sent=%v value=%q, want sent=%v value=%q", sent, sentValue, tc.wantSent, tc.wantValue)
			}
			var got iamServiceAccountResourceModel
			resp.Diagnostics.Append(resp.State.Get(ctx, &got)...)
			if tc.name == "same instant in another zone" && got.Expiration.ValueString() != tc.planExpiration {
				t.Fatalf("state expiration = %q, want the configured %q", got.Expiration.ValueString(), tc.planExpiration)
			}
		})
	}
}
