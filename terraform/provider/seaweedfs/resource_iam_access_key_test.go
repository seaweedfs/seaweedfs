package seaweedfs

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-go/tftypes"
)

func TestIAMAccessKeyCreateDoesNotRetryOverACommittedKey(t *testing.T) {
	ctx := context.Background()
	keys := []string{"EXISTING"}
	creates := 0
	client := testIAMClient(t, func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		switch r.Form.Get("Action") {
		case "ListAccessKeys":
			var members strings.Builder
			for _, id := range keys {
				members.WriteString(`<member><UserName>alice</UserName><AccessKeyId>` + id + `</AccessKeyId><Status>Active</Status></member>`)
			}
			_, _ = w.Write([]byte(`<ListAccessKeysResponse><ListAccessKeysResult><AccessKeyMetadata>` + members.String() + `</AccessKeyMetadata></ListAccessKeysResult></ListAccessKeysResponse>`))
		case "CreateAccessKey":
			creates++
			keys = append(keys, "ORPHAN")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`<ErrorResponse><Error><Code>ServiceFailure</Code><Message>deadline exceeded</Message></Error></ErrorResponse>`))
		default:
			t.Errorf("unexpected action %s", r.Form.Get("Action"))
		}
	})
	r := &iamAccessKeyResource{client: client, data: &providerData{}}
	plan, state := testResourcePlan(ctx, r, map[string]tftypes.Value{
		"user_name": tftypes.NewValue(tftypes.String, "alice"),
	})
	resp := resource.CreateResponse{State: state}
	r.Create(ctx, resource.CreateRequest{Plan: plan}, &resp)
	if !resp.Diagnostics.HasError() {
		t.Fatal("expected create to fail")
	}
	if creates != 1 {
		t.Fatalf("CreateAccessKey called %d times, want 1", creates)
	}
	if detail := resp.Diagnostics.Errors()[0].Detail(); !strings.Contains(detail, "ORPHAN") {
		t.Fatalf("diagnostic %q does not name the orphaned key", detail)
	}
}

func TestIAMAccessKeyCreateReportsKeyCommittedByCanceledRequest(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	keys := []string{"EXISTING"}
	creates := 0
	client := testIAMClient(t, func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		switch r.Form.Get("Action") {
		case "ListAccessKeys":
			var members strings.Builder
			for _, id := range keys {
				members.WriteString(`<member><UserName>alice</UserName><AccessKeyId>` + id + `</AccessKeyId><Status>Active</Status></member>`)
			}
			_, _ = w.Write([]byte(`<ListAccessKeysResponse><ListAccessKeysResult><AccessKeyMetadata>` + members.String() + `</AccessKeyMetadata></ListAccessKeysResult></ListAccessKeysResponse>`))
		case "CreateAccessKey":
			creates++
			keys = append(keys, "ORPHAN")
			cancel()
			<-r.Context().Done()
		default:
			t.Errorf("unexpected action %s", r.Form.Get("Action"))
		}
	})
	r := &iamAccessKeyResource{client: client, data: &providerData{}}
	plan, state := testResourcePlan(ctx, r, map[string]tftypes.Value{
		"user_name": tftypes.NewValue(tftypes.String, "alice"),
	})
	resp := resource.CreateResponse{State: state}
	r.Create(ctx, resource.CreateRequest{Plan: plan}, &resp)
	if !resp.Diagnostics.HasError() {
		t.Fatal("expected create to fail")
	}
	if creates != 1 {
		t.Fatalf("CreateAccessKey called %d times, want 1", creates)
	}
	if detail := resp.Diagnostics.Errors()[0].Detail(); !strings.Contains(detail, "ORPHAN") {
		t.Fatalf("diagnostic %q does not name the orphaned key", detail)
	}
}

func TestIAMAccessKeyCreateRetriesUntilUserIsVisible(t *testing.T) {
	ctx := context.Background()
	creates := 0
	client := testIAMClient(t, func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		switch r.Form.Get("Action") {
		case "ListAccessKeys":
			_, _ = w.Write([]byte(`<ListAccessKeysResponse><ListAccessKeysResult><AccessKeyMetadata></AccessKeyMetadata></ListAccessKeysResult></ListAccessKeysResponse>`))
		case "CreateAccessKey":
			creates++
			if creates == 1 {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`<ErrorResponse><Error><Code>NoSuchEntity</Code><Message>no user</Message></Error></ErrorResponse>`))
				return
			}
			_, _ = w.Write([]byte(`<CreateAccessKeyResponse><CreateAccessKeyResult><AccessKey><UserName>alice</UserName><AccessKeyId>NEW</AccessKeyId><SecretAccessKey>secret</SecretAccessKey><Status>Active</Status></AccessKey></CreateAccessKeyResult></CreateAccessKeyResponse>`))
		default:
			t.Errorf("unexpected action %s", r.Form.Get("Action"))
		}
	})
	r := &iamAccessKeyResource{client: client, data: &providerData{}}
	plan, state := testResourcePlan(ctx, r, map[string]tftypes.Value{
		"user_name": tftypes.NewValue(tftypes.String, "alice"),
	})
	resp := resource.CreateResponse{State: state}
	r.Create(ctx, resource.CreateRequest{Plan: plan}, &resp)
	if resp.Diagnostics.HasError() {
		t.Fatalf("create failed: %v", resp.Diagnostics)
	}
	var got iamAccessKeyResourceModel
	resp.Diagnostics.Append(resp.State.Get(ctx, &got)...)
	if creates != 2 || got.AccessKeyID.ValueString() != "NEW" {
		t.Fatalf("creates = %d, access key = %q; want 2 and NEW", creates, got.AccessKeyID.ValueString())
	}
}
