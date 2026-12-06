package seaweedfs

import (
	"context"
	"net/http"
	"testing"
)

func TestIAMGroupMembershipKeepsOldMemberWhenAddFails(t *testing.T) {
	members := map[string]bool{"alice": true}
	client := testIAMClient(t, func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		switch r.Form.Get("Action") {
		case "GetGroup":
			body := `<GetGroupResponse><GetGroupResult><Group><GroupName>g</GroupName></Group><Users>`
			for name := range members {
				body += `<member><UserName>` + name + `</UserName></member>`
			}
			_, _ = w.Write([]byte(body + `</Users></GetGroupResult></GetGroupResponse>`))
		case "AddUserToGroup":
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`<ErrorResponse><Error><Code>NoSuchEntity</Code><Message>no user</Message></Error></ErrorResponse>`))
		case "RemoveUserFromGroup":
			delete(members, r.Form.Get("UserName"))
			_, _ = w.Write([]byte(`<RemoveUserFromGroupResponse></RemoveUserFromGroupResponse>`))
		default:
			t.Errorf("unexpected action %s", r.Form.Get("Action"))
		}
	})
	r := &iamGroupMembershipResource{client: client}
	if err := r.reconcile(context.Background(), "g", []string{"bob"}); err == nil {
		t.Fatal("expected the failed add to be reported")
	}
	if !members["alice"] {
		t.Fatal("existing member was removed before the replacement was added")
	}
}
