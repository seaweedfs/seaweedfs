package iamapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIamApiRenameTakesNoAccountAndNoStaticUser(t *testing.T) {
	ctx := context.Background()
	srv, cm, _ := iamApiServerWithCredentialManager()
	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))
	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "bob", Account: &iam_pb.Account{Id: "team-account"}}))
	cm.SetStaticIdentities([]*iam_pb.Identity{{Name: "root", Actions: []string{"Admin"}, IsStatic: true}})
	require.NoError(t, srv.iam.LoadS3ApiConfigurationFromCredentialManager())

	rename := func(name, newName string) *httptest.ResponseRecorder {
		form := url.Values{"Action": {"UpdateUser"}, "UserName": {name}, "NewUserName": {newName}}
		req, err := http.NewRequest(http.MethodPost, "/", strings.NewReader(form.Encode()))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rr := httptest.NewRecorder()
		srv.DoActions(rr, req)
		return rr
	}
	for _, newName := range []string{"anonymous", "admin", "team-account"} {
		rr := rename("alice", newName)
		assert.Equal(t, http.StatusConflict, rr.Code, newName)
		assert.Contains(t, rr.Body.String(), "EntityAlreadyExists", newName)
	}
	rr := rename("root", "carol")
	assert.Equal(t, http.StatusBadRequest, rr.Code)
	assert.Contains(t, rr.Body.String(), "UnmodifiableEntity")

	names, err := cm.ListUsers(ctx)
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"alice", "bob"}, names)
	assert.Equal(t, http.StatusOK, rename("alice", "carol").Code)
}
