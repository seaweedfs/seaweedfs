package s3tables

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A bucket policy Deny that names the table ARN refuses the action on an
// existing table, as it does on a missing one, except to the admin.
func TestAuthorizeTableActionsBucketDenyOnTable(t *testing.T) {
	fs, manager := startRenameManager(t)
	manager.SetTrusted(false)
	manager.SetDefaultAllow(false)

	bucketMeta, _ := json.Marshal(tableBucketMetadata{Name: renameTestBucket, OwnerAccountID: DefaultAccountID})
	fs.Put(TablesPath, renameTestBucket, map[string][]byte{
		ExtendedKeyTableBucket: []byte("{}"),
		ExtendedKeyMetadata:    bucketMeta,
		ExtendedKeyPolicy: []byte(fmt.Sprintf(
			`{"Statement":[{"Effect":"Deny","Principal":"*","Action":"s3tables:PutTableData","Resource":%q}]}`,
			mustBucketARN(t)+"/table/*")),
	})

	var actions []string
	for _, action := range PutRowsActions {
		actions = append(actions, "s3tables:"+action)
	}
	identity := &testIdentity{Name: "reader", Account: &testIdentityAccount{Id: "reader"}, Actions: actions}
	authorize := func(table string, want []string) error {
		req, err := newManagerRequest(s3_constants.SetIdentityInContext(assignedCtx(), identity), "PutRows", nil, "reader")
		require.NoError(t, err)
		_, err = manager.handler.AuthorizeTableActions(req, NewManagerClient(fs.Client), mustBucketARN(t)+"/table/ns/"+table, want)
		return err
	}

	var authErr *AuthError
	require.ErrorAs(t, authorize("t", PutRowsActions), &authErr)
	assert.Equal(t, "PutTableData", authErr.Operation)
	require.ErrorAs(t, authorize("ghost", PutRowsActions), &authErr)
	assert.Equal(t, "PutTableData", authErr.Operation)
	assert.NoError(t, authorize("t", []string{"GetTableData"}))

	identity = &testIdentity{Name: "admin", Account: &testIdentityAccount{Id: s3_constants.AccountAdminId}, Actions: []string{"s3tables:*"}}
	assert.NoError(t, authorize("t", PutRowsActions), "the admin bypass outranks the bucket policy Deny")
}
