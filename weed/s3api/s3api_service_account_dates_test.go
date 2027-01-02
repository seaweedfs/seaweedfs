package s3api

import (
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/require"
)

func TestServiceAccountDatesAreUTC(t *testing.T) {
	inOtherZone(t)
	config := &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{{Name: "parent"}}}
	api := &EmbeddedIamApi{iam: &IdentityAccessManagement{}}
	expiration := time.Now().Add(time.Hour).Unix()

	created, iamErr := api.CreateServiceAccount(config, url.Values{"ParentUser": {"parent"}, "Expiration": {strconv.FormatInt(expiration, 10)}}, "admin")
	require.Nil(t, iamErr)
	id := created.CreateServiceAccountResult.ServiceAccount.ServiceAccountId
	got, iamErr := api.GetServiceAccount(config, url.Values{"ServiceAccountId": {id}})
	require.Nil(t, iamErr)
	listed := api.ListServiceAccounts(config, url.Values{}).ListServiceAccountsResult.ServiceAccounts
	require.Len(t, listed, 1)

	const utc = "2006-01-02T15:04:05Z"
	for name, account := range map[string]*iamServiceAccountInfo{
		"create": &created.CreateServiceAccountResult.ServiceAccount,
		"get":    &got.GetServiceAccountResult.ServiceAccount,
		"list":   listed[0],
	} {
		require.Equal(t, time.Unix(config.ServiceAccounts[0].CreatedAt, 0).UTC().Format(utc), account.CreateDate, name)
		require.NotNil(t, account.Expiration, name)
		require.Equal(t, time.Unix(expiration, 0).UTC().Format(utc), *account.Expiration, name)
	}
}
