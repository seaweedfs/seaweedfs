package s3api

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNotificationBrokersStartWithTheGatewaysOwn(t *testing.T) {
	s3a := &S3ApiServer{option: &S3ApiServerOption{MqBroker: "10.0.0.1:17777"}}
	require.Equal(t, []string{"10.0.0.1:17777"}, s3a.notificationBrokers())

	none := &S3ApiServer{option: &S3ApiServerOption{}}
	require.Empty(t, none.notificationBrokers())
}
