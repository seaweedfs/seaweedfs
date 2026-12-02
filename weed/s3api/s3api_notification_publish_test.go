package s3api

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
)

func TestNotificationBrokersStartWithTheGatewaysOwn(t *testing.T) {
	s3a := &S3ApiServer{option: &S3ApiServerOption{MqBroker: "10.0.0.1:17777"}}
	require.Equal(t, []string{"10.0.0.1:17777"}, s3a.notificationBrokers())

	none := &S3ApiServer{option: &S3ApiServerOption{}}
	require.Empty(t, none.notificationBrokers())
}

func TestABadBrokerTLSConfigTurnsNotificationsOff(t *testing.T) {
	v := util.GetViper()
	v.Set("grpc.msg_broker.cert", "/nonexistent/broker.crt")
	t.Cleanup(func() { v.Set("grpc.msg_broker.cert", "") })

	s3a := &S3ApiServer{option: &S3ApiServerOption{}}
	require.Nil(t, s3a.newNotificationPublisher(), "a cert without its key must leave notifications off, not stop the gateway")

	v.Set("grpc.msg_broker.cert", "")
	publisher := s3a.newNotificationPublisher()
	require.NotNil(t, publisher)
	publisher.Close()
}
