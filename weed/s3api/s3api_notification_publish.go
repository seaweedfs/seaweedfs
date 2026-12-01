package s3api

import (
	"context"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3notification"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const notificationBrokerListTimeout = 5 * time.Second

// notificationPublisher is what the gateway needs from s3notification.Publisher.
type notificationPublisher interface {
	Sync(reg *s3notification.Registry)
	Publish(ctx context.Context, messages []s3notification.Message) bool
	Close()
}

func (s3a *S3ApiServer) newNotificationPublisher() notificationPublisher {
	return s3notification.NewPublisher(s3a.notificationBrokers, security.LoadClientTLS(util.GetViper(), "grpc.msg_broker"))
}

// notificationBrokers lists the brokers a publisher bootstraps from: the one
// beside this gateway first, then every broker the masters know.
func (s3a *S3ApiServer) notificationBrokers() []string {
	var brokers []string
	seen := map[string]bool{}
	add := func(address string) {
		if address != "" && !seen[address] {
			seen[address] = true
			brokers = append(brokers, address)
		}
	}
	add(string(s3a.option.MqBroker))
	if s3a.masterClient == nil {
		return brokers
	}
	ctx, cancel := context.WithTimeout(context.Background(), notificationBrokerListTimeout)
	defer cancel()
	err := s3a.masterClient.WithClient(ctx, false, func(client master_pb.SeaweedClient) error {
		resp, err := client.ListClusterNodes(ctx, &master_pb.ListClusterNodesRequest{
			ClientType: cluster.BrokerType,
			FilerGroup: s3a.option.FilerGroup,
		})
		if err != nil {
			return err
		}
		for _, node := range resp.ClusterNodes {
			add(node.Address)
		}
		return nil
	})
	if err != nil {
		glog.V(1).Infof("list message queue brokers: %v", err)
	}
	return brokers
}

// syncNotificationPublisher gives every target in reg a publisher worker.
func (s3a *S3ApiServer) syncNotificationPublisher(reg *s3notification.Registry) {
	if s3a.notificationPublisher != nil {
		s3a.notificationPublisher.Sync(reg)
	}
}
