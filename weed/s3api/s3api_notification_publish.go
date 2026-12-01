package s3api

import (
	"context"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3notification"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/request_id"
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

// sendNotificationTestEvents publishes s3:TestEvent to the topic of every
// target config names and returns the destinations whose target did not ack
// it within the publisher's wait.
func (s3a *S3ApiServer) sendNotificationTestEvents(r *http.Request, bucket string, config *s3notification.Configuration) []string {
	destinations := map[string][]string{}
	for _, rule := range config.Rules {
		destinations[rule.Target] = append(destinations[rule.Target], rule.Destination)
	}
	if len(destinations) == 0 {
		return nil
	}
	value, err := s3notification.TestEventMessage(bucket, request_id.GetFromRequest(r), time.Now().UnixNano())
	if err != nil {
		glog.Errorf("build test event for bucket %s: %v", bucket, err)
	}
	var mu sync.Mutex
	var failed []string
	var wg sync.WaitGroup
	for target, arns := range destinations {
		wg.Add(1)
		go func() {
			defer wg.Done()
			message := s3notification.Message{Target: target, Key: s3notification.MessageKey(bucket, ""), Value: value}
			if err == nil && s3a.notificationPublisher != nil && s3a.notificationPublisher.Publish(r.Context(), []s3notification.Message{message}) {
				return
			}
			mu.Lock()
			failed = append(failed, arns...)
			mu.Unlock()
		}()
	}
	wg.Wait()
	slices.Sort(failed)
	return slices.Compact(failed)
}

// syncNotificationPublisher gives every target in reg a publisher worker.
func (s3a *S3ApiServer) syncNotificationPublisher(reg *s3notification.Registry) {
	if s3a.notificationPublisher != nil {
		s3a.notificationPublisher.Sync(reg)
	}
}
