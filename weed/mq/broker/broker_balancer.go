package broker

import (
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// isLockOwner reports whether this broker holds an unexpired balancer lease.
func (b *MessageQueueBroker) isLockOwner() bool {
	lock := b.lockAsBalancer.Load()
	return lock != nil && lock.IsLocked()
}

// balancer is the broker that balancer-only requests are proxied to.
func (b *MessageQueueBroker) balancer() (pb.ServerAddress, error) {
	if lock := b.lockAsBalancer.Load(); lock != nil {
		owner := pb.ServerAddress(lock.LockOwner())
		// A lapsed lease still names this broker; proxying to itself would loop.
		if owner != "" && !owner.Equals(b.option.BrokerAddress()) {
			return owner, nil
		}
	}
	return "", status.Error(codes.Unavailable, "no broker balancer elected yet")
}

func (b *MessageQueueBroker) withBalancerClient(fn func(client mq_pb.SeaweedMessagingClient) error) error {
	balancer, err := b.balancer()
	if err != nil {
		return err
	}
	return b.withBrokerClient(false, balancer, fn)
}
