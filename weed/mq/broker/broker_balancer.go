package broker

import (
	"sync"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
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

// lockRing holds the master's filer lock ring until the balancer lock client
// exists, since the master sends the whole ring only when the broker connects.
type lockRing struct {
	sync.Mutex
	client  *cluster.LockClient
	servers []pb.ServerAddress
	version int64
}

func (r *lockRing) set(servers []pb.ServerAddress, version int64) {
	r.Lock()
	defer r.Unlock()
	if r.client != nil {
		r.client.SetRing(servers, version)
		return
	}
	r.servers, r.version = servers, version
}

func (r *lockRing) reset() {
	r.Lock()
	defer r.Unlock()
	if r.client != nil {
		r.client.ResetRing()
	}
}

func (r *lockRing) attach(client *cluster.LockClient) {
	r.Lock()
	defer r.Unlock()
	r.client = client
	if r.servers != nil {
		client.SetRing(r.servers, r.version)
	}
}
