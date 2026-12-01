package broker

import (
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// balancerSettleTime outlasts a broker's lock retry (5 x LiveLockTTL/2) plus its
// reconnect, so a new balancer does not take a broker still reconnecting for dead.
const balancerSettleTime = 30 * time.Second

func (b *MessageQueueBroker) balancerSettled() bool {
	return time.Now().After(b.balancerSettleDeadline())
}

// balancerSettleDeadline counts from the first sight of the current lease. A
// regained lease has a new generation; a renewal keeps it.
func (b *MessageQueueBroker) balancerSettleDeadline() time.Time {
	var generation int64
	if lock := b.lockAsBalancer.Load(); lock != nil {
		generation = lock.Generation()
	}
	return b.settleDeadline(generation, time.Now())
}

// balancerSettle is the balancer lease the settle window counts from.
type balancerSettle struct {
	sync.Mutex
	generation int64
	since      time.Time
}

func (b *MessageQueueBroker) settleDeadline(generation int64, now time.Time) time.Time {
	s := &b.balancerSettle
	s.Lock()
	defer s.Unlock()
	if s.since.IsZero() || generation != s.generation {
		s.generation, s.since = generation, now
	}
	return s.since.Add(balancerSettleTime)
}

// topicConfExpiry ends a config validated at validatedAt by a settling balancer
// at the settle deadline, so the repair it skipped runs as soon as it may, even
// when the deadline passed before the config was cached.
func (b *MessageQueueBroker) topicConfExpiry(validatedAt time.Time) time.Time {
	if b.isLockOwner() {
		return cacheExpiry(validatedAt, b.topicCacheTTL, b.balancerSettleDeadline())
	}
	return validatedAt.Add(b.topicCacheTTL)
}

func cacheExpiry(now time.Time, ttl time.Duration, settleDeadline time.Time) time.Time {
	if expiry := now.Add(ttl); !now.Before(settleDeadline) || expiry.Before(settleDeadline) {
		return expiry
	}
	return settleDeadline
}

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

// reset drops the version gate: ring versions count per master.
func (r *lockRing) reset() {
	r.Lock()
	defer r.Unlock()
	if r.client != nil {
		r.client.ResetRing()
		return
	}
	r.version = 0
}

func (r *lockRing) attach(client *cluster.LockClient) {
	r.Lock()
	defer r.Unlock()
	r.client = client
	if r.servers != nil {
		client.SetRing(r.servers, r.version)
	}
}
