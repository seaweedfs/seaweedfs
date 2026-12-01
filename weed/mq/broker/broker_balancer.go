package broker

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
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

// assignmentRepairInterval is how soon after a broker joins the balancer repairs
// the assignments that broker can now take part in.
var assignmentRepairInterval = 15 * time.Second

// loopRepairAssignments repairs every topic's assignments after brokers join the
// balancer, so a leader-only partition gains a follower, and hands each new
// generation to its leader. A lookup repairs only the topic it reads, and clients
// that stay connected do not look up again.
func (b *MessageQueueBroker) loopRepairAssignments() {
	ticker := time.NewTicker(assignmentRepairInterval)
	defer ticker.Stop()
	var repaired int64
	for {
		select {
		case <-b.ctx.Done():
			return
		case <-ticker.C:
		case <-b.generationsPending:
		}
		repaired = b.repairAssignmentsAfterJoins(b.ctx, repaired)
	}
}

// repairAssignmentsAfterJoins sends the pending generations that are due and, once
// brokers have joined since the repaired count, repairs every topic. It returns the
// join count fully repaired: a join is done only once every leader took its new generation.
func (b *MessageQueueBroker) repairAssignmentsAfterJoins(ctx context.Context, repaired int64) int64 {
	b.deliverPendingGenerations(ctx)
	joins := b.PubBalancer.Joins()
	if joins == repaired || !b.isLockOwner() || !b.balancerSettled() {
		return repaired
	}
	if err := b.repairAssignments(ctx); err != nil {
		glog.Warningf("repair topic assignments: %v", err)
		return repaired
	}
	b.deliverPendingGenerations(ctx)
	if b.pendingGenerations.count() > 0 {
		return repaired
	}
	return joins
}

// generationRetryLimit caps the backoff between handing a refused generation to its leader again.
const generationRetryLimit = 2 * time.Minute

type pendingGenerations struct {
	sync.Mutex
	byPartition map[string]*pendingGeneration
}

type pendingGeneration struct {
	topic      topic.Topic
	assignment *mq_pb.BrokerPartitionAssignment
	attempts   int
	retryAt    time.Time
}

func pendingGenerationKey(t topic.Topic, p *schema_pb.Partition) string {
	return fmt.Sprintf("%s %d-%d", t, p.GetRangeStart(), p.GetRangeStop())
}

// add records a saved generation, replacing an older one of the same partition.
func (s *pendingGenerations) add(t topic.Topic, assignment *mq_pb.BrokerPartitionAssignment) {
	s.Lock()
	defer s.Unlock()
	if s.byPartition == nil {
		s.byPartition = make(map[string]*pendingGeneration)
	}
	key := pendingGenerationKey(t, assignment.Partition)
	if existing, found := s.byPartition[key]; found && existing.assignment.Epoch >= assignment.Epoch {
		return
	}
	s.byPartition[key] = &pendingGeneration{topic: t, assignment: assignment}
}

func (s *pendingGenerations) due(now time.Time) (due []*pendingGeneration) {
	s.Lock()
	defer s.Unlock()
	for _, g := range s.byPartition {
		if !now.Before(g.retryAt) {
			due = append(due, g)
		}
	}
	return due
}

// sent drops g once delivered or superseded, and otherwise backs off before the next try.
func (s *pendingGenerations) sent(g *pendingGeneration, done bool) {
	s.Lock()
	defer s.Unlock()
	key := pendingGenerationKey(g.topic, g.assignment.Partition)
	if s.byPartition[key] != g {
		return
	}
	if done {
		delete(s.byPartition, key)
		return
	}
	g.attempts++
	g.retryAt = time.Now().Add(min(assignmentRepairInterval<<min(g.attempts, 10), generationRetryLimit))
}

func (s *pendingGenerations) count() int {
	s.Lock()
	defer s.Unlock()
	return len(s.byPartition)
}

// deliverPendingGenerations hands each due generation to its leader, until the leader
// takes it or topic.conf has moved past it.
func (b *MessageQueueBroker) deliverPendingGenerations(ctx context.Context) {
	for _, g := range b.pendingGenerations.due(time.Now()) {
		err := b.deliverGeneration(ctx, g.topic, g.assignment)
		if err != nil {
			glog.Warningf("hand topic %s partition %v epoch %d to %s: %v", g.topic, g.assignment.Partition, g.assignment.Epoch, g.assignment.LeaderBroker, err)
		}
		b.pendingGenerations.sent(g, err == nil || errors.Is(err, errGenerationSuperseded))
	}
}

var errGenerationSuperseded = errors.New("generation superseded")

func (b *MessageQueueBroker) deliverGeneration(ctx context.Context, t topic.Topic, assignment *mq_pb.BrokerPartitionAssignment) error {
	// another balancer, or a reported broken pair, may have saved a newer generation meanwhile
	conf, err := b.fca.ReadTopicConfFromFiler(t)
	if errors.Is(err, filer_pb.ErrNotFound) {
		return errGenerationSuperseded
	}
	if err != nil {
		return err
	}
	current := slices.IndexFunc(conf.BrokerPartitionAssignments, func(a *mq_pb.BrokerPartitionAssignment) bool {
		return b.partitionsMatch(a.Partition, assignment.Partition)
	})
	if current < 0 || conf.BrokerPartitionAssignments[current].Epoch != assignment.Epoch {
		return errGenerationSuperseded
	}
	ctx, cancel := context.WithTimeout(ctx, generationReportTimeout)
	defer cancel()
	return b.withBrokerClient(false, pb.ServerAddress(assignment.LeaderBroker), func(client mq_pb.SeaweedMessagingClient) error {
		_, err := client.AssignTopicPartitions(ctx, &mq_pb.AssignTopicPartitionsRequest{
			Topic:                      t.ToPbTopic(),
			BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{assignment},
			IsLeader:                   true,
		})
		return err
	})
}

func (b *MessageQueueBroker) repairAssignments(ctx context.Context) error {
	resp, err := b.ListTopics(ctx, &mq_pb.ListTopicsRequest{})
	if err != nil {
		return err
	}
	var errs []error
	for _, pbTopic := range resp.Topics {
		if err := b.repairTopicAssignments(topic.FromPbTopic(pbTopic)); err != nil {
			errs = append(errs, fmt.Errorf("topic %v: %w", pbTopic, err))
		}
	}
	return errors.Join(errs...)
}

func (b *MessageQueueBroker) repairTopicAssignments(t topic.Topic) error {
	b.topicConfLock.Lock()
	defer b.topicConfLock.Unlock()
	conf, err := b.fca.ReadTopicConfFromFiler(t)
	if errors.Is(err, filer_pb.ErrNotFound) {
		// only in memory, not configured yet
		return nil
	}
	if err != nil {
		return err
	}
	return b.ensureTopicActiveAssignments(t, conf)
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
