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
	"github.com/seaweedfs/seaweedfs/weed/mq/pub_balancer"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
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
	return b.settleDeadline(b.balancerLease(), time.Now())
}

// balancerLease is the generation of the balancer lease this broker last saw.
func (b *MessageQueueBroker) balancerLease() (generation int64) {
	if lock := b.lockAsBalancer.Load(); lock != nil {
		generation = lock.Generation()
	}
	return generation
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
	if !b.isLockOwner() || !b.balancerSettled() {
		return repaired
	}
	if err := b.requeueReportedBrokers(ctx, b.balancerLease(), b.PubBalancer.ReportedBrokers()); err != nil {
		glog.Warningf("requeue held generations: %v", err)
		return repaired
	}
	joins := b.PubBalancer.Joins()
	if joins == repaired {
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
	// the broker connections whose loaded partitions were requeued under scannedLease;
	// a reconnect brings new stats, so it is scanned again
	scannedLease   int64
	scannedBrokers map[*pub_balancer.BrokerStats]bool
}

// unscanned picks the reported connections not requeued under lease yet.
func (s *pendingGenerations) unscanned(lease int64, reported map[string]*pub_balancer.BrokerStats) map[string]*pub_balancer.BrokerStats {
	s.Lock()
	defer s.Unlock()
	if s.scannedBrokers == nil || s.scannedLease != lease {
		s.scannedLease, s.scannedBrokers = lease, make(map[*pub_balancer.BrokerStats]bool)
	}
	// a connection no longer reported has ended, and its reconnect brings new stats
	current := make(map[*pub_balancer.BrokerStats]bool, len(reported))
	for _, stats := range reported {
		current[stats] = true
	}
	for stats := range s.scannedBrokers {
		if !current[stats] {
			delete(s.scannedBrokers, stats)
		}
	}
	brokers := make(map[string]*pub_balancer.BrokerStats)
	for broker, stats := range reported {
		if !s.scannedBrokers[stats] {
			brokers[broker] = stats
		}
	}
	return brokers
}

func (s *pendingGenerations) scanned(lease int64, brokers map[string]*pub_balancer.BrokerStats) {
	s.Lock()
	defer s.Unlock()
	if s.scannedLease != lease {
		return
	}
	for _, stats := range brokers {
		s.scannedBrokers[stats] = true
	}
}

// requeueReportedBrokers requeues the held generations of each reported connection
// not yet scanned under lease, judged by the stats it was reported with, so one that
// disconnects meanwhile is still judged by what it held, and hands them over.
func (b *MessageQueueBroker) requeueReportedBrokers(ctx context.Context, lease int64, reported map[string]*pub_balancer.BrokerStats) error {
	brokers := b.pendingGenerations.unscanned(lease, reported)
	if len(brokers) == 0 {
		return nil
	}
	if err := b.requeueHeldGenerations(ctx, brokers); err != nil {
		return err
	}
	b.pendingGenerations.scanned(lease, brokers)
	b.deliverPendingGenerations(ctx)
	return nil
}

// requeueHeldGenerations queues the current generation of every partition one of
// brokers reports loaded, once per connection and balancer lease, as its first stats
// arrive: the balancer before this one may have saved a generation and stopped before
// handing it over. A leader already serving it takes it as a no-op, and a partition
// loaded later reads topic.conf as it loads.
func (b *MessageQueueBroker) requeueHeldGenerations(ctx context.Context, brokers map[string]*pub_balancer.BrokerStats) error {
	topics, err := b.listStoredTopics(ctx)
	errs := []error{err}
	for _, t := range topics {
		conf, err := b.fca.ReadTopicConfFromFiler(ctx, t)
		if errors.Is(err, filer_pb.ErrNotFound) {
			continue
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("topic %s: %w", t, err))
			continue
		}
		for _, assignment := range conf.BrokerPartitionAssignments {
			if assignment.LeaderBroker == "" {
				continue
			}
			for broker, stats := range brokers {
				if pb.ServerAddress(broker).Equals(pb.ServerAddress(assignment.LeaderBroker)) && stats.HoldsPartition(t, topic.FromPbPartition(assignment.Partition)) {
					b.pendingGenerations.add(t, proto.Clone(assignment).(*mq_pb.BrokerPartitionAssignment))
					break
				}
			}
		}
	}
	return errors.Join(errs...)
}

type pendingGeneration struct {
	topic      topic.Topic
	assignment *mq_pb.BrokerPartitionAssignment
	attempts   int
	retryAt    time.Time
}

// pendingGenerationKey names the partition in full: a topic repartitioned back to the
// same range gets a new partition, whose epochs start over.
func pendingGenerationKey(t topic.Topic, p *schema_pb.Partition) string {
	return fmt.Sprintf("%s %d/%d-%d@%d", t, p.GetRingSize(), p.GetRangeStart(), p.GetRangeStop(), p.GetUnixTimeNs())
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

// generationPassTimeout bounds one pass of handing generations to their leaders,
// so a leader that stops answering holds up neither the others nor the repair loop.
var generationPassTimeout = generationReportTimeout

// generationSenders is how many leaders one pass hands generations to at once.
const generationSenders = 8

// deliverPendingGenerations hands each due generation to its leader, until the leader
// takes it or topic.conf has moved past it. Each leader takes one sender, however many
// topics it has due, and gets its partitions of a topic in one request.
func (b *MessageQueueBroker) deliverPendingGenerations(ctx context.Context) {
	due := b.pendingGenerations.due(time.Now())
	if len(due) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, generationPassTimeout)
	defer cancel()

	// another balancer, or a reported broken pair, may have saved a newer generation meanwhile
	confs := make(map[string]*mq_pb.ConfigureTopicResponse)
	confErrs := make(map[string]error)
	byLeader := make(map[string]map[string][]*pendingGeneration)
	for _, g := range due {
		key := g.topic.String()
		conf, read := confs[key]
		err := confErrs[key]
		if !read && err == nil {
			conf, err = b.fca.ReadTopicConfFromFiler(ctx, g.topic)
			confs[key], confErrs[key] = conf, err
		}
		if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
			glog.Warningf("read topic %s to hand over epoch %d: %v", g.topic, g.assignment.Epoch, err)
			b.pendingGenerations.sent(g, false)
			continue
		}
		if !b.isCurrentGeneration(conf, g.assignment) {
			b.pendingGenerations.sent(g, true)
			continue
		}
		leader := g.assignment.LeaderBroker
		if byLeader[leader] == nil {
			byLeader[leader] = make(map[string][]*pendingGeneration)
		}
		byLeader[leader][key] = append(byLeader[leader][key], g)
	}

	senders := make(chan struct{}, generationSenders)
	var wg sync.WaitGroup
	for _, batches := range byLeader {
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case senders <- struct{}{}:
				defer func() { <-senders }()
			case <-ctx.Done():
				// never sent, so they stay pending
				for _, batch := range batches {
					b.recordHandover(batch, ctx.Err())
				}
				return
			}
			for _, batch := range batches {
				b.recordHandover(batch, b.sendGenerations(ctx, batch))
			}
		}()
	}
	wg.Wait()
}

func (b *MessageQueueBroker) recordHandover(batch []*pendingGeneration, err error) {
	if err != nil {
		glog.Warningf("hand topic %s epochs to %s: %v", batch[0].topic, batch[0].assignment.LeaderBroker, err)
	}
	for _, g := range batch {
		b.pendingGenerations.sent(g, err == nil)
	}
}

func (b *MessageQueueBroker) isCurrentGeneration(conf *mq_pb.ConfigureTopicResponse, assignment *mq_pb.BrokerPartitionAssignment) bool {
	if conf == nil {
		return false
	}
	current := slices.IndexFunc(conf.BrokerPartitionAssignments, func(a *mq_pb.BrokerPartitionAssignment) bool {
		return b.partitionsMatch(a.Partition, assignment.Partition)
	})
	return current >= 0 && conf.BrokerPartitionAssignments[current].Epoch == assignment.Epoch
}

// sendGenerations hands one leader its new generations of one topic.
func (b *MessageQueueBroker) sendGenerations(ctx context.Context, batch []*pendingGeneration) error {
	assignments := make([]*mq_pb.BrokerPartitionAssignment, 0, len(batch))
	for _, g := range batch {
		assignments = append(assignments, g.assignment)
	}
	return b.withBrokerClient(false, pb.ServerAddress(batch[0].assignment.LeaderBroker), func(client mq_pb.SeaweedMessagingClient) error {
		_, err := client.AssignTopicPartitions(ctx, &mq_pb.AssignTopicPartitionsRequest{
			Topic:                      batch[0].topic.ToPbTopic(),
			BrokerPartitionAssignments: assignments,
			IsLeader:                   true,
		})
		return err
	})
}

// repairAssignments repairs every stored topic; a topic it could not list or repair
// fails it, so the join that called for it stays pending.
func (b *MessageQueueBroker) repairAssignments(ctx context.Context) error {
	topics, err := b.listStoredTopics(ctx)
	errs := []error{err}
	for _, t := range topics {
		if err := b.repairTopicAssignments(ctx, t); err != nil {
			errs = append(errs, fmt.Errorf("topic %s: %w", t, err))
		}
	}
	return errors.Join(errs...)
}

func (b *MessageQueueBroker) repairTopicAssignments(ctx context.Context, t topic.Topic) error {
	ctx, unlock, err := b.lockTopicConf(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	return retryTopicConfChange(t, func() error {
		conf, entry, err := b.fca.ReadTopicConfFromFilerWithMetadata(ctx, t)
		if errors.Is(err, filer_pb.ErrNotFound) {
			// only in memory, not configured yet
			return nil
		}
		if err != nil {
			return err
		}
		return b.ensureTopicActiveAssignments(ctx, t, conf, entry)
	})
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
