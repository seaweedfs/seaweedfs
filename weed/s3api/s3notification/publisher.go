package s3notification

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mq/client/pub_client"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"google.golang.org/grpc"
)

const (
	TopicPartitionCount = 4
	TopicRetention      = 7 * 24 * time.Hour

	// AckWait bounds how long a request waits for its records to be acked
	// before it answers anyway; the records stay queued and are still sent.
	AckWait = 2 * time.Second
	// QueueSize bounds the records per target not yet handed to the MQ
	// publisher, which itself holds up to 1024 unacked per partition. A record
	// arriving at a full queue is dropped and counted.
	QueueSize = 10000

	setupMinBackoff = 500 * time.Millisecond
	// A broker that just started holds topic operations for about 20s while
	// it takes the balancer lock; setup keeps retrying through that.
	setupMaxBackoff = 10 * time.Second
	// configureTimeout bounds one broker's ConfigureTopic, so a broker that
	// accepts the call and hangs passes setup on to the next.
	configureTimeout = 10 * time.Second
	dropLogInterval  = 10 * time.Second
)

// Message is one record for one target's topic.
type Message struct {
	Target string
	Key    []byte
	Value  *schema_pb.RecordValue
}

// topicPublisher is what Publisher needs from pub_client.TopicPublisher.
type topicPublisher interface {
	PublishRecord(key []byte, value *schema_pb.RecordValue) (<-chan struct{}, error)
	Shutdown() error
}

// Publisher sends bucket event records to the MQ topic of each target, one
// worker per target. A target's topic is created when the target appears and
// left alone when it goes: retention ages it out, and a forwarder may still be
// draining it.
type Publisher struct {
	brokers          func() []string
	grpcDialOption   grpc.DialOption
	ackWait          time.Duration
	queueSize        int
	configureTimeout time.Duration

	configureTopic    func(ctx context.Context, t topic.Topic) error
	newTopicPublisher func(ctx context.Context, t topic.Topic) (topicPublisher, error)

	mu      sync.Mutex
	targets map[string]*targetWorker
	closed  bool
}

type targetWorker struct {
	name        string
	topic       topic.Topic
	queue       chan *pendingRecord
	cancel      context.CancelFunc
	done        chan struct{}
	lastDropLog atomic.Int64

	mu        sync.Mutex
	stopped   bool
	publisher topicPublisher
}

type pendingRecord struct {
	key   []byte
	value *schema_pb.RecordValue
	done  chan struct{} // closed once the record is acked or dropped
	acked bool          // set before done closes
}

func (r *pendingRecord) finish(acked bool) {
	r.acked = acked
	close(r.done)
}

// NewPublisher returns a publisher that reaches the brokers listed by brokers,
// called on every setup attempt so a broker that appears later is found.
func NewPublisher(brokers func() []string, grpcDialOption grpc.DialOption) *Publisher {
	p := &Publisher{
		brokers:          brokers,
		grpcDialOption:   grpcDialOption,
		ackWait:          AckWait,
		queueSize:        QueueSize,
		configureTimeout: configureTimeout,
		targets:          map[string]*targetWorker{},
	}
	p.configureTopic = p.configureTopicOnBroker
	p.newTopicPublisher = func(ctx context.Context, t topic.Topic) (topicPublisher, error) {
		return pub_client.NewTopicPublisher(ctx, &pub_client.PublisherConfiguration{
			Topic:          t,
			PartitionCount: TopicPartitionCount,
			Brokers:        p.brokers(),
			PublisherName:  "s3-notification",
			RecordType:     EventRecordType(),
			GrpcDialOption: p.grpcDialOption,
		})
	}
	return p
}

// Sync starts a worker for every enabled target in reg and stops the workers
// of targets that are gone or disabled.
func (p *Publisher) Sync(reg *Registry) {
	want := map[string]*Target{}
	for _, name := range reg.Names() {
		if t, ok := reg.Lookup(name); ok && t.Enabled {
			want[name] = t
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	for name, w := range p.targets {
		if want[name] == nil {
			w.stop()
			delete(p.targets, name)
		}
	}
	for name, t := range want {
		if _, ok := p.targets[name]; !ok {
			p.targets[name] = p.startWorker(t)
		}
	}
}

// Publish queues every message and waits, at most ackWait or until ctx ends,
// for all of them to be acked. It reports whether they were. A message that
// is not acked in time stays queued; one whose target has no worker or whose
// queue is full is dropped and counted.
func (p *Publisher) Publish(ctx context.Context, messages []Message) bool {
	if len(messages) == 0 {
		return true
	}
	start := time.Now()
	allQueued := true
	pending := make([]*pendingRecord, 0, len(messages))
	targets := make([]string, 0, len(messages))
	p.mu.Lock()
	for _, m := range messages {
		w := p.targets[m.Target]
		if w == nil {
			allQueued = false
			stats.S3NotificationRecordsCounter.WithLabelValues(m.Target, "dropped").Inc()
			glog.V(1).Infof("notification target %s has no publisher, dropping a record", m.Target)
			continue
		}
		record := &pendingRecord{key: m.Key, value: m.Value, done: make(chan struct{})}
		select {
		case w.queue <- record:
			stats.S3NotificationQueueDepthGauge.WithLabelValues(w.name).Set(float64(len(w.queue)))
			pending = append(pending, record)
			targets = append(targets, w.name)
		default:
			allQueued = false
			w.countDrop("queue full")
		}
	}
	p.mu.Unlock()

	timer := time.NewTimer(p.ackWait)
	defer timer.Stop()
	waiting := true
	allAcked := allQueued
	for i, record := range pending {
		if waiting {
			select {
			case <-record.done:
			case <-timer.C:
				waiting = false
			case <-ctx.Done():
				waiting = false
			}
		}
		select {
		case <-record.done:
			// a dropped record was counted where it was dropped
			if record.acked {
				stats.S3NotificationRecordsCounter.WithLabelValues(targets[i], "acked").Inc()
			} else {
				allAcked = false
			}
		default:
			allAcked = false
			stats.S3NotificationRecordsCounter.WithLabelValues(targets[i], "late").Inc()
		}
	}
	stats.S3NotificationPublishWaitHistogram.Observe(time.Since(start).Seconds())
	return allAcked
}

// Close stops every worker. Records not yet acked are lost with the gateway,
// the window the design accepts; Close does not wait for them.
func (p *Publisher) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	for name, w := range p.targets {
		w.stop()
		delete(p.targets, name)
	}
}

// stop ends the worker and its MQ publisher without waiting for either. The
// publisher is shut down here, not by the worker, because the worker can be
// blocked inside PublishRecord while the broker is away; shutting the
// publisher down is what releases it.
func (w *targetWorker) stop() {
	w.mu.Lock()
	w.stopped = true
	publisher := w.publisher
	w.mu.Unlock()
	w.cancel()
	if publisher != nil {
		go w.shutdown(publisher)
	}
}

// adopt hands the worker its MQ publisher, or reports false after a stop,
// having shut the publisher down.
func (w *targetWorker) adopt(publisher topicPublisher) bool {
	w.mu.Lock()
	stopped := w.stopped
	if !stopped {
		w.publisher = publisher
	}
	w.mu.Unlock()
	if stopped {
		go w.shutdown(publisher)
	}
	return !stopped
}

func (w *targetWorker) shutdown(publisher topicPublisher) {
	if err := publisher.Shutdown(); err != nil {
		glog.Warningf("notification target %s: %v", w.name, err)
	}
}

func (p *Publisher) startWorker(t *Target) *targetWorker {
	ctx, cancel := context.WithCancel(context.Background())
	w := &targetWorker{
		name:   t.Name,
		topic:  topic.NewTopic(TopicNamespace, t.TopicName()),
		queue:  make(chan *pendingRecord, p.queueSize),
		cancel: cancel,
		done:   make(chan struct{}),
	}
	go p.runWorker(ctx, w)
	return w
}

func (p *Publisher) runWorker(ctx context.Context, w *targetWorker) {
	defer close(w.done)
	defer stats.S3NotificationQueueDepthGauge.DeleteLabelValues(w.name)
	publisher := p.setUp(ctx, w)
	if publisher == nil || !w.adopt(publisher) {
		w.dropQueued()
		return
	}
	for {
		select {
		case <-ctx.Done():
			w.dropQueued()
			return
		case record := <-w.queue:
			stats.S3NotificationQueueDepthGauge.WithLabelValues(w.name).Set(float64(len(w.queue)))
			if ctx.Err() != nil {
				w.drop(record, "target stopped")
				w.dropQueued()
				return
			}
			acked, err := publisher.PublishRecord(record.key, record.value)
			if err != nil {
				w.drop(record, err.Error())
				continue
			}
			go func() {
				select {
				case <-acked:
					record.finish(true)
				case <-ctx.Done():
				}
			}()
		}
	}
}

// setUp creates the target's topic and its MQ publisher, retrying until both
// work or ctx ends, so a broker that is down or still starting delays the
// records instead of losing them.
func (p *Publisher) setUp(ctx context.Context, w *targetWorker) topicPublisher {
	var backoff time.Duration
	for attempt := 0; ; attempt++ {
		if backoff > 0 {
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				return nil
			}
		}
		backoff = min(max(2*backoff, setupMinBackoff), setupMaxBackoff)

		err := p.configureTopic(ctx, w.topic)
		var publisher topicPublisher
		if err == nil {
			publisher, err = p.newTopicPublisher(ctx, w.topic)
		}
		if err == nil {
			glog.V(0).Infof("notification target %s publishes to topic %s", w.name, w.topic)
			return publisher
		}
		if attempt == 0 || backoff == setupMaxBackoff {
			glog.Warningf("notification target %s: set up topic %s: %v", w.name, w.topic, err)
		}
		if ctx.Err() != nil {
			return nil
		}
	}
}

// configureTopicOnBroker creates the topic with the event record type, or
// updates its schema and retention when it exists; the call is idempotent, so
// every gateway makes it. The schema format is left empty, as for the other
// schematized topics: records are native RecordValues.
func (p *Publisher) configureTopicOnBroker(ctx context.Context, t topic.Topic) error {
	brokers := p.brokers()
	if len(brokers) == 0 {
		return errors.New("no message queue broker found")
	}
	var lastErr error
	for _, broker := range brokers {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		lastErr = pb.WithBrokerGrpcClient(false, broker, p.grpcDialOption, func(client mq_pb.SeaweedMessagingClient) error {
			callCtx, cancel := context.WithTimeout(ctx, p.configureTimeout)
			defer cancel()
			_, err := client.ConfigureTopic(callCtx, &mq_pb.ConfigureTopicRequest{
				Topic:             t.ToPbTopic(),
				PartitionCount:    TopicPartitionCount,
				MessageRecordType: EventRecordType(),
				KeyColumns:        EventKeyColumns,
				Retention: &mq_pb.TopicRetention{
					RetentionSeconds: int64(TopicRetention / time.Second),
					Enabled:          true,
				},
			})
			return err
		})
		if lastErr == nil {
			return nil
		}
		lastErr = fmt.Errorf("%s: %w", broker, lastErr)
	}
	return lastErr
}

func (w *targetWorker) countDrop(reason string) {
	stats.S3NotificationRecordsCounter.WithLabelValues(w.name, "dropped").Inc()
	now := time.Now().UnixNano()
	if last := w.lastDropLog.Load(); now-last >= int64(dropLogInterval) && w.lastDropLog.CompareAndSwap(last, now) {
		glog.Warningf("notification target %s: dropping records: %s", w.name, reason)
	}
}

// drop counts a record dropped and ends its waiter's wait, so a dropped
// record is not also counted late.
func (w *targetWorker) drop(record *pendingRecord, reason string) {
	w.countDrop(reason)
	record.finish(false)
}

func (w *targetWorker) dropQueued() {
	for {
		select {
		case record := <-w.queue:
			w.drop(record, "target stopped")
		default:
			return
		}
	}
}
