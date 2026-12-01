package s3notification

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/seaweedfs/seaweedfs/weed/mq/broker"
	"github.com/seaweedfs/seaweedfs/weed/mq/offset"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// fakeLog is one partition's messages; offsets below start were removed by retention.
type fakeLog struct {
	start  int64
	values [][]byte
}

func (b *fakeBroker) appendLocked(rangeStart int32, value []byte) {
	if b.logs == nil {
		b.logs = map[int32]*fakeLog{}
	}
	log := b.logs[rangeStart]
	if log == nil {
		log = &fakeLog{}
		b.logs[rangeStart] = log
	}
	log.values = append(log.values, value)
}

// appendRecords adds one records envelope per name to the first partition.
func (b *fakeBroker) appendRecords(names ...string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, name := range names {
		value, err := proto.Marshal(namedRecord(name))
		if err != nil {
			panic(err)
		}
		b.appendLocked(0, value)
	}
}

func (b *fakeBroker) purgeBefore(rangeStart int32, start int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.logs[rangeStart].start = start
}

func (b *fakeBroker) FetchMessage(ctx context.Context, req *mq_pb.FetchMessageRequest) (*mq_pb.FetchMessageResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.failFetches > 0 {
		b.failFetches--
		return nil, status.Error(codes.Unavailable, "broker restarting")
	}
	log := b.logs[req.Partition.RangeStart]
	if log == nil {
		log = &fakeLog{}
	}
	hwm := int64(len(log.values))
	if req.StartOffset < log.start {
		return &mq_pb.FetchMessageResponse{
			HighWaterMark:  hwm,
			LogStartOffset: log.start,
			NextOffset:     req.StartOffset,
			Error:          "offset out of range",
			ErrorCode:      broker.BrokerErrorOffsetOutOfRange,
		}, nil
	}
	end := min(hwm, req.StartOffset+int64(req.MaxMessages))
	if b.segment > 0 {
		end = min(end, (req.StartOffset/b.segment+1)*b.segment)
	}
	resp := &mq_pb.FetchMessageResponse{HighWaterMark: hwm, LogStartOffset: log.start, NextOffset: max(end, req.StartOffset)}
	for at := req.StartOffset; at < end; at++ {
		resp.Messages = append(resp.Messages, &mq_pb.DataMessage{Value: log.values[at], Offset: proto.Int64(at)})
	}
	resp.EndOfPartition = resp.NextOffset >= hwm
	return resp, nil
}

// memoryPositions stores positions with the same fencing rule as the filer storage.
type memoryPositions struct {
	mu        sync.Mutex
	positions map[int32]offset.ConsumerGroupPosition
	refused   int
}

func newMemoryPositions() *memoryPositions {
	return &memoryPositions{positions: map[int32]offset.ConsumerGroupPosition{}}
}

func (m *memoryPositions) LoadConsumerGroupPosition(t topic.Topic, p topic.Partition, group string) (*offset.ConsumerGroupPosition, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	position, ok := m.positions[p.RangeStart]
	if !ok {
		return nil, filer_pb.ErrNotFound
	}
	return &position, nil
}

func (m *memoryPositions) SaveConsumerGroupPosition(t topic.Topic, p topic.Partition, group string, position *offset.ConsumerGroupPosition) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if group != ForwarderGroup || t.Namespace != TopicNamespace {
		return fmt.Errorf("saved %s under %s", group, t)
	}
	if stored, ok := m.positions[p.RangeStart]; ok && position.Generation != 0 &&
		(stored.Generation > position.Generation || (stored.Generation == position.Generation && stored.Writer != position.Writer)) {
		m.refused++
		return fmt.Errorf("refused: %w", offset.ErrStaleGeneration)
	}
	m.positions[p.RangeStart] = *position
	return nil
}

func (m *memoryPositions) get(rangeStart int32) offset.ConsumerGroupPosition {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.positions[rangeStart]
}

func (m *memoryPositions) set(rangeStart int32, position offset.ConsumerGroupPosition) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.positions[rangeStart] = position
}

func (m *memoryPositions) refusals() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.refused
}

// fakeLocks grants each key to one lock at a time, in request order, with a
// new generation per grant.
type fakeLocks struct {
	mu         sync.Mutex
	generation int64
	holders    map[string]*fakeLock
	waiting    map[string][]*fakeLock
}

type fakeLock struct {
	locks      *fakeLocks
	key        string
	held       atomic.Bool
	generation atomic.Int64
}

func newFakeLocks() *fakeLocks {
	return &fakeLocks{holders: map[string]*fakeLock{}, waiting: map[string][]*fakeLock{}}
}

func (s *fakeLocks) start(key string) forwarderLock {
	s.mu.Lock()
	defer s.mu.Unlock()
	l := &fakeLock{locks: s, key: key}
	if s.holders[key] == nil {
		s.grantLocked(l)
	} else {
		s.waiting[key] = append(s.waiting[key], l)
	}
	return l
}

func (s *fakeLocks) grantLocked(l *fakeLock) {
	s.generation++
	l.generation.Store(s.generation)
	l.held.Store(true)
	s.holders[l.key] = l
}

func (s *fakeLocks) holder(key string) *fakeLock {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.holders[key]
}

func (l *fakeLock) IsLocked() bool    { return l.held.Load() }
func (l *fakeLock) Generation() int64 { return l.generation.Load() }

func (l *fakeLock) Stop() error {
	s := l.locks
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.holders[l.key] != l {
		waiting := s.waiting[l.key]
		for i, w := range waiting {
			if w == l {
				s.waiting[l.key] = append(waiting[:i], waiting[i+1:]...)
			}
		}
		return nil
	}
	l.held.Store(false)
	delete(s.holders, l.key)
	if waiting := s.waiting[l.key]; len(waiting) > 0 {
		s.waiting[l.key] = waiting[1:]
		s.grantLocked(waiting[0])
	}
	return nil
}

type forwarderSetup struct {
	broker    *fakeBroker
	positions *memoryPositions
	locks     *fakeLocks
	hook      *webhookServer
}

func newForwarderSetup(t *testing.T) *forwarderSetup {
	return &forwarderSetup{broker: startFakeBroker(t, &fakeBroker{}), positions: newMemoryPositions(), locks: newFakeLocks(), hook: newWebhookServer(t)}
}

func (s *forwarderSetup) forwarder(t *testing.T, owner string) *Forwarder {
	t.Helper()
	f := NewForwarder(func() []string { return []string{s.broker.addr} }, grpc.WithTransportCredentials(insecure.NewCredentials()), s.positions, nil, owner)
	f.startLock = s.locks.start
	f.lockCheckInterval = 10 * time.Millisecond
	f.idleWait = 10 * time.Millisecond
	f.minBackoff = 10 * time.Millisecond
	f.maxBackoff = 50 * time.Millisecond
	f.reclaimWait = time.Hour
	t.Cleanup(f.Close)
	return f
}

func (s *forwarderSetup) registry(t *testing.T, name string) *Registry {
	t.Helper()
	reg, err := ParseTargets([]byte(fmt.Sprintf(`{"targets":[{"name":%q,"type":"webhook","enabled":true,"endpoint":%q,"bearer_token":"tok","allowed_buckets":["*"]}]}`, name, s.hook.URL)))
	if err != nil {
		t.Fatal(err)
	}
	return reg
}

// deliveredNames lists the records the webhook took, in the order it took them.
func (s *webhookServer) deliveredNames(t *testing.T) []string {
	t.Helper()
	var names []string
	for _, body := range s.delivered() {
		var batch struct {
			Records []struct {
				N string `json:"n"`
			}
		}
		if err := json.Unmarshal([]byte(body), &batch); err != nil {
			t.Fatalf("body %s: %v", body, err)
		}
		for _, r := range batch.Records {
			names = append(names, r.N)
		}
	}
	return names
}

func sequence(from, to int) []string {
	var names []string
	for i := from; i < to; i++ {
		names = append(names, fmt.Sprint(i))
	}
	return names
}

func waitForRecords(t *testing.T, hook *webhookServer, want []string) {
	t.Helper()
	waitUntil(t, fmt.Sprintf("%d records delivered", len(want)), func() bool { return len(hook.deliveredNames(t)) >= len(want) })
	if got := hook.deliveredNames(t); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("delivered %v, want %v", got, want)
	}
}

func TestForwarderDeliversInOffsetOrderAcrossSegmentBoundaries(t *testing.T) {
	s := newForwarderSetup(t)
	s.broker.segment = 4
	s.broker.appendRecords(sequence(0, 25)...)
	deliveredBefore := testutil.ToFloat64(stats.S3NotificationDeliveredCounter.WithLabelValues("ordered"))
	f := s.forwarder(t, "gw1")
	f.Sync(s.registry(t, "ordered"))

	waitForRecords(t, s.hook, sequence(0, 25))
	waitUntil(t, "offset 25 stored", func() bool { return s.positions.get(0).Value == 25 })
	if posts := len(s.hook.delivered()); posts < 7 {
		t.Fatalf("%d posts, want one per fetch that stops at a segment boundary", posts)
	}
	if got := s.positions.get(0); got.Writer != "gw1" || got.Generation == 0 {
		t.Fatalf("stored %+v", got)
	}
	waitUntil(t, "lag 0", func() bool {
		return testutil.ToFloat64(stats.S3NotificationLagGauge.WithLabelValues("ordered")) == 0
	})
	if got := testutil.ToFloat64(stats.S3NotificationDeliveredCounter.WithLabelValues("ordered")) - deliveredBefore; got != 25 {
		t.Fatalf("delivered counter rose by %v, want 25", got)
	}
	s.hook.mu.Lock()
	defer s.hook.mu.Unlock()
	for _, auth := range s.hook.auth {
		if auth != "Bearer tok" {
			t.Fatalf("authorization %q", auth)
		}
	}
}

func TestForwarderRetriesRejectedSendsAndCommitsOnlyAfterSuccess(t *testing.T) {
	s := newForwarderSetup(t)
	s.hook.setStatus(http.StatusInternalServerError)
	s.broker.appendRecords("a", "b")
	f := s.forwarder(t, "gw1")
	f.Sync(s.registry(t, "flaky"))

	start := testutil.ToFloat64(stats.S3NotificationSendRetriesCounter.WithLabelValues("flaky"))
	retries := func() float64 {
		return testutil.ToFloat64(stats.S3NotificationSendRetriesCounter.WithLabelValues("flaky")) - start
	}
	waitUntil(t, "retries after 500", func() bool { return retries() >= 2 })
	s.hook.setStatus(http.StatusUnauthorized)
	before := retries()
	waitUntil(t, "retries after 401", func() bool { return retries() >= before+2 })
	if got := s.positions.get(0).Value; got != 0 {
		t.Fatalf("offset %d stored before the batch was taken", got)
	}
	if lag := testutil.ToFloat64(stats.S3NotificationLagGauge.WithLabelValues("flaky")); lag != 2 {
		t.Fatalf("lag %v while blocked, want 2", lag)
	}

	s.hook.setStatus(http.StatusAccepted)
	waitForRecords(t, s.hook, []string{"a", "b"})
	waitUntil(t, "offset 2 stored", func() bool { return s.positions.get(0).Value == 2 })
}

func TestForwarderResumesFromTheStoredOffset(t *testing.T) {
	s := newForwarderSetup(t)
	s.broker.appendRecords(sequence(0, 10)...)
	s.positions.set(0, offset.ConsumerGroupPosition{Type: "offset", Value: 6})
	f := s.forwarder(t, "gw1")
	f.Sync(s.registry(t, "resume"))
	waitForRecords(t, s.hook, sequence(6, 10))

	// a restart picks up where the last batch was stored
	f.Close()
	s.broker.appendRecords(sequence(10, 13)...)
	s.forwarder(t, "gw1-restarted").Sync(s.registry(t, "resume"))
	waitForRecords(t, s.hook, sequence(6, 13))
}

func TestForwarderSkipsRecordsThatCanNeverBeDelivered(t *testing.T) {
	s := newForwarderSetup(t)
	s.broker.appendRecords("a", "unrenderable", "b")
	s.broker.mu.Lock()
	s.broker.appendLocked(0, []byte(`{"Records":[]}`)) // not a RecordValue
	s.broker.mu.Unlock()
	s.broker.appendRecords("c")
	skipped := func(reason string) float64 {
		return testutil.ToFloat64(stats.S3NotificationSkippedCounter.WithLabelValues("poison", reason))
	}
	unrenderableBefore, undecodableBefore := skipped("unrenderable"), skipped("undecodable")
	retriesBefore := testutil.ToFloat64(stats.S3NotificationSendRetriesCounter.WithLabelValues("poison"))
	s.forwarder(t, "gw1").Sync(s.registry(t, "poison"))

	waitForRecords(t, s.hook, []string{"a", "b", "c"})
	waitUntil(t, "offset 5 stored", func() bool { return s.positions.get(0).Value == 5 })
	if got := skipped("unrenderable") - unrenderableBefore; got != 1 {
		t.Fatalf("skipped %v unrenderable records, want 1", got)
	}
	if got := skipped("undecodable") - undecodableBefore; got != 1 {
		t.Fatalf("skipped %v undecodable records, want 1", got)
	}
	if got := testutil.ToFloat64(stats.S3NotificationSendRetriesCounter.WithLabelValues("poison")) - retriesBefore; got != 0 {
		t.Fatalf("%v send retries for a record that cannot render", got)
	}
}

func TestForwarderRetriesFailedFetches(t *testing.T) {
	s := newForwarderSetup(t)
	s.broker.appendRecords("a")
	s.broker.failFetches = 8
	s.forwarder(t, "gw1").Sync(s.registry(t, "fetchfail"))
	waitForRecords(t, s.hook, []string{"a"})
}

func TestForwarderSkipsWhatRetentionRemoved(t *testing.T) {
	s := newForwarderSetup(t)
	s.broker.appendRecords(sequence(0, 10)...)
	s.broker.purgeBefore(0, 5)
	s.positions.set(0, offset.ConsumerGroupPosition{Type: "offset", Value: 2})
	gapBefore := testutil.ToFloat64(stats.S3NotificationRetentionGapCounter.WithLabelValues("aged"))
	s.forwarder(t, "gw1").Sync(s.registry(t, "aged"))

	waitForRecords(t, s.hook, sequence(5, 10))
	if gap := testutil.ToFloat64(stats.S3NotificationRetentionGapCounter.WithLabelValues("aged")) - gapBefore; gap != 3 {
		t.Fatalf("gap %v, want 3", gap)
	}
}

func TestForwarderStartsAtTheEarliestOffsetWithoutCountingAGap(t *testing.T) {
	s := newForwarderSetup(t)
	s.broker.appendRecords(sequence(0, 4)...)
	s.broker.purgeBefore(0, 1)
	gapBefore := testutil.ToFloat64(stats.S3NotificationRetentionGapCounter.WithLabelValues("fresh"))
	s.forwarder(t, "gw1").Sync(s.registry(t, "fresh"))

	waitForRecords(t, s.hook, sequence(1, 4))
	if gap := testutil.ToFloat64(stats.S3NotificationRetentionGapCounter.WithLabelValues("fresh")) - gapBefore; gap != 0 {
		t.Fatalf("gap %v for a forwarder that never stored an offset", gap)
	}
}

func TestDeposedForwarderStopsDelivering(t *testing.T) {
	s := newForwarderSetup(t)
	s.broker.appendRecords("a")
	s.forwarder(t, "gw1").Sync(s.registry(t, "deposed"))
	waitForRecords(t, s.hook, []string{"a"})
	waitUntil(t, "offset 1 stored", func() bool { return s.positions.get(0).Value == 1 })

	// a newer forwarder claims the partition while this one still thinks it holds the lock
	mine := s.positions.get(0)
	s.positions.set(0, offset.ConsumerGroupPosition{Type: "offset", Value: 1, Generation: mine.Generation + 1, Writer: "gw2"})
	s.broker.appendRecords("b", "c")
	waitUntil(t, "the save refused", func() bool { return s.positions.refusals() > 0 })
	// b and c went out once before the refused save; nothing goes out after it
	s.broker.appendRecords("d")
	time.Sleep(200 * time.Millisecond)
	if got := s.hook.deliveredNames(t); strings.Join(got, ",") != "a,b,c" {
		t.Fatalf("deposed forwarder delivered %v, want a,b,c", got)
	}
	if stored := s.positions.get(0); stored.Writer != "gw2" || stored.Value != 1 {
		t.Fatalf("deposed forwarder overwrote the position: %+v", stored)
	}
}

func TestForwarderReclaimsAfterTheLockGenerationRestarts(t *testing.T) {
	s := newForwarderSetup(t)
	s.broker.appendRecords(sequence(0, 3)...)
	// stored before the lock server restarted and its generations began again
	s.positions.set(0, offset.ConsumerGroupPosition{Type: "offset", Value: 1, Generation: 50, Writer: "gw-old"})
	f := s.forwarder(t, "gw1")
	f.reclaimWait = 50 * time.Millisecond
	f.Sync(s.registry(t, "restarted"))

	waitForRecords(t, s.hook, sequence(1, 3))
	waitUntil(t, "offset 3 stored", func() bool { return s.positions.get(0).Value == 3 })
	if got := s.positions.get(0); got.Generation != 51 || got.Writer != "gw1" {
		t.Fatalf("stored %+v, want generation 51 by gw1", got)
	}
}

func TestOneForwarderPerTarget(t *testing.T) {
	s := newForwarderSetup(t)
	reg := s.registry(t, "elected")
	first, second := s.forwarder(t, "gw1"), s.forwarder(t, "gw2")
	first.Sync(reg)
	second.Sync(reg)
	s.broker.appendRecords(sequence(0, 20)...)
	waitForRecords(t, s.hook, sequence(0, 20))
	if writer := s.positions.get(0).Writer; writer != "gw1" {
		t.Fatalf("offsets stored by %s, want the lock holder gw1", writer)
	}

	// the holder's gateway stops; the other takes over from the stored offset
	first.Close()
	waitUntil(t, "gw2 to hold the lock", func() bool {
		h := s.locks.holder(ForwarderLockPrefix + "elected")
		return h != nil && h.IsLocked()
	})
	s.broker.appendRecords(sequence(20, 30)...)
	waitForRecords(t, s.hook, sequence(0, 30))
	waitUntil(t, "gw2 to store", func() bool { return s.positions.get(0).Writer == "gw2" })
}

func TestForwarderFollowsTheRegistry(t *testing.T) {
	s := newForwarderSetup(t)
	f := s.forwarder(t, "gw1")
	f.Sync(s.registry(t, "moving"))
	s.broker.appendRecords("a")
	waitForRecords(t, s.hook, []string{"a"})

	// a new endpoint takes the next batch without giving up the lock
	moved := newWebhookServer(t)
	reg, err := ParseTargets([]byte(fmt.Sprintf(`{"targets":[{"name":"moving","type":"webhook","enabled":true,"endpoint":%q,"allowed_buckets":["*"]}]}`, moved.URL)))
	if err != nil {
		t.Fatal(err)
	}
	f.Sync(reg)
	s.broker.appendRecords("b")
	waitForRecords(t, moved, []string{"b"})

	// a topic target and a removed one have no forwarder, and the lock is released
	reg, err = ParseTargets([]byte(`{"targets":[{"name":"moving","type":"topic","enabled":true,"allowed_buckets":["*"]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	f.Sync(reg)
	waitUntil(t, "the lock released", func() bool { return s.locks.holder(ForwarderLockPrefix+"moving") == nil })
	f.mu.Lock()
	running := len(f.targets)
	f.mu.Unlock()
	if running != 0 {
		t.Fatalf("%d forwarders running for a topic target", running)
	}
}

func TestPublishedEventsReachTheWebhook(t *testing.T) {
	s := newForwarderSetup(t)
	reg := s.registry(t, "e2e")
	p := NewPublisher(func() []string { return []string{s.broker.addr} }, grpc.WithTransportCredentials(insecure.NewCredentials()))
	t.Cleanup(p.Close)
	p.Sync(reg)
	s.forwarder(t, "gw1").Sync(reg)

	var messages []Message
	for _, key := range []string{"a", "b", "c"} {
		messages = append(messages, Message{Target: "e2e", Key: MessageKey("photos", "same"), Value: namedRecord(key)})
	}
	// a record not acked within the wait stays queued, so this publishes each once
	p.Publish(context.Background(), messages)
	waitForRecords(t, s.hook, []string{"a", "b", "c"})
}
