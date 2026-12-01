package broker

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer_client"
	"github.com/seaweedfs/seaweedfs/weed/mq"
	"github.com/seaweedfs/seaweedfs/weed/mq/pub_balancer"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// fencingFiler keeps entries in memory and applies ObjectTransaction the way the
// filer does: replay by request id, evaluate the condition, then PUT.
type fencingFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	mu      sync.Mutex
	entries map[string]*filer_pb.Entry
	txns    []*filer_pb.ObjectTransactionRequest
	outcome map[string]*filer_pb.ObjectTransactionResponse
	// applies the next transactions but answers with an error, like a lost response
	dropResponses int
	// records a mutation failure for the next transactions, as a store error does
	failMutations int
	// lookups answer from these entries, as a filer that has not caught up with the owner does
	lagging map[string]*filer_pb.Entry
	// lookups wait for their caller to give up, as a stalled filer does
	stalled bool
	// runs under the lock before a transaction applies, to interleave another writer
	beforeApply func()
	volume      *httptest.Server
	uploads     atomic.Int32
	// uploads wait for it while set
	uploadGate chan struct{}
}

func (f *fencingFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	f.mu.Lock()
	if f.stalled {
		f.mu.Unlock()
		<-ctx.Done()
		return nil, ctx.Err()
	}
	defer f.mu.Unlock()
	entries := f.entries
	if f.lagging != nil {
		entries = f.lagging
	}
	entry, found := entries[string(util.NewFullPath(req.Directory, req.Name))]
	if !found {
		return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: proto.Clone(entry).(*filer_pb.Entry)}, nil
}

func (f *fencingFiler) ObjectTransaction(_ context.Context, req *filer_pb.ObjectTransactionRequest) (*filer_pb.ObjectTransactionResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.txns = append(f.txns, proto.Clone(req).(*filer_pb.ObjectTransactionRequest))
	resp, replayed := f.outcome[req.RequestId]
	if !replayed {
		if f.beforeApply != nil {
			f.beforeApply()
		}
		if f.failMutations > 0 {
			f.failMutations--
			resp = &filer_pb.ObjectTransactionResponse{Error: "mutation 0: store unavailable"}
		} else {
			resp = f.apply(req)
		}
		f.outcome[req.RequestId] = resp
	}
	if f.dropResponses > 0 {
		f.dropResponses--
		return nil, status.Error(codes.Unavailable, "response lost")
	}
	return resp, nil
}

func (f *fencingFiler) apply(req *filer_pb.ObjectTransactionRequest) *filer_pb.ObjectTransactionResponse {
	current := f.entries[req.ConditionKey]
	for _, clause := range req.Condition.GetClauses() {
		var holds bool
		switch clause.Kind {
		case filer_pb.WriteCondition_IF_NOT_EXISTS:
			holds = current == nil
		case filer_pb.WriteCondition_IF_ENTRY_EQUAL:
			holds = current != nil && clause.ExpectedEntry != nil && proto.Equal(current, clause.ExpectedEntry)
		case filer_pb.WriteCondition_IF_ETAG_MATCH:
			holds = current != nil && slices.Contains(clause.Etags, string(current.Extended[s3_constants.ExtETagKey]))
		}
		if !holds {
			return &filer_pb.ObjectTransactionResponse{Error: "precondition failed", ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED}
		}
	}
	for _, m := range req.Mutations {
		stored := proto.Clone(m.Entry).(*filer_pb.Entry)
		// the filer fills in attributes the writer did not send
		stored.Attributes.Inode = 4242
		f.entries[string(util.NewFullPath(m.Directory, stored.Name))] = stored
	}
	return &filer_pb.ObjectTransactionResponse{}
}

func (f *fencingFiler) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.put(string(util.NewFullPath(req.Directory, req.Entry.Name)), proto.Clone(req.Entry).(*filer_pb.Entry))
	return &filer_pb.CreateEntryResponse{}, nil
}

func (f *fencingFiler) UpdateEntry(_ context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	f.put(string(util.NewFullPath(req.Directory, req.Entry.Name)), proto.Clone(req.Entry).(*filer_pb.Entry))
	return &filer_pb.UpdateEntryResponse{}, nil
}

func (f *fencingFiler) AssignVolume(context.Context, *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	return &filer_pb.AssignVolumeResponse{FileId: "3,01637037d6", Location: &filer_pb.Location{Url: strings.TrimPrefix(f.volume.URL, "http://")}}, nil
}

func (f *fencingFiler) transactions() []*filer_pb.ObjectTransactionRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*filer_pb.ObjectTransactionRequest(nil), f.txns...)
}

func (f *fencingFiler) entry(path string) *filer_pb.Entry {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.entries[path]
}

func (f *fencingFiler) put(path string, entry *filer_pb.Entry) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.entries[path] = entry
}

func newFencingFiler(t *testing.T) (*fencingFiler, *MessageQueueBroker) {
	f := &fencingFiler{entries: map[string]*filer_pb.Entry{}, outcome: map[string]*filer_pb.ObjectTransactionResponse{}}
	f.volume = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.uploads.Add(1)
		if f.uploadGate != nil {
			<-f.uploadGate
		}
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"size":4}`)
	}))
	t.Cleanup(f.volume.Close)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, f)
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	flushCtx, flushCancel := context.WithCancel(context.Background())
	t.Cleanup(flushCancel)
	return f, &MessageQueueBroker{
		option:         &MessageQueueBrokerOption{Ip: "127.0.0.1", Port: 17777},
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		currentFiler:   pb.NewServerAddressWithGrpcPort(listener.Addr().String(), listener.Addr().(*net.TCPAddr).Port),
		flushCtx:       flushCtx,
	}
}

var (
	fenceTestTopic     = topic.NewTopic("test", "t")
	fenceTestPartition = topic.Partition{RingSize: 2520, RangeStop: 2520, UnixTimeNs: 1}
)

func TestTakeAbsentFenceRequiresItStillAbsent(t *testing.T) {
	f, b := newFencingFiler(t)
	fence, err := b.takePartitionFence(context.Background(), fenceTestTopic, fenceTestPartition, 3)
	if err != nil {
		t.Fatal(err)
	}
	path := topic.PartitionFencePath(fenceTestTopic, fenceTestPartition)
	txns := f.transactions()
	if len(txns) != 1 {
		t.Fatalf("%d transactions, want 1", len(txns))
	}
	txn := txns[0]
	if txn.LockKey != path || txn.ConditionKey != path || txn.RouteKey != s3_constants.ObjectWriteRouteKeyPrefix+path || txn.RequestId == "" {
		t.Errorf("transaction keys lock=%q condition=%q route=%q request=%q", txn.LockKey, txn.ConditionKey, txn.RouteKey, txn.RequestId)
	}
	if clauses := txn.Condition.GetClauses(); len(clauses) != 1 || clauses[0].Kind != filer_pb.WriteCondition_IF_NOT_EXISTS || clauses[0].ExpectedEntry != nil {
		t.Errorf("condition %v, want IF_NOT_EXISTS", txn.Condition)
	}
	put := txn.Mutations[0].Entry
	if len(put.Chunks) != 0 || string(put.Extended[mq.ExtendedAttrFenceWriter]) != "127.0.0.1:17777" || string(put.Extended[mq.ExtendedAttrFenceEpoch]) != "3" {
		t.Errorf("fence entry %v", put)
	}
	for _, key := range []string{mq.ExtendedAttrOffsetMin, mq.ExtendedAttrOffsetMax, mq.ExtendedAttrBufferStart} {
		if _, found := put.Extended[key]; found {
			t.Errorf("fence carries %s", key)
		}
	}
	if fence.Path != path || fence.Token == "" || string(f.entry(path).Extended[s3_constants.ExtETagKey]) != fence.Token {
		t.Errorf("held fence token %q is not the stored %v", fence.Token, f.entry(path))
	}
}

func TestTakePresentFenceRequiresTheEntryAsRead(t *testing.T) {
	f, b := newFencingFiler(t)
	path := topic.PartitionFencePath(fenceTestTopic, fenceTestPartition)
	previous := &filer_pb.Entry{
		Name:       topic.PartitionFenceName,
		Attributes: &filer_pb.FuseAttributes{Mtime: 1, Inode: 7},
		Extended:   map[string][]byte{mq.ExtendedAttrFenceWriter: []byte("127.0.0.1:18888"), mq.ExtendedAttrFenceEpoch: []byte("2")},
	}
	f.put(path, previous)

	fence, err := b.takePartitionFence(context.Background(), fenceTestTopic, fenceTestPartition, 3)
	if err != nil {
		t.Fatal(err)
	}
	clauses := f.transactions()[0].Condition.GetClauses()
	if len(clauses) != 1 || clauses[0].Kind != filer_pb.WriteCondition_IF_ENTRY_EQUAL || !proto.Equal(clauses[0].ExpectedEntry, previous) {
		t.Errorf("condition %v, want IF_ENTRY_EQUAL on %v", clauses, previous)
	}
	if stored := f.entry(path); string(stored.Extended[mq.ExtendedAttrFenceEpoch]) != "3" || string(stored.Extended[s3_constants.ExtETagKey]) != fence.Token {
		t.Errorf("stored fence %v, held token %q", stored, fence.Token)
	}

	// the same epoch can be taken again, as a restarted leader does, requiring the token as read
	again, err := b.takePartitionFence(context.Background(), fenceTestTopic, fenceTestPartition, 3)
	if err != nil {
		t.Fatal(err)
	}
	if clauses := f.transactions()[1].Condition.GetClauses(); len(clauses) != 1 || clauses[0].Kind != filer_pb.WriteCondition_IF_ETAG_MATCH || !slices.Equal(clauses[0].Etags, []string{fence.Token}) {
		t.Errorf("retake condition %v, want the token %q", clauses, fence.Token)
	}
	if again.Token == fence.Token {
		t.Error("a retaken fence kept its token")
	}
}

// The take is decided by the owner's transaction, so a filer whose reads lag
// behind the owner does not turn a taken fence into a lost one.
func TestTakeFenceThroughALaggingFiler(t *testing.T) {
	f, b := newFencingFiler(t)
	f.lagging = map[string]*filer_pb.Entry{}
	localPartition, flush := newFencedPartition(t, b)
	flush(localPartition.LogBuffer, time.Now(), time.Now(), []byte("data"), 0, 9)
	if localPartition.IsFenced() || len(f.transactions()) != 2 {
		t.Errorf("fenced=%v after %d transactions", localPartition.IsFenced(), len(f.transactions()))
	}
}

func TestTakeFenceRefusesAHigherEpoch(t *testing.T) {
	f, b := newFencingFiler(t)
	path := topic.PartitionFencePath(fenceTestTopic, fenceTestPartition)
	f.put(path, &filer_pb.Entry{
		Name:       topic.PartitionFenceName,
		Attributes: &filer_pb.FuseAttributes{},
		Extended:   map[string][]byte{mq.ExtendedAttrFenceWriter: []byte("127.0.0.1:18888"), mq.ExtendedAttrFenceEpoch: []byte("5")},
	})
	if _, err := b.takePartitionFence(context.Background(), fenceTestTopic, fenceTestPartition, 4); !errors.Is(err, errFenceLost) {
		t.Fatalf("took a fence at a higher epoch: %v", err)
	}
	if txns := f.transactions(); len(txns) != 0 {
		t.Errorf("sent %d transactions for a refused fence", len(txns))
	}
}

func TestTakeFenceLosingTheRace(t *testing.T) {
	f, b := newFencingFiler(t)
	path := topic.PartitionFencePath(fenceTestTopic, fenceTestPartition)
	f.beforeApply = func() {
		f.entries[path] = &filer_pb.Entry{Name: topic.PartitionFenceName, Attributes: &filer_pb.FuseAttributes{},
			Extended: map[string][]byte{mq.ExtendedAttrFenceWriter: []byte("127.0.0.1:18888"), mq.ExtendedAttrFenceEpoch: []byte("1")}}
	}
	if _, err := b.takePartitionFence(context.Background(), fenceTestTopic, fenceTestPartition, 1); !errors.Is(err, errFenceLost) {
		t.Fatalf("took a fence another broker wrote first: %v", err)
	}
}

func TestTakeFenceGivesUpOnAStalledFiler(t *testing.T) {
	f, b := newFencingFiler(t)
	f.stalled = true
	defer func(timeout time.Duration) { fenceTakeTimeout = timeout }(fenceTakeTimeout)
	fenceTakeTimeout = 100 * time.Millisecond

	done := make(chan error, 1)
	go func() {
		_, err := b.newLeaderPartition(fenceTestTopic, fenceTestPartition, 1)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("took a fence through a stalled filer")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("fence take waited on a stalled filer")
	}
}

// A broker that lost a partition's fence and is made its leader again reloads it
// and takes the newer epoch's fence instead of serving the fenced copy.
func TestReassignedLeaderReplacesItsFencedPartition(t *testing.T) {
	f, b := newFencingFiler(t)
	b.localTopicManager = topic.NewLocalTopicManager()
	b.fca = &filer_client.FilerClientAccessor{
		GetGrpcDialOption: b.GetGrpcDialOption,
		GetFilers:         func() []pb.ServerAddress { return []pb.ServerAddress{b.GetFiler()} },
	}
	assign := func(epoch int64) {
		t.Helper()
		if _, err := b.AssignTopicPartitions(context.Background(), &mq_pb.AssignTopicPartitionsRequest{
			Topic:                      fenceTestTopic.ToPbTopic(),
			BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{{Partition: fenceTestPartition.ToPbPartition(), Epoch: epoch}},
		}); err != nil {
			t.Fatal(err)
		}
	}
	assign(1)
	old := b.localTopicManager.GetLocalPartition(fenceTestTopic, fenceTestPartition)
	old.Fence.MarkLost()

	assign(3)
	current := b.localTopicManager.GetLocalPartition(fenceTestTopic, fenceTestPartition)
	if current == old || current.IsFenced() {
		t.Fatal("still serving the fenced partition")
	}
	if epoch, _ := fenceEpoch(f.entry(topic.PartitionFencePath(fenceTestTopic, fenceTestPartition))); epoch != 3 {
		t.Fatalf("fence at epoch %d, want 3", epoch)
	}
}

// A copy loaded under an older epoch is reloaded even before a refused flush
// marks its fence lost, so it does not take publishes its next flush would drop.
// Its last flush lands first, under its own fence, before the reload reads the files.
func TestReassignmentReloadsAnOlderEpoch(t *testing.T) {
	f, b := newFencingFiler(t)
	old, _ := newFencedPartition(t, b)
	if err := old.Publish(&mq_pb.DataMessage{Key: []byte("k"), Value: []byte("v"), TsNs: time.Now().UnixNano()}); err != nil {
		t.Fatal(err)
	}
	assign := func(epoch int64) *topic.LocalPartition {
		t.Helper()
		if _, err := b.AssignTopicPartitions(context.Background(), &mq_pb.AssignTopicPartitionsRequest{
			Topic:                      fenceTestTopic.ToPbTopic(),
			BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{{Partition: fenceTestPartition.ToPbPartition(), Epoch: epoch}},
		}); err != nil {
			t.Fatal(err)
		}
		current := b.localTopicManager.GetLocalPartition(fenceTestTopic, fenceTestPartition)
		t.Cleanup(current.LogBuffer.ShutdownLogBuffer)
		return current
	}
	if assign(1) != old {
		t.Fatal("reloaded at the epoch it holds")
	}
	reloaded := assign(2)
	if reloaded == old || reloaded.Fence.Epoch != 2 {
		t.Fatalf("serving fence %+v after an assignment at epoch 2", reloaded.Fence)
	}
	txns := f.transactions()
	if len(txns) != 3 || !strings.HasPrefix(txns[1].Mutations[0].Entry.Name, "20") || txns[2].Mutations[0].Entry.Name != topic.PartitionFenceName {
		t.Errorf("%d transactions, want the old copy's last window before the new fence", len(txns))
	}
}

func TestLookupReloadsAnOlderEpoch(t *testing.T) {
	_, b := newFencingFiler(t)
	old, _ := newFencedPartition(t, b)
	conf := &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{
		{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: "127.0.0.1:17777", Epoch: 2},
	}}
	current, _, err := b.doGetOrGenLocalPartition(fenceTestTopic, fenceTestPartition, conf)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(current.LogBuffer.ShutdownLogBuffer)
	if current == old || current.Fence.Epoch != 2 {
		t.Errorf("serving fence %+v", current.Fence)
	}
}

// Two loaders reloading a stale copy at once both wait for its last flush, so
// neither takes the new fence while that flush is pending.
func TestConcurrentReloadsWaitForTheLastFlush(t *testing.T) {
	f, b := newFencingFiler(t)
	old, _ := newFencedPartition(t, b)
	if err := old.Publish(&mq_pb.DataMessage{Key: []byte("k"), Value: []byte("v"), TsNs: time.Now().UnixNano()}); err != nil {
		t.Fatal(err)
	}
	f.uploadGate = make(chan struct{})

	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := b.AssignTopicPartitions(context.Background(), &mq_pb.AssignTopicPartitionsRequest{
				Topic:                      fenceTestTopic.ToPbTopic(),
				BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{{Partition: fenceTestPartition.ToPbPartition(), Epoch: 2}},
			}); err != nil {
				t.Error(err)
			}
		}()
	}
	for f.uploads.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)
	close(f.uploadGate)
	wg.Wait()

	current := b.localTopicManager.GetLocalPartition(fenceTestTopic, fenceTestPartition)
	t.Cleanup(current.LogBuffer.ShutdownLogBuffer)
	if current == old || current.Fence.Epoch != 2 {
		t.Fatalf("serving fence %+v", current.Fence)
	}
	var names []string
	for _, txn := range f.transactions() {
		names = append(names, txn.Mutations[0].Entry.Name)
	}
	if len(names) != 3 || names[0] != topic.PartitionFenceName || !strings.HasPrefix(names[1], "20") || names[2] != topic.PartitionFenceName {
		t.Errorf("transactions %v, want the old copy's last window before one new fence", names)
	}
	for _, txn := range f.transactions() {
		if f.outcome[txn.RequestId].GetErrorCode() == filer_pb.FilerError_PRECONDITION_FAILED {
			t.Errorf("%s was refused", txn.Mutations[0].Entry.Name)
		}
	}
}

// A drained copy's last window is stored before the drain returns, so a leader
// assigned next does not take the fence while that flush is pending.
func TestDrainWaitsForTheLastFlush(t *testing.T) {
	f, b := newFencingFiler(t)
	localPartition, _ := newFencedPartition(t, b)
	if err := localPartition.Publish(&mq_pb.DataMessage{Key: []byte("k"), Value: []byte("v"), TsNs: time.Now().UnixNano()}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.AssignTopicPartitions(context.Background(), &mq_pb.AssignTopicPartitionsRequest{
		Topic:                      fenceTestTopic.ToPbTopic(),
		BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{{Partition: fenceTestPartition.ToPbPartition()}},
		IsDraining:                 true,
	}); err != nil {
		t.Fatal(err)
	}
	if txns := f.transactions(); len(txns) != 2 || len(txns[1].Mutations) != 1 || !strings.HasPrefix(txns[1].Mutations[0].Entry.Name, "20") {
		t.Errorf("%d transactions when the drain returned, want the fence take and the last window", len(txns))
	}
}

func TestSaveLeaderMoveBumpsTheEpoch(t *testing.T) {
	_, b := newFencingFiler(t)
	b.fca = &filer_client.FilerClientAccessor{
		GetGrpcDialOption: func() grpc.DialOption { return b.grpcDialOption },
		GetFilers:         func() []pb.ServerAddress { return []pb.ServerAddress{b.currentFiler} },
	}
	if err := b.fca.SaveTopicConfToFiler(fenceTestTopic, &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{
		{Partition: fenceTestPartition.ToPbPartition(), LeaderBroker: "127.0.0.1:1", FollowerBroker: "127.0.0.1:2", Epoch: 3},
	}}); err != nil {
		t.Fatal(err)
	}
	move := &pub_balancer.BalanceActionMove{
		TopicPartition: topic.TopicPartition{Topic: fenceTestTopic, Partition: fenceTestPartition},
		SourceBroker:   "127.0.0.1:1",
		TargetBroker:   "127.0.0.1:2",
	}
	if err := b.saveLeaderMove(move); err != nil {
		t.Fatal(err)
	}
	conf, err := b.fca.ReadTopicConfFromFiler(fenceTestTopic)
	if err != nil {
		t.Fatal(err)
	}
	saved := conf.BrokerPartitionAssignments[0]
	if saved.LeaderBroker != "127.0.0.1:2" || saved.FollowerBroker != "127.0.0.1:1" || saved.Epoch != 4 || move.Epoch != 4 {
		t.Errorf("saved %v, move epoch %d", saved, move.Epoch)
	}

	// a move planned from stale stats does not take the partition from its leader
	if err := b.saveLeaderMove(move); err == nil {
		t.Error("moved a partition away from a broker that no longer leads it")
	}
}
