package broker

import (
	"compress/gzip"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster/lock_manager"
	"github.com/seaweedfs/seaweedfs/weed/filer"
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
	// transactions on this lock key record a mutation failure, as a store error does
	failLockKey string
	// lookups answer from these entries, as a filer that has not caught up with the owner does
	lagging map[string]*filer_pb.Entry
	// lookups wait for their caller to give up, as a stalled filer does
	stalled bool
	lookups atomic.Int32
	// listings fail this many times, as a filer that is briefly unavailable does
	failLists int
	// listings wait for their caller to give up
	stallLists bool
	// onList runs before a listing is answered, with the directory listed
	onList func(dir string)
	// runs under the lock before a transaction applies, to interleave another writer
	beforeApply func()
	// runs before a transaction takes the lock, so it can wait on other calls to the filer
	beforeTxn func(req *filer_pb.ObjectTransactionRequest)
	volume    *httptest.Server
	uploads   atomic.Int32
	// uploads wait for it while set
	uploadGate chan struct{}
	// the volume server answers reads of these file ids
	chunks map[string][]byte
	// when set, locks other than the balancer's are held as a lock server holds them
	locks *lock_manager.LockManager
	// counts the lock requests locks refused
	lockRefusals atomic.Int32
	// keepUploads gives each upload its own file id and keeps what it sent in chunks
	keepUploads bool
	fileIds     atomic.Int32
	// answers GetFilerConfiguration; the defaults when nil
	configuration *filer_pb.GetFilerConfigurationResponse
	// configuration reads fail this many times
	failConfReads int
	confReads     atomic.Int32
	// runs before a configuration read is answered with what was read
	onConfRead func(ctx context.Context)
}

func (f *fencingFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	f.mu.Lock()
	if hook := f.onList; hook != nil {
		f.mu.Unlock()
		hook(req.Directory)
		f.mu.Lock()
	}
	if f.stallLists {
		f.mu.Unlock()
		<-stream.Context().Done()
		return stream.Context().Err()
	}
	if f.failLists > 0 {
		f.failLists--
		f.mu.Unlock()
		return status.Error(codes.Unavailable, "filer unavailable")
	}
	var names []string
	children := map[string]*filer_pb.Entry{}
	for path, entry := range f.entries {
		if dir, name := util.FullPath(path).DirAndName(); dir == req.Directory {
			if children[name] == nil {
				names = append(names, name)
			}
			children[name] = proto.Clone(entry).(*filer_pb.Entry)
		} else if rest, found := strings.CutPrefix(path, strings.TrimSuffix(req.Directory, "/")+"/"); found {
			// the directories an entry's path implies, as the filer creates them
			name, _, _ := strings.Cut(rest, "/")
			if children[name] == nil {
				names = append(names, name)
				children[name] = &filer_pb.Entry{Name: name, IsDirectory: true}
			}
		}
	}
	f.mu.Unlock()
	sort.Strings(names)
	sent := uint32(0)
	for _, name := range names {
		if name < req.StartFromFileName || (name == req.StartFromFileName && !req.InclusiveStartFrom) {
			continue
		}
		if req.Limit > 0 && sent >= req.Limit {
			break
		}
		if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: children[name]}); err != nil {
			return err
		}
		sent++
	}
	return nil
}

func (f *fencingFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	f.lookups.Add(1)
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
	if f.beforeTxn != nil {
		f.beforeTxn(req)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.txns = append(f.txns, proto.Clone(req).(*filer_pb.ObjectTransactionRequest))
	resp, replayed := f.outcome[req.RequestId]
	if !replayed {
		if f.beforeApply != nil {
			f.beforeApply()
		}
		if f.failMutations > 0 || (f.failLockKey != "" && req.LockKey == f.failLockKey) {
			f.failMutations = max(f.failMutations-1, 0)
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
		if m.Type == filer_pb.ObjectMutation_DELETE {
			delete(f.entries, string(util.NewFullPath(m.Directory, m.Name)))
			continue
		}
		stored := proto.Clone(m.Entry).(*filer_pb.Entry)
		// the filer fills in attributes the writer did not send
		stored.Attributes.Inode = 4242
		f.entries[string(util.NewFullPath(m.Directory, stored.Name))] = stored
	}
	return &filer_pb.ObjectTransactionResponse{}
}

// CreateEntry and UpdateEntry store unconditionally, as the filer does for a write without a condition.
func (f *fencingFiler) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.beforeApply != nil {
		f.beforeApply()
	}
	f.entries[string(util.NewFullPath(req.Directory, req.Entry.Name))] = proto.Clone(req.Entry).(*filer_pb.Entry)
	return &filer_pb.CreateEntryResponse{}, nil
}

func (f *fencingFiler) UpdateEntry(_ context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.beforeApply != nil {
		f.beforeApply()
	}
	f.entries[string(util.NewFullPath(req.Directory, req.Entry.Name))] = proto.Clone(req.Entry).(*filer_pb.Entry)
	return &filer_pb.UpdateEntryResponse{}, nil
}

// DistributedLock grants every request, so the broker asking first is the balancer.
func (f *fencingFiler) DistributedLock(_ context.Context, req *filer_pb.LockRequest) (*filer_pb.LockResponse, error) {
	if f.locks == nil || req.Name == pub_balancer.LockBrokerBalancer {
		return &filer_pb.LockResponse{RenewToken: "token", LockOwner: req.Owner, Generation: 1}, nil
	}
	resp := &filer_pb.LockResponse{}
	var err error
	expiresAtNs := time.Now().Add(time.Duration(req.SecondsToLock) * time.Second).UnixNano()
	resp.LockOwner, resp.RenewToken, resp.Generation, _, _, err = f.locks.Lock(req.Name, expiresAtNs, req.RenewToken, req.Owner)
	if err != nil {
		f.lockRefusals.Add(1)
		resp.Error = err.Error()
	}
	return resp, nil
}

func (f *fencingFiler) DistributedUnlock(_ context.Context, req *filer_pb.UnlockRequest) (*filer_pb.UnlockResponse, error) {
	if f.locks != nil {
		if _, err := f.locks.Unlock(req.Name, req.RenewToken); err != nil {
			return &filer_pb.UnlockResponse{Error: err.Error()}, nil
		}
	}
	return &filer_pb.UnlockResponse{}, nil
}

func (f *fencingFiler) GetFilerConfiguration(ctx context.Context, _ *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	f.confReads.Add(1)
	f.mu.Lock()
	if f.failConfReads > 0 {
		f.failConfReads--
		f.mu.Unlock()
		return nil, status.Error(codes.Unavailable, "filer unavailable")
	}
	conf := &filer_pb.GetFilerConfigurationResponse{}
	if f.configuration != nil {
		conf = proto.Clone(f.configuration).(*filer_pb.GetFilerConfigurationResponse)
	}
	hook := f.onConfRead
	f.mu.Unlock()
	if hook != nil {
		hook(ctx)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return conf, nil
}

func (f *fencingFiler) AssignVolume(context.Context, *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	fileId := "3,01637037d6"
	if f.keepUploads {
		fileId = fmt.Sprintf("3,%02x637037d6", f.fileIds.Add(1)+1)
	}
	return &filer_pb.AssignVolumeResponse{FileId: fileId, Location: &filer_pb.Location{Url: strings.TrimPrefix(f.volume.URL, "http://")}}, nil
}

// keepUpload stores an upload's file part, as sent before any transfer encoding.
func (f *fencingFiler) keepUpload(r *http.Request) (int, error) {
	reader, err := r.MultipartReader()
	if err != nil {
		return 0, err
	}
	part, err := reader.NextPart()
	if err != nil {
		return 0, err
	}
	var body io.Reader = part
	if part.Header.Get("Content-Encoding") == "gzip" {
		if body, err = gzip.NewReader(part); err != nil {
			return 0, err
		}
	}
	data, err := io.ReadAll(body)
	if err != nil {
		return 0, err
	}
	f.mu.Lock()
	f.chunks[strings.TrimPrefix(r.URL.Path, "/")] = data
	f.mu.Unlock()
	return len(data), nil
}

func (f *fencingFiler) LookupVolume(_ context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	resp := &filer_pb.LookupVolumeResponse{LocationsMap: map[string]*filer_pb.Locations{}}
	for _, vid := range req.VolumeIds {
		resp.LocationsMap[vid] = &filer_pb.Locations{Locations: []*filer_pb.Location{{Url: strings.TrimPrefix(f.volume.URL, "http://")}}}
	}
	return resp, nil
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

// putLogFile stores a flushed window of the test partition holding offsets minOffset..maxOffset.
func (f *fencingFiler) putLogFile(start time.Time, minOffset, maxOffset int64, flushedAt time.Time) string {
	name := topic.LogFileName(start, minOffset)
	f.put(topic.PartitionDir(fenceTestTopic, fenceTestPartition)+"/"+name, &filer_pb.Entry{
		Name:       name,
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 4}},
		Attributes: &filer_pb.FuseAttributes{FileSize: 4, Crtime: flushedAt.Unix(), Mtime: flushedAt.Unix()},
		Extended: map[string][]byte{
			mq.ExtendedAttrOffsetMin: binary.BigEndian.AppendUint64(nil, uint64(minOffset)),
			mq.ExtendedAttrOffsetMax: binary.BigEndian.AppendUint64(nil, uint64(maxOffset)),
		},
	})
	return name
}

// listenGrpc listens on a free localhost port, dropping any cached gRPC
// connection an earlier test left for that port.
func listenGrpc(t *testing.T) net.Listener {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	pb.InvalidateGrpcConnection(listener.Addr().String())
	return listener
}

func newFencingFiler(t *testing.T) (*fencingFiler, *MessageQueueBroker) {
	// decoded log chunks are cached by file id, which each fixture numbers anew
	filer.ResetLogCacheForTesting()
	f := &fencingFiler{entries: map[string]*filer_pb.Entry{}, outcome: map[string]*filer_pb.ObjectTransactionResponse{}, chunks: map[string][]byte{}}
	f.volume = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			f.mu.Lock()
			defer f.mu.Unlock()
			_, _ = w.Write(f.chunks[strings.TrimPrefix(r.URL.Path, "/")])
			return
		}
		f.uploads.Add(1)
		if f.uploadGate != nil {
			<-f.uploadGate
		}
		if f.keepUploads {
			size, err := f.keepUpload(r)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusCreated)
			_, _ = fmt.Fprintf(w, `{"size":%d}`, size)
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"size":4}`)
	}))
	t.Cleanup(f.volume.Close)

	listener := listenGrpc(t)
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, f)
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	flushCtx, flushCancel := context.WithCancel(context.Background())
	t.Cleanup(flushCancel)
	b := &MessageQueueBroker{
		option:            &MessageQueueBrokerOption{Ip: "127.0.0.1", Port: 17777},
		grpcDialOption:    grpc.WithTransportCredentials(insecure.NewCredentials()),
		currentFiler:      pb.NewServerAddressWithGrpcPort(listener.Addr().String(), listener.Addr().(*net.TCPAddr).Port),
		flushCtx:          flushCtx,
		topicCache:        map[string]*topicCacheEntry{},
		localTopicManager: topic.NewLocalTopicManager(),
	}
	b.fca = &filer_client.FilerClientAccessor{
		GetGrpcDialOption: b.GetGrpcDialOption,
		GetFilers:         func() []pb.ServerAddress { return []pb.ServerAddress{b.GetFiler()} },
	}
	return f, b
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
	if fence.Path != path || fence.Token() == "" || string(f.entry(path).Extended[s3_constants.ExtETagKey]) != fence.Token() {
		t.Errorf("held fence token %q is not the stored %v", fence.Token(), f.entry(path))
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
	if stored := f.entry(path); string(stored.Extended[mq.ExtendedAttrFenceEpoch]) != "3" || string(stored.Extended[s3_constants.ExtETagKey]) != fence.Token() {
		t.Errorf("stored fence %v, held token %q", stored, fence.Token())
	}

	// the same epoch can be taken again, as a restarted leader does, requiring the token as read
	again, err := b.takePartitionFence(context.Background(), fenceTestTopic, fenceTestPartition, 3)
	if err != nil {
		t.Fatal(err)
	}
	if clauses := f.transactions()[1].Condition.GetClauses(); len(clauses) != 1 || clauses[0].Kind != filer_pb.WriteCondition_IF_ETAG_MATCH || !slices.Equal(clauses[0].Etags, []string{fence.Token()}) {
		t.Errorf("retake condition %v, want the token %q", clauses, fence.Token())
	}
	if again.Token() == fence.Token() {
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
		_, err := b.newLeaderPartition(fenceTestTopic, fenceTestPartition, &mq_pb.BrokerPartitionAssignment{Partition: fenceTestPartition.ToPbPartition(), Epoch: 1})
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
	// another broker led epoch 2 and sealed it
	f.put(topic.PartitionFencePath(fenceTestTopic, fenceTestPartition), fenceAt("127.0.0.1:18888", "2", 1, true))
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
	if _, err := old.PublishWithOffset(&mq_pb.DataMessage{Key: []byte("k"), Value: []byte("v"), TsNs: time.Now().UnixNano()}); err != nil {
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
	txns := withoutRenewals(f.transactions())
	if len(txns) != 4 || !strings.HasPrefix(txns[1].Mutations[0].Entry.Name, "20") || !fenceSealed(txns[2].Mutations[0].Entry) || txns[3].Mutations[0].Entry.Name != topic.PartitionFenceName {
		t.Errorf("%d transactions, want the old copy's last window and seal before the new fence", len(txns))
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
	if _, err := old.PublishWithOffset(&mq_pb.DataMessage{Key: []byte("k"), Value: []byte("v"), TsNs: time.Now().UnixNano()}); err != nil {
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
	for deadline := time.Now().Add(10 * time.Second); f.uploads.Load() == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			close(f.uploadGate)
			t.Fatal("the stale copy's last flush never started")
		}
	}
	time.Sleep(50 * time.Millisecond)
	close(f.uploadGate)
	wg.Wait()

	current := b.localTopicManager.GetLocalPartition(fenceTestTopic, fenceTestPartition)
	if current == nil {
		t.Fatal("no partition after the reloads")
	}
	t.Cleanup(current.LogBuffer.ShutdownLogBuffer)
	if current == old || current.Fence.Epoch != 2 {
		t.Fatalf("serving fence %+v", current.Fence)
	}
	var names []string
	txns := withoutRenewals(f.transactions())
	for _, txn := range txns {
		names = append(names, txn.Mutations[0].Entry.Name)
	}
	if len(names) != 4 || names[0] != topic.PartitionFenceName || !strings.HasPrefix(names[1], "20") || !fenceSealed(txns[2].Mutations[0].Entry) || names[3] != topic.PartitionFenceName {
		t.Errorf("transactions %v, want the old copy's last window and one seal before one new fence", names)
	}
	for _, txn := range f.transactions() {
		if f.outcome[txn.RequestId].GetErrorCode() == filer_pb.FilerError_PRECONDITION_FAILED {
			t.Errorf("%s was refused", txn.Mutations[0].Entry.Name)
		}
	}
}

// withoutRenewals drops fence renewals, the unsealed fence writes that keep the token they require.
func withoutRenewals(txns []*filer_pb.ObjectTransactionRequest) []*filer_pb.ObjectTransactionRequest {
	return slices.DeleteFunc(txns, func(txn *filer_pb.ObjectTransactionRequest) bool {
		entry, clauses := txn.Mutations[0].Entry, txn.Condition.GetClauses()
		return entry.Name == topic.PartitionFenceName && !fenceSealed(entry) && len(clauses) == 1 &&
			clauses[0].Kind == filer_pb.WriteCondition_IF_ETAG_MATCH && slices.Equal(clauses[0].Etags, []string{string(entry.Extended[s3_constants.ExtETagKey])})
	})
}

func fenceAt(writer string, epoch string, mtime int64, sealed bool) *filer_pb.Entry {
	e := &filer_pb.Entry{
		Name:       topic.PartitionFenceName,
		Attributes: &filer_pb.FuseAttributes{Mtime: mtime},
		Extended: map[string][]byte{
			mq.ExtendedAttrFenceWriter: []byte(writer),
			mq.ExtendedAttrFenceEpoch:  []byte(epoch),
			s3_constants.ExtETagKey:    []byte(writer + "/" + epoch),
		},
	}
	if sealed {
		e.Extended[mq.ExtendedAttrFenceSealed] = []byte("true")
	}
	return e
}

// A new leader leaves an unsealed fence of an earlier generation to its holder for
// a while, since the holder may still be persisting what it holds.
func TestTakeFenceWaitsForAnEarlierGenerationToSeal(t *testing.T) {
	f, b := newFencingFiler(t)
	path := topic.PartitionFencePath(fenceTestTopic, fenceTestPartition)
	f.put(path, fenceAt("127.0.0.1:18888", "2", time.Now().Unix(), false))
	if _, err := b.takePartitionFence(context.Background(), fenceTestTopic, fenceTestPartition, 3); !errors.Is(err, errFenceLost) {
		t.Fatalf("took a fence its holder just renewed: %v", err)
	}
	f.put(path, fenceAt("127.0.0.1:18888", "2", time.Now().Unix(), true))
	if _, err := b.takePartitionFence(context.Background(), fenceTestTopic, fenceTestPartition, 3); err != nil {
		t.Fatalf("could not take a sealed fence: %v", err)
	}
}

func TestTakeFenceRefusesItsGenerationHeldElsewhere(t *testing.T) {
	f, b := newFencingFiler(t)
	path := topic.PartitionFencePath(fenceTestTopic, fenceTestPartition)
	f.put(path, fenceAt("127.0.0.1:18888", "3", 1, false))
	if _, err := b.takePartitionFence(context.Background(), fenceTestTopic, fenceTestPartition, 3); !errors.Is(err, errFenceLost) {
		t.Fatalf("took back a generation its follower took over: %v", err)
	}
	f.put(path, fenceAt("127.0.0.1:17777", "3", 1, true))
	if _, err := b.takePartitionFence(context.Background(), fenceTestTopic, fenceTestPartition, 3); !errors.Is(err, errFenceLost) {
		t.Fatalf("reopened a sealed generation: %v", err)
	}
}

func TestFollowerTakesOverItsLeadersFence(t *testing.T) {
	f, b := newFencingFiler(t)
	path := topic.PartitionFencePath(fenceTestTopic, fenceTestPartition)
	leader := "127.0.0.1:18888"

	f.put(path, fenceAt(leader, "3", 1, true))
	if _, err := b.takeOverPartitionFence(context.Background(), fenceTestTopic, fenceTestPartition, 3, leader); !errors.Is(err, errFenceLost) {
		t.Fatalf("took over a fence the leader sealed: %v", err)
	}
	f.put(path, fenceAt("127.0.0.1:19999", "3", 1, false))
	if _, err := b.takeOverPartitionFence(context.Background(), fenceTestTopic, fenceTestPartition, 3, leader); !errors.Is(err, errFenceLost) {
		t.Fatalf("took over a fence another broker holds: %v", err)
	}
	f.put(path, fenceAt(leader, "3", 1, false))
	fence, err := b.takeOverPartitionFence(context.Background(), fenceTestTopic, fenceTestPartition, 3, leader)
	if err != nil {
		t.Fatal(err)
	}
	stored := f.entry(path)
	if string(stored.Extended[mq.ExtendedAttrFenceWriter]) != "127.0.0.1:17777" || string(stored.Extended[s3_constants.ExtETagKey]) != fence.Token() {
		t.Fatalf("stored %v, held token %q", stored, fence.Token())
	}
}

// A seal replaces the token, so a follower that read the fence before the seal
// cannot take it over after.
func TestSealingReplacesTheToken(t *testing.T) {
	f, b := newFencingFiler(t)
	path := topic.PartitionFencePath(fenceTestTopic, fenceTestPartition)
	fence, err := b.takePartitionFence(context.Background(), fenceTestTopic, fenceTestPartition, 1)
	if err != nil {
		t.Fatal(err)
	}
	before := fence.Token()
	if err := b.renewPartitionFence(context.Background(), fence, false); err != nil {
		t.Fatal(err)
	}
	if fence.Token() != before {
		t.Fatal("a renewal replaced the token, failing flushes already under way")
	}
	if err := b.renewPartitionFence(context.Background(), fence, true); err != nil {
		t.Fatal(err)
	}
	stored := f.entry(path)
	if !fenceSealed(stored) || fence.Token() == before || string(stored.Extended[s3_constants.ExtETagKey]) != fence.Token() {
		t.Fatalf("stored %v, held token %q", stored, fence.Token())
	}
	if err := b.fencedTransaction(context.Background(), path, fenceTokenCondition(before), "late-takeover", &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_PUT, Directory: topic.PartitionDir(fenceTestTopic, fenceTestPartition), Entry: fenceAt("127.0.0.1:18888", "1", 1, false)}); !errors.Is(err, errFenceLost) {
		t.Fatalf("a write holding the pre-seal token went through: %v", err)
	}

	// a holder whose fence moved on is told so, and marks it lost
	f.put(path, fenceAt("127.0.0.1:18888", "2", 1, false))
	if err := b.renewPartitionFence(context.Background(), fence, true); !errors.Is(err, errFenceLost) || !fence.IsLost() {
		t.Fatalf("renewed a fence another broker holds: %v", err)
	}
}

// A holder persisting what it holds keeps its fence fresh, so a new leader keeps
// waiting however long that takes, and takes the fence once the holder stops.
func TestPersistingHolderKeepsItsFenceRenewed(t *testing.T) {
	f, b := newFencingFiler(t)
	defer func(interval time.Duration) { fenceRenewInterval = interval }(fenceRenewInterval)
	fenceRenewInterval = 20 * time.Millisecond
	path := topic.PartitionFencePath(fenceTestTopic, fenceTestPartition)
	fence, err := b.takePartitionFence(context.Background(), fenceTestTopic, fenceTestPartition, 1)
	if err != nil {
		t.Fatal(err)
	}
	// taken long ago, as a leader's fence is when its generation ends
	stale := proto.Clone(f.entry(path)).(*filer_pb.Entry)
	stale.Attributes.Mtime = time.Now().Add(-time.Hour).Unix()
	f.put(path, stale)

	stop := b.keepFenceRenewed(fence)
	for deadline := time.Now().Add(5 * time.Second); f.entry(path).Attributes.Mtime < time.Now().Add(-fenceSealWait).Unix(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("fence not renewed")
		}
	}
	_, other := newFencingFiler(t)
	other.currentFiler, other.option = b.currentFiler, &MessageQueueBrokerOption{Ip: "127.0.0.1", Port: 18888}
	if _, err := other.takePartitionFence(context.Background(), fenceTestTopic, fenceTestPartition, 2); !errors.Is(err, errFenceLost) {
		t.Fatalf("a new leader took a fence its holder is renewing: %v", err)
	}
	stop()
	stop()
	if string(f.entry(path).Extended[s3_constants.ExtETagKey]) != fence.Token() || fence.IsLost() {
		t.Fatal("renewals changed the token")
	}
}

// A renewal that lands only after its retries carries the time it landed.
func TestLateRenewalIsStampedWhenItLands(t *testing.T) {
	f, b := newFencingFiler(t)
	path := topic.PartitionFencePath(fenceTestTopic, fenceTestPartition)
	fence, err := b.takePartitionFence(context.Background(), fenceTestTopic, fenceTestPartition, 1)
	if err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.failMutations = 3
	f.mu.Unlock()
	start := time.Now().Unix()
	if err := b.renewPartitionFence(context.Background(), fence, false); err != nil {
		t.Fatal(err)
	}
	landed := f.entry(path).Attributes.Mtime
	if elapsed := time.Now().Unix() - start; elapsed < 2 {
		t.Fatalf("retries took %ds, too short to tell the stamps apart", elapsed)
	}
	if landed <= start {
		t.Fatalf("renewal stamped %d, before it landed (started %d)", landed, start)
	}
}

// A holder that renews between a new leader's staleness check and its write keeps
// the fence: the renewal changes only the mtime, so the token alone would not tell.
func TestTakeFenceLosesToARenewalAfterItsCheck(t *testing.T) {
	f, b := newFencingFiler(t)
	path := topic.PartitionFencePath(fenceTestTopic, fenceTestPartition)
	f.put(path, fenceAt("127.0.0.1:18888", "2", time.Now().Add(-time.Hour).Unix(), false))
	f.beforeApply = func() {
		renewed := proto.Clone(f.entries[path]).(*filer_pb.Entry)
		renewed.Attributes.Mtime = time.Now().Unix()
		f.entries[path] = renewed
	}
	if _, err := b.takePartitionFence(context.Background(), fenceTestTopic, fenceTestPartition, 3); !errors.Is(err, errFenceLost) {
		t.Fatalf("took a fence its holder renewed after the check: %v", err)
	}
	if writer := string(f.entry(path).Extended[mq.ExtendedAttrFenceWriter]); writer != "127.0.0.1:18888" {
		t.Fatalf("fence moved to %s", writer)
	}
}

// A leader whose follower cannot be reached seals and reports under the access
// lock, so a filer that keeps failing must not hold the load forever.
func TestFailedReplicaStartDoesNotWaitOnAFailingFiler(t *testing.T) {
	f, b := newFencingFiler(t)
	defer func(timeout time.Duration) { fenceTakeTimeout = timeout }(fenceTakeTimeout)
	fenceTakeTimeout = 500 * time.Millisecond
	took := false
	f.beforeApply = func() {
		if took {
			f.failMutations = 1 << 30
		}
		took = true
	}
	done := make(chan error, 1)
	go func() {
		_, err := b.newLeaderPartition(fenceTestTopic, fenceTestPartition, &mq_pb.BrokerPartitionAssignment{
			Partition: fenceTestPartition.ToPbPartition(), Epoch: 1, FollowerBroker: "127.0.0.1:1",
		})
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, errGenerationEnded) {
			t.Fatalf("load with an unreachable follower returned %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("seal after a failed replica start never gave up")
	}
}
