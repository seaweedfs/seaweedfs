package broker

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq"
	"github.com/seaweedfs/seaweedfs/weed/mq/logstore"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

func TestOffsetRangeIncludesFirstWindow(t *testing.T) {
	for _, tc := range []struct {
		args     []int64
		min, max int64
		ok       bool
	}{
		{nil, 0, 0, false},
		{[]int64{0, 199}, 0, 199, true},
		{[]int64{0, 0}, 0, 0, true},
		{[]int64{200, 399}, 200, 399, true},
		{[]int64{5, 3}, 5, 3, false},
		{[]int64{-1, 3}, -1, 3, false},
	} {
		min, max, ok := offsetRange(tc.args)
		if min != tc.min || max != tc.max || ok != tc.ok {
			t.Errorf("offsetRange(%v) = %d, %d, %v; want %d, %d, %v", tc.args, min, max, ok, tc.min, tc.max, tc.ok)
		}
	}
}

type stalledAssignFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
}

func (stalledAssignFiler) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{}, nil
}

func (stalledAssignFiler) AssignVolume(ctx context.Context, _ *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// A stopping broker gives up on a flush its filer refuses or never answers
// instead of holding the process open, including a flush that was already
// retrying or waiting on a volume assignment when the budget ran out.
func TestStoppingBrokerAbandonsAFailingFlush(t *testing.T) {
	for name, filer := range map[string]filer_pb.SeaweedFilerServer{
		"refused": filer_pb.UnimplementedSeaweedFilerServer{},
		"stalled": stalledAssignFiler{},
	} {
		t.Run(name, func(t *testing.T) {
			listener := listenGrpc(t)
			server := grpc.NewServer()
			filer_pb.RegisterSeaweedFilerServer(server, filer)
			go server.Serve(listener)
			t.Cleanup(server.Stop)

			flushCtx, flushCancel := context.WithCancel(context.Background())
			b := &MessageQueueBroker{
				option:         &MessageQueueBrokerOption{},
				grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
				currentFiler:   pb.NewServerAddressWithGrpcPort(listener.Addr().String(), listener.Addr().(*net.TCPAddr).Port),
				flushCtx:       flushCtx,
			}
			fence := topic.NewPartitionFence(topic.PartitionFencePath(fenceTestTopic, fenceTestPartition), 0, "token")
			flush := b.genLogFlushFunc(fenceTestTopic, fenceTestPartition, fence)
			logBuffer := log_buffer.NewLogBuffer("test", time.Hour, flush, nil, nil)
			defer logBuffer.ShutdownLogBuffer()

			done := make(chan struct{})
			go func() {
				defer close(done)
				flush(logBuffer, time.Now(), time.Now(), []byte("data"), 0, 0)
			}()
			time.AfterFunc(50*time.Millisecond, flushCancel)
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Fatal("flush outlived the flush budget")
			}
			if logBuffer.GetLastFlushTsNs() != 0 {
				t.Error("an abandoned flush advanced the flush watermark")
			}
		})
	}
}

func newFencedPartition(t *testing.T, b *MessageQueueBroker) (*topic.LocalPartition, log_buffer.LogFlushFuncType) {
	fence, err := b.takePartitionFence(context.Background(), fenceTestTopic, fenceTestPartition, 1)
	if err != nil {
		t.Fatal(err)
	}
	flush := b.genLogFlushFunc(fenceTestTopic, fenceTestPartition, fence)
	localPartition := topic.NewLocalPartition(fenceTestPartition, 3600, flush, nil)
	localPartition.Fence = fence
	t.Cleanup(localPartition.LogBuffer.ShutdownLogBuffer)
	b.localTopicManager = topic.NewLocalTopicManager()
	b.localTopicManager.AddLocalPartition(fenceTestTopic, localPartition)
	return localPartition, flush
}

// A lost transaction response is retried under the same request id without
// uploading the window again, and the window lands as its own file.
func TestFlushWritesOneFencedFilePerWindow(t *testing.T) {
	f, b := newFencingFiler(t)
	localPartition, flush := newFencedPartition(t, b)
	fence := localPartition.Fence
	f.mu.Lock()
	f.dropResponses = 1
	f.mu.Unlock()

	start := time.Date(2026, 11, 30, 10, 0, 5, 0, time.UTC)
	flush(localPartition.LogBuffer, start, start.Add(time.Second), []byte("data"), 200, 399)

	txns := f.transactions()[1:]
	if len(txns) != 2 {
		t.Fatalf("%d flush transactions, want a retry after the lost response", len(txns))
	}
	if txns[0].RequestId == "" || txns[0].RequestId != txns[1].RequestId {
		t.Errorf("request ids %q and %q, want one per window", txns[0].RequestId, txns[1].RequestId)
	}
	if n := f.uploads.Load(); n != 1 {
		t.Errorf("%d uploads, want 1", n)
	}
	txn := txns[0]
	if txn.LockKey != fence.Path || txn.ConditionKey != fence.Path || txn.RouteKey != s3_constants.ObjectWriteRouteKeyPrefix+fence.Path {
		t.Errorf("transaction keys lock=%q condition=%q route=%q", txn.LockKey, txn.ConditionKey, txn.RouteKey)
	}
	if clauses := txn.Condition.GetClauses(); len(clauses) != 1 || clauses[0].Kind != filer_pb.WriteCondition_IF_ETAG_MATCH || len(clauses[0].Etags) != 1 || clauses[0].Etags[0] != fence.Token() {
		t.Errorf("condition %v, want the held fence's token", txn.Condition)
	}

	partitionDir := topic.PartitionDir(fenceTestTopic, fenceTestPartition)
	written := f.entry(partitionDir + "/2026-11-30-10-00-05.00000000000000000200")
	if written == nil {
		t.Fatalf("no file named by start time and first offset; transactions %v", txns)
	}
	if len(written.Chunks) != 1 || written.Attributes.FileSize != written.Chunks[0].Size || written.Attributes.FileMode != 0644 {
		t.Errorf("written entry %v", written)
	}
	for key, want := range map[string]uint64{mq.ExtendedAttrOffsetMin: 200, mq.ExtendedAttrOffsetMax: 399, mq.ExtendedAttrBufferStart: 200, mq.ExtendedAttrTimestampMin: uint64(start.UnixNano()), mq.ExtendedAttrTimestampMax: uint64(start.Add(time.Second).UnixNano())} {
		if got := written.Extended[key]; len(got) != 8 || binary.BigEndian.Uint64(got) != want {
			t.Errorf("%s = %v, want %d", key, got, want)
		}
	}
	if got := localPartition.LogBuffer.GetLastFlushTsNs(); got != start.Add(time.Second).UnixNano() {
		t.Errorf("flush watermark %d", got)
	}
}

// A failure the filer recorded is replayed for its request id, so the retry runs
// the same write under a new one.
func TestFlushRetriesARecordedFailureUnderANewRequestId(t *testing.T) {
	f, b := newFencingFiler(t)
	localPartition, flush := newFencedPartition(t, b)
	f.mu.Lock()
	f.failMutations = 1
	f.mu.Unlock()

	start := time.Date(2026, 11, 30, 10, 0, 5, 0, time.UTC)
	done := make(chan struct{})
	go func() {
		defer close(done)
		flush(localPartition.LogBuffer, start, start.Add(time.Second), []byte("data"), 0, 9)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("flush kept replaying the recorded failure")
	}

	txns := f.transactions()[1:]
	if len(txns) != 2 || txns[0].RequestId == txns[1].RequestId {
		t.Fatalf("%d flush transactions, want a retry under a new request id", len(txns))
	}
	if f.entry(topic.PartitionDir(fenceTestTopic, fenceTestPartition)+"/2026-11-30-10-00-05.00000000000000000000") == nil {
		t.Error("the window was not written after the store recovered")
	}
	if n := f.uploads.Load(); n != 1 {
		t.Errorf("%d uploads, want 1", n)
	}
}

// Once another broker takes the fence, the flush stops at the first refusal and
// the partition stops serving; later windows are dropped without an upload.
func TestFlushStopsWhenTheFenceIsTaken(t *testing.T) {
	f, b := newFencingFiler(t)
	localPartition, flush := newFencedPartition(t, b)
	f.put(localPartition.Fence.Path, &filer_pb.Entry{
		Name:       topic.PartitionFenceName,
		Attributes: &filer_pb.FuseAttributes{},
		Extended:   map[string][]byte{mq.ExtendedAttrFenceWriter: []byte("127.0.0.1:18888"), mq.ExtendedAttrFenceEpoch: []byte("2")},
	})

	done := make(chan struct{})
	go func() {
		defer close(done)
		flush(localPartition.LogBuffer, time.Now(), time.Now(), []byte("data"), 0, 9)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("flush kept retrying after the fence was taken")
	}
	if !localPartition.IsFenced() {
		t.Error("partition still serves after losing its fence")
	}
	if localPartition.LogBuffer.GetLastFlushTsNs() != 0 {
		t.Error("a refused flush advanced the flush watermark")
	}

	flush(localPartition.LogBuffer, time.Now(), time.Now(), []byte("more"), 10, 19)
	if txns := f.transactions(); len(txns) != 2 {
		t.Errorf("%d transactions, want the fence take and one refused flush", len(txns))
	}
	if n := f.uploads.Load(); n != 1 {
		t.Errorf("%d uploads, want none after the fence was lost", n)
	}
}

func TestFollowerCannotWriteWithoutAFence(t *testing.T) {
	f, b := newFencingFiler(t)
	err := b.writeLogFile(context.Background(), nil, topic.PartitionDir(fenceTestTopic, fenceTestPartition)+"/x", time.Now(), time.Now(), []byte("data"))
	if !errors.Is(err, errFenceLost) {
		t.Fatalf("wrote without a fence: %v", err)
	}
	if f.uploads.Load() != 0 || len(f.transactions()) != 0 {
		t.Error("a refused write reached the filer")
	}
}

func encodeLogEntries(t *testing.T, entries ...*filer_pb.LogEntry) []byte {
	var buf []byte
	for _, entry := range entries {
		data, err := proto.Marshal(entry)
		if err != nil {
			t.Fatal(err)
		}
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(data)))
		buf = append(buf, data...)
	}
	return buf
}

// A leader whose clock is behind the previous leader's still names its windows to
// sort after every stored log file, so an offset read listing from a file it
// indexed earlier finds them.
func TestFlushNamesSortAfterTheNewestStoredLogFile(t *testing.T) {
	f, b := newFencingFiler(t)
	b.localTopicManager = topic.NewLocalTopicManager()
	partitionDir := topic.PartitionDir(fenceTestTopic, fenceTestPartition)
	ahead := time.Now().UTC().Add(time.Hour).Truncate(time.Second)

	stored := topic.LogFileName(ahead, 0)
	storedChunk := encodeLogEntries(t, &filer_pb.LogEntry{TsNs: ahead.UnixNano(), Offset: 0}, &filer_pb.LogEntry{TsNs: ahead.UnixNano() + 1, Offset: 1})
	f.put(partitionDir+"/"+stored, &filer_pb.Entry{Name: stored, Attributes: &filer_pb.FuseAttributes{},
		Chunks: []*filer_pb.FileChunk{{FileId: "3,02", Size: uint64(len(storedChunk))}},
		Extended: map[string][]byte{
			mq.ExtendedAttrOffsetMin: binary.BigEndian.AppendUint64(nil, 0),
			mq.ExtendedAttrOffsetMax: binary.BigEndian.AppendUint64(nil, 1),
		}})
	// a compacted file sorting later does not hold back the names of new windows
	compacted := topic.LogFileName(ahead.Add(time.Hour), 0) + ".parquet"
	f.put(partitionDir+"/"+compacted, &filer_pb.Entry{Name: compacted, Attributes: &filer_pb.FuseAttributes{}})
	now := time.Now().UTC()
	window := encodeLogEntries(t, &filer_pb.LogEntry{TsNs: now.UnixNano(), Offset: 2}, &filer_pb.LogEntry{TsNs: now.UnixNano() + 1, Offset: 3})
	f.mu.Lock()
	f.chunks["3,02"] = storedChunk
	f.chunks["3,01637037d6"] = window
	f.mu.Unlock()

	read := logstore.GenLogOnDiskReadFunc(b, fenceTestTopic, fenceTestPartition)
	readOffsets := func(from int64) (got []int64) {
		t.Helper()
		if _, _, err := read(log_buffer.NewMessagePositionFromOffset(from), 0, func(logEntry *filer_pb.LogEntry) (bool, error) {
			got = append(got, logEntry.Offset)
			return false, nil
		}); err != nil {
			t.Fatal(err)
		}
		return got
	}
	if got := readOffsets(0); !slices.Equal(got, []int64{0, 1}) {
		t.Fatalf("read %v before the new leader flushed", got)
	}

	localPartition, err := b.newLeaderPartition(fenceTestTopic, fenceTestPartition, &mq_pb.BrokerPartitionAssignment{Partition: fenceTestPartition.ToPbPartition(), Epoch: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(localPartition.LogBuffer.ShutdownLogBuffer)
	flush := b.genLogFlushFunc(fenceTestTopic, fenceTestPartition, localPartition.Fence)
	flush(localPartition.LogBuffer, now, now.Add(time.Millisecond), window, 2, 3)

	if want := topic.LogFileName(ahead, 2); f.entry(partitionDir+"/"+want) == nil {
		t.Errorf("no window named %s to sort after the stored %s", want, stored)
	}
	if got := readOffsets(2); !slices.Equal(got, []int64{2, 3}) {
		t.Errorf("read %v from the new leader's window", got)
	}

	// the window's name is later than its messages, which a time-bounded read still finds
	var got []int64
	if _, _, err := read(log_buffer.NewMessagePosition(now.Add(-time.Minute).UnixNano(), -2), now.Add(time.Millisecond).UnixNano(), func(logEntry *filer_pb.LogEntry) (bool, error) {
		got = append(got, logEntry.Offset)
		return false, nil
	}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []int64{2, 3}) {
		t.Errorf("time-bounded read %v, want the new leader's window", got)
	}
}
