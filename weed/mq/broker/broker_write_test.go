package broker

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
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

// A stopping broker gives up on a flush its filer refuses instead of retrying
// forever and holding the process open, including a flush that was already
// retrying when the budget ran out.
func TestStoppingBrokerAbandonsAFailingFlush(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, filer_pb.UnimplementedSeaweedFilerServer{})
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	flushCtx, flushCancel := context.WithCancel(context.Background())
	b := &MessageQueueBroker{
		option:         &MessageQueueBrokerOption{},
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		currentFiler:   pb.NewServerAddressWithGrpcPort(listener.Addr().String(), listener.Addr().(*net.TCPAddr).Port),
		flushCtx:       flushCtx,
	}
	flush := b.genLogFlushFunc(topic.NewTopic("test", "t"), topic.Partition{RingSize: 2520, RangeStop: 2520})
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
	case <-time.After(30 * time.Second):
		t.Fatal("flush kept retrying after the flush budget ran out")
	}
	if logBuffer.GetLastFlushTsNs() != 0 {
		t.Error("an abandoned flush advanced the flush watermark")
	}
}
