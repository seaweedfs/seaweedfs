package broker

import (
	"encoding/binary"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer_client"
	"github.com/seaweedfs/seaweedfs/weed/mq"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// A loaded partition's buffer assigns offsets, so it is the high water mark.
func TestPartitionOffsetInfoFromLoadedBuffer(t *testing.T) {
	b := newUnelectedBroker()
	b.localTopicManager = topic.NewLocalTopicManager()
	tp := topic.NewTopic("test", "t")
	partition := topic.Partition{RingSize: 2520, RangeStart: 0, RangeStop: 2520, UnixTimeNs: time.Now().UnixNano()}
	lp := topic.NewLocalPartition(partition, 3600, nil, nil)
	defer lp.Shutdown()
	b.localTopicManager.AddLocalPartition(tp, lp)
	for i := 0; i < 3; i++ {
		if _, err := lp.PublishWithOffset(&mq_pb.DataMessage{Key: []byte("k"), Value: []byte("v"), TsNs: time.Now().UnixNano()}); err != nil {
			t.Fatal(err)
		}
	}

	info, err := b.GetPartitionOffsetInfoInternal(tp, partition)
	if err != nil {
		t.Fatal(err)
	}
	if info.HighWaterMark != 3 || info.LatestOffset != 2 || info.RecordCount != 3 {
		t.Fatalf("info = %+v, want hwm 3, latest 2, count 3", info)
	}
}

type storedOffsetsFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	dir       string
	offsetMax int64
}

func (f *storedOffsetsFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	if req.Directory != f.dir || req.StartFromFileName != "" {
		return nil
	}
	offsetMax := make([]byte, 8)
	binary.BigEndian.PutUint64(offsetMax, uint64(f.offsetMax))
	return stream.Send(&filer_pb.ListEntriesResponse{Entry: &filer_pb.Entry{
		Name:     "segment",
		Extended: map[string][]byte{mq.ExtendedAttrOffsetMax: offsetMax},
	}})
}

// A subscriber or fetch naming a stale generation of an assigned range loads
// the assigned generation and continues its stored offsets.
func TestStaleGenerationRequestLoadsTheAssignedPartition(t *testing.T) {
	tp := topic.NewTopic("test", "t")
	assigned := topic.Partition{RingSize: 2520, RangeStart: 0, RangeStop: 2520, UnixTimeNs: time.Now().UnixNano()}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, &storedOffsetsFiler{dir: topic.PartitionDir(tp, assigned), offsetMax: 41})
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	b := newUnelectedBroker()
	b.localTopicManager = topic.NewLocalTopicManager()
	b.grpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
	b.currentFiler = pb.NewServerAddressWithGrpcPort(listener.Addr().String(), listener.Addr().(*net.TCPAddr).Port)
	b.fca = &filer_client.FilerClientAccessor{
		GetGrpcDialOption: b.GetGrpcDialOption,
		GetFilers:         func() []pb.ServerAddress { return []pb.ServerAddress{b.GetFiler()} },
	}
	conf := &mq_pb.ConfigureTopicResponse{BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{{
		LeaderBroker: string(b.option.BrokerAddress()),
		Partition:    &schema_pb.Partition{RingSize: assigned.RingSize, RangeStart: assigned.RangeStart, RangeStop: assigned.RangeStop, UnixTimeNs: assigned.UnixTimeNs},
	}}}

	stale := assigned
	stale.UnixTimeNs = 0
	lp, generated, err := b.doGetOrGenLocalPartition(tp, stale, conf)
	if err != nil || !generated {
		t.Fatalf("generated=%v err=%v", generated, err)
	}
	defer lp.Shutdown()
	if lp.Partition.UnixTimeNs != assigned.UnixTimeNs {
		t.Errorf("loaded generation %d, assigned %d", lp.Partition.UnixTimeNs, assigned.UnixTimeNs)
	}
	if next := lp.LogBuffer.GetOffset(); next != 42 {
		t.Errorf("next offset %d, want 42 after the stored offsets", next)
	}
}
