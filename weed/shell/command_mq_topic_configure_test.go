package shell

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

type topicConfigureTestFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	balancer string
}

func (s *topicConfigureTestFiler) FindLockOwner(context.Context, *filer_pb.FindLockOwnerRequest) (*filer_pb.FindLockOwnerResponse, error) {
	return &filer_pb.FindLockOwnerResponse{Owner: s.balancer}, nil
}

type topicConfigureTestBroker struct {
	mq_pb.UnimplementedSeaweedMessagingServer
	current    *mq_pb.GetTopicConfigurationResponse
	readErr    error
	configured *mq_pb.ConfigureTopicRequest
}

func (b *topicConfigureTestBroker) GetTopicConfiguration(context.Context, *mq_pb.GetTopicConfigurationRequest) (*mq_pb.GetTopicConfigurationResponse, error) {
	return b.current, b.readErr
}

func (b *topicConfigureTestBroker) ConfigureTopic(_ context.Context, req *mq_pb.ConfigureTopicRequest) (*mq_pb.ConfigureTopicResponse, error) {
	b.configured = req
	return &mq_pb.ConfigureTopicResponse{}, nil
}

// The broker sets the partition count and the schema to those of the request.
func TestMqTopicConfigureKeepsWhatIsNotGiven(t *testing.T) {
	topic := &schema_pb.Topic{Namespace: "ns", Name: "t"}
	recordType := &schema_pb.RecordType{Fields: []*schema_pb.Field{{Name: "id"}}}
	existing := &mq_pb.GetTopicConfigurationResponse{
		Topic: topic, PartitionCount: 12, MessageRecordType: recordType, KeyColumns: []string{"id"}, SchemaFormat: "AVRO",
		Retention: &mq_pb.TopicRetention{RetentionSeconds: 3600, Enabled: true},
	}
	for _, tt := range []struct {
		name    string
		current *mq_pb.GetTopicConfigurationResponse
		readErr error
		args    []string
		want    *mq_pb.ConfigureTopicRequest // nil for a failure
	}{
		{"retention of an existing topic", existing, nil, []string{"-retentionEnabled=false"}, &mq_pb.ConfigureTopicRequest{
			Topic: topic, PartitionCount: 12, MessageRecordType: recordType, KeyColumns: []string{"id"}, SchemaFormat: "AVRO",
			Retention: &mq_pb.TopicRetention{RetentionSeconds: 3600},
		}},
		{"partitions of an existing topic", existing, nil, []string{"-partitionCount=24"}, &mq_pb.ConfigureTopicRequest{
			Topic: topic, PartitionCount: 24, MessageRecordType: recordType, KeyColumns: []string{"id"}, SchemaFormat: "AVRO",
		}},
		{"new topic", nil, filer_pb.ErrNotFound, nil, &mq_pb.ConfigureTopicRequest{Topic: topic, PartitionCount: 6}},
		{"topic that cannot be read", nil, errors.New("filer unavailable"), []string{"-retentionEnabled"}, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			broker := &topicConfigureTestBroker{current: tt.current, readErr: tt.readErr}
			server := grpc.NewServer()
			mq_pb.RegisterSeaweedMessagingServer(server, broker)
			go server.Serve(listener)
			t.Cleanup(server.Stop)
			pb.InvalidateGrpcConnection(listener.Addr().String())
			env := newFsDuTestCommandEnv(t, &topicConfigureTestFiler{balancer: listener.Addr().String()})

			err = (&commandMqTopicConfigure{}).Do(append([]string{"-namespace=ns", "-topic=t"}, tt.args...), env, io.Discard)
			if (err == nil) != (tt.want != nil) || !proto.Equal(broker.configured, tt.want) {
				t.Errorf("error %v, configured %v, want %v", err, broker.configured, tt.want)
			}
		})
	}
}
