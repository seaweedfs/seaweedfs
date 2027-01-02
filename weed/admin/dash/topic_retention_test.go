package dash

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer/treewalk/treewalktest"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// purgeTestFiler refuses what the filer refuses, and counts the deletes that leave the data behind.
type purgeTestFiler struct {
	*treewalktest.Filer
	dataLeft int
}

func (f *purgeTestFiler) DeleteEntry(ctx context.Context, req *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	path := util.FullPath(req.Directory).Child(req.Name)
	for p := range f.Entries() {
		if p.IsUnder(path) && !req.IsRecursive {
			return &filer_pb.DeleteEntryResponse{Error: "fail to delete non-empty folder: " + string(path)}, nil
		}
	}
	if !req.IsDeleteData {
		f.dataLeft++
	}
	return f.Filer.DeleteEntry(ctx, req)
}

func TestTopicPurgeRemovesVersionsReplacedBeforeTheRetention(t *testing.T) {
	now := time.Now().UTC()
	topicDir := util.FullPath(topic.NewTopic("test", "events").Dir())
	version := func(age time.Duration) util.FullPath {
		return topicDir.Child(now.Add(-age).Format(topic.PartitionGenerationFormat))
	}
	expired, replacedAnHourAgo, current := version(72*time.Hour), version(48*time.Hour), version(time.Hour)

	filer := &purgeTestFiler{Filer: treewalktest.NewFiler()}
	for i := 0; i < 1001; i++ {
		filer.Put(expired.Child("0000-2520").Child(fmt.Sprintf("%04d", i)), 1, 1)
	}
	filer.Put(replacedAnHourAgo.Child("0000-2520").Child("log"), 1, 1)
	filer.Put(current.Child("0000-2520").Child("log"), 1, 1)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, filer)
	go func() { _ = server.Serve(listener) }()
	address := dashAuthAddress(listener.Addr().String())
	t.Cleanup(func() {
		server.Stop()
		pb.InvalidateGrpcConnection(address.ToGrpcAddress())
	})
	admin := &AdminServer{
		grpcDialOption:       grpc.WithTransportCredentials(insecure.NewCredentials()),
		cachedFilers:         []string{string(address)},
		lastFilerUpdate:      time.Now(),
		filerCacheExpiration: time.Hour,
	}

	if err := NewTopicRetentionPurger(admin).purgeTopicData(TopicRetentionConfig{
		TopicName: "test.events", Namespace: "test", Name: "events", RetentionSeconds: 24 * 3600,
	}); err != nil {
		t.Fatal(err)
	}

	if filer.Entry(expired) != nil {
		t.Errorf("the version replaced before the retention is still there")
	}
	if filer.Entry(replacedAnHourAgo) == nil {
		t.Errorf("the version that took messages until an hour ago is gone")
	}
	if filer.Entry(current) == nil {
		t.Errorf("the current version is gone")
	}
	if filer.dataLeft > 0 {
		t.Errorf("%d deletes left the data on the volumes", filer.dataLeft)
	}
}
