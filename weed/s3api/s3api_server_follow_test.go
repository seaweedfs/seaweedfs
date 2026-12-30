package s3api

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// positionFiler tells with a lookup how far its reads go.
type positionFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	logTsNs int64
}

func (f *positionFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: req.Name, IsDirectory: true}, LogTsNs: f.logTsNs}, nil
}

// The clock of the gateway can be ahead of the filer's, and the filer can be
// behind the other ones. A bucket or an identity that is changed then has an
// earlier time than it is here, and the gateway would keep the old one for good.
func TestGatewayFollowsFromWhereTheReadsOfTheFilerEnd(t *testing.T) {
	start := func(filers ...filer_pb.SeaweedFilerServer) int64 {
		option := &S3ApiServerOption{GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials())}
		for _, filer := range filers {
			option.Filers = append(option.Filers, startFakeFiler(t, filer))
		}
		return metadataFollowStart(option)
	}
	position := time.Now().Add(-time.Hour).UnixNano()
	if got := start(&positionFiler{logTsNs: position}); got != position {
		t.Fatalf("the subscription starts at %v, want the position of the filer %v", time.Unix(0, got), time.Unix(0, position))
	}
	if got := start(&filer_pb.UnimplementedSeaweedFilerServer{}, &positionFiler{logTsNs: position}); got != position {
		t.Fatalf("the subscription starts at %v, want the position of the second filer %v", time.Unix(0, got), time.Unix(0, position))
	}

	// without a position, of an older filer for example, the time here has to do
	for name, filer := range map[string]filer_pb.SeaweedFilerServer{
		"no position":  &positionFiler{},
		"a failed one": &filer_pb.UnimplementedSeaweedFilerServer{},
	} {
		before := time.Now().UnixNano()
		if got := start(filer); got < before || got > time.Now().UnixNano() {
			t.Fatalf("%s: the subscription starts at %v, want now, %v", name, time.Unix(0, got), time.Unix(0, before))
		}
	}
	unreachable := &S3ApiServerOption{Filers: []pb.ServerAddress{"127.0.0.1:1.1"}, GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials())}
	before := time.Now().UnixNano()
	if got := metadataFollowStart(unreachable); got < before || got > time.Now().UnixNano() {
		t.Fatalf("an unreachable filer: the subscription starts at %v, want now, %v", time.Unix(0, got), time.Unix(0, before))
	}
}
