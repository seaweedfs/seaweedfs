package shell

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

func TestKeepReadQuietVolumes(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	const quietPeriod = 30 * 24 * time.Hour
	daysAgo := func(days int64) int64 { return now.Unix() - days*24*3600 }

	server := func(address string) *location {
		loc := newLocation("dc1", "rack1", &master_pb.DataNodeInfo{Id: address, Address: address, GrpcPort: 18080})
		return &loc
	}
	a, b := server("a:8080"), server("b:8080")
	replicas := map[uint32][]*VolumeReplica{
		1: {{location: a}, {location: b}},
		2: {{location: a}, {location: b}},
		3: {{location: a}},
		4: {{location: a}},
		5: {{location: a}},
		6: {{location: a}},
		8: {{location: a}},
		9: {{location: a}},
	}
	statuses := make(map[string]*volume_server_pb.VolumeStatusResponse)
	set := func(loc *location, vid uint32, lastRead, countedSince int64) {
		statuses[fmt.Sprintf("%s/%d", pb.NewServerAddressFromDataNode(loc.dataNode), vid)] = &volume_server_pb.VolumeStatusResponse{
			LastReadAtSecond:        lastRead,
			ReadsCountedSinceSecond: countedSince,
		}
	}
	set(a, 1, daysAgo(31), daysAgo(40)) // read, but before the period
	set(b, 1, 0, daysAgo(40))           // never read
	set(a, 2, 0, daysAgo(40))
	set(b, 2, daysAgo(1), daysAgo(40))    // read on the other replica
	set(a, 3, 0, daysAgo(10))             // server opened the volume 10 days ago
	set(a, 4, 0, 0)                       // server does not count reads
	set(a, 6, daysAgo(30), daysAgo(40))   // read in the cutoff second
	set(a, 8, daysAgo(30)-1, daysAgo(40)) // read a second before it
	set(a, 9, 0, daysAgo(30))             // server opened the volume in the cutoff second
	volumeStatus := func(server pb.ServerAddress, vid needle.VolumeId) (*volume_server_pb.VolumeStatusResponse, error) {
		if status, ok := statuses[fmt.Sprintf("%s/%d", server, vid)]; ok {
			return status, nil
		}
		return nil, errors.New("connection refused") // volume 5
	}

	var out bytes.Buffer
	got := keepReadQuietVolumes(&out, []needle.VolumeId{1, 2, 3, 4, 5, 6, 7, 8, 9}, replicas, quietPeriod, now, volumeStatus)

	if want := []needle.VolumeId{1, 8}; !slices.Equal(got, want) {
		t.Fatalf("read-quiet volumes = %v, want %v; output:\n%s", got, want, out.String())
	}
	for _, line := range []string{
		"volume 2 stays: read on b:8080 at ",
		"volume 3 stays: a:8080 has counted reads only since ",
		"volume 4 stays: a:8080 does not count reads",
		"volume 5 stays: read status from a:8080: connection refused",
		"volume 6 stays: read on a:8080 at ",
		"volume 7 stays: no replica found",
		"volume 9 stays: a:8080 has counted reads only since ",
		"2 of 9 volumes had no client reads for 720h0m0s",
	} {
		if !strings.Contains(out.String(), line) {
			t.Errorf("output lacks %q:\n%s", line, out.String())
		}
	}
}

type hungVolumeStatusServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
}

func (hungVolumeStatusServer) VolumeStatus(ctx context.Context, _ *volume_server_pb.VolumeStatusRequest) (*volume_server_pb.VolumeStatusResponse, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// A volume server that takes the call and never answers must not hold up
// -readQuietFor: the status call ends at the caller's deadline.
func TestReadVolumeStatusEndsAtTheCallersDeadline(t *testing.T) {
	dataNode := startConfigureReplicationTestVolumeServer(t, hungVolumeStatusServer{}, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := readVolumeStatus(ctx, grpc.WithTransportCredentials(insecure.NewCredentials()), pb.NewServerAddressFromDataNode(dataNode), 1)
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("readVolumeStatus err = %v, want DeadlineExceeded", err)
	}
	if elapsed := time.Since(start); elapsed > 10*time.Second {
		t.Fatalf("readVolumeStatus took %v", elapsed)
	}
}
