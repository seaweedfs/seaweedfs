package command

import (
	"context"
	"fmt"
	"net"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"google.golang.org/grpc"
)

type backupTestMaster struct {
	master_pb.UnimplementedSeaweedServer
	locations []*master_pb.Location
}

func (m *backupTestMaster) LookupVolume(_ context.Context, req *master_pb.LookupVolumeRequest) (*master_pb.LookupVolumeResponse, error) {
	resp := &master_pb.LookupVolumeResponse{}
	for _, vid := range req.VolumeOrFileIds {
		resp.VolumeIdLocations = append(resp.VolumeIdLocations, &master_pb.LookupVolumeResponse_VolumeIdLocation{VolumeOrFileId: vid, Locations: m.locations})
	}
	return resp, nil
}

func startBackupTestMaster(t *testing.T, locations ...*master_pb.Location) string {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := grpc.NewServer()
	master_pb.RegisterSeaweedServer(server, &backupTestMaster{locations: locations})
	go server.Serve(lis)
	t.Cleanup(server.Stop)
	port := lis.Addr().(*net.TCPAddr).Port
	return fmt.Sprintf("127.0.0.1:%d.%d", port, port)
}

func TestBackupExitStatus(t *testing.T) {
	oldDir, oldMaster, oldID, oldStatus := *s.dir, *s.master, *s.volumeId, commandExitStatus
	t.Cleanup(func() { *s.dir, *s.master, *s.volumeId, commandExitStatus = oldDir, oldMaster, oldID, oldStatus })
	*s.dir = t.TempDir()

	// nothing listens on port 1
	for _, tc := range []struct {
		name   string
		master string
		vid    int
		want   int
	}{
		{"master unreachable", "127.0.0.1:1.1", 71, 1},
		{"no such volume", startBackupTestMaster(t), 72, 0},
		{"no location answers", startBackupTestMaster(t, &master_pb.Location{Url: "127.0.0.1:1", GrpcPort: 1}), 73, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			*s.master, *s.volumeId, commandExitStatus = tc.master, tc.vid, 0
			runBackup(cmdBackup, nil)
			if got := CommandExitStatus(); got != tc.want {
				t.Errorf("exit status = %d, want %d", got, tc.want)
			}
		})
	}
}
