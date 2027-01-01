package dash

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

type lockMaster struct {
	master_pb.UnimplementedSeaweedServer
}

func (m *lockMaster) KeepConnected(stream master_pb.Seaweed_KeepConnectedServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if err := stream.Send(&master_pb.KeepConnectedResponse{}); err != nil {
		return err
	}
	<-stream.Context().Done()
	return stream.Context().Err()
}

func (m *lockMaster) LeaseAdminToken(context.Context, *master_pb.LeaseAdminTokenRequest) (*master_pb.LeaseAdminTokenResponse, error) {
	return &master_pb.LeaseAdminTokenResponse{Token: 1, LockTsNs: time.Now().UnixNano()}, nil
}

func waitFor(t *testing.T, what string, done func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !done(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func TestPresenceLockStopsWithoutAMaster(t *testing.T) {
	for _, held := range []bool{false, true} {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		master := grpc.NewServer()
		master_pb.RegisterSeaweedServer(master, &lockMaster{})
		if held {
			go master.Serve(listener)
		} else {
			listener.Close()
		}
		address := pb.NewServerAddress("127.0.0.1", 1, listener.Addr().(*net.TCPAddr).Port)
		client := wdclient.NewMasterClient(grpc.WithTransportCredentials(insecure.NewCredentials()), "", "admin", "", "", "", *pb.NewServiceDiscoveryFromMap(map[string]pb.ServerAddress{"m": address}))
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go client.KeepConnectedToMaster(ctx)

		lock := newAdminPresenceLock(client)
		lock.Start()
		if held {
			waitFor(t, "the lock", lock.locker.IsLocked)
			master.Stop()
			waitFor(t, "the master to be gone", func() bool {
				gone, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
				defer cancel()
				return client.GetMaster(gone) == ""
			})
		}
		stopped := make(chan struct{})
		go func() {
			lock.Stop()
			close(stopped)
		}()
		select {
		case <-stopped:
		case <-time.After(presenceReleaseTimeout + 5*time.Second):
			t.Errorf("held %v: Stop still waits for a master", held)
		}
	}
}
