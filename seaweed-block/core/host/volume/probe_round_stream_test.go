package volume

import (
	"io"
	"log"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// roundStreams is a master that keeps what each round stream asked for.
type roundStreams struct {
	control.UnimplementedAssignmentServiceServer
	asked chan *control.ProbeRoundSubscription
}

func (s *roundStreams) SubscribeProbeRounds(req *control.ProbeRoundSubscription, stream control.AssignmentService_SubscribeProbeRoundsServer) error {
	s.asked <- req
	<-stream.Context().Done()
	return nil
}

// A node runs a process for each volume it has a replica of, all under one
// server id: a process asks for the rounds of its own volume.
func TestAProcessAsksForTheRoundsOfItsVolume(t *testing.T) {
	l := waits.Listen(t)
	srv := grpc.NewServer()
	master := &roundStreams{asked: make(chan *control.ProbeRoundSubscription, 1)}
	control.RegisterAssignmentServiceServer(srv, master)
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(srv.Stop)
	h, err := New(Config{MasterAddr: l.Addr().String(), ServerID: "s1", VolumeID: "v1", ReplicaID: "r1",
		DataAddr: "127.0.0.1:19303", CtrlAddr: "127.0.0.1:19304", Logger: log.New(io.Discard, "", 0)})
	if err != nil {
		t.Fatal(err)
	}
	h.Start()
	t.Cleanup(func() { _ = h.Close() })
	ctx, cancel := waits.Deadline(t, t.Context(), 30*time.Second)
	defer cancel()
	asked, err := waits.Recv(ctx, "the round stream", master.asked)
	if err != nil {
		t.Fatal(err)
	}
	if asked.GetServerId() != "s1" || asked.GetVolumeId() != "v1" {
		t.Fatalf("the process asked for the rounds of volume %q on server %q, want v1 on s1", asked.GetVolumeId(), asked.GetServerId())
	}
}
