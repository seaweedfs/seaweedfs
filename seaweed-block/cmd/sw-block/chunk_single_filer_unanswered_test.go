package main

import (
	"bytes"
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/masterpb"
	"github.com/seaweedfs/seaweed-block/core/ops"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

type unansweredFiler struct {
	filerpb.UnimplementedSeaweedFilerServer
	masters []string
}

func (f *unansweredFiler) GetFilerConfiguration(context.Context, *filerpb.GetFilerConfigurationRequest) (*filerpb.GetFilerConfigurationResponse, error) {
	return &filerpb.GetFilerConfigurationResponse{Masters: f.masters}, nil
}

type listingMaster struct {
	masterpb.UnimplementedSeaweedServer
	filer  string
	leader string
}

func (m *listingMaster) GetMasterConfiguration(context.Context, *masterpb.GetMasterConfigurationRequest) (*masterpb.GetMasterConfigurationResponse, error) {
	return &masterpb.GetMasterConfigurationResponse{Leader: m.leader}, nil
}

func (m *listingMaster) ListClusterNodes(context.Context, *masterpb.ListClusterNodesRequest) (*masterpb.ListClusterNodesResponse, error) {
	return &masterpb.ListClusterNodesResponse{ClusterNodes: []*masterpb.ListClusterNodesResponse_ClusterNode{{Address: m.filer}}}, nil
}

// The shell's single-filer start check is the census's: a master address of
// the filer that does not parse is a master that did not answer, so one
// favourable master does not pass alone; the command is refused as invalid,
// naming that master and saying to rerun when it answers.
func TestOpsChunk_StartCheckRefusesAnUnparsableMaster(t *testing.T) {
	flis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	filer := flis.Addr().String()
	_, fport, _ := net.SplitHostPort(filer)
	mlis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	_, mport, _ := net.SplitHostPort(mlis.Addr().String())
	ms := grpc.NewServer()
	masterpb.RegisterSeaweedServer(ms, &listingMaster{filer: "127.0.0.1:8888." + fport, leader: "127.0.0.1:9333." + mport})
	go func() { _ = ms.Serve(mlis) }()
	t.Cleanup(ms.Stop)
	fs := grpc.NewServer()
	filerpb.RegisterSeaweedFilerServer(fs, &unansweredFiler{masters: []string{"127.0.0.1:9333." + mport, "m1:9333.notaport"}})
	go func() { _ = fs.Serve(flis) }()
	t.Cleanup(fs.Stop)

	f, closeFiler, err := dialChunkFiler(filer, link.TLSFiles{})
	if err != nil {
		t.Fatal(err)
	}
	defer closeFiler()
	var stdout, stderr bytes.Buffer
	code := refuseUnlessSingleFiler("snapshot-delete", f, 2*time.Second, &stdout, &stderr)
	out := stdout.String() + stderr.String()
	if code != ops.VolumeStatusExitInvalid || !strings.Contains(out, "m1:9333.notaport") || !strings.Contains(out, "rerun when they answer") {
		t.Fatalf("one favourable master and one unparsable: exit %d, %q; want exit %d naming m1:9333.notaport, rerun when they answer", code, out, ops.VolumeStatusExitInvalid)
	}
}
