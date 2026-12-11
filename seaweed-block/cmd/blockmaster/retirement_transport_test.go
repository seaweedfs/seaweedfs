package main

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

type retirementTransportFiler struct {
	filerpb.UnimplementedSeaweedFilerServer
	mu    sync.Mutex
	peers []string
}

func (f *retirementTransportFiler) LookupDirectoryEntry(ctx context.Context, _ *filerpb.LookupDirectoryEntryRequest) (*filerpb.LookupDirectoryEntryResponse, error) {
	p, _ := peer.FromContext(ctx)
	f.mu.Lock()
	f.peers = append(f.peers, p.Addr.String())
	f.mu.Unlock()
	return nil, status.Error(codes.NotFound, "absent")
}

// Exercise actual transports: retirement opens a different HTTP/2 connection,
// performs no conditional write probe, and leaves the serving client usable
// after its own connection closes.
func TestRetirementCatalogOwnsItsConnection(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := &retirementTransportFiler{}
	srv := grpc.NewServer()
	filerpb.RegisterSeaweedFilerServer(srv, f)
	go srv.Serve(lis)
	defer srv.Stop()
	cfg := chunkstore.SWFSConfig{FilerGRPC: lis.Addr().String(), AssignPath: "/blocks"}
	serving, err := chunkstore.DialSWFS(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer serving.Close()
	cat, err := chunkstore.NewBCatalog(serving, serving, cfg.AssignPath)
	if err != nil {
		t.Fatal(err)
	}
	retireRead, retireClient, err := newRetirementHeadReader(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer retireClient.Close()
	id, err := layout.NewVolumeID()
	if err != nil {
		t.Fatal(err)
	}
	spec := lifecycle.VolumeSpec{VolumeID: "v", LayoutID: id.String()}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for _, read := range []func(context.Context, lifecycle.VolumeSpec) (layout.Head, error){layoutHeadReader(cat), retireRead} {
		if _, err := read(ctx, spec); !errors.Is(err, layout.ErrHeadAbsent) {
			t.Fatalf("read: %v", err)
		}
	}
	if err := retireClient.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := layoutHeadReader(cat)(ctx, spec); !errors.Is(err, layout.ErrHeadAbsent) {
		t.Fatalf("serving read after retirement close: %v", err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.peers) != 3 || f.peers[0] == f.peers[1] || f.peers[0] != f.peers[2] {
		t.Fatalf("serving, retirement, serving connections: %v", f.peers)
	}
}
