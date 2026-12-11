package weed_server

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

func TestScopeKeepOnlyMarkerReachesUnaryAndStreamHandlers(t *testing.T) {
	h := newScopeHarness(t)
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(
		"authorization",
		"Bearer "+scopedToken("alice", time.Hour, []string{aliceWS}, nil),
	))

	seenUnary := false
	_, err := h.scope.unary(ctx, &filer_pb.LookupDirectoryEntryRequest{Directory: aliceWS, Name: "file"}, &grpc.UnaryServerInfo{
		FullMethod: filer_pb.SeaweedFiler_LookupDirectoryEntry_FullMethodName,
	}, func(ctx context.Context, _ any) (any, error) {
		seenUnary = scopeKeepOnly(ctx)
		return &filer_pb.LookupDirectoryEntryResponse{}, nil
	})
	if err != nil || !seenUnary {
		t.Fatalf("unary marker err=%v seen=%v, want marker", err, seenUnary)
	}

	seenStream := false
	err = h.scope.stream(nil, &scopeExpiryServerStream{ctx: ctx}, &grpc.StreamServerInfo{
		FullMethod: filer_pb.SeaweedFiler_ListEntries_FullMethodName,
	}, func(_ any, stream grpc.ServerStream) error {
		seenStream = scopeKeepOnly(stream.Context())
		return nil
	})
	if err != nil || !seenStream {
		t.Fatalf("stream marker err=%v seen=%v, want marker", err, seenStream)
	}
}
