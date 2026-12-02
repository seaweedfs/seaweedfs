package filer

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// unavailableFiler answers every volume lookup as a filer that is briefly down does.
type unavailableFiler struct{ filer_pb.SeaweedFilerClient }

func (unavailableFiler) LookupVolume(context.Context, *filer_pb.LookupVolumeRequest, ...grpc.CallOption) (*filer_pb.LookupVolumeResponse, error) {
	return nil, status.Error(codes.Unavailable, "filer restarting")
}

func (f unavailableFiler) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(f)
}
func (unavailableFiler) AdjustedUrl(location *filer_pb.Location) string { return location.Url }
func (unavailableFiler) GetDataCenter() string                          { return "" }

// A lookup retrying a filer that keeps failing gives up at its caller's
// deadline instead of sleeping out its backoff.
func TestLookupGivesUpAtItsDeadlineDuringBackoff(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := LookupFn(unavailableFiler{})(ctx, "3,01637037d6"); err == nil {
		t.Fatal("a lookup against a filer that never answered succeeded")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("the lookup took %v past a 200ms deadline", elapsed)
	}
}
