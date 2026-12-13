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

// movingFiler answers a volume lookup with wherever the volume is now.
type movingFiler struct {
	unavailableFiler
	url     string
	lookups int
}

func (f *movingFiler) LookupVolume(_ context.Context, req *filer_pb.LookupVolumeRequest, _ ...grpc.CallOption) (*filer_pb.LookupVolumeResponse, error) {
	f.lookups++
	resp := &filer_pb.LookupVolumeResponse{LocationsMap: map[string]*filer_pb.Locations{}}
	for _, vid := range req.VolumeIds {
		resp.LocationsMap[vid] = &filer_pb.Locations{Locations: []*filer_pb.Location{{Url: f.url}}}
	}
	return resp, nil
}

func (f *movingFiler) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(f)
}

// A volume's location is cached until a read has it forgotten, and then
// found where the volume moved.
func TestFilerChunkLocatorFindsAMovedVolume(t *testing.T) {
	f := &movingFiler{url: "old:8080"}
	locator := NewFilerChunkLocator(f)
	lookup := locator.GetLookupFileIdFunction()
	for range 2 {
		if urls, err := lookup(context.Background(), "3,01637037d6"); err != nil || len(urls) != 1 || urls[0] != "http://old:8080/3,01637037d6" {
			t.Fatalf("lookup = %v, %v", urls, err)
		}
	}
	if f.lookups != 1 {
		t.Fatalf("asked the filer %d times, want the location cached", f.lookups)
	}

	f.url = "new:8080"
	locator.InvalidateCache("3,0263703700")
	if urls, err := lookup(context.Background(), "3,01637037d6"); err != nil || urls[0] != "http://new:8080/3,01637037d6" {
		t.Errorf("after the volume moved and a read failed, lookup = %v, %v", urls, err)
	}
}
