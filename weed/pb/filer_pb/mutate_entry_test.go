package filer_pb

import (
	"context"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// laggingFiler answers lookups with the entry before the last change until one
// write was refused.
type laggingFiler struct {
	SeaweedFilerClient
	current, replica *Entry
	writes           int
}

func (f *laggingFiler) LookupDirectoryEntry(context.Context, *LookupDirectoryEntryRequest, ...grpc.CallOption) (*LookupDirectoryEntryResponse, error) {
	return &LookupDirectoryEntryResponse{Entry: proto.Clone(f.replica).(*Entry)}, nil
}

func (f *laggingFiler) UpdateEntry(_ context.Context, req *UpdateEntryRequest, _ ...grpc.CallOption) (*UpdateEntryResponse, error) {
	f.writes++
	if !proto.Equal(req.Condition.Clauses[0].ExpectedEntry, f.current) {
		f.replica = f.current
		return nil, status.Error(codes.FailedPrecondition, "precondition failed")
	}
	f.current = req.Entry
	return &UpdateEntryResponse{}, nil
}

func TestMutateEntryOfALaggingReplica(t *testing.T) {
	// The replica still shows the value that is asked for.
	f := &laggingFiler{replica: &Entry{Name: "b", Quota: 5}, current: &Entry{Name: "b", Quota: 7}}
	err := MutateEntry(context.Background(), f, "/buckets", "b", func(entry *Entry) error {
		entry.Quota = 5
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if f.current.Quota != 5 {
		t.Errorf("the quota is %d after it was set to 5", f.current.Quota)
	}
	if f.writes != 2 {
		t.Errorf("%d writes, want the refused one and the one over the current entry", f.writes)
	}
}
