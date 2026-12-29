package filer_pb

import (
	"context"
	"errors"
	"io"
	"strconv"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// positionClient tells the position 100 with "/" and with a listing, but that of
// the last change with an entry that is stored and was changed later.
type positionClient struct {
	SeaweedFilerClient
	rootErr error
}

func (c *positionClient) LookupDirectoryEntry(_ context.Context, req *LookupDirectoryEntryRequest, _ ...grpc.CallOption) (*LookupDirectoryEntryResponse, error) {
	if req.Directory == "/" && req.Name == "" {
		if c.rootErr != nil {
			return nil, c.rootErr
		}
		return &LookupDirectoryEntryResponse{Entry: &Entry{IsDirectory: true}, LogTsNs: 100}, nil
	}
	return &LookupDirectoryEntryResponse{Entry: &Entry{Name: req.Name, IsDirectory: true, CommitTsNs: 150}, LogTsNs: 150}, nil
}

func (c *positionClient) ListEntries(context.Context, *ListEntriesRequest, ...grpc.CallOption) (grpc.ServerStreamingClient[ListEntriesResponse], error) {
	return emptyListing{}, nil
}

// emptyListing has its position in the trailer, as an empty directory does.
type emptyListing struct {
	grpc.ServerStreamingClient[ListEntriesResponse]
}

func (emptyListing) Recv() (*ListEntriesResponse, error) { return nil, io.EOF }

func (emptyListing) Trailer() metadata.MD {
	return metadata.Pairs(ListSnapshotTsNsTrailerKey, strconv.FormatInt(100, 10))
}

// A change made before the last one of the directory can still be on its way, so
// the position of the directory is too late to follow the changes from.
func TestLogPosition(t *testing.T) {
	down := status.Error(codes.Unavailable, "down")
	for name, c := range map[string]struct {
		rootErr error
		want    int64
		wantErr error
	}{
		"any client":                    {nil, 100, nil},
		"one that may not read the top": {status.Error(codes.PermissionDenied, "outside of the scope"), 100, nil},
		"the filer is down":             {down, 0, down},
	} {
		got, err := LogPosition(context.Background(), &positionClient{rootErr: c.rootErr}, "/data/dir")
		if got != c.want || !errors.Is(err, c.wantErr) {
			t.Errorf("%s: position %d, %v, want %d, %v", name, got, err, c.want, c.wantErr)
		}
	}
}
