package filer_pb

import (
	"context"
	"errors"
	"io"
	"slices"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

// failoverClient runs a failed call once more, as a walk over two filers does.
// Its first listing breaks after breakAfter entries.
type failoverClient struct {
	SeaweedFilerClient
	names      []string
	breakAfter int
	// positions are what the listings in turn are complete through; 7 if not given
	positions []int64
	requests  []*ListEntriesRequest
}

func (c *failoverClient) WithFilerClient(_ bool, fn func(SeaweedFilerClient) error) error {
	if err := fn(c); err == nil {
		return nil
	}
	return fn(c)
}

func (c *failoverClient) AdjustedUrl(location *Location) string { return location.Url }
func (c *failoverClient) GetDataCenter() string                 { return "" }

func (c *failoverClient) ListEntries(_ context.Context, in *ListEntriesRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[ListEntriesResponse], error) {
	c.requests = append(c.requests, in)
	stream := &failoverStream{end: io.EOF, position: 7}
	if n := len(c.requests); n <= len(c.positions) {
		stream.position = c.positions[n-1]
	}
	for _, name := range c.names {
		if name > in.StartFromFileName && uint32(len(stream.names)) < in.Limit {
			stream.names = append(stream.names, name)
		}
	}
	if len(c.requests) == 1 {
		stream.names, stream.end = stream.names[:c.breakAfter], errors.New("stream broke")
	}
	return stream, nil
}

type failoverStream struct {
	grpc.ClientStream
	names    []string
	end      error
	position int64
}

func (s *failoverStream) Trailer() metadata.MD { return nil }

func (s *failoverStream) Recv() (*ListEntriesResponse, error) {
	if len(s.names) == 0 {
		return nil, s.end
	}
	name := s.names[0]
	s.names = s.names[1:]
	return &ListEntriesResponse{Entry: &Entry{Name: name}, SnapshotTsNs: s.position}, nil
}

// A listing that another filer takes over hands every entry out once, within
// the limit and on the same snapshot.
func TestListingResumesOnTheNextFiler(t *testing.T) {
	for breakAfter := 0; breakAfter <= 4; breakAfter++ {
		c := &failoverClient{names: []string{"a", "b", "c", "d", "e"}, breakAfter: breakAfter}
		var got []string
		if err := List(context.Background(), c, "/dir", "", func(entry *Entry, _ bool) error {
			got = append(got, entry.Name)
			return nil
		}, "", false, 3); err != nil {
			t.Fatalf("break after %d: %v", breakAfter, err)
		}
		if !slices.Equal(got, []string{"a", "b", "c"}) {
			t.Errorf("break after %d: listed %v, want [a b c]", breakAfter, got)
		}
		if breakAfter == 3 && c.requests[1].SnapshotTsNs != 7 {
			t.Errorf("resumed on snapshot %d, want 7", c.requests[1].SnapshotTsNs)
		}
	}
}

// Entries a filer listed with no position stay without one when a filer that
// has a position lists the rest.
func TestResumedListingClaimsNoPositionForWhatItTook(t *testing.T) {
	c := &failoverClient{names: []string{"a", "b", "c"}, breakAfter: 2, positions: []int64{0, 7}}
	var got []string
	snapshot, err := ReadDirAllEntriesWithSnapshot(context.Background(), c, util.FullPath("/dir"), "", func(entry *Entry, _ bool) error {
		got = append(got, entry.Name)
		return nil
	})
	if err != nil || !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Fatalf("listed %v, %v; want [a b c]", got, err)
	}
	if snapshot != 0 {
		t.Errorf("the listing claims position %d", snapshot)
	}
}

// An entry the consumer refused is handed out again.
func TestListingRepeatsARefusedEntry(t *testing.T) {
	c := &failoverClient{names: []string{"a", "b", "c"}, breakAfter: 3}
	refused := false
	var got []string
	err := ReadDirAllEntries(context.Background(), c, util.FullPath("/dir"), "", func(entry *Entry, _ bool) error {
		if entry.Name == "b" && !refused {
			refused = true
			return errors.New("refused")
		}
		got = append(got, entry.Name)
		return nil
	})
	if err != nil || !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Fatalf("listed %v, %v; want [a b c]", got, err)
	}
}
