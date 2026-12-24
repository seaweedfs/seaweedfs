package weed_server

import (
	"context"
	"sort"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// recursiveListStore lists the rename test store's entries in path order.
type recursiveListStore struct{ *renameTestStore }

func (s recursiveListStore) ListRecursivePrefixedEntries(ctx context.Context, dirPath, startPath util.FullPath, prefix string, limit int64, eachEntryFunc filer.ListEachEntryFunc) (lastPath util.FullPath, err error) {
	from := strings.TrimSuffix(string(dirPath), "/") + "/" + prefix
	var paths []string
	for p := range s.entries {
		if strings.HasPrefix(p, from) && p > string(startPath) {
			paths = append(paths, p)
		}
	}
	sort.Strings(paths)
	for _, p := range paths[:min(int64(len(paths)), limit)] {
		lastPath = util.FullPath(p)
		if more, err := eachEntryFunc(s.entries[p]); err != nil || !more {
			return lastPath, err
		}
	}
	return lastPath, nil
}

type captureRecursiveStream struct {
	grpc.ServerStream
	paths   []string
	entries []*filer_pb.Entry
}

func (s *captureRecursiveStream) Context() context.Context { return context.Background() }

func (s *captureRecursiveStream) Send(resp *filer_pb.ListEntriesRecursiveResponse) error {
	s.paths = append(s.paths, string(util.NewFullPath(resp.Directory, resp.Entry.Name)))
	s.entries = append(s.entries, resp.Entry)
	return nil
}

func TestListEntriesRecursive(t *testing.T) {
	store := newRenameTestStore()
	for _, d := range []string{"/buckets/b", "/buckets/b/a", "/buckets/b/a-b"} {
		store.entries[d] = newDirectoryEntry(d, 1)
	}
	for _, f := range []string{"/buckets/b/a/x", "/buckets/b/a+b", "/buckets/b/a-b/y", "/buckets/b/z"} {
		store.entries[f] = newFileEntry(f, 2)
	}

	server := &FilerServer{filer: newRenameTestFiler(t, recursiveListStore{store})}
	stream := &captureRecursiveStream{}
	require.NoError(t, server.ListEntriesRecursive(&filer_pb.ListEntriesRecursiveRequest{Directory: "/buckets/b", Limit: 100}, stream))
	require.Equal(t, []string{"/buckets/b/a", "/buckets/b/a+b", "/buckets/b/a-b", "/buckets/b/a-b/y", "/buckets/b/a/x", "/buckets/b/z"}, stream.paths)

	stream = &captureRecursiveStream{}
	require.NoError(t, server.ListEntriesRecursive(&filer_pb.ListEntriesRecursiveRequest{Directory: "/buckets/b", Prefix: "a", StartFrom: "/buckets/b/a-b", Limit: 2}, stream))
	require.Equal(t, []string{"/buckets/b/a-b/y", "/buckets/b/a/x"}, stream.paths)

	plain := &FilerServer{filer: newRenameTestFiler(t, store)}
	err := plain.ListEntriesRecursive(&filer_pb.ListEntriesRecursiveRequest{Directory: "/buckets/b", Limit: 1}, &captureRecursiveStream{})
	require.Equal(t, codes.Unimplemented, status.Code(err))
	require.True(t, filer_pb.IsRecursiveListingNever(err), "a store without the capability says it is so for every directory")
}
