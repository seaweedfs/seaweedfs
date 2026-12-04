package weed_server

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
)

type localListStream struct {
	captureListStream
	ctx context.Context
}

func (s *localListStream) Context() context.Context { return s.ctx }

func TestLocalOnlyDirectoryListing(t *testing.T) {
	fs, store, _ := newRemoteMountTestServer(t)
	fs.option.ExposeDirectoryData = true
	fs.option.DirListingLimit = 50
	const dir = "/buckets/b"
	_, loc := fs.filer.RemoteStorage.FindMountDirectory(dir + "/")
	require.NotNil(t, loc)
	loc.ListingCacheTtlSeconds = 300
	store.entries[dir] = newDirectoryEntry(dir, 100)
	store.entries[dir+"/known"] = newFileEntry(dir+"/known", 100)
	remoteCalls := 0
	fs.filer.BuildGuardedRemoteClient = func(context.Context, *remote_pb.RemoteConf, bool) (remote_storage.RemoteStorageClient, error) {
		remoteCalls++
		return nil, errors.New("origin offline")
	}

	listHTTP := func(path string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("Accept", "application/json")
		rec := httptest.NewRecorder()
		fs.GetOrHeadHandler(rec, req)
		return rec
	}
	rec := listHTTP(dir + "/?localOnly=true")
	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, rec.Body.String(), dir+"/known")
	require.Equal(t, http.StatusNotFound, listHTTP(dir+"/unknown/?localOnly=true").Code)
	require.Zero(t, remoteCalls)

	stream := &localListStream{ctx: metadata.NewIncomingContext(context.Background(), metadata.Pairs(filer_pb.ListLocalOnlyHeaderKey, "true"))}
	req := &filer_pb.ListEntriesRequest{Directory: dir}
	require.NoError(t, fs.ListEntries(req, stream))
	require.Len(t, stream.responses, 1)
	require.Equal(t, "known", stream.responses[0].Entry.Name)
	require.Zero(t, remoteCalls)

	require.Equal(t, http.StatusOK, listHTTP(dir+"/").Code)
	require.Equal(t, 1, remoteCalls)
	require.NoError(t, fs.ListEntries(req, &captureListStream{}))
	require.Equal(t, 2, remoteCalls)
}
