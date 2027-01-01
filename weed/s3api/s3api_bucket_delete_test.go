package s3api

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeBucketDeleteFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	entriesByDir map[string][]*filer_pb.Entry
	deleteReq    *filer_pb.DeleteEntryRequest
	deletes      int
	deleteErr    error
}

func (f *fakeBucketDeleteFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	entries, ok := f.entriesByDir[req.Directory]
	if !ok {
		return nil, filer_pb.ErrNotFound
	}
	for _, e := range entries {
		if e.Name == req.Name {
			return &filer_pb.LookupDirectoryEntryResponse{Entry: e}, nil
		}
	}
	return nil, filer_pb.ErrNotFound
}

func (f *fakeBucketDeleteFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	entries := f.entriesByDir[req.Directory]
	if inPrefix := req.Prefix; inPrefix != "" && inPrefix != "/" {
		filtered := make([]*filer_pb.Entry, 0)
		for _, e := range entries {
			if strings.HasPrefix(e.Name, inPrefix) {
				filtered = append(filtered, e)
			}
		}
		entries = filtered
	}
	if req.StartFromFileName != "" {
		filtered := make([]*filer_pb.Entry, 0)
		for _, e := range entries {
			if e.Name > req.StartFromFileName || (req.InclusiveStartFrom && e.Name == req.StartFromFileName) {
				filtered = append(filtered, e)
			}
		}
		entries = filtered
	}
	if req.Limit > 0 && int(req.Limit) < len(entries) {
		entries = entries[:req.Limit]
	}
	for _, entry := range entries {
		if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: entry}); err != nil {
			return err
		}
	}
	return nil
}

func (f *fakeBucketDeleteFiler) DeleteEntry(ctx context.Context, req *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	f.deleteReq = req
	f.deletes++
	return &filer_pb.DeleteEntryResponse{}, f.deleteErr
}

func newBucketDeleteTestServer(t *testing.T, f *fakeBucketDeleteFiler, allowDeleteBucketNotEmpty bool) *S3ApiServer {
	t.Helper()
	s3a := newFailoverTestServer(t, startFakeFiler(t, f))
	s3a.option.BucketsPath = "/buckets"
	s3a.option.AllowDeleteBucketNotEmpty = allowDeleteBucketNotEmpty
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.iam = &IdentityAccessManagement{}
	return s3a
}

func TestBucketHasUserObjects_EmptyDirectories(t *testing.T) {
	cases := []struct {
		name         string
		entriesByDir map[string][]*filer_pb.Entry
		wantHasUser  bool
	}{
		{
			name: "completely empty bucket",
			entriesByDir: map[string][]*filer_pb.Entry{
				"/buckets/b": {},
			},
			wantHasUser: false,
		},
		{
			name: "bucket with root file",
			entriesByDir: map[string][]*filer_pb.Entry{
				"/buckets/b": {
					{Name: "file.txt", IsDirectory: false},
				},
			},
			wantHasUser: true,
		},
		{
			name: "bucket with leftover empty directory from rm --recursive",
			entriesByDir: map[string][]*filer_pb.Entry{
				"/buckets/b": {
					{Name: "data", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mime: ""}},
				},
				"/buckets/b/data": {},
			},
			wantHasUser: false,
		},
		{
			name: "bucket with nested leftover empty directories",
			entriesByDir: map[string][]*filer_pb.Entry{
				"/buckets/b": {
					{Name: "data", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mime: ""}},
				},
				"/buckets/b/data": {
					{Name: "2026", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mime: ""}},
				},
				"/buckets/b/data/2026": {},
			},
			wantHasUser: false,
		},
		{
			name: "bucket with nested directory containing a file",
			entriesByDir: map[string][]*filer_pb.Entry{
				"/buckets/b": {
					{Name: "data", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mime: ""}},
				},
				"/buckets/b/data": {
					{Name: "2026", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mime: ""}},
				},
				"/buckets/b/data/2026": {
					{Name: "report.pdf", IsDirectory: false},
				},
			},
			wantHasUser: true,
		},
		{
			name: "bucket with explicit directory object (MIME set)",
			entriesByDir: map[string][]*filer_pb.Entry{
				"/buckets/b": {
					{Name: "logs", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mime: "application/x-directory"}},
				},
				"/buckets/b/logs": {},
			},
			wantHasUser: true,
		},
		{
			name: "empty *.versions folder and .uploads do not count",
			entriesByDir: map[string][]*filer_pb.Entry{
				"/buckets/b": {
					{Name: s3_constants.MultipartUploadsFolder, IsDirectory: true},
					{Name: "oldfile.txt" + s3_constants.VersionsFolder, IsDirectory: true},
				},
			},
			wantHasUser: false,
		},
		{
			name: "nested versions directory with stored versions counts",
			entriesByDir: map[string][]*filer_pb.Entry{
				"/buckets/b": {
					{Name: "logs", IsDirectory: true},
				},
				"/buckets/b/logs": {
					{Name: "foo" + s3_constants.VersionsFolder, IsDirectory: true},
				},
				"/buckets/b/logs/foo" + s3_constants.VersionsFolder: {
					{Name: "v1", IsDirectory: false},
				},
			},
			wantHasUser: true,
		},
		{
			name: "nested versions directory left empty does not count",
			entriesByDir: map[string][]*filer_pb.Entry{
				"/buckets/b": {
					{Name: "logs", IsDirectory: true},
				},
				"/buckets/b/logs": {
					{Name: "foo" + s3_constants.VersionsFolder, IsDirectory: true},
				},
				"/buckets/b/logs/foo" + s3_constants.VersionsFolder: {},
			},
			wantHasUser: false,
		},
		{
			name: "nested uploads-named directories are internal",
			entriesByDir: map[string][]*filer_pb.Entry{
				"/buckets/b": {
					{Name: "data", IsDirectory: true},
				},
				"/buckets/b/data": {
					{Name: s3_constants.MultipartUploadsFolder, IsDirectory: true},
				},
				"/buckets/b/data/" + s3_constants.MultipartUploadsFolder: {
					{Name: "part-1", IsDirectory: false},
				},
			},
			wantHasUser: false,
		},
		{
			name: "directory object with a reserved name counts",
			entriesByDir: map[string][]*filer_pb.Entry{
				"/buckets/b": {
					{Name: "data", IsDirectory: true},
				},
				"/buckets/b/data": {
					{Name: s3_constants.MultipartUploadsFolder, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mime: s3_constants.FolderMimeType}},
				},
			},
			wantHasUser: true,
		},
		{
			name: "file with a reserved name counts",
			entriesByDir: map[string][]*filer_pb.Entry{
				"/buckets/b": {
					{Name: "dir", IsDirectory: true},
				},
				"/buckets/b/dir": {
					{Name: "data" + s3_constants.VersionsFolder, IsDirectory: false},
				},
			},
			wantHasUser: true,
		},
		{
			name: "file with backslash in name",
			entriesByDir: map[string][]*filer_pb.Entry{
				"/buckets/b": {
					{Name: `a\b`, IsDirectory: false},
				},
			},
			wantHasUser: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeBucketDeleteFiler{entriesByDir: tc.entriesByDir}
			s3a := newBucketDeleteTestServer(t, f, false)

			got, err := s3a.bucketHasUserObjects(context.Background(), "b")
			require.NoError(t, err)
			assert.Equal(t, tc.wantHasUser, got)
		})
	}
}

func TestBucketHasUserObjects_DeepEmptyChain(t *testing.T) {
	entriesByDir := map[string][]*filer_pb.Entry{
		"/buckets/b": {{Name: "d0", IsDirectory: true}},
	}
	dir := "/buckets/b/d0"
	for i := 1; i < 500; i++ {
		child := fmt.Sprintf("d%d", i)
		entriesByDir[dir] = []*filer_pb.Entry{{Name: child, IsDirectory: true}}
		dir = dir + "/" + child
	}
	entriesByDir[dir] = []*filer_pb.Entry{}

	f := &fakeBucketDeleteFiler{entriesByDir: entriesByDir}
	s3a := newBucketDeleteTestServer(t, f, false)

	got, err := s3a.bucketHasUserObjects(context.Background(), "b")
	require.NoError(t, err)
	assert.False(t, got)
}

// followingFiler gets what the other filer has after it was listed a few times.
type followingFiler struct {
	fakeBucketDeleteFiler
	later  map[string][]*filer_pb.Entry
	lists  atomic.Int32
	onList func()
}

func (f *followingFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	if f.onList != nil {
		f.onList()
	}
	if f.lists.Add(1) > 3 {
		return (&fakeBucketDeleteFiler{entriesByDir: f.later}).ListEntries(req, stream)
	}
	return f.fakeBucketDeleteFiler.ListEntries(req, stream)
}

// brokenListFiler ends its first listings with an error. Those after goneAfter
// send nothing before it.
type brokenListFiler struct {
	fakeBucketDeleteFiler
	failures, goneAfter int32
	lists               atomic.Int32
}

func (f *brokenListFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	n := f.lists.Add(1)
	if n <= f.goneAfter {
		if err := f.fakeBucketDeleteFiler.ListEntries(req, stream); err != nil {
			return err
		}
	}
	if n <= f.failures {
		return status.Error(codes.Unavailable, "the connection is lost")
	}
	return nil
}

// silentLookupFiler takes lookups and never answers them.
type silentLookupFiler struct {
	fakeBucketDeleteFiler
	onLookup func()
}

func (f *silentLookupFiler) LookupDirectoryEntry(ctx context.Context, _ *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	f.onLookup()
	<-ctx.Done()
	return nil, ctx.Err()
}

// The filers of a group have their own stores, and the owner of a key is the
// first to have a change of it.
func TestBucketHasUserObjects_FilersFollowEachOther(t *testing.T) {
	const versions = "a" + s3_constants.VersionsFolder
	empty := map[string][]*filer_pb.Entry{"/buckets/b": {}}
	object := map[string][]*filer_pb.Entry{"/buckets/b": {{Name: "a"}}}
	version := map[string][]*filer_pb.Entry{"/buckets/b": {{Name: versions, IsDirectory: true}}, "/buckets/b/" + versions: {{Name: "v1"}}}
	marker := map[string][]*filer_pb.Entry{"/buckets/b": {{Name: "a", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mime: s3_constants.FolderMimeType}}}}
	directory := map[string][]*filer_pb.Entry{"/buckets/b": {{Name: "a", IsDirectory: true}}}
	for _, tc := range []struct {
		name                    string
		connected, later, owner map[string][]*filer_pb.Entry
		want                    bool
	}{
		{"just written", empty, empty, object, true},
		{"version just written", empty, empty, version, true},
		{"just deleted", object, empty, empty, false},
		{"version just deleted", version, empty, empty, false},
		{"directory object just deleted", marker, directory, directory, false},
		{"both have it", object, object, object, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			connected := startFakeFiler(t, &followingFiler{fakeBucketDeleteFiler: fakeBucketDeleteFiler{entriesByDir: tc.connected}, later: tc.later})
			owner := startFakeFiler(t, &fakeBucketDeleteFiler{entriesByDir: tc.owner})
			s3a := newFailoverTestServer(t, connected, owner)
			s3a.option.BucketsPath = "/buckets"
			s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, owner)
			s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{owner}, 1)
			require.Equal(t, connected, s3a.filerClient.GetCurrentFiler())

			got, err := s3a.bucketHasUserObjects(context.Background(), "b")
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	t.Run("another filer becomes the current one", func(t *testing.T) {
		first := &followingFiler{fakeBucketDeleteFiler: fakeBucketDeleteFiler{entriesByDir: empty}, later: empty}
		connected, owner := startFakeFiler(t, first), startFakeFiler(t, &fakeBucketDeleteFiler{entriesByDir: object})
		s3a := newFailoverTestServer(t, connected, owner)
		s3a.option.BucketsPath = "/buckets"
		first.onList = func() { s3a.filerClient.SwitchCurrentFiler(connected, owner) }
		got, err := s3a.bucketHasUserObjects(context.Background(), "b")
		require.NoError(t, err)
		require.True(t, got)
		require.Equal(t, owner, s3a.filerClient.GetCurrentFiler())
	})

	t.Run("the filer that has it was slow a moment ago", func(t *testing.T) {
		connected, owner := startFakeFiler(t, &fakeBucketDeleteFiler{entriesByDir: empty}), startFakeFiler(t, &fakeBucketDeleteFiler{entriesByDir: object})
		s3a := newFailoverTestServer(t, connected, owner)
		s3a.option.BucketsPath = "/buckets"
		s3a.markOwnerUnreachable(owner)
		got, err := s3a.bucketHasUserObjects(context.Background(), "b")
		require.NoError(t, err)
		require.True(t, got)
	})

	for name, tc := range map[string]struct {
		failures, goneAfter int32
		want                bool
	}{
		"a listing breaks off once":               {1, 1000, true},
		"every listing breaks off":                {1000, 1000, true},
		"a listing breaks off, the filer is gone": {1000, 1, true},
		"the filer is gone":                       {1000, 0, false},
	} {
		t.Run(name, func(t *testing.T) {
			broken := &brokenListFiler{fakeBucketDeleteFiler: fakeBucketDeleteFiler{entriesByDir: object}, failures: tc.failures, goneAfter: tc.goneAfter}
			s3a := newFailoverTestServer(t, startFakeFiler(t, &fakeBucketDeleteFiler{entriesByDir: empty}), startFakeFiler(t, broken))
			s3a.option.BucketsPath = "/buckets"
			got, err := s3a.bucketHasUserObjects(context.Background(), "b")
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	t.Run("the client is gone before all are asked", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		first := &followingFiler{fakeBucketDeleteFiler: fakeBucketDeleteFiler{entriesByDir: empty}, later: empty, onList: cancel}
		s3a := newFailoverTestServer(t, startFakeFiler(t, first), startFakeFiler(t, &fakeBucketDeleteFiler{entriesByDir: object}))
		s3a.option.BucketsPath = "/buckets"
		_, err := s3a.bucketHasUserObjects(ctx, "b")
		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("the owner does not answer", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		connected := startFakeFiler(t, &fakeBucketDeleteFiler{entriesByDir: object})
		owner := startFakeFiler(t, &silentLookupFiler{onLookup: cancel})
		s3a := newFailoverTestServer(t, connected, owner)
		s3a.option.BucketsPath = "/buckets"
		s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, owner)
		s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{owner}, 1)
		got, err := s3a.bucketHasUserObjects(ctx, "b")
		require.NoError(t, err)
		require.True(t, got)
	})

	t.Run("not known yet", func(t *testing.T) {
		connected := startFakeFiler(t, &fakeBucketDeleteFiler{entriesByDir: object})
		owner := startFakeFiler(t, &fakeBucketDeleteFiler{entriesByDir: empty})
		s3a := newFailoverTestServer(t, connected, owner)
		s3a.option.BucketsPath = "/buckets"
		s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, owner)
		s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{owner}, 1)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		got, err := s3a.bucketHasUserObjects(ctx, "b")
		require.NoError(t, err)
		require.True(t, got)
	})
}

func TestDeleteBucketHandler_EmptyDirectoriesAllowedWhenNotEmptyFalse(t *testing.T) {
	// A bucket that holds only an empty directory leftover from deleted objects
	// must succeed when AllowDeleteBucketNotEmpty is false.
	f := &fakeBucketDeleteFiler{
		entriesByDir: map[string][]*filer_pb.Entry{
			"/buckets": {
				{Name: "repro-bucket", IsDirectory: true},
			},
			"/buckets/repro-bucket": {
				{Name: "data", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mime: ""}},
			},
			"/buckets/repro-bucket/data": {},
		},
	}
	s3a := newBucketDeleteTestServer(t, f, false)
	s3a.bucketConfigCache.Set("repro-bucket", &BucketConfig{Name: "repro-bucket"})

	req := httptest.NewRequest(http.MethodDelete, "/repro-bucket", nil)
	req = mux.SetURLVars(req, map[string]string{"bucket": "repro-bucket"})
	rr := httptest.NewRecorder()

	s3a.DeleteBucketHandler(rr, req)

	assert.Equal(t, http.StatusNoContent, rr.Code, "deleting bucket with only empty directory must succeed: %s", rr.Body.String())
	assert.NotNil(t, f.deleteReq)
	assert.Equal(t, "/buckets", f.deleteReq.Directory)
	assert.Equal(t, "repro-bucket", f.deleteReq.Name)
	assert.True(t, f.deleteReq.IsRecursive)
	assert.True(t, f.deleteReq.IsDeleteData)
}

func TestDeleteBucketHandler_RefusesBucketWithFilesWhenNotEmptyFalse(t *testing.T) {
	f := &fakeBucketDeleteFiler{
		entriesByDir: map[string][]*filer_pb.Entry{
			"/buckets": {
				{Name: "non-empty-bucket", IsDirectory: true},
			},
			"/buckets/non-empty-bucket": {
				{Name: "data", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mime: ""}},
			},
			"/buckets/non-empty-bucket/data": {
				{Name: "hello.txt", IsDirectory: false},
			},
		},
	}
	s3a := newBucketDeleteTestServer(t, f, false)
	s3a.bucketConfigCache.Set("non-empty-bucket", &BucketConfig{Name: "non-empty-bucket"})

	req := httptest.NewRequest(http.MethodDelete, "/non-empty-bucket", nil)
	req = mux.SetURLVars(req, map[string]string{"bucket": "non-empty-bucket"})
	rr := httptest.NewRecorder()

	s3a.DeleteBucketHandler(rr, req)

	assert.Equal(t, http.StatusConflict, rr.Code)
	assert.Contains(t, rr.Body.String(), "<Code>BucketNotEmpty</Code>")
	assert.Nil(t, f.deleteReq, "delete request must not have been sent to filer")
}

func TestDeleteBucketHandler_RefusesBucketWithDirectoryObjectWhenNotEmptyFalse(t *testing.T) {
	f := &fakeBucketDeleteFiler{
		entriesByDir: map[string][]*filer_pb.Entry{
			"/buckets": {
				{Name: "dir-obj-bucket", IsDirectory: true},
			},
			"/buckets/dir-obj-bucket": {
				{Name: "photos", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mime: "application/x-directory"}},
			},
			"/buckets/dir-obj-bucket/photos": {},
		},
	}
	s3a := newBucketDeleteTestServer(t, f, false)
	s3a.bucketConfigCache.Set("dir-obj-bucket", &BucketConfig{Name: "dir-obj-bucket"})

	req := httptest.NewRequest(http.MethodDelete, "/dir-obj-bucket", nil)
	req = mux.SetURLVars(req, map[string]string{"bucket": "dir-obj-bucket"})
	rr := httptest.NewRecorder()

	s3a.DeleteBucketHandler(rr, req)

	assert.Equal(t, http.StatusConflict, rr.Code)
	assert.Contains(t, rr.Body.String(), "<Code>BucketNotEmpty</Code>")
	assert.Nil(t, f.deleteReq, "delete request must not have been sent to filer")
}

// The filer finds the object that was stored with a lock after the gateway looked.
func TestDeleteBucketHandler_RefusedByFilerForLockedObject(t *testing.T) {
	f := &fakeBucketDeleteFiler{
		entriesByDir: map[string][]*filer_pb.Entry{
			"/buckets":               {{Name: "locked-bucket", IsDirectory: true}},
			"/buckets/locked-bucket": {},
		},
		deleteErr: status.Error(codes.FailedPrecondition, "locked"),
	}
	s3a := newBucketDeleteTestServer(t, f, false)
	s3a.bucketConfigCache.Set("locked-bucket", &BucketConfig{Name: "locked-bucket"})

	req := httptest.NewRequest(http.MethodDelete, "/locked-bucket", nil)
	req = mux.SetURLVars(req, map[string]string{"bucket": "locked-bucket"})
	rr := httptest.NewRecorder()

	s3a.DeleteBucketHandler(rr, req)

	assert.Equal(t, http.StatusConflict, rr.Code)
	assert.Contains(t, rr.Body.String(), "<Code>BucketNotEmpty</Code>")
	assert.True(t, f.deleteReq.RefuseObjectLocked)
	assert.Equal(t, 1, f.deletes, "a refusal is an answer, not sent again")
}
