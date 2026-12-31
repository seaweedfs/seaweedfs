package s3api

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// slowListFiler takes a moment for each listing, counts those under way, and
// keeps the folders that were read ahead.
type slowListFiler struct {
	*fakeBucketDeleteFiler
	down, failReadAhead bool

	listing, most atomic.Int32
	mu            sync.Mutex
	readAhead     []string
}

func (f *slowListFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	n := f.listing.Add(1)
	defer f.listing.Add(-1)
	for most := f.most.Load(); n > most && !f.most.CompareAndSwap(most, n); most = f.most.Load() {
	}
	time.Sleep(time.Millisecond)
	if req.ChunksAsEtag {
		f.mu.Lock()
		f.readAhead = append(f.readAhead, req.Directory)
		f.mu.Unlock()
		if f.failReadAhead {
			return errors.New("connection reset")
		}
		stream = chunksAsETagStream{stream}
	}
	if f.down {
		return status.Error(codes.Unavailable, "filer unavailable")
	}
	return f.fakeBucketDeleteFiler.ListEntries(req, stream)
}

// chunksAsETagStream sends the entries without their chunks, as the filer does.
type chunksAsETagStream struct {
	filer_pb.SeaweedFiler_ListEntriesServer
}

func (s chunksAsETagStream) Send(resp *filer_pb.ListEntriesResponse) error {
	entry := cloneProtoEntry(resp.Entry)
	filer.ChunksToETag(entry)
	return s.SeaweedFiler_ListEntriesServer.Send(&filer_pb.ListEntriesResponse{Entry: entry})
}

func (f *slowListFiler) foldersReadAhead() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.readAhead)
}

// versionedTree has keys with versions, delete markers and null versions, keys
// next to a folder of their name, and a key with more versions than are read
// ahead. The versions' data is in one, two or three chunks.
func versionedTree(bucket string) map[string][]*filer_pb.Entry {
	tree := map[string][]*filer_pb.Entry{}
	addFolder := func(dir, name string) string {
		tree[dir] = append(tree[dir], &filer_pb.Entry{Name: name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: 1}})
		return dir + "/" + name
	}
	addVersions := func(dir, key string, count int) {
		tree[dir] = append(tree[dir], versionedDir(key, fmt.Sprintf("%s-%03d", key, count-1)))
		for i := range count {
			version := versionFile(fmt.Sprintf("%s-%03d", key, i), i%5 == 4)
			if i%5 != 4 {
				version.Chunks = chunksOf(version.Name, 1+i%3)
			}
			tree[dir+"/"+key+s3_constants.VersionsFolder] = append(tree[dir+"/"+key+s3_constants.VersionsFolder], version)
		}
	}
	addNull := func(dir, key string) {
		tree[dir] = append(tree[dir], &filer_pb.Entry{Name: key, Attributes: &filer_pb.FuseAttributes{Mtime: 1}, Chunks: chunksOf(key, 2)})
	}
	addFolder(bucket, s3_constants.MultipartUploadsFolder)
	for i := range 90 {
		key := fmt.Sprintf("k%02d", i)
		switch {
		case i == 40:
			addVersions(bucket, key, 70)
		case i%9 == 3:
			addNull(bucket, key)
			addVersions(bucket, key, 2)
		case i%9 == 5:
			sub := addFolder(bucket, key)
			for j := range 40 {
				addVersions(sub, fmt.Sprintf("s%02d", j), 1+j%3)
			}
			addNull(addFolder(sub, "t"), "null")
			addVersions(bucket, key, 1)
		default:
			addVersions(bucket, key, 1+i%3)
		}
	}
	addVersions(addFolder(bucket, "k1"), "f", 1)
	for i := range 40 {
		addVersions(bucket, fmt.Sprintf("n-%02d", i), 1)
	}
	for _, entries := range tree {
		sort.Slice(entries, func(i, j int) bool { return entries[i].Name < entries[j].Name })
	}
	return tree
}

func chunksOf(data string, count int) (chunks []*filer_pb.FileChunk) {
	for i := range count {
		chunks = append(chunks, &filer_pb.FileChunk{Offset: int64(i * len(data)), Size: uint64(len(data)),
			ETag: base64.StdEncoding.EncodeToString(util.Md5(fmt.Appendf(nil, "%s %d", data, i)))})
	}
	return chunks
}

type versionsQuery struct{ prefix, delimiter, keyMarker, versionIdMarker string }

// requireSameAsSerialWalk lists with read-ahead and one folder after the other.
func requireSameAsSerialWalk(t *testing.T, s3a *S3ApiServer, bucket string, q versionsQuery, maxCollect int) {
	type page struct {
		versions []interface{}
		prefixes map[string]bool
	}
	ahead, serial := page{prefixes: map[string]bool{}}, page{prefixes: map[string]bool{}}
	require.NoError(t, s3a.findVersionsRecursively(bucket, "", &ahead.versions, map[string]bool{}, map[string]bool{}, "b",
		q.prefix, q.keyMarker, q.versionIdMarker, q.delimiter, ahead.prefixes, maxCollect))
	vc := &versionCollector{s3a: s3a, list: s3a.list, getEntry: s3a.getEntry, bucket: "b",
		prefix: q.prefix, keyMarker: q.keyMarker, versionIdMarker: q.versionIdMarker, delimiter: q.delimiter,
		maxCollect: maxCollect, allVersions: &serial.versions, processedObjects: map[string]bool{},
		seenVersionIds: map[string]bool{}, commonPrefixes: serial.prefixes}
	require.NoError(t, vc.collectVersions(bucket, ""))
	require.NotEmpty(t, len(serial.versions)+len(serial.prefixes))
	require.Equal(t, serial, ahead)
}

// Reading folders ahead of the walk returns what a walk that lists them one by
// one does.
func TestListObjectVersionsReadsFoldersAhead(t *testing.T) {
	const bucket = "/buckets/b"
	tree := versionedTree(bucket)
	most := int32(0)
	for _, q := range []versionsQuery{
		{},
		{prefix: "k0"},
		{prefix: "k05/s1"},
		{prefix: "k1/"},
		{delimiter: "/"},
		{prefix: "k05/", delimiter: "/"},
		{delimiter: "0"},
		{keyMarker: "k40", versionIdMarker: "k40-030"},
		{keyMarker: "k05/s20", versionIdMarker: "k05/s20-000"},
		{keyMarker: "n-20", versionIdMarker: "n-20-000"},
		{keyMarker: "k40.a"},
	} {
		for _, maxCollect := range []int{2, 11, 1001} {
			t.Run(fmt.Sprintf("%+v/%d", q, maxCollect), func(t *testing.T) {
				// A filer of its own: a cancelled read may reach it after the page.
				filer := &slowListFiler{fakeBucketDeleteFiler: &fakeBucketDeleteFiler{entriesByDir: tree}}
				s3a := newFailoverTestServer(t, startFakeFiler(t, filer))
				s3a.option.BucketsPath = "/buckets"
				s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
				s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningEnabled})
				requireSameAsSerialWalk(t, s3a, bucket, q, maxCollect)
				for _, dir := range filer.foldersReadAhead() {
					key := versionsFolderKey(strings.TrimPrefix(dir, bucket+"/"))
					require.True(t, strings.HasPrefix(key, q.prefix) && key >= q.keyMarker, "%s is not on the page", key)
				}
				most = max(most, filer.most.Load())
			})
		}
	}
	require.Greater(t, most, int32(1), "folders were listed one at a time")
}

// The walk's own listings fail over to another filer, the read-ahead does not:
// when a filer fails it, the walk lists the rest of the page itself.
func TestListObjectVersionsStopsReadingAheadWhenAReadFails(t *testing.T) {
	const bucket = "/buckets/b"
	filer := &slowListFiler{fakeBucketDeleteFiler: &fakeBucketDeleteFiler{entriesByDir: versionedTree(bucket)}, failReadAhead: true}
	s3a := newFailoverTestServer(t, startFakeFiler(t, filer))
	s3a.option.BucketsPath = "/buckets"
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningEnabled})

	requireSameAsSerialWalk(t, s3a, bucket, versionsQuery{}, 1001)
	failed := len(filer.foldersReadAhead())
	require.Positive(t, failed)
	require.LessOrEqual(t, failed, 2*listPrefetchWorkers)
}

// A page that another filer answered does not count for the filer it started on,
// and that one is not asked to read ahead.
func TestListObjectVersionsReadAheadLeavesAFailedFiler(t *testing.T) {
	const bucket = "/buckets/b"
	tree := versionedTree(bucket)
	for _, failures := range []int{2, 3} {
		t.Run(fmt.Sprintf("%d failures", failures), func(t *testing.T) {
			down := &slowListFiler{fakeBucketDeleteFiler: &fakeBucketDeleteFiler{entriesByDir: tree}, down: true}
			address := startFakeFiler(t, down)
			s3a := newFailoverTestServer(t, address, startFakeFiler(t, &slowListFiler{fakeBucketDeleteFiler: &fakeBucketDeleteFiler{entriesByDir: tree}}))
			s3a.option.BucketsPath = "/buckets"
			s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
			s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningEnabled})
			for range failures {
				s3a.filerClient.RecordFilerFailure(address)
			}
			require.Equal(t, address, s3a.filerClient.GetCurrentFiler())

			requireSameAsSerialWalk(t, s3a, bucket, versionsQuery{}, 1001)
			require.True(t, s3a.filerClient.ShouldSkipUnhealthyFiler(address))
			require.Empty(t, down.foldersReadAhead())
		})
	}
}

// Once the walk's listings leave the filer it reads ahead from, the read-ahead
// stops for the rest of the walk, also when they come back to that filer.
func TestListObjectVersionsReadAheadStopsWhenTheWalkLeavesItsFiler(t *testing.T) {
	s3a := newFailoverTestServer(t, "127.0.0.1:1", "127.0.0.1:2")
	pinned := s3a.getFilerAddress()
	p := newListPrefetcher(context.Background(), nil, 1000, (&ListingCursor{}).descends)
	defer p.close()
	vc := &versionCollector{s3a: s3a, prefetch: p, prefetchFiler: pinned}
	require.Same(t, p, vc.readAhead())

	other := pb.ServerAddress("127.0.0.1:2")
	if pinned == other {
		other = "127.0.0.1:1"
	}
	s3a.filerClient.SetCurrentFiler(other)
	require.Equal(t, other, s3a.getFilerAddress())
	require.Nil(t, vc.readAhead())
	s3a.filerClient.SetCurrentFiler(pinned)
	require.Equal(t, pinned, s3a.getFilerAddress())
	require.Nil(t, vc.readAhead())

	p.mu.Lock()
	defer p.mu.Unlock()
	require.True(t, p.closed)
}
