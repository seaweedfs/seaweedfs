package s3api

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// recursiveFakeFiler answers ListEntriesRecursive from the same tree its
// directory listings come from, in path order.
type recursiveFakeFiler struct {
	*fakeBucketDeleteFiler
	declined       bool
	never          bool
	recursiveCalls atomic.Int32
	directoryCalls atomic.Int32
	lookupCalls    atomic.Int32
	// lookups that let a remote mount answer a miss
	remoteLookups atomic.Int32
	// listings that ask for the files' chunks
	chunkListings atomic.Int32
}

func (f *recursiveFakeFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	f.directoryCalls.Add(1)
	if !req.ChunksAsEtag && !req.OmitChunks {
		f.chunkListings.Add(1)
	}
	return f.fakeBucketDeleteFiler.ListEntries(req, stream)
}

// LookupDirectoryEntry resolves the joined path, as the filer does: an empty
// name is the directory itself, and "." and ".." segments are cleaned.
func (f *recursiveFakeFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	f.lookupCalls.Add(1)
	if !req.SkipRemoteFetch {
		f.remoteLookups.Add(1)
	}
	dir, name := toDirAndName(string(util.JoinPath(req.Directory, req.Name)))
	return f.fakeBucketDeleteFiler.LookupDirectoryEntry(ctx, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
}

func (f *recursiveFakeFiler) ListEntriesRecursive(req *filer_pb.ListEntriesRecursiveRequest, stream filer_pb.SeaweedFiler_ListEntriesRecursiveServer) error {
	f.recursiveCalls.Add(1)
	if !req.ChunksAsEtag {
		f.chunkListings.Add(1)
	}
	if f.never {
		return filer_pb.RecursiveListingNeverError("not any directory")
	}
	if f.declined {
		return status.Error(codes.Unimplemented, "not this store")
	}
	type row struct {
		dir   string
		entry *filer_pb.Entry
	}
	var rows []row
	from := req.Directory + "/" + req.Prefix
	for dir, entries := range f.entriesByDir {
		for _, e := range entries {
			if p := dir + "/" + e.Name; strings.HasPrefix(p, from) && p > req.StartFrom {
				rows = append(rows, row{dir, e})
			}
		}
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].dir+"/"+rows[i].entry.Name < rows[j].dir+"/"+rows[j].entry.Name })
	for i, r := range rows {
		if i == int(req.Limit) {
			break
		}
		if err := stream.Send(&filer_pb.ListEntriesRecursiveResponse{Directory: r.dir, Entry: r.entry}); err != nil {
			return err
		}
	}
	return nil
}

func recursiveListingTree() map[string][]*filer_pb.Entry {
	keys, emptyDirs := branchedTreeKeys(12)
	keys = append(keys, "a+b", "a-b/x", "a/x", "a/y/z", "a0", "日本/x", "m/c", "m+/c", "p/q", "u/.uploads/part",
		".uploads/id/1", "d/.uploads", "z")
	emptyDirs = append(emptyDirs, "e/f", "m2")
	tree := filerTreeOf("/buckets/test", keys, emptyDirs)
	mark := func(dir, name string, change func(*filer_pb.Entry)) {
		for _, e := range tree[dir] {
			if e.Name == name {
				change(e)
				return
			}
		}
		panic(dir + "/" + name)
	}
	folder := func(e *filer_pb.Entry) { e.Attributes.Mime = s3_constants.FolderMimeType }
	mark("/buckets/test", "m", folder)
	mark("/buckets/test", "m+", folder)
	mark("/buckets/test", "m2", func(e *filer_pb.Entry) { folder(e); e.Content = []byte("body") })
	mark("/buckets/test", "p", func(e *filer_pb.Entry) { e.MarkPrefixObject() })
	mark("/buckets/test/a", "y", folder)
	return tree
}

func TestRecursiveListingMatchesTheWalk(t *testing.T) {
	filer := &recursiveFakeFiler{fakeBucketDeleteFiler: &fakeBucketDeleteFiler{entriesByDir: recursiveListingTree()}}
	s3a := newFailoverTestServer(t, startFakeFiler(t, filer))
	s3a.option.BucketsPath = "/buckets"
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("test", &BucketConfig{Name: "test"})

	type page struct {
		keys      []string
		truncated bool
		next      string
	}
	list := func(t *testing.T, fromStore bool, prefix, marker string, maxKeys uint16) page {
		t.Helper()
		if !fromStore {
			s3a.recursiveListDeclined.Store("test", time.Now().Add(time.Hour))
			defer s3a.recursiveListDeclined.Delete("test")
		}
		response, err := s3a.listFilerEntries(context.Background(), listObjectsRequest{bucket: "test", prefix: prefix, marker: marker, requestMarker: marker, maxKeys: maxKeys})
		require.NoError(t, err)
		var p page
		for _, c := range response.Contents {
			p.keys = append(p.keys, fmt.Sprintf("%s %d %s", c.Key, c.Size, c.ETag))
		}
		return page{p.keys, response.IsTruncated, response.NextMarker}
	}
	listAll := func(t *testing.T, fromStore bool, prefix string, maxKeys uint16) (keys []string, pages int) {
		marker := ""
		for ; ; pages++ {
			require.Less(t, pages, 500, "listing did not terminate")
			p := list(t, fromStore, prefix, marker, maxKeys)
			keys = append(keys, p.keys...)
			if !p.truncated {
				return keys, pages + 1
			}
			require.Greater(t, p.next, marker)
			marker = p.next
		}
	}

	prefixes := []string{"", "a", "a/", "a-", "acct-0", "acct-03/", "acct-03/Contract/", "m", "m/", "m2/", "p", "p/", "u/", "d/", "日", "zz", "/a/"}
	for _, prefix := range prefixes {
		for _, maxKeys := range []uint16{1, 2, 5, 1000} {
			t.Run(fmt.Sprintf("prefix=%q/max=%d", prefix, maxKeys), func(t *testing.T) {
				want, _ := listAll(t, false, prefix, maxKeys)
				before := filer.recursiveCalls.Load()
				got, pages := listAll(t, true, prefix, maxKeys)
				require.Equal(t, want, got)
				if prefix == "" {
					// the first page steps over the .uploads folder with a second read
					pages++
				}
				require.Equal(t, int32(pages), filer.recursiveCalls.Load()-before, "one range read per page")
			})
		}
	}

	markers := []string{"a", "a+", "a+b", "a-b", "a-b/x", "a/", "a/x", "a/y", "a/y/", "m", "m+", "m/", "m/c", "m2", "p", "p/", "日本", "acct-03/Contract/rec-03"}
	for _, prefix := range []string{"", "a", "m"} {
		for _, marker := range markers {
			for _, maxKeys := range []uint16{1, 3, 1000} {
				want := list(t, false, prefix, marker, maxKeys)
				got := list(t, true, prefix, marker, maxKeys)
				require.Equal(t, want.keys, got.keys, "prefix %q marker %q max %d", prefix, marker, maxKeys)
				if want.truncated {
					require.True(t, got.truncated, "prefix %q marker %q max %d", prefix, marker, maxKeys)
					require.Equal(t, want.next, got.next, "prefix %q marker %q max %d", prefix, marker, maxKeys)
				}
			}
		}
	}

	t.Run("a page that finishes the tree resumes from its own last key without lookups", func(t *testing.T) {
		// Iceberg file names carry many '-' and '.', each a marker candidate: the
		// pass that confirms the tree is done looked every one of them up.
		keys := []string{"ns/t1/data/00000-0-3f2a4b1c-9d8e-4f7a-8b6c-1d2e3f4a5b6c.parquet",
			"ns/t1/data/00001-1-0c9d8e7f-6a5b-4c3d-2e1f-0a9b8c7d6e5f.parquet",
			"ns/t1/metadata/snap-123-1-3f2a4b1c-9d8e-4f7a-8b6c-1d2e3f4a5b6c.avro", "ns/t1-x/a", "ns/t1.y/b", "ns/t10/c"}
		filer.entriesByDir = filerTreeOf("/buckets/test", keys, nil)
		defer func() { filer.entriesByDir = recursiveListingTree() }()
		want, _ := listAll(t, true, "", 1000)
		before := filer.lookupCalls.Load()
		got, pages := listAll(t, false, "", 1000)
		require.Equal(t, want, got)
		require.Equal(t, 1, pages)
		require.Equal(t, int32(0), filer.lookupCalls.Load()-before, "lookups on a one-page walk")
		// a client's own marker still looks its candidates up
		for _, marker := range []string{"ns/t1", "ns/t1/data/00000-0-3f2a4b1c-9d8e-4f7a-8b6c-1d2e3f4a5b6c.parquet"} {
			require.Equal(t, list(t, true, "", marker, 1000), list(t, false, "", marker, 1000), "marker %q", marker)
		}
		before = filer.lookupCalls.Load()
		list(t, false, "", "ns/t1", 1000)
		require.Greater(t, filer.lookupCalls.Load()-before, int32(0), "a client's marker is looked up")
	})

	t.Run("marker and prefix lookups never ask a remote mount", func(t *testing.T) {
		filer.declined = true
		defer func() { filer.declined = false }()
		for _, tc := range []struct{ prefix, marker string }{
			{"", "a-b/x"}, {"", "00000-0-3f2a4b1c-9d8e.parquet"}, {"a/", ""}, {"a/", "a/y/z"},
		} {
			s3a.recursiveListDeclined.Delete("test")
			lookups, remote := filer.lookupCalls.Load(), filer.remoteLookups.Load()
			list(t, true, tc.prefix, tc.marker, 1000)
			require.Greater(t, filer.lookupCalls.Load(), lookups, "prefix %q marker %q", tc.prefix, tc.marker)
			require.Equal(t, remote, filer.remoteLookups.Load(), "prefix %q marker %q", tc.prefix, tc.marker)
		}
		s3a.recursiveListDeclined.Delete("test")
	})

	t.Run("a filer that declines is asked again only after a while", func(t *testing.T) {
		filer.declined = true
		defer func() { filer.declined = false }()
		s3a.recursiveListDeclined.Delete("test")
		want, _ := listAll(t, false, "", 1000)
		before := filer.recursiveCalls.Load()
		got, _ := listAll(t, true, "", 1000)
		got2, _ := listAll(t, true, "", 1000)
		require.Equal(t, want, got)
		require.Equal(t, want, got2)
		require.Equal(t, int32(1), filer.recursiveCalls.Load()-before)
		require.Zero(t, s3a.recursiveListNotUntil.Load(), "a decline without the reason is this bucket's only")
		s3a.recursiveListDeclined.Delete("test")
	})

	t.Run("a filer whose store can list nothing recursively is asked once per retry period, whatever the bucket", func(t *testing.T) {
		filer.never = true
		defer func() { filer.never = false; s3a.recursiveListNotUntil.Store(0) }()
		s3a.recursiveListDeclined.Delete("test")
		want, _ := listAll(t, false, "", 1000)
		before := filer.recursiveCalls.Load()
		got, _ := listAll(t, true, "", 1000)
		require.Equal(t, want, got)
		require.Equal(t, int32(1), filer.recursiveCalls.Load()-before)
		// not the per-bucket memory: without it, still no second ask
		s3a.recursiveListDeclined.Delete("test")
		got2, _ := listAll(t, true, "", 1000)
		require.Equal(t, want, got2)
		require.Equal(t, int32(1), filer.recursiveCalls.Load()-before)
		// not for good: once the period is over the filer is asked again,
		// as a filer restarted on another store, or another filer, may answer
		s3a.recursiveListNotUntil.Store(time.Now().Add(-time.Second).UnixNano())
		got3, _ := listAll(t, true, "", 1000)
		require.Equal(t, want, got3)
		require.Equal(t, int32(2), filer.recursiveCalls.Load()-before)
	})

	t.Run("a deleted bucket's decline is dropped", func(t *testing.T) {
		s3a.bucketRegistry = NewBucketRegistry(s3a)
		s3a.recursiveListDeclined.Store("gone", time.Now().Add(time.Hour))
		require.NoError(t, s3a.onBucketMetadataChange("/buckets", newDir("gone"), nil))
		_, found := s3a.recursiveListDeclined.Load("gone")
		require.False(t, found)
	})

	t.Run("folder objects without children fill a page in one read", func(t *testing.T) {
		var dirs []string
		for i := 0; i < 3000; i++ {
			dirs = append(dirs, fmt.Sprintf("f%04d", i))
		}
		tree := filerTreeOf("/buckets/test", nil, dirs)
		for _, e := range tree["/buckets/test"] {
			e.Attributes.Mime = s3_constants.FolderMimeType
		}
		filer.entriesByDir = tree
		defer func() { filer.entriesByDir = recursiveListingTree() }()
		for _, marker := range []string{"", "f1500/"} {
			for _, maxKeys := range []uint16{1, 3} {
				want := list(t, false, "", marker, maxKeys)
				before := filer.recursiveCalls.Load()
				got := list(t, true, "", marker, maxKeys)
				require.Equal(t, want, got, "marker %q max %d", marker, maxKeys)
				require.Equal(t, int32(1), filer.recursiveCalls.Load()-before, "marker %q max %d", marker, maxKeys)
			}
		}
	})

	t.Run("upload parts are stepped over, not read", func(t *testing.T) {
		keys := []string{".uploads0", ".uploads1/x", ".uploads-/y", "b"}
		for i := 0; i < 3000; i++ {
			keys = append(keys, fmt.Sprintf(".uploads/big/%04d.part", i))
		}
		filer.entriesByDir = filerTreeOf("/buckets/test", keys, nil)
		defer func() { filer.entriesByDir = recursiveListingTree() }()
		for _, prefix := range []string{"", ".", ".uploads", ".uploads/", ".uploads0"} {
			for _, maxKeys := range []uint16{1, 1000} {
				want, _ := listAll(t, false, prefix, maxKeys)
				before := filer.recursiveCalls.Load()
				got, pages := listAll(t, true, prefix, maxKeys)
				require.Equal(t, want, got, "prefix %q max %d", prefix, maxKeys)
				require.LessOrEqual(t, filer.recursiveCalls.Load()-before, int32(pages+1), "prefix %q max %d: the parts took windows of their own", prefix, maxKeys)
			}
		}
	})

	t.Run("a versions folder hands the page to the walk", func(t *testing.T) {
		tree := recursiveListingTree()
		tree["/buckets/test"] = append(tree["/buckets/test"], deleteMarkedVersionsDir("zz"))
		filer.entriesByDir = tree
		defer func() { filer.entriesByDir = recursiveListingTree() }()
		want, _ := listAll(t, false, "", 1000)
		dirCalls := filer.directoryCalls.Load()
		got, _ := listAll(t, true, "", 1000)
		require.Equal(t, want, got)
		require.Greater(t, filer.directoryCalls.Load(), dirCalls, "the walk listed the page")
	})

	require.Zero(t, filer.chunkListings.Load(), "no listing needs the files' chunks")
}

func TestListingSkipsTheUploadsFolder(t *testing.T) {
	tree := filerTreeOf("/buckets/test", []string{".uploads/u1/0001_p.part", ".uploads-old/x", "a"}, nil)
	filer := &recursiveFakeFiler{fakeBucketDeleteFiler: &fakeBucketDeleteFiler{entriesByDir: tree}}
	s3a := newFailoverTestServer(t, startFakeFiler(t, filer))
	s3a.option.BucketsPath = "/buckets"
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("test", &BucketConfig{Name: "test"})

	for _, fromStore := range []bool{false, true} {
		if !fromStore {
			s3a.recursiveListDeclined.Store("test", time.Now().Add(time.Hour))
		} else {
			s3a.recursiveListDeclined.Delete("test")
		}
		for _, tc := range []struct {
			prefix, delimiter string
			want              []string
		}{
			{".uploads/u1/", "", nil},
			{".uploads/u1/", "/", nil},
			{"/.uploads/u1/0001", "", nil},
			{".uploads/", "", nil},
			{".uploads", "", []string{".uploads-old/x"}},
			{"", "", []string{".uploads-old/x", "a"}},
		} {
			response, err := s3a.listFilerEntries(context.Background(), listObjectsRequest{bucket: "test", prefix: tc.prefix, delimiter: tc.delimiter, maxKeys: 1000})
			require.NoError(t, err)
			var keys []string
			for _, c := range response.Contents {
				keys = append(keys, c.Key)
			}
			require.Equal(t, tc.want, keys, "prefix %q delimiter %q fromStore %v", tc.prefix, tc.delimiter, fromStore)
		}
	}
}

func TestRecursiveListingStaysInTheBucket(t *testing.T) {
	tree := recursiveListingTree()
	for dir, entries := range filerTreeOf("/buckets/other", nil, []string{"dir"}) {
		tree[dir] = entries
	}
	for _, e := range tree["/buckets/other"] {
		e.Attributes.Mime = s3_constants.FolderMimeType
		e.Content = []byte("body")
	}
	filer := &recursiveFakeFiler{fakeBucketDeleteFiler: &fakeBucketDeleteFiler{entriesByDir: tree}}
	s3a := newFailoverTestServer(t, startFakeFiler(t, filer))
	s3a.option.BucketsPath = "/buckets"
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("test", &BucketConfig{Name: "test"})

	for _, tc := range []struct{ prefix, marker string }{
		{"", "../other/dir"},
		{"", "/../other/dir"},
		{"", "a/../../other/dir"},
		{"../other/dir/", ""},
		{"./../other/dir/", ""},
	} {
		response, err := s3a.listFilerEntries(context.Background(), listObjectsRequest{bucket: "test", prefix: tc.prefix, marker: tc.marker, requestMarker: tc.marker, maxKeys: 1000})
		require.NoError(t, err)
		for _, c := range response.Contents {
			require.NotContains(t, c.Key, "other", "prefix %q marker %q", tc.prefix, tc.marker)
		}
	}

	// a "." marker names no directory: the bucket's own entry does not shadow its child "test"
	tree = filerTreeOf("/buckets/test", []string{"a"}, []string{"test"})
	tree["/buckets"] = filerTreeOf("/buckets", nil, []string{"test"})["/buckets"]
	for _, e := range tree["/buckets/test"] {
		if e.Name == "test" {
			e.Attributes.Mime = s3_constants.FolderMimeType
			e.Content = []byte("body")
		}
	}
	filer.entriesByDir = tree
	for _, marker := range []string{".", ".."} {
		response, err := s3a.listFilerEntries(context.Background(), listObjectsRequest{bucket: "test", marker: marker, requestMarker: marker, maxKeys: 1000})
		require.NoError(t, err)
		var keys []string
		for _, c := range response.Contents {
			keys = append(keys, c.Key)
		}
		require.Equal(t, []string{"a", "test/"}, keys, "marker %q", marker)
	}

	// backslash directories are literal filer names, in either key mode
	filer.entriesByDir = filerTreeOf("/buckets/test", []string{`a\b/1`, `a\b/2`, `f\../a`, `f\../b`, "z"}, nil)
	defer s3_constants.SetAllowBackslashInObjectKey(false)
	for _, allowBackslash := range []bool{false, true} {
		s3_constants.SetAllowBackslashInObjectKey(allowBackslash)
		for _, fromStore := range []bool{false, true} {
			if !fromStore {
				s3a.recursiveListDeclined.Store("test", time.Now().Add(time.Hour))
			} else {
				s3a.recursiveListDeclined.Delete("test")
			}
			for _, tc := range []struct {
				prefix, marker string
				want           []string
			}{
				{"", `a\b/1`, []string{`a\b/2`, `f\../a`, `f\../b`, "z"}},
				{"", `f\../a`, []string{`f\../b`, "z"}},
				{`f\../`, "", []string{`f\../a`, `f\../b`}},
			} {
				response, err := s3a.listFilerEntries(context.Background(), listObjectsRequest{bucket: "test", prefix: tc.prefix, marker: tc.marker, requestMarker: tc.marker, maxKeys: 1000})
				require.NoError(t, err)
				var keys []string
				for _, c := range response.Contents {
					keys = append(keys, c.Key)
				}
				require.Equal(t, tc.want, keys, "allow backslash %v from store %v prefix %q marker %q", allowBackslash, fromStore, tc.prefix, tc.marker)
			}
		}
	}
}
