package command

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/wildcard"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

type lookupEntryFilerClient struct {
	entries map[string]*filer_pb.Entry
	// afterLookup, when set, is told each path that was looked up
	afterLookup func(path string)
}

func (c *lookupEntryFilerClient) WithFilerClient(streamingMode bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(&lookupEntrySeaweedClient{entries: c.entries, afterLookup: c.afterLookup})
}
func (c *lookupEntryFilerClient) AdjustedUrl(location *filer_pb.Location) string {
	return location.Url
}
func (c *lookupEntryFilerClient) GetDataCenter() string { return "" }

type lookupEntrySeaweedClient struct {
	filer_pb.SeaweedFilerClient
	entries     map[string]*filer_pb.Entry
	afterLookup func(path string)
}

func (c *lookupEntrySeaweedClient) LookupDirectoryEntry(ctx context.Context, in *filer_pb.LookupDirectoryEntryRequest, opts ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	entry, found := c.entries[in.Directory+"/"+in.Name]
	if c.afterLookup != nil {
		c.afterLookup(in.Directory + "/" + in.Name)
	}
	if !found {
		return nil, filer_pb.ErrNotFound
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: entry}, nil
}

func (c *lookupEntrySeaweedClient) ListEntries(_ context.Context, in *filer_pb.ListEntriesRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[filer_pb.ListEntriesResponse], error) {
	var entries []*filer_pb.Entry
	for fullPath, entry := range c.entries {
		if dir, _ := util.FullPath(fullPath).DirAndName(); dir == in.Directory {
			entries = append(entries, entry)
		}
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name < entries[j].Name })
	if in.StartFromFileName != "" {
		idx := sort.Search(len(entries), func(i int) bool { return entries[i].Name >= in.StartFromFileName })
		if !in.InclusiveStartFrom {
			for idx < len(entries) && entries[idx].Name == in.StartFromFileName {
				idx++
			}
		}
		entries = entries[idx:]
	}
	limit := in.Limit
	if limit == 0 {
		limit = filer.PaginationSize // the filer substitutes DirListingLimit for 0
	}
	if uint64(len(entries)) > uint64(limit) {
		entries = entries[:limit]
	}
	return &verifyTestStream{entries: entries}, nil
}

type recordSink struct {
	mu      sync.Mutex
	created map[string]*filer_pb.Entry
	deleted []string
	folder  string // a key with a folder in the way
}

func (s *recordSink) GetName() string { return "record" }
func (s *recordSink) Initialize(configuration util.Configuration, prefix string) error {
	return nil
}
func (s *recordSink) DeleteEntry(key string, isDirectory, deleteIncludeChunks bool, signatures []int32) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deleted = append(s.deleted, key)
	return nil
}
func (s *recordSink) CreateEntry(key string, entry *filer_pb.Entry, signatures []int32) error {
	if sseType, _ := s3_sse.DetectSSEType(entry); sseType == filer_pb.SSEType_SSE_C {
		return s3_sse.ErrSSECNotDecryptable
	}
	if key == s.folder {
		return filer_pb.ErrExistingIsDirectory
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.created[key] = entry
	return nil
}
func (s *recordSink) UpdateEntry(key string, oldEntry *filer_pb.Entry, newParentPath string, newEntry *filer_pb.Entry, deleteIncludeChunks bool, signatures []int32) (bool, error) {
	return true, nil
}
func (s *recordSink) GetSinkToDirectory() string            { return "/" }
func (s *recordSink) GetDestinationIdentity() string        { return "record" }
func (s *recordSink) SetSourceFiler(fs *source.FilerSource) {}
func (s *recordSink) IsIncremental() bool                   { return false }

// newFlattener backs up a source that holds entries, and the versioned bucket b
// unless they have another.
func newFlattener(entries map[string]*filer_pb.Entry) (*s3VersionFlattener, *recordSink) {
	if entries == nil {
		entries = map[string]*filer_pb.Entry{}
	}
	if _, found := entries["/buckets/b"]; !found {
		entries["/buckets/b"] = flattenedBucket("b", s3_constants.ExtVersioningKey, s3_constants.VersioningEnabled)
	}
	rs := &recordSink{created: make(map[string]*filer_pb.Entry)}
	f := &s3VersionFlattener{
		filerSource:   &lookupEntryFilerClient{entries: entries},
		dataSink:      rs,
		bucketsPath:   "/buckets",
		sourcePath:    "/buckets",
		targetPath:    "/",
		doDeleteFiles: true,
	}
	return f, rs
}

func flattenedBucket(name, key, value string) *filer_pb.Entry {
	return &filer_pb.Entry{Name: name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Crtime: 5}, Extended: map[string][]byte{key: []byte(value)}}
}

func pointerTo(versionId string) map[string][]byte {
	return map[string][]byte{
		s3_constants.ExtLatestVersionIdKey:       []byte(versionId),
		s3_constants.ExtLatestVersionFileNameKey: []byte("v_" + versionId),
	}
}

func stampedAs(versionId string) map[string][]byte {
	return map[string][]byte{s3_constants.ExtVersionIdKey: []byte(versionId)}
}

func event(dir, parent string, oldEntry, newEntry *filer_pb.Entry) *filer_pb.SubscribeMetadataResponse {
	return &filer_pb.SubscribeMetadataResponse{
		Directory: dir,
		TsNs:      int64(10 * time.Second),
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      oldEntry,
			NewEntry:      newEntry,
			NewParentPath: parent,
		},
	}
}

func TestFlattenDropsVersionFileEvents(t *testing.T) {
	f, rs := newFlattener(map[string]*filer_pb.Entry{})
	v := &filer_pb.Entry{Name: "v_abc", Extended: stampedAs("abc"), Chunks: []*filer_pb.FileChunk{{FileId: "1,01"}}}

	for _, resp := range []*filer_pb.SubscribeMetadataResponse{
		event("/buckets/b/k.versions", "", nil, v),
		event("/buckets/b/k.versions", "", v, nil),
		event("/buckets/b/k.versions", "/buckets/b/k.versions", v, v),
	} {
		handled, err := f.process(resp)
		require.NoError(t, err)
		require.True(t, handled, "version file events should be consumed")
	}
	require.Empty(t, rs.created)
	require.Empty(t, rs.deleted)
}

func TestFlattenPassesThroughNormalEvents(t *testing.T) {
	f, rs := newFlattener(nil)

	handled, err := f.process(event("/buckets/b", "/buckets/b", nil, &filer_pb.Entry{Name: "k"}))
	require.NoError(t, err)
	require.False(t, handled)

	// a regular file literally named v_foo outside a .versions dir is not a
	// version file
	handled, err = f.process(event("/buckets/b", "/buckets/b", nil, &filer_pb.Entry{Name: "v_notes"}))
	require.NoError(t, err)
	require.False(t, handled)

	// a plain file whose name ends with .versions is not a versions directory
	handled, err = f.process(event("/buckets/b", "/buckets/b", nil, &filer_pb.Entry{Name: "x.versions"}))
	require.NoError(t, err)
	require.False(t, handled)
	require.Empty(t, rs.created)
}

func TestFlattenUploadsLatestVersion(t *testing.T) {
	version := &filer_pb.Entry{
		Name:       "v_2",
		Extended:   stampedAs("2"),
		Attributes: &filer_pb.FuseAttributes{Mtime: 7},
		Chunks:     []*filer_pb.FileChunk{{FileId: "1,02"}},
	}
	f, rs := newFlattener(map[string]*filer_pb.Entry{"/buckets/b/k.versions/v_2": version})

	dir := &filer_pb.Entry{
		Name:        "k.versions",
		IsDirectory: true,
		Extended:    pointerTo("2"),
	}
	handled, err := f.process(event("/buckets/b", "/buckets/b", nil, dir))
	require.NoError(t, err)
	require.True(t, handled)
	require.Same(t, version, rs.created["/b/k"])
	require.Empty(t, rs.deleted)
}

// A pointer that names no file of its folder is as none for a read: the null object
// or the newest version counts, whichever is newer.
func TestFlattenPointerToNoFileOfTheFolder(t *testing.T) {
	const name = "../../b2/k.versions/v_2"
	elsewhere := &filer_pb.Entry{Name: "v_2", Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte("2")}}
	version := &filer_pb.Entry{Name: "v_1", Attributes: &filer_pb.FuseAttributes{Mtime: 20}, Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte("1")}}
	older := &filer_pb.Entry{Name: "k", Attributes: &filer_pb.FuseAttributes{Mtime: 10}}
	newer := &filer_pb.Entry{Name: "k", Attributes: &filer_pb.FuseAttributes{Mtime: 30}}
	folder := &filer_pb.Entry{Name: "k", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: 30}}
	dir := &filer_pb.Entry{
		Name:        "k.versions",
		IsDirectory: true,
		Extended: map[string][]byte{
			s3_constants.ExtLatestVersionFileNameKey:    []byte(name),
			s3_constants.ExtLatestVersionIsDeleteMarker: []byte("true"),
		},
	}
	for _, tc := range []struct {
		name          string
		null, version *filer_pb.Entry
		want          *filer_pb.Entry
	}{
		{"null object", older, nil, older},
		{"version", nil, version, version},
		{"older null object", older, version, version},
		{"newer null object", newer, version, newer},
		{"folder", folder, version, version},
		{"only a folder", folder, nil, nil},
		{"nothing", nil, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entries := map[string]*filer_pb.Entry{"/buckets/b/k.versions/" + name: elsewhere}
			if tc.null != nil {
				entries["/buckets/b/k"] = tc.null
			}
			if tc.version != nil {
				entries["/buckets/b/k.versions/v_1"] = tc.version
			}
			f, rs := newFlattener(entries)
			handled, err := f.process(event("/buckets/b", "/buckets/b", dir, dir))
			require.NoError(t, err)
			require.True(t, handled)
			if tc.want == nil {
				require.Empty(t, rs.created)
				require.Equal(t, []string{"/b/k"}, rs.deleted)
				return
			}
			require.Same(t, tc.want, rs.created["/b/k"])
			require.Empty(t, rs.deleted)
		})
	}
}

func TestFlattenDeletesOnLatestDeleteMarker(t *testing.T) {
	f, rs := newFlattener(nil)
	dir := &filer_pb.Entry{Name: "k.versions", IsDirectory: true, Extended: pointerTo("1")}
	dir.Extended[s3_constants.ExtLatestVersionIsDeleteMarker] = []byte("true")
	handled, err := f.process(event("/buckets/b", "/buckets/b", dir, dir))
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, []string{"/b/k"}, rs.deleted)
	require.Empty(t, rs.created)
}

func TestFlattenDeleteHonorsDoDeleteFiles(t *testing.T) {
	f, rs := newFlattener(nil)
	f.doDeleteFiles = false
	dir := &filer_pb.Entry{Name: "k.versions", IsDirectory: true, Extended: pointerTo("1")}
	dir.Extended[s3_constants.ExtLatestVersionIsDeleteMarker] = []byte("true")
	handled, err := f.process(event("/buckets/b", "/buckets/b", dir, dir))
	require.NoError(t, err)
	require.True(t, handled)
	require.Empty(t, rs.deleted)
}

func TestFlattenDeleteOnClearedPointerAndRemovedDir(t *testing.T) {
	f, rs := newFlattener(nil)
	withPointer := &filer_pb.Entry{
		Name:        "k.versions",
		IsDirectory: true,
		Extended:    pointerTo("1"),
	}
	cleared := &filer_pb.Entry{Name: "k.versions", IsDirectory: true, Extended: map[string][]byte{}}

	handled, err := f.process(event("/buckets/b", "/buckets/b", withPointer, cleared))
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, []string{"/b/k"}, rs.deleted)

	rs.deleted = nil
	handled, err = f.process(event("/buckets/b", "", cleared, nil))
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, []string{"/b/k"}, rs.deleted)
}

func TestFlattenFreshVersionsDirIsSkipped(t *testing.T) {
	f, rs := newFlattener(nil)
	// a .versions dir create carries no pointer yet — the update that sets it
	// follows in the same write
	dir := &filer_pb.Entry{Name: "k.versions", IsDirectory: true}
	handled, err := f.process(event("/buckets/b", "/buckets/b", nil, dir))
	require.NoError(t, err)
	require.True(t, handled)
	require.Empty(t, rs.deleted)
	require.Empty(t, rs.created)
}

func TestFlattenNullVersionIsLatest(t *testing.T) {
	nullObject := &filer_pb.Entry{
		Name:       "k",
		Attributes: &filer_pb.FuseAttributes{Mtime: 9},
		Chunks:     []*filer_pb.FileChunk{{FileId: "1,09"}},
	}
	f, rs := newFlattener(map[string]*filer_pb.Entry{"/buckets/b/k": nullObject})
	dir := &filer_pb.Entry{
		Name:        "k.versions",
		IsDirectory: true,
		Extended:    map[string][]byte{s3_constants.ExtNullVersionIsLatestKey: []byte("true")},
	}
	handled, err := f.process(event("/buckets/b", "/buckets/b", nil, dir))
	require.NoError(t, err)
	require.True(t, handled)
	require.Same(t, nullObject, rs.created["/b/k"])
}

func TestFlattenNullVersionDeletedRescansNewestVersion(t *testing.T) {
	// deleting ?versionId=null removes the regular object without touching the
	// null-is-latest pointer: the flattened key must fall back to the newest
	// remaining version, the same rescan the S3 read path does
	older := &filer_pb.Entry{Name: "v_00000000000000010000000000000000", Chunks: []*filer_pb.FileChunk{{FileId: "1,01"}}}
	newer := &filer_pb.Entry{Name: "v_00000000000000020000000000000000", Chunks: []*filer_pb.FileChunk{{FileId: "1,02"}}}
	f, rs := newFlattener(map[string]*filer_pb.Entry{
		"/buckets/b/k.versions/" + older.Name: older,
		"/buckets/b/k.versions/" + newer.Name: newer,
	})
	dir := &filer_pb.Entry{
		Name:        "k.versions",
		IsDirectory: true,
		Extended:    map[string][]byte{s3_constants.ExtNullVersionIsLatestKey: []byte("true")},
	}
	handled, err := f.process(event("/buckets/b", "/buckets/b", nil, dir))
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, newer.Chunks[0].FileId, rs.created["/b/k"].GetChunks()[0].FileId)
	require.Empty(t, rs.deleted)
}

// A DELETE in a suspended bucket replaces the null version with a null delete
// marker, which is the latest version although older versions have an id.
func TestLatestVersionFileNameComparesTheNullMarkerByTime(t *testing.T) {
	const older, newer = "v_00000000000000010000000000000000", "v_00000000000000020000000000000000"
	for _, tc := range []struct {
		name       string
		markerTime int64
		versions   []string
		want       string
	}{
		{"newer marker", 30, []string{older, newer}, "v_null"},
		{"older marker", 10, []string{older, newer}, newer},
		{"only the marker", 10, nil, "v_null"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entries := map[string]*filer_pb.Entry{"/buckets/b/k.versions/v_null": {
				Name:       "v_null",
				Attributes: &filer_pb.FuseAttributes{Mtime: tc.markerTime},
				Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null"), s3_constants.ExtDeleteMarkerKey: []byte("true")},
			}}
			for _, name := range tc.versions {
				entries["/buckets/b/k.versions/"+name] = &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{Mtime: 20}}
			}
			got, err := latestVersionFileName(context.Background(), &stubFilerClient{entries: entries}, "/buckets/b/k.versions")
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestFlattenNullVersionDeletedNewestIsDeleteMarker(t *testing.T) {
	marker := &filer_pb.Entry{
		Name:     "v_00000000000000020000000000000000",
		Extended: map[string][]byte{s3_constants.ExtDeleteMarkerKey: []byte("true")},
	}
	older := &filer_pb.Entry{Name: "v_00000000000000010000000000000000", Chunks: []*filer_pb.FileChunk{{FileId: "1,01"}}}
	f, rs := newFlattener(map[string]*filer_pb.Entry{
		"/buckets/b/k.versions/" + older.Name:  older,
		"/buckets/b/k.versions/" + marker.Name: marker,
	})
	dir := &filer_pb.Entry{
		Name:        "k.versions",
		IsDirectory: true,
		Extended:    map[string][]byte{s3_constants.ExtNullVersionIsLatestKey: []byte("true")},
	}
	handled, err := f.process(event("/buckets/b", "/buckets/b", nil, dir))
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, []string{"/b/k"}, rs.deleted)
	require.Empty(t, rs.created)
}

func TestFlattenNullVersionDeletedNoVersionsLeftDeletes(t *testing.T) {
	f, rs := newFlattener(map[string]*filer_pb.Entry{})
	dir := &filer_pb.Entry{
		Name:        "k.versions",
		IsDirectory: true,
		Extended:    map[string][]byte{s3_constants.ExtNullVersionIsLatestKey: []byte("true")},
	}
	handled, err := f.process(event("/buckets/b", "/buckets/b", nil, dir))
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, []string{"/b/k"}, rs.deleted)
}

func TestFlattenNullVersionDeletedScansPastOnePage(t *testing.T) {
	// old-format version names sort oldest-first and the filer caps one
	// listing at DirListingLimit, so with a long history the newest version
	// sits beyond the first page — the rescan must read every page
	entries := map[string]*filer_pb.Entry{}
	var newest *filer_pb.Entry
	for i := 1; i <= filer.PaginationSize+1; i++ {
		v := &filer_pb.Entry{
			Name:   fmt.Sprintf("v_17979cfe362a0190%016x", i),
			Chunks: []*filer_pb.FileChunk{{FileId: fmt.Sprintf("1,%02x", i)}},
		}
		entries["/buckets/b/k.versions/"+v.Name] = v
		newest = v
	}
	f, rs := newFlattener(entries)
	dir := &filer_pb.Entry{
		Name:        "k.versions",
		IsDirectory: true,
		Extended:    map[string][]byte{s3_constants.ExtNullVersionIsLatestKey: []byte("true")},
	}
	handled, err := f.process(event("/buckets/b", "/buckets/b", nil, dir))
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, newest.Name, rs.created["/b/k"].GetName())
}

func TestFlattenVersionFileEventRefreshesCurrentVersion(t *testing.T) {
	// a tag-only update touches the version file, not the pointer: re-resolving
	// the pointer must still upload the current version to the flat key
	version := &filer_pb.Entry{Name: "v_2", Extended: stampedAs("2"), Chunks: []*filer_pb.FileChunk{{FileId: "1,02"}}}
	dir := &filer_pb.Entry{
		Name:        "k.versions",
		IsDirectory: true,
		Extended:    pointerTo("2"),
	}
	f, rs := newFlattener(map[string]*filer_pb.Entry{
		"/buckets/b/k.versions":     dir,
		"/buckets/b/k.versions/v_2": version,
	})

	tagUpdate := &filer_pb.Entry{Name: "v_2", Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte("2"), "X-Amz-Tagging-env": []byte("prod")}}
	handled, err := f.process(event("/buckets/b/k.versions", "/buckets/b/k.versions", tagUpdate, tagUpdate))
	require.NoError(t, err)
	require.True(t, handled)
	require.Same(t, version, rs.created["/b/k"])
}

// A version stored before versions were stamped with their id has it in its name only.
func TestFlattenVersionFileWithoutStamp(t *testing.T) {
	const id = "00000000000000010000000000000000"
	version := &filer_pb.Entry{Name: "v_" + id}
	f, rs := newFlattener(map[string]*filer_pb.Entry{
		"/buckets/b/k.versions":         {Name: "k.versions", IsDirectory: true, Extended: pointerTo(id)},
		"/buckets/b/k.versions/v_" + id: version,
	})
	handled, err := f.process(event("/buckets/b/k.versions", "/buckets/b/k.versions", version, version))
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, id, string(rs.created["/b/k"].Extended[s3_constants.ExtVersionIdKey]), "the sink tells a copy by its id")
	require.Empty(t, version.Extended)
	handled, err = f.seed("/buckets/b/k.versions", version)
	require.NoError(t, err)
	require.True(t, handled)
}

func TestFlattenExcludedObjectNameIsNotCopiedOrDeleted(t *testing.T) {
	f, rs := newFlattener(nil)
	f.excludeFileNames = wildcard.CompileWildcardMatchers("*.tmp")

	dir := &filer_pb.Entry{Name: "notes.tmp.versions", IsDirectory: true, Extended: pointerTo("1")}
	dir.Extended[s3_constants.ExtLatestVersionIsDeleteMarker] = []byte("true")
	handled, err := f.process(event("/buckets/b", "/buckets/b", dir, dir))
	require.NoError(t, err)
	require.True(t, handled)
	require.Empty(t, rs.deleted, "delete on the excluded flat key must be skipped")

	handled, err = f.process(event("/buckets/b", "", dir, nil))
	require.NoError(t, err)
	require.True(t, handled)
	require.Empty(t, rs.deleted)
}

func TestFlattenRegularPathFollowsVersionsPointer(t *testing.T) {
	// deleting the null object must not remove the flattened key while the
	// .versions pointer names a live version
	version := &filer_pb.Entry{Name: "v_2", Extended: stampedAs("2"), Chunks: []*filer_pb.FileChunk{{FileId: "1,02"}}}
	dir := &filer_pb.Entry{
		Name:        "k.versions",
		IsDirectory: true,
		Extended:    pointerTo("2"),
	}
	f, rs := newFlattener(map[string]*filer_pb.Entry{
		"/buckets/b/k.versions":     dir,
		"/buckets/b/k.versions/v_2": version,
	})

	handled, err := f.process(event("/buckets/b", "", &filer_pb.Entry{Name: "k"}, nil))
	require.NoError(t, err)
	require.True(t, handled)
	require.Same(t, version, rs.created["/b/k"])
	require.Empty(t, rs.deleted)
}

func TestFlattenRenameLeavesDeleteForGenericPath(t *testing.T) {
	// rename a -> b where only b carries a .versions directory: the flattener
	// refreshes b through the pointer but the old flattened key held the moved
	// file, so the event must reach the generic path as a lone delete of a
	version := &filer_pb.Entry{Name: "v_9", Extended: stampedAs("9"), Chunks: []*filer_pb.FileChunk{{FileId: "1,09"}}}
	dir := &filer_pb.Entry{
		Name:        "b.versions",
		IsDirectory: true,
		Extended:    pointerTo("9"),
	}
	f, rs := newFlattener(map[string]*filer_pb.Entry{
		"/buckets/b/b.versions":     dir,
		"/buckets/b/b.versions/v_9": version,
	})

	resp := event("/buckets/b", "/buckets/b", &filer_pb.Entry{Name: "a"}, &filer_pb.Entry{Name: "b"})
	handled, err := f.process(resp)
	require.NoError(t, err)
	require.False(t, handled, "old side has no .versions sibling — generic path must delete a")
	require.NotNil(t, resp.EventNotification.OldEntry)
	require.Nil(t, resp.EventNotification.NewEntry)
	require.Same(t, version, rs.created["/b/b"])
}

func TestFlattenRenameLeavesCreateForGenericPath(t *testing.T) {
	// rename a -> b where only a carries a .versions directory: the pointer
	// still decides flattened a, so the generic path must see a lone create
	// of b and never delete the flattened old key
	version := &filer_pb.Entry{Name: "v_2", Extended: stampedAs("2"), Chunks: []*filer_pb.FileChunk{{FileId: "1,02"}}}
	dir := &filer_pb.Entry{
		Name:        "a.versions",
		IsDirectory: true,
		Extended:    pointerTo("2"),
	}
	f, rs := newFlattener(map[string]*filer_pb.Entry{
		"/buckets/b/a.versions":     dir,
		"/buckets/b/a.versions/v_2": version,
	})

	resp := event("/buckets/b", "/buckets/b", &filer_pb.Entry{Name: "a"}, &filer_pb.Entry{Name: "b"})
	handled, err := f.process(resp)
	require.NoError(t, err)
	require.False(t, handled)
	require.Nil(t, resp.EventNotification.OldEntry)
	require.NotNil(t, resp.EventNotification.NewEntry)
	require.Same(t, version, rs.created["/b/a"])
	require.Empty(t, rs.deleted)
}

// An SSE-C version that cannot be copied is skipped alone: the rename's new
// key is still left for the generic path.
func TestFlattenRenameSkipsOnlyTheSSECVersion(t *testing.T) {
	f, rs := newFlattener(map[string]*filer_pb.Entry{
		"/buckets/b/a.versions": {
			Name:        "a.versions",
			IsDirectory: true,
			Extended:    pointerTo("2"),
		},
		"/buckets/b/a.versions/v_2": {Name: "v_2", Content: []byte("ciphertext"),
			Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte("2"), s3_constants.SeaweedFSSSEIV: []byte("0123456789abcdef")}},
	})

	resp := event("/buckets/b", "/buckets/b", &filer_pb.Entry{Name: "a"}, &filer_pb.Entry{Name: "b"})
	handled, err := f.process(resp)
	require.NoError(t, err)
	require.False(t, handled)
	require.Nil(t, resp.EventNotification.OldEntry)
	require.NotNil(t, resp.EventNotification.NewEntry)
	require.Empty(t, rs.created)
}

// A folder in the way of the old key does not keep the new one from its copy, once
// no earlier event can remove it.
func TestFlattenRenameSkipsOnlyTheKeyInTheWay(t *testing.T) {
	for _, settled := range []bool{false, true} {
		f, rs := newFlattener(map[string]*filer_pb.Entry{
			"/buckets/b/a.versions":     {Name: "a.versions", IsDirectory: true, Extended: pointerTo("2")},
			"/buckets/b/a.versions/v_2": {Name: "v_2", Extended: stampedAs("2"), Chunks: []*filer_pb.FileChunk{{FileId: "1,02"}}},
		})
		rs.folder = "/b/a"
		f.isSettled = func(int64) bool { return settled }

		resp := event("/buckets/b", "/buckets/b", &filer_pb.Entry{Name: "a"}, &filer_pb.Entry{Name: "b"})
		handled, err := f.process(resp)
		if !settled {
			require.ErrorIs(t, err, filer_pb.ErrExistingIsDirectory)
			continue
		}
		require.NoError(t, err)
		require.False(t, handled)
		require.Nil(t, resp.EventNotification.OldEntry)
		require.NotNil(t, resp.EventNotification.NewEntry)
	}
}

// A renamed .versions folder whose latest version is SSE-C keeps the old key,
// as a rename does when its new name cannot be written.
func TestFlattenVersionsRenameKeepsOldKeyForSSEC(t *testing.T) {
	f, rs := newFlattener(map[string]*filer_pb.Entry{
		"/buckets/b/c.versions/v_2": {Name: "v_2", Content: []byte("ciphertext"),
			Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte("2"), s3_constants.SeaweedFSSSEIV: []byte("0123456789abcdef")}},
	})
	pointer := pointerTo("2")
	resp := event("/buckets/b", "/buckets/b",
		&filer_pb.Entry{Name: "a.versions", IsDirectory: true, Extended: pointer},
		&filer_pb.Entry{Name: "c.versions", IsDirectory: true, Extended: pointer})
	handled, err := f.process(resp)
	require.NoError(t, err)
	require.True(t, handled)
	require.Empty(t, rs.created)
	require.Empty(t, rs.deleted)
}

// A rename onto a key whose latest version is SSE-C keeps the old key.
func TestFlattenRenameKeepsOldKeyWhenNewIsSSEC(t *testing.T) {
	f, rs := newFlattener(map[string]*filer_pb.Entry{
		"/buckets/b/b.versions": {
			Name:        "b.versions",
			IsDirectory: true,
			Extended:    pointerTo("2"),
		},
		"/buckets/b/b.versions/v_2": {Name: "v_2", Content: []byte("ciphertext"),
			Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte("2"), s3_constants.SeaweedFSSSEIV: []byte("0123456789abcdef")}},
	})

	resp := event("/buckets/b", "/buckets/b", &filer_pb.Entry{Name: "a"}, &filer_pb.Entry{Name: "b"})
	handled, err := f.process(resp)
	require.NoError(t, err)
	require.True(t, handled)
	require.Empty(t, rs.created)
	require.Empty(t, rs.deleted)
}

func TestFlattenRenameBothSidesVersioned(t *testing.T) {
	versionA := &filer_pb.Entry{Name: "v_2", Extended: stampedAs("2"), Chunks: []*filer_pb.FileChunk{{FileId: "1,02"}}}
	versionB := &filer_pb.Entry{Name: "v_9", Extended: stampedAs("9"), Chunks: []*filer_pb.FileChunk{{FileId: "1,09"}}}
	f, rs := newFlattener(map[string]*filer_pb.Entry{
		"/buckets/b/a.versions": {
			Name:        "a.versions",
			IsDirectory: true,
			Extended:    pointerTo("2"),
		},
		"/buckets/b/a.versions/v_2": versionA,
		"/buckets/b/b.versions": {
			Name:        "b.versions",
			IsDirectory: true,
			Extended:    pointerTo("9"),
		},
		"/buckets/b/b.versions/v_9": versionB,
	})

	resp := event("/buckets/b", "/buckets/b", &filer_pb.Entry{Name: "a"}, &filer_pb.Entry{Name: "b"})
	handled, err := f.process(resp)
	require.NoError(t, err)
	require.True(t, handled)
	require.NotNil(t, resp.EventNotification.OldEntry)
	require.NotNil(t, resp.EventNotification.NewEntry)
	require.Same(t, versionA, rs.created["/b/a"])
	require.Same(t, versionB, rs.created["/b/b"])
}

func TestFlattenDeleteMarkerVersionEntry(t *testing.T) {
	marker := &filer_pb.Entry{
		Name:     "v_3",
		Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte("3"), s3_constants.ExtDeleteMarkerKey: []byte("true")},
	}
	f, rs := newFlattener(map[string]*filer_pb.Entry{"/buckets/b/k.versions/v_3": marker})
	dir := &filer_pb.Entry{
		Name:        "k.versions",
		IsDirectory: true,
		Extended:    pointerTo("3"),
	}
	handled, err := f.process(event("/buckets/b", "/buckets/b", nil, dir))
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, []string{"/b/k"}, rs.deleted)
}

// Without the suffix these names stand for the folder itself or its parent.
func TestFlattenFolderThatNamesNoKey(t *testing.T) {
	for _, name := range []string{".versions", "..versions", "...versions"} {
		f, rs := newFlattener(nil)
		dir := &filer_pb.Entry{Name: name, IsDirectory: true}
		for _, resp := range []*filer_pb.SubscribeMetadataResponse{
			event("/buckets/b", "/buckets/b", nil, dir),
			event("/buckets/b", "/buckets/b", dir, dir),
			event("/buckets/b", "", dir, nil),
		} {
			handled, err := f.process(resp)
			require.NoError(t, err)
			require.True(t, handled)
		}
		require.Empty(t, rs.created, name)
		require.Empty(t, rs.deleted, name)
	}
}

// The object at the regular path is current when the folder names no version.
func TestFlattenFolderWithoutVersionsKeepsTheObject(t *testing.T) {
	object := &filer_pb.Entry{Name: "k"}
	dir := &filer_pb.Entry{Name: "k.versions", IsDirectory: true}
	for _, resp := range []*filer_pb.SubscribeMetadataResponse{
		event("/buckets/b", "/buckets/b", dir, dir),
		event("/buckets/b", "", dir, nil),
	} {
		f, rs := newFlattener(map[string]*filer_pb.Entry{"/buckets/b/k": object})
		handled, err := f.process(resp)
		require.NoError(t, err)
		require.True(t, handled)
		require.Same(t, object, rs.created["/b/k"])
		require.Empty(t, rs.deleted)
	}
}

// The event of a removed folder comes before its removal. What happens to the
// object at the regular path shows only once the folder is gone.
func TestFlattenRemovedFolderStillThere(t *testing.T) {
	for _, withParent := range []bool{false, true} {
		object := &filer_pb.Entry{Name: "k"}
		dir := &filer_pb.Entry{Name: "k.versions", IsDirectory: true, CommitTsNs: 7}
		entries := map[string]*filer_pb.Entry{"/buckets/b/d/k": object, "/buckets/b/d/k.versions": dir}
		f, rs := newFlattener(entries)
		f.filerSource.(*lookupEntryFilerClient).afterLookup = func(path string) {
			if path == "/buckets/b/d/k.versions" {
				delete(entries, path)
				if withParent {
					delete(entries, "/buckets/b/d/k")
				}
			}
		}
		handled, err := f.process(event("/buckets/b/d", "", dir, nil))
		require.NoError(t, err)
		require.True(t, handled)
		if withParent {
			require.Equal(t, []string{"/b/d/k"}, rs.deleted)
			require.Empty(t, rs.created)
		} else {
			require.Same(t, object, rs.created["/b/d/k"])
			require.Empty(t, rs.deleted)
		}
	}
}

// ".versions" at the end of a name means something only in a bucket with versions.
func TestFlattenOnlyInBucketsWithVersions(t *testing.T) {
	unversioned := flattenedBucket("b", "other", "")
	recreated := flattenedBucket("b", "other", "")
	recreated.Attributes.Crtime = 20
	for _, tc := range []struct {
		name    string
		parent  string
		bucket  *filer_pb.Entry
		flatten bool
	}{
		{"no versions", "/buckets/b", unversioned, false},
		{"no versions, nested", "/buckets/b/d", unversioned, false},
		{"a bucket", "/buckets", unversioned, false},
		{"not in a bucket", "/other/b", unversioned, false},
		{"suspended", "/buckets/b", flattenedBucket("b", s3_constants.ExtVersioningKey, s3_constants.VersioningSuspended), true},
		{"object lock", "/buckets/b", flattenedBucket("b", s3_constants.ExtObjectLockEnabledKey, s3_constants.ObjectLockEnabled), true},
		{"bucket made again since", "/buckets/b", recreated, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := &filer_pb.Entry{Name: "k.versions", IsDirectory: true, Extended: pointerTo("1")}
			dir.Extended[s3_constants.ExtLatestVersionIsDeleteMarker] = []byte("true")
			f, rs := newFlattener(map[string]*filer_pb.Entry{"/buckets/b": tc.bucket})
			f.sourcePath = "/"
			for _, resp := range []*filer_pb.SubscribeMetadataResponse{
				event(tc.parent, tc.parent, dir, dir),
				event(tc.parent, "", dir, nil),
			} {
				rs.deleted = nil
				handled, err := f.process(resp)
				require.NoError(t, err)
				require.Equal(t, tc.flatten, handled)
				require.Equal(t, tc.flatten, len(rs.deleted) == 1)
			}
		})
	}

	// The creation time of a bucket has whole seconds. An object that is stored in
	// the same second belongs to the new bucket, versions do not.
	recreated.Attributes.Crtime = 10
	object := &filer_pb.Entry{Name: "k.versions", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mime: s3_constants.FolderMimeType}}
	versions := &filer_pb.Entry{Name: "k.versions", IsDirectory: true, Extended: pointerTo("1")}
	cleared := &filer_pb.Entry{Name: "k.versions", IsDirectory: true}
	for _, tc := range []struct {
		name               string
		oldEntry, newEntry *filer_pb.Entry
		flatten            bool
	}{
		{"object stored", nil, object, false},
		{"object deleted", object, nil, false},
		{"last version deleted", versions, cleared, true},
		{"versions deleted", versions, nil, true},
	} {
		t.Run("same second, "+tc.name, func(t *testing.T) {
			f, rs := newFlattener(map[string]*filer_pb.Entry{"/buckets/b": recreated})
			handled, err := f.process(event("/buckets/b", "", tc.oldEntry, tc.newEntry))
			require.NoError(t, err)
			require.Equal(t, tc.flatten, handled)
			require.Equal(t, tc.flatten, len(rs.deleted) == 1)
		})
	}

	f, _ := newFlattener(map[string]*filer_pb.Entry{"/buckets/b": recreated})
	handled, err := f.process(event("/buckets/b/k.versions", "", nil, &filer_pb.Entry{Name: "v_00000000000000010000000000000000"}))
	require.NoError(t, err)
	require.False(t, handled)

	// An event of an earlier bucket can be delivered after the new one was made.
	recreated.Attributes.Crtime = 20
	for _, resp := range []*filer_pb.SubscribeMetadataResponse{
		event("/buckets/b", "", versions, nil),
		event("/buckets/b/k.versions", "", &filer_pb.Entry{Name: "v_1", Extended: stampedAs("1")}, nil),
	} {
		resp.MutationTsNs, resp.TsNs = resp.TsNs, int64(30*time.Second)
		f, _ := newFlattener(map[string]*filer_pb.Entry{"/buckets/b": recreated})
		handled, err := f.process(resp)
		require.NoError(t, err)
		require.True(t, handled)
	}

	// neither the snapshot nor the object next to it takes the folder for versions
	entries := map[string]*filer_pb.Entry{
		"/buckets/b":                unversioned,
		"/buckets/b/k.versions":     {Name: "k.versions", IsDirectory: true, Extended: pointerTo("1")},
		"/buckets/b/k.versions/v_1": {Name: "v_1", Extended: stampedAs("1")},
	}
	f, rs := newFlattener(entries)
	for dir, entry := range map[util.FullPath]*filer_pb.Entry{
		"/buckets/b":            entries["/buckets/b/k.versions"],
		"/buckets/b/k.versions": entries["/buckets/b/k.versions/v_1"],
	} {
		handled, err := f.seed(dir, entry)
		require.NoError(t, err)
		require.False(t, handled)
	}
	handled, err = f.process(event("/buckets/b", "/buckets/b", nil, &filer_pb.Entry{Name: "k"}))
	require.NoError(t, err)
	require.False(t, handled)
	require.Empty(t, rs.created)
	require.Empty(t, rs.deleted)
}

// "k.versions/v_x" can be a key of its own, and a bucket can be named "x.versions".
func TestFlattenLeavesObjectsNamedLikeVersions(t *testing.T) {
	object := &filer_pb.Entry{Name: "v_x"}
	null := &filer_pb.Entry{Name: "k"}
	f, rs := newFlattener(map[string]*filer_pb.Entry{
		"/buckets/c.versions":       flattenedBucket("c.versions", s3_constants.ExtVersioningKey, s3_constants.VersioningSuspended),
		"/buckets/b/k":              null,
		"/buckets/b/k.versions/v_x": object,
	})
	for dir, entry := range map[string]*filer_pb.Entry{
		"/buckets/b/k.versions": object,
		"/buckets/c.versions":   {Name: "v_1", Extended: stampedAs("1")},
	} {
		handled, err := f.process(event(dir, dir, nil, entry))
		require.NoError(t, err)
		require.False(t, handled, dir)
		handled, err = f.seed(util.FullPath(dir), entry)
		require.NoError(t, err)
		require.False(t, handled, dir)
	}
	require.Empty(t, rs.created)

	// a pointer to such an object names no version
	_, err := f.process(event("/buckets/b", "/buckets/b", nil, &filer_pb.Entry{Name: "k.versions", IsDirectory: true, Extended: pointerTo("x")}))
	require.NoError(t, err)
	require.Same(t, null, rs.created["/b/k"])
}

// The folder "k" and the object "k" share a path on the sink.
func TestFlattenFolderAtTheKey(t *testing.T) {
	version := &filer_pb.Entry{Name: "v_1", Extended: stampedAs("1")}
	marker := &filer_pb.Entry{Name: "v_1", Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte("1"), s3_constants.ExtDeleteMarkerKey: []byte("true")}}
	folder := &filer_pb.Entry{Name: "k", IsDirectory: true}
	folderObject := &filer_pb.Entry{Name: "k", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mime: s3_constants.FolderMimeType}}
	for _, tc := range []struct {
		name          string
		latest, entry *filer_pb.Entry
		handled       bool
	}{
		{"folder of a live object", version, folder, true},
		{"folder of a deleted object", marker, folder, false},
		{"folder object", version, folderObject, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, resp := range []*filer_pb.SubscribeMetadataResponse{
				event("/buckets/b", "/buckets/b", nil, tc.entry),
				event("/buckets/b", "", tc.entry, nil),
			} {
				f, _ := newFlattener(map[string]*filer_pb.Entry{
					"/buckets/b/k.versions":     {Name: "k.versions", IsDirectory: true, Extended: pointerTo("1")},
					"/buckets/b/k.versions/v_1": tc.latest,
				})
				handled, err := f.process(resp)
				require.NoError(t, err)
				require.Equal(t, tc.handled, handled)
			}
		})
	}
}

// An object that shares its entry with a folder is uploaded as a plain object.
func TestFlattenNullObjectOnFolder(t *testing.T) {
	object := &filer_pb.Entry{Name: "k", Content: []byte("data")}
	object.MarkPrefixObject()
	f, rs := newFlattener(map[string]*filer_pb.Entry{"/buckets/b/k": object})
	dir := &filer_pb.Entry{Name: "k.versions", IsDirectory: true}
	_, err := f.process(event("/buckets/b", "/buckets/b", dir, dir))
	require.NoError(t, err)
	require.NotNil(t, rs.created["/b/k"])
	require.False(t, rs.created["/b/k"].IsDirectory)
	require.Equal(t, "data", string(rs.created["/b/k"].Content))
}

type latestSink struct {
	*recordSink
	deletedAt []int64
}

func (s *latestSink) CreateEntryLatest(key string, entry *filer_pb.Entry, signatures []int32) error {
	return s.CreateEntry(key, entry, signatures)
}

func (s *latestSink) DeleteEntryLatest(key string, tsNs int64, signatures []int32) error {
	s.deletedAt = append(s.deletedAt, tsNs)
	return s.DeleteEntry(key, false, true, signatures)
}

// The sink keeps what was written on the target after the delete, so it needs
// the time of the delete, not that of its delivery or none.
func TestFlattenTellsWhenTheKeyWasDeleted(t *testing.T) {
	marker := &filer_pb.Entry{Name: "k.versions", IsDirectory: true, Extended: pointerTo("2")}
	marker.Extended[s3_constants.ExtLatestVersionIsDeleteMarker] = []byte("true")
	empty := &filer_pb.Entry{Name: "k.versions", IsDirectory: true}
	for _, tc := range []struct {
		name     string
		versions *filer_pb.Entry
		event    *filer_pb.SubscribeMetadataResponse
	}{
		{"delete marker", marker, event("/buckets/b", "/buckets/b", empty, marker)},
		{"last version", empty, event("/buckets/b/k.versions", "", &filer_pb.Entry{Name: "v_1", Extended: stampedAs("1")}, nil)},
		{"null object", empty, event("/buckets/b", "", &filer_pb.Entry{Name: "k"}, nil)},
		{"versions folder", nil, event("/buckets/b", "", empty, nil)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entries := map[string]*filer_pb.Entry{}
			if tc.versions != nil {
				entries["/buckets/b/k.versions"] = tc.versions
			}
			f, rs := newFlattener(entries)
			s := &latestSink{recordSink: rs}
			f.dataSink = s
			tc.event.MutationTsNs, tc.event.TsNs = tc.event.TsNs, int64(30*time.Second)
			handled, err := f.process(tc.event)
			require.NoError(t, err)
			require.True(t, handled)
			require.Equal(t, []string{"/b/k"}, rs.deleted)
			require.Equal(t, []int64{int64(10 * time.Second)}, s.deletedAt)
		})
	}
}

// While the pointer names the object of another key, a read takes the null object
// only if it is newer than the versions that are left.
func TestFlattenPointerAtTheObjectOfAnotherKey(t *testing.T) {
	const old, newer = "00000000000000010000000000000000", "00000000000000020000000000000000"
	stored := func(name string, mtime int64, extended map[string][]byte) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{Mtime: mtime}, Extended: extended}
	}
	deleteMarker := stampedAs(newer)
	deleteMarker[s3_constants.ExtDeleteMarkerKey] = []byte("true")
	for _, tc := range []struct {
		name           string
		null, version  *filer_pb.Entry
		want           string // entry that is copied, "" for a delete
		markerIsLatest bool
	}{
		{name: "older null object", null: stored("k", 10, nil), version: stored("v_"+newer, 20, stampedAs(newer)), want: "v_" + newer},
		{name: "null object as old", null: stored("k", 20, nil), version: stored("v_"+newer, 20, stampedAs(newer)), want: "v_" + newer},
		{name: "newer null object", null: stored("k", 30, nil), version: stored("v_"+newer, 20, stampedAs(newer)), want: "k"},
		{name: "older null object, delete marker", null: stored("k", 10, nil), version: stored("v_"+newer, 20, deleteMarker)},
		{name: "only the null object", null: stored("k", 10, nil), want: "k"},
		{name: "only a version", version: stored("v_"+newer, 20, stampedAs(newer)), want: "v_" + newer},
		{name: "nothing"},
		{name: "pointer was a delete marker", null: stored("k", 10, nil), version: stored("v_"+newer, 20, stampedAs(newer)), want: "v_" + newer, markerIsLatest: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			folder := &filer_pb.Entry{Name: "k.versions", IsDirectory: true, Extended: pointerTo(old)}
			folder.Extended[s3_constants.ExtLatestVersionFileNameKey] = []byte("v_1")
			if tc.markerIsLatest {
				folder.Extended[s3_constants.ExtLatestVersionIsDeleteMarker] = []byte("true")
			}
			entries := map[string]*filer_pb.Entry{"/buckets/b/k.versions": folder, "/buckets/b/k.versions/v_1": stored("v_1", 40, nil)}
			if tc.null != nil {
				entries["/buckets/b/k"] = tc.null
			}
			if tc.version != nil {
				entries["/buckets/b/k.versions/"+tc.version.Name] = tc.version
			}
			f, rs := newFlattener(entries)
			handled, err := f.process(event("/buckets/b", "/buckets/b", folder, folder))
			require.NoError(t, err)
			require.True(t, handled)
			require.Equal(t, tc.want, rs.created["/b/k"].GetName())
			require.Equal(t, tc.want == "", len(rs.deleted) == 1)
		})
	}
}

// Unlike an event, a snapshot finds a folder without a pointer that gets none.
func TestFlattenSnapshotOfAFolderWithoutPointer(t *testing.T) {
	folder := &filer_pb.Entry{Name: "k.versions", IsDirectory: true}
	version := &filer_pb.Entry{Name: "v_1", Extended: stampedAs("1")}
	f, rs := newFlattener(map[string]*filer_pb.Entry{"/buckets/b/k.versions": folder, "/buckets/b/k.versions/v_1": version})
	handled, err := f.seed("/buckets/b", folder)
	require.NoError(t, err)
	require.True(t, handled)
	require.Same(t, version, rs.created["/b/k"])
}
