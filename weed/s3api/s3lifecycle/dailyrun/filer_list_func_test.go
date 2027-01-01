package dailyrun

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle/bootstrap"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle/engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle/router"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// fakeFilerStream implements the ListEntries server-streaming client.
type fakeFilerStream struct {
	responses []*filer_pb.ListEntriesResponse
	idx       int
	ctx       context.Context
}

func (s *fakeFilerStream) Recv() (*filer_pb.ListEntriesResponse, error) {
	if s.ctx != nil {
		if err := s.ctx.Err(); err != nil {
			return nil, err
		}
	}
	if s.idx >= len(s.responses) {
		return nil, io.EOF
	}
	r := s.responses[s.idx]
	s.idx++
	return r, nil
}
func (s *fakeFilerStream) Header() (metadata.MD, error) { return metadata.MD{}, nil }
func (s *fakeFilerStream) Trailer() metadata.MD         { return metadata.MD{} }
func (s *fakeFilerStream) CloseSend() error             { return nil }
func (s *fakeFilerStream) Context() context.Context {
	if s.ctx != nil {
		return s.ctx
	}
	return context.Background()
}
func (s *fakeFilerStream) SendMsg(any) error { return nil }
func (s *fakeFilerStream) RecvMsg(any) error { return nil }

// fakeFiler maps directory paths to their immediate children. Only
// ListEntries is implemented; other methods of SeaweedFilerClient are
// inherited from the embedded interface and panic if called.
type fakeFiler struct {
	filer_pb.SeaweedFilerClient

	mu        sync.Mutex
	tree      map[string][]*filer_pb.Entry
	listCalls int
}

func (c *fakeFiler) LookupDirectoryEntry(_ context.Context, in *filer_pb.LookupDirectoryEntryRequest, _ ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, e := range c.tree[in.Directory] {
		if e != nil && e.Name == in.Name {
			return &filer_pb.LookupDirectoryEntryResponse{Entry: e}, nil
		}
	}
	return nil, filer_pb.ErrNotFound
}

func (c *fakeFiler) ListEntries(ctx context.Context, in *filer_pb.ListEntriesRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[filer_pb.ListEntriesResponse], error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.listCalls++
	src := c.tree[in.Directory]
	// Mirror the filer: sort by name, honor StartFromFileName exclusive,
	// cap at Limit. listAll's pagination loop depends on these.
	filtered := make([]*filer_pb.Entry, 0, len(src))
	for _, e := range src {
		if e == nil {
			continue
		}
		if in.StartFromFileName != "" && (e.Name < in.StartFromFileName || (!in.InclusiveStartFrom && e.Name == in.StartFromFileName)) {
			continue
		}
		filtered = append(filtered, e)
	}
	sort.SliceStable(filtered, func(i, j int) bool { return filtered[i].Name < filtered[j].Name })
	if in.Limit > 0 && uint32(len(filtered)) > in.Limit {
		filtered = filtered[:in.Limit]
	}
	resps := make([]*filer_pb.ListEntriesResponse, 0, len(filtered))
	for _, e := range filtered {
		resps = append(resps, &filer_pb.ListEntriesResponse{Entry: e})
	}
	return &fakeFilerStream{responses: resps, ctx: ctx}, nil
}

func file(name string, mtime time.Time, size int64) *filer_pb.Entry {
	return &filer_pb.Entry{
		Name: name,
		Attributes: &filer_pb.FuseAttributes{
			Mtime:    mtime.Unix(),
			MtimeNs:  int32(mtime.Nanosecond()),
			FileSize: uint64(size),
		},
	}
}

func dir(name string) *filer_pb.Entry {
	return &filer_pb.Entry{Name: name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
}

func TestFilerListFunc_EmitsFlatFiles(t *testing.T) {
	mtime := time.Now().Add(-7 * 24 * time.Hour)
	client := &fakeFiler{tree: map[string][]*filer_pb.Entry{
		"/buckets/bkt": {file("a.txt", mtime, 10), file("b.txt", mtime, 20)},
	}}
	listFn := FilerListFunc(client, "/buckets", nil)
	var got []string
	require.NoError(t, listFn(context.Background(), "bkt", "", func(e *bootstrap.Entry) error {
		got = append(got, e.Path)
		return nil
	}))
	assert.Equal(t, []string{"a.txt", "b.txt"}, got)
}

func TestFilerListFunc_PropagatesTagsOnFlatFiles(t *testing.T) {
	mtime := time.Now().Add(-7 * 24 * time.Hour)
	tagged := fileWithExt("tagged.txt", mtime, 10, map[string][]byte{
		s3_constants.AmzObjectTagging + "-env":  []byte("temp"),
		s3_constants.AmzObjectTagging + "-tier": []byte("cold"),
	})
	client := &fakeFiler{tree: map[string][]*filer_pb.Entry{
		"/buckets/bkt": {tagged},
	}}
	listFn := FilerListFunc(client, "/buckets", nil)
	var got *bootstrap.Entry
	require.NoError(t, listFn(context.Background(), "bkt", "", func(e *bootstrap.Entry) error {
		got = e
		return nil
	}))
	require.NotNil(t, got)
	assert.Equal(t, map[string]string{"env": "temp", "tier": "cold"}, got.Tags)
}

func TestFilerListFunc_RecursesIntoSubdirs(t *testing.T) {
	mtime := time.Now()
	client := &fakeFiler{tree: map[string][]*filer_pb.Entry{
		"/buckets/bkt":           {dir("logs"), file("root.txt", mtime, 1)},
		"/buckets/bkt/logs":      {dir("2026"), file("a.log", mtime, 5)},
		"/buckets/bkt/logs/2026": {file("b.log", mtime, 7)},
	}}
	listFn := FilerListFunc(client, "/buckets", nil)
	var paths []string
	require.NoError(t, listFn(context.Background(), "bkt", "", func(e *bootstrap.Entry) error {
		paths = append(paths, e.Path)
		return nil
	}))
	sort.Strings(paths)
	assert.Equal(t, []string{"logs/2026/b.log", "logs/a.log", "root.txt"}, paths)
}

func TestFilerListFunc_ListsFolderObjects(t *testing.T) {
	// PutObject keeps the object "dir/" in the directory itself. A plain
	// directory, as a mount or the filer makes it, is no object.
	mtime := time.Now().Add(-7 * 24 * time.Hour)
	folder := dir("dir")
	folder.Attributes.Mime = s3_constants.FolderMimeType
	client := &fakeFiler{tree: map[string][]*filer_pb.Entry{
		"/buckets/bkt":       {folder, dir("plain")},
		"/buckets/bkt/dir":   {file("f", mtime, 1)},
		"/buckets/bkt/plain": {file("g", mtime, 1)},
	}}
	var paths []string
	require.NoError(t, FilerListFunc(client, "/buckets", nil)(context.Background(), "bkt", "", func(e *bootstrap.Entry) error {
		paths = append(paths, e.Path)
		return nil
	}))
	assert.Equal(t, []string{"dir/f", "dir/", "plain/g"}, paths)
}

func TestFilerListFunc_ListsObjectsWithKeysUnderThem(t *testing.T) {
	// The object "a" moves onto the directory entry "a" once "a/b" is written.
	mtime := time.Now().Add(-7 * 24 * time.Hour)
	holder := dir("a")
	holder.Attributes.Mtime = mtime.Add(-time.Hour).Unix()
	holder.Extended = map[string][]byte{s3_constants.SeaweedFSPrefixObject: []byte("true")}
	version := file("v_1", mtime, 1)
	version.Extended = map[string][]byte{s3_constants.ExtVersionIdKey: []byte("1")}
	for _, tc := range []struct {
		name string
		top  []*filer_pb.Entry
		want []string
	}{
		{"on its own", []*filer_pb.Entry{holder}, []string{"a/b@", "a@"}},
		{"with a newer version", []*filer_pb.Entry{holder, dir("a" + s3_constants.VersionsFolder)}, []string{"a@1", "a@null", "a/b@"}},
	} {
		client := &fakeFiler{tree: map[string][]*filer_pb.Entry{
			"/buckets/bkt":            tc.top,
			"/buckets/bkt/a":          {file("b", mtime, 1)},
			"/buckets/bkt/a.versions": {version},
		}}
		var got []string
		require.NoError(t, FilerListFunc(client, "/buckets", nil)(context.Background(), "bkt", "", func(e *bootstrap.Entry) error {
			got = append(got, e.Path+"@"+e.VersionID)
			return nil
		}))
		assert.Equal(t, tc.want, got, tc.name)
	}
}

func TestFilerListFunc_FolderObjectIsNoVersionOfTheKeyWithoutTheSlash(t *testing.T) {
	// The directory "a" keeps the object "a/", the null version of that key, next
	// to the versions of the key "a". Taken for one of those it could count as the
	// latest, and the latest one as noncurrent.
	mtime := time.Now().Add(-7 * 24 * time.Hour)
	folder := dir("a")
	folder.Attributes.Mime, folder.Attributes.Mtime = s3_constants.FolderMimeType, mtime.Unix()
	folder.Extended = map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")}
	version := fileWithExt("v_1", mtime.Add(-time.Hour), 1, map[string][]byte{s3_constants.ExtVersionIdKey: []byte("1")})
	client := &fakeFiler{tree: map[string][]*filer_pb.Entry{
		"/buckets/bkt":            {folder, versionsDir("a"+s3_constants.VersionsFolder, "")},
		"/buckets/bkt/a.versions": {version},
	}}
	var got []string
	require.NoError(t, FilerListFunc(client, "/buckets", nil)(context.Background(), "bkt", "", func(e *bootstrap.Entry) error {
		got = append(got, fmt.Sprintf("%s@%s latest=%t", e.Path, e.VersionID, e.IsLatest))
		return nil
	}))
	assert.Equal(t, []string{"a@1 latest=true", "a/@ latest=true"}, got)
}

func TestFilerListFunc_MPUInitEmitsWithDestKey(t *testing.T) {
	// .uploads/<id>/ with ExtMultipartObjectKey is the MPU init record.
	// One Entry per init, IsMPUInit=true, DestKey = the user's path.
	mtime := time.Now()
	mpuDir := dir("upload-id-1")
	mpuDir.Extended = map[string][]byte{
		s3_constants.ExtMultipartObjectKey: []byte("user/path/object"),
	}
	client := &fakeFiler{tree: map[string][]*filer_pb.Entry{
		"/buckets/bkt": {
			file("regular.txt", mtime, 1),
			dir(s3_constants.MultipartUploadsFolder),
		},
		"/buckets/bkt/" + s3_constants.MultipartUploadsFolder: {
			mpuDir,
		},
	}}
	listFn := FilerListFunc(client, "/buckets", nil)
	var got []*bootstrap.Entry
	require.NoError(t, listFn(context.Background(), "bkt", "", func(e *bootstrap.Entry) error {
		got = append(got, e)
		return nil
	}))
	require.Len(t, got, 2)
	byPath := map[string]*bootstrap.Entry{}
	for _, e := range got {
		byPath[e.Path] = e
	}
	require.NotNil(t, byPath["regular.txt"])
	require.NotNil(t, byPath[s3_constants.MultipartUploadsFolder+"/upload-id-1"])
	mpu := byPath[s3_constants.MultipartUploadsFolder+"/upload-id-1"]
	assert.True(t, mpu.IsMPUInit)
	assert.Equal(t, "user/path/object", mpu.DestKey)
}

func TestFilerListFunc_MPUInitWithoutDestKeyIsSkipped(t *testing.T) {
	// A `.uploads/<id>` directory missing ExtMultipartObjectKey is
	// mid-write before metadata landed; the dispatcher would error
	// on empty DestKey. Skip it so the walk doesn't halt.
	mtime := time.Now()
	mpuDir := dir("upload-id-2") // no Extended
	client := &fakeFiler{tree: map[string][]*filer_pb.Entry{
		"/buckets/bkt": {
			file("regular.txt", mtime, 1),
			dir(s3_constants.MultipartUploadsFolder),
		},
		"/buckets/bkt/" + s3_constants.MultipartUploadsFolder: {
			mpuDir,
		},
	}}
	listFn := FilerListFunc(client, "/buckets", nil)
	var paths []string
	require.NoError(t, listFn(context.Background(), "bkt", "", func(e *bootstrap.Entry) error {
		paths = append(paths, e.Path)
		return nil
	}))
	assert.Equal(t, []string{"regular.txt"}, paths)
}

// fileWithExt is a versioned-file entry helper.
func fileWithExt(name string, mtime time.Time, size int64, ext map[string][]byte) *filer_pb.Entry {
	e := file(name, mtime, size)
	e.Extended = ext
	return e
}

func versionsDir(name string, latestID string) *filer_pb.Entry {
	d := dir(name)
	d.Extended = map[string][]byte{}
	if latestID != "" {
		d.Extended[s3_constants.ExtLatestVersionIdKey] = []byte(latestID)
	}
	return d
}

func TestFilerListFunc_VersionedExpansionMarksLatestByPointer(t *testing.T) {
	// .versions/<key>/ with three real versions; parent's
	// ExtLatestVersionIdKey points to v2 → IsLatest set on v2; the
	// other two get NoncurrentIndex computed against the latest's
	// position in the sorted (newest-first) list.
	t1 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	t3 := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	versions := []*filer_pb.Entry{
		fileWithExt("v_v1", t1, 1, map[string][]byte{s3_constants.ExtVersionIdKey: []byte("v1")}),
		fileWithExt("v_v2", t2, 1, map[string][]byte{s3_constants.ExtVersionIdKey: []byte("v2")}),
		fileWithExt("v_v3", t3, 1, map[string][]byte{s3_constants.ExtVersionIdKey: []byte("v3")}),
	}
	client := &fakeFiler{tree: map[string][]*filer_pb.Entry{
		"/buckets/bkt": {versionsDir("foo"+s3_constants.VersionsFolder, "v2")},
		"/buckets/bkt/foo" + s3_constants.VersionsFolder: versions,
	}}
	listFn := FilerListFunc(client, "/buckets", nil)
	var got []*bootstrap.Entry
	require.NoError(t, listFn(context.Background(), "bkt", "", func(e *bootstrap.Entry) error {
		got = append(got, e)
		return nil
	}))
	require.Len(t, got, 3)

	byID := map[string]*bootstrap.Entry{}
	for _, e := range got {
		byID[e.VersionID] = e
		assert.Equal(t, "foo", e.Path, "every sibling's Path is the logical key")
		assert.Equal(t, 3, e.NumVersions)
	}
	assert.True(t, byID["v2"].IsLatest, "pointer wins regardless of mtime order")
	assert.False(t, byID["v1"].IsLatest)
	assert.False(t, byID["v3"].IsLatest)
	require.NotNil(t, byID["v3"].NoncurrentIndex, "noncurrent siblings get a rank")
	require.NotNil(t, byID["v1"].NoncurrentIndex, "noncurrent siblings get a rank")
}

func TestFilerListFunc_VersionedExpansionStalePointerFallsBackToNewestSibling(t *testing.T) {
	// ExtLatestVersionIdKey names a version that no sibling carries
	// (stale pointer left behind by a write whose update was lost or
	// raced). The fallback must NOT silently treat items[0] as latest
	// via the default; structurally it must drop into the no-pointer
	// path so the explicit-null bare check still runs.
	tOld := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tNew := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	versions := []*filer_pb.Entry{
		fileWithExt("v_5000000000000000aaaaaaaaaaaaaaaa", tOld, 1, map[string][]byte{s3_constants.ExtVersionIdKey: []byte("5000000000000000aaaaaaaaaaaaaaaa")}),
		fileWithExt("v_4fffffffffffffffbbbbbbbbbbbbbbbb", tNew, 1, map[string][]byte{s3_constants.ExtVersionIdKey: []byte("4fffffffffffffffbbbbbbbbbbbbbbbb")}),
	}
	client := &fakeFiler{tree: map[string][]*filer_pb.Entry{
		"/buckets/bkt": {versionsDir("foo"+s3_constants.VersionsFolder, "v_GHOST")},
		"/buckets/bkt/foo" + s3_constants.VersionsFolder: versions,
	}}
	listFn := FilerListFunc(client, "/buckets", nil)
	var got []*bootstrap.Entry
	require.NoError(t, listFn(context.Background(), "bkt", "", func(e *bootstrap.Entry) error {
		got = append(got, e)
		return nil
	}))
	require.Len(t, got, 2)
	byID := map[string]*bootstrap.Entry{}
	for _, e := range got {
		byID[e.VersionID] = e
	}
	assert.True(t, byID["4fffffffffffffffbbbbbbbbbbbbbbbb"].IsLatest, "stale pointer must fall back to newest sibling")
	assert.False(t, byID["5000000000000000aaaaaaaaaaaaaaaa"].IsLatest)
}

func TestFilerListFunc_VersionedExpansionPointerToNoFileOfTheFolder(t *testing.T) {
	// The id beside a file name that is none of the folder does not count.
	const older, newer = "5000000000000000aaaaaaaaaaaaaaaa", "4fffffffffffffffbbbbbbbbbbbbbbbb"
	folder := versionsDir("foo"+s3_constants.VersionsFolder, older)
	folder.Extended[s3_constants.ExtLatestVersionFileNameKey] = []byte("../bar.versions/v_" + older)
	client := &fakeFiler{tree: map[string][]*filer_pb.Entry{
		"/buckets/bkt": {folder},
		"/buckets/bkt/foo" + s3_constants.VersionsFolder: {
			fileWithExt("v_"+newer, time.Unix(200, 0), 1, map[string][]byte{s3_constants.ExtVersionIdKey: []byte(newer)}),
			fileWithExt("v_"+older, time.Unix(100, 0), 1, map[string][]byte{s3_constants.ExtVersionIdKey: []byte(older)}),
		},
	}}
	latest := map[string]bool{}
	require.NoError(t, FilerListFunc(client, "/buckets", nil)(context.Background(), "bkt", "", func(e *bootstrap.Entry) error {
		latest[e.VersionID] = e.IsLatest
		return nil
	}))
	assert.Equal(t, map[string]bool{newer: true, older: false}, latest)
}

func TestFilerListFunc_VersionedExpansionNoPointerNewestSiblingWins(t *testing.T) {
	// Parent has no ExtLatestVersionIdKey. With no explicit-null bare
	// version, the newest sibling becomes latest.
	tNew := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	tOld := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	versions := []*filer_pb.Entry{
		fileWithExt("v_5000000000000000aaaaaaaaaaaaaaaa", tOld, 1, map[string][]byte{s3_constants.ExtVersionIdKey: []byte("5000000000000000aaaaaaaaaaaaaaaa")}),
		fileWithExt("v_4fffffffffffffffbbbbbbbbbbbbbbbb", tNew, 1, map[string][]byte{s3_constants.ExtVersionIdKey: []byte("4fffffffffffffffbbbbbbbbbbbbbbbb")}),
	}
	client := &fakeFiler{tree: map[string][]*filer_pb.Entry{
		"/buckets/bkt": {versionsDir("foo"+s3_constants.VersionsFolder, "")},
		"/buckets/bkt/foo" + s3_constants.VersionsFolder: versions,
	}}
	listFn := FilerListFunc(client, "/buckets", nil)
	var got []*bootstrap.Entry
	require.NoError(t, listFn(context.Background(), "bkt", "", func(e *bootstrap.Entry) error {
		got = append(got, e)
		return nil
	}))
	require.Len(t, got, 2)
	byID := map[string]*bootstrap.Entry{}
	for _, e := range got {
		byID[e.VersionID] = e
	}
	assert.True(t, byID["4fffffffffffffffbbbbbbbbbbbbbbbb"].IsLatest, "newest sibling wins when pointer is absent")
	assert.False(t, byID["5000000000000000aaaaaaaaaaaaaaaa"].IsLatest)
}

func TestFilerListFunc_VersionedExpansionExplicitNullIsLatestWhenPointerMissing(t *testing.T) {
	// Suspended-versioning shape: bare object marked with
	// ExtVersionIdKey="null", parent has no pointer. null is latest.
	t1 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tNull := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC) // newest
	bareNull := fileWithExt("foo", tNull, 1, map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")})
	client := &fakeFiler{tree: map[string][]*filer_pb.Entry{
		"/buckets/bkt": {
			bareNull,
			versionsDir("foo"+s3_constants.VersionsFolder, ""),
		},
		"/buckets/bkt/foo" + s3_constants.VersionsFolder: {
			fileWithExt("v_v1", t1, 1, map[string][]byte{s3_constants.ExtVersionIdKey: []byte("v1")}),
		},
	}}
	listFn := FilerListFunc(client, "/buckets", nil)
	var got []*bootstrap.Entry
	require.NoError(t, listFn(context.Background(), "bkt", "", func(e *bootstrap.Entry) error {
		got = append(got, e)
		return nil
	}))
	// 2 sibling entries from expansion (null + v1). The bare "foo"
	// MUST be suppressed in pass 2 via skipBare.
	require.Len(t, got, 2)
	byID := map[string]*bootstrap.Entry{}
	for _, e := range got {
		byID[e.VersionID] = e
	}
	require.NotNil(t, byID["null"])
	require.NotNil(t, byID["v1"])
	assert.True(t, byID["null"].IsLatest)
	assert.False(t, byID["v1"].IsLatest)

	// Walk again, verify no duplicate emission of the bare "foo".
	count := 0
	require.NoError(t, listFn(context.Background(), "bkt", "", func(e *bootstrap.Entry) error {
		if e.Path == "foo" && e.VersionID == "" {
			t.Errorf("bare foo should be suppressed by skipBare, got %+v", e)
		}
		count++
		return nil
	}))
	assert.Equal(t, 2, count)
}

type failingLookupFiler struct{ *fakeFiler }

func (failingLookupFiler) LookupDirectoryEntry(context.Context, *filer_pb.LookupDirectoryEntryRequest, ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	return nil, errors.New("filer is gone")
}

func TestFilerListFunc_FailedNullVersionLookupFailsTheWalk(t *testing.T) {
	client := failingLookupFiler{&fakeFiler{tree: map[string][]*filer_pb.Entry{
		"/buckets/bkt": {versionsDir("foo"+s3_constants.VersionsFolder, "v1")},
		"/buckets/bkt/foo" + s3_constants.VersionsFolder: {
			fileWithExt("v_v1", time.Now(), 1, map[string][]byte{s3_constants.ExtVersionIdKey: []byte("v1")}),
		},
	}}}
	err := FilerListFunc(client, "/buckets", nil)(context.Background(), "bkt", "", func(*bootstrap.Entry) error { return nil })
	assert.ErrorContains(t, err, "filer is gone")
}

func TestFilerListFunc_VersionedExpansionExplicitNullBeatsNewerSiblingWhenPointerMissing(t *testing.T) {
	// Suspended-versioning current-ness is carried by the explicit bare
	// null, not by mtime ordering. Backdating the null to make it due
	// must not demote it behind a newer noncurrent sibling when the
	// .versions pointer is absent.
	tNull := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) // older
	tV1 := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)   // newer
	bareNull := fileWithExt("foo", tNull, 1, map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")})
	client := &fakeFiler{tree: map[string][]*filer_pb.Entry{
		"/buckets/bkt": {
			bareNull,
			versionsDir("foo"+s3_constants.VersionsFolder, ""),
		},
		"/buckets/bkt/foo" + s3_constants.VersionsFolder: {
			fileWithExt("v_v1", tV1, 1, map[string][]byte{s3_constants.ExtVersionIdKey: []byte("v1")}),
		},
	}}
	listFn := FilerListFunc(client, "/buckets", nil)
	var got []*bootstrap.Entry
	require.NoError(t, listFn(context.Background(), "bkt", "", func(e *bootstrap.Entry) error {
		got = append(got, e)
		return nil
	}))
	require.Len(t, got, 2)
	byID := map[string]*bootstrap.Entry{}
	for _, e := range got {
		byID[e.VersionID] = e
	}
	require.NotNil(t, byID["null"])
	require.NotNil(t, byID["v1"])
	assert.True(t, byID["null"].IsLatest, "explicit null must stay latest even when older than noncurrent siblings")
	assert.False(t, byID["v1"].IsLatest)
}

// A pointer that names no version of the key does not make an older null object current:
// the newest version would expire as a noncurrent one.
func TestFilerListFunc_PointerToAnotherKeyLeavesTheNewestVersionCurrent(t *testing.T) {
	older := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	newer := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	for _, pointer := range []string{"null", "foo"} {
		for _, nullIsNewer := range []bool{false, true} {
			nullTime, versionTime := older, newer
			if nullIsNewer {
				nullTime, versionTime = newer, older
			}
			client := &fakeFiler{tree: map[string][]*filer_pb.Entry{
				"/buckets/bkt": {
					fileWithExt("k", nullTime, 1, map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")}),
					versionsDir("k"+s3_constants.VersionsFolder, pointer),
				},
				"/buckets/bkt/k" + s3_constants.VersionsFolder: {
					fileWithExt("v_v1", versionTime, 1, map[string][]byte{s3_constants.ExtVersionIdKey: []byte("v1")}),
				},
			}}
			latest := map[string]bool{}
			require.NoError(t, FilerListFunc(client, "/buckets", nil)(context.Background(), "bkt", "", func(e *bootstrap.Entry) error {
				latest[e.VersionID] = e.IsLatest
				return nil
			}))
			assert.Equal(t, map[string]bool{"null": nullIsNewer, "v1": !nullIsNewer}, latest, "pointer %s", pointer)
		}
	}
}

// Without a pointer to go by the ids tell which version is the newest, as for a GET: a
// COPY has the time it began at.
func TestFilerListFunc_PointerToAnotherKeyComparesTheIds(t *testing.T) {
	at := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	first, second := "5000000000000000aaaaaaaaaaaaaaaa", "4fffffffffffffffbbbbbbbbbbbbbbbb"
	require.Negative(t, s3lifecycle.CompareVersionIds(second, first))
	for nullTime, want := range map[time.Time]string{at.Add(-time.Hour): second, at.Add(30 * time.Second): "null", at.Add(time.Hour): "null"} {
		client := &fakeFiler{tree: map[string][]*filer_pb.Entry{
			"/buckets/bkt": {
				fileWithExt("k", nullTime, 1, map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")}),
				versionsDir("k"+s3_constants.VersionsFolder, "foo"),
			},
			"/buckets/bkt/k" + s3_constants.VersionsFolder: {
				fileWithExt("v_"+second, at, 1, map[string][]byte{s3_constants.ExtVersionIdKey: []byte(second)}),
				fileWithExt("v_"+first, at.Add(time.Minute), 1, map[string][]byte{s3_constants.ExtVersionIdKey: []byte(first)}),
			},
		}}
		var latest []string
		require.NoError(t, FilerListFunc(client, "/buckets", nil)(context.Background(), "bkt", "", func(e *bootstrap.Entry) error {
			if e.IsLatest {
				latest = append(latest, e.VersionID)
			}
			return nil
		}))
		assert.Equal(t, []string{want}, latest)
	}
}

// A null delete marker next to the null object is one the object's write replaced, so a GET
// returns the object when the marker is newer than the versions.
func TestFilerListFunc_NullObjectOutranksANullMarkerWithoutAPointer(t *testing.T) {
	at := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		null, marker time.Duration
		want         string
	}{
		{time.Minute, time.Hour, "object"},
		{-time.Minute, time.Hour, "object"},
		{time.Minute, -time.Hour, "object"},
		{-time.Minute, -time.Hour, "v1"},
	} {
		client := &fakeFiler{tree: map[string][]*filer_pb.Entry{
			"/buckets/bkt": {
				fileWithExt("k", at.Add(tc.null), 1, map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")}),
				versionsDir("k"+s3_constants.VersionsFolder, "foo"),
			},
			"/buckets/bkt/k" + s3_constants.VersionsFolder: {
				fileWithExt("v_null", at.Add(tc.marker), 0, map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null"), s3_constants.ExtDeleteMarkerKey: []byte("true")}),
				fileWithExt("v_v1", at, 1, map[string][]byte{s3_constants.ExtVersionIdKey: []byte("v1")}),
			},
		}}
		var latest []string
		require.NoError(t, FilerListFunc(client, "/buckets", nil)(context.Background(), "bkt", "", func(e *bootstrap.Entry) error {
			if e.IsLatest {
				switch {
				case e.IsDeleteMarker:
					latest = append(latest, "marker")
				case e.VersionID == "null":
					latest = append(latest, "object")
				default:
					latest = append(latest, e.VersionID)
				}
			}
			return nil
		}))
		assert.Equal(t, []string{tc.want}, latest, "%+v", tc)
	}
}

// Only a folder with the versions of a key has version files, not a bucket with such a name.
func TestFilerListFunc_BucketNamedLikeAVersionsFolder(t *testing.T) {
	name := "v_0123456789abcdef"
	client := &fakeFiler{tree: map[string][]*filer_pb.Entry{
		"/buckets/my.versions": {file(name, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), 1)},
	}}
	var got []string
	require.NoError(t, FilerListFunc(client, "/buckets", nil)(context.Background(), "my.versions", "", func(e *bootstrap.Entry) error {
		got = append(got, e.Path)
		return nil
	}))
	assert.Equal(t, []string{name}, got)
}

func TestFilerListFunc_VersionsDirWithoutMarkersRecursesAsRegular(t *testing.T) {
	// A `.versions`-named folder whose children have no
	// ExtVersionIdKey is a coincidence (user folder). Recurse into
	// it; the file inside should surface as a regular entry.
	mtime := time.Now()
	client := &fakeFiler{tree: map[string][]*filer_pb.Entry{
		"/buckets/bkt": {versionsDir("looksLikeUserFolder"+s3_constants.VersionsFolder, "")},
		"/buckets/bkt/looksLikeUserFolder" + s3_constants.VersionsFolder: {
			file("inner.txt", mtime, 1),
		},
	}}
	listFn := FilerListFunc(client, "/buckets", nil)
	var paths []string
	require.NoError(t, listFn(context.Background(), "bkt", "", func(e *bootstrap.Entry) error {
		paths = append(paths, e.Path)
		return nil
	}))
	assert.Equal(t, []string{"looksLikeUserFolder" + s3_constants.VersionsFolder + "/inner.txt"}, paths)
}

func TestFilerListFunc_VersionedDeleteMarkerPropagates(t *testing.T) {
	mtime := time.Now()
	versions := []*filer_pb.Entry{
		fileWithExt("v_v1", mtime, 0, map[string][]byte{
			s3_constants.ExtVersionIdKey:    []byte("v1"),
			s3_constants.ExtDeleteMarkerKey: []byte("true"),
		}),
	}
	client := &fakeFiler{tree: map[string][]*filer_pb.Entry{
		"/buckets/bkt": {versionsDir("foo"+s3_constants.VersionsFolder, "v1")},
		"/buckets/bkt/foo" + s3_constants.VersionsFolder: versions,
	}}
	listFn := FilerListFunc(client, "/buckets", nil)
	var got *bootstrap.Entry
	require.NoError(t, listFn(context.Background(), "bkt", "", func(e *bootstrap.Entry) error {
		got = e
		return nil
	}))
	require.NotNil(t, got)
	assert.True(t, got.IsDeleteMarker, "ExtDeleteMarkerKey='true' must surface as IsDeleteMarker")
}

func TestFilerListFunc_HonorsStart(t *testing.T) {
	mtime := time.Now()
	client := &fakeFiler{tree: map[string][]*filer_pb.Entry{
		"/buckets/bkt": {file("a", mtime, 1), file("b", mtime, 1), file("c", mtime, 1)},
	}}
	listFn := FilerListFunc(client, "/buckets", nil)
	var got []string
	require.NoError(t, listFn(context.Background(), "bkt", "2:a", func(e *bootstrap.Entry) error {
		got = append(got, e.Path)
		return nil
	}))
	assert.Equal(t, []string{"b", "c"}, got)

	got = nil
	require.NoError(t, listFn(context.Background(), "bkt", "a", func(e *bootstrap.Entry) error {
		got = append(got, e.Path)
		return nil
	}))
	assert.Equal(t, []string{"a", "b", "c"}, got, "an unreadable position walks the whole bucket")
}

func resumeTestTree() *fakeFiler {
	t1 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	t2 := t1.Add(time.Hour)
	ver := func(id string, mtime time.Time) *filer_pb.Entry {
		return fileWithExt("v_"+id, mtime, 1, map[string][]byte{s3_constants.ExtVersionIdKey: []byte(id)})
	}
	mpu := dir("u1")
	mpu.Extended = map[string][]byte{s3_constants.ExtMultipartObjectKey: []byte("foo/big")}
	vs := s3_constants.VersionsFolder
	return &fakeFiler{tree: map[string][]*filer_pb.Entry{
		"/buckets/bkt": {
			dir(s3_constants.MultipartUploadsFolder),
			file("alpha", t1, 1),
			dir("foo"),
			file("foo.txt", t1, 1),
			fileWithExt("zeta", t2, 1, map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")}),
			versionsDir("zeta"+vs, ""),
			file("zz", t1, 1),
		},
		"/buckets/bkt/" + s3_constants.MultipartUploadsFolder: {mpu},
		"/buckets/bkt/zeta" + vs:                              {ver("z1", t1)},
		"/buckets/bkt/foo": {
			versionsDir("v"+vs, "v2"),
			file("x", t1, 1),
		},
		// beside the versions of foo/v, the objects of two keys below "foo/v.versions/"
		"/buckets/bkt/foo/v" + vs: {
			dir("sub"),
			fileWithExt("v_null", t1, 1, map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")}),
			ver("v1", t1), ver("v2", t2),
		},
		"/buckets/bkt/foo/v" + vs + "/sub": {file("y", t1, 1)},
	}}
}

type listedEntry struct{ Path, VersionID, Resume string }

func listFrom(t *testing.T, listFn bootstrap.ListFunc, start string) []listedEntry {
	t.Helper()
	var got []listedEntry
	require.NoError(t, listFn(context.Background(), "bkt", start, func(e *bootstrap.Entry) error {
		got = append(got, listedEntry{e.Path, e.VersionID, e.Resume})
		return nil
	}))
	return got
}

func TestFilerListFunc_ResumeFollowsTraversalOrder(t *testing.T) {
	prev := listPageSize.Load()
	listPageSize.Store(2)
	defer listPageSize.Store(prev)

	client := resumeTestTree()
	listFn := FilerListFunc(client, "/buckets", nil)
	full := listFrom(t, listFn, "")
	fullCalls := client.listCalls
	var order []string
	for _, e := range full {
		order = append(order, e.Path+"@"+e.VersionID)
	}
	// Pass 1 groups come before pass 2 at each level, and foo's
	// children before foo.txt; the null version is part of zeta's group.
	require.Equal(t, []string{
		"zeta@null", "zeta@z1",
		".uploads/u1@",
		"alpha@",
		"foo/v.versions/sub/y@", "foo/v.versions/v_null@", "foo/v@v2", "foo/v@v1",
		"foo/x@",
		"foo.txt@",
		"zz@",
	}, order)

	for i, e := range full {
		if e.Resume == "" {
			continue
		}
		assert.Equal(t, append([]listedEntry(nil), full[i+1:]...), listFrom(t, listFn, e.Resume), "resume after %s", e.Resume)
	}
	assert.Equal(t, "", full[0].Resume, "only a group's last version moves the position")
	assert.Equal(t, "1:zeta.versions", full[1].Resume)
	assert.Equal(t, "2:foo/1:v.versions/2:sub/2:y", full[4].Resume)
	assert.Equal(t, "2:foo/1:v.versions", full[7].Resume)

	client.listCalls = 0
	listFrom(t, listFn, "2:foo.txt")
	assert.Less(t, client.listCalls, fullCalls/2, "a resume skips listing what it already finished")
}

func TestFilerListFunc_NilClient(t *testing.T) {
	listFn := FilerListFunc(nil, "/buckets", nil)
	require.Error(t, listFn(context.Background(), "bkt", "", func(*bootstrap.Entry) error { return nil }))
}

func snapshotForBucketRuleVersioned(t *testing.T, bucket string, days int, versioned bool) *engine.Snapshot {
	return snapshotForBucketRules(t, bucket, versioned,
		&s3lifecycle.Rule{ID: "r", Status: s3lifecycle.StatusEnabled, ExpirationDays: days})
}

func snapshotForBucketRules(t *testing.T, bucket string, versioned bool, rules ...*s3lifecycle.Rule) *engine.Snapshot {
	t.Helper()
	e := engine.New()
	e.Compile([]engine.CompileInput{
		{Bucket: bucket, Versioned: versioned, Rules: rules},
	}, engine.CompileOptions{})
	snap := e.Snapshot()
	for _, a := range snap.AllActions() {
		snap.MarkActive(a.Key)
	}
	return snap
}

func TestFilerListFunc_SkipsVersionsPrePassOnNonVersionedBucket(t *testing.T) {
	// The .versions/ pre-pass costs one listing per directory. On a
	// never-versioned bucket it can only find user folders, so the
	// whole pass is wasted; per directory the walk should list once.
	mtime := time.Now()
	newFiler := func() *fakeFiler {
		return &fakeFiler{tree: map[string][]*filer_pb.Entry{
			"/buckets/bkt":      {dir("logs"), file("root.txt", mtime, 1)},
			"/buckets/bkt/logs": {file("a.log", mtime, 5)},
		}}
	}

	unversioned := newFiler()
	listFn := FilerListFunc(unversioned, "/buckets", snapshotForBucketRuleVersioned(t, "bkt", 7, false))
	var paths []string
	require.NoError(t, listFn(context.Background(), "bkt", "", func(e *bootstrap.Entry) error {
		paths = append(paths, e.Path)
		return nil
	}))
	sort.Strings(paths)
	assert.Equal(t, []string{"logs/a.log", "root.txt"}, paths)
	assert.Equal(t, 2, unversioned.listCalls, "non-versioned bucket must list each dir once")

	versioned := newFiler()
	listFn = FilerListFunc(versioned, "/buckets", snapshotForBucketRuleVersioned(t, "bkt", 7, true))
	paths = nil
	require.NoError(t, listFn(context.Background(), "bkt", "", func(e *bootstrap.Entry) error {
		paths = append(paths, e.Path)
		return nil
	}))
	sort.Strings(paths)
	assert.Equal(t, []string{"logs/a.log", "root.txt"}, paths)
	assert.Equal(t, 4, versioned.listCalls, "versioned bucket still pays the .versions/ pre-pass per dir")
}

func TestFilerListFunc_VersionsNamedUserDirOnNonVersionedBucket(t *testing.T) {
	// On a never-versioned bucket a *-suffixed .versions folder is a
	// coincidence: real user objects inside must still surface.
	mtime := time.Now()
	client := &fakeFiler{tree: map[string][]*filer_pb.Entry{
		"/buckets/bkt": {versionsDir("user"+s3_constants.VersionsFolder, "")},
		"/buckets/bkt/user" + s3_constants.VersionsFolder: {
			file("inner.txt", mtime, 1),
		},
	}}
	listFn := FilerListFunc(client, "/buckets", snapshotForBucketRuleVersioned(t, "bkt", 7, false))
	var paths []string
	require.NoError(t, listFn(context.Background(), "bkt", "", func(e *bootstrap.Entry) error {
		paths = append(paths, e.Path)
		return nil
	}))
	assert.Equal(t, []string{"user" + s3_constants.VersionsFolder + "/inner.txt"}, paths)
}

func TestFilerListFunc_AttributesPropagate(t *testing.T) {
	mtime := time.Date(2026, 5, 11, 12, 0, 0, 1234, time.UTC)
	client := &fakeFiler{tree: map[string][]*filer_pb.Entry{
		"/buckets/bkt": {file("obj", mtime, 4096)},
	}}
	listFn := FilerListFunc(client, "/buckets", nil)
	var got *bootstrap.Entry
	require.NoError(t, listFn(context.Background(), "bkt", "", func(e *bootstrap.Entry) error {
		got = e
		return nil
	}))
	require.NotNil(t, got)
	assert.Equal(t, "obj", got.Path)
	assert.Equal(t, mtime.Unix(), got.ModTime.Unix())
	assert.Equal(t, int64(1234), got.ModTime.UnixNano()-mtime.Unix()*int64(time.Second))
	assert.Equal(t, int64(4096), got.Size)
	assert.True(t, got.IsLatest)
}

func TestFilerListFunc_EntriesCarryListedIdentity(t *testing.T) {
	mtime := time.Date(2026, 5, 11, 12, 0, 0, 1234, time.UTC)
	flat := fileWithExt("flat", mtime, 4096, map[string][]byte{"k": []byte("v")})
	flat.Chunks = []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 4096}}
	latest := fileWithExt("v_v1", mtime, 8, map[string][]byte{s3_constants.ExtVersionIdKey: []byte("v1")})
	latest.Chunks = []*filer_pb.FileChunk{{FileId: "4,02a1b2c3d4", Size: 8}}
	older := fileWithExt("v_v0", mtime.Add(-time.Minute), 9, map[string][]byte{s3_constants.ExtVersionIdKey: []byte("v0")})
	older.Chunks = []*filer_pb.FileChunk{{FileId: "5,03a1b2c3d4", Size: 9}}
	client := &fakeFiler{tree: map[string][]*filer_pb.Entry{
		"/buckets/bkt": {flat, versionsDir("foo"+s3_constants.VersionsFolder, "v1")},
		"/buckets/bkt/foo" + s3_constants.VersionsFolder: {latest, older},
	}}
	listFn := FilerListFunc(client, "/buckets", nil)
	byKey := map[string]*bootstrap.Entry{}
	require.NoError(t, listFn(context.Background(), "bkt", "", func(e *bootstrap.Entry) error {
		byKey[e.Path+"@"+e.VersionID] = e
		return nil
	}))
	require.Len(t, byKey, 3)
	assert.Equal(t, router.BuildIdentityFromEntry(flat), byKey["flat@"].Identity)
	assert.Equal(t, "3,01637037d6", byKey["flat@"].Identity.HeadFid)
	assert.Equal(t, router.BuildIdentityFromEntry(latest), byKey["foo@v1"].Identity)
	assert.Equal(t, "4,02a1b2c3d4", byKey["foo@v1"].Identity.HeadFid)
	assert.Equal(t, router.BuildIdentityFromEntry(older), byKey["foo@v0"].Identity)
	assert.Equal(t, "5,03a1b2c3d4", byKey["foo@v0"].Identity.HeadFid)
}

func TestDirInRuleScope(t *testing.T) {
	cases := []struct {
		prefixes []string
		key      string
		want     bool
	}{
		{nil, "any", true},                   // nil view: no constraint
		{[]string{""}, "any", true},          // "" prefix matches all
		{[]string{"logs/"}, "logs", true},    // dir holds the prefix
		{[]string{"logs"}, "logs", true},     // exact
		{[]string{"logs"}, "logs2", true},    // "logs" can match "logs2/x"
		{[]string{"logs/"}, "logs2", false},  // "logs2/x" can't match "logs/"
		{[]string{"tmp/deep/"}, "tmp", true}, // prefix descends into dir
		{[]string{"tmp/deep/"}, "tmp/deep", true},
		{[]string{"tmp/deep/"}, "tmp/dee", false},
		{[]string{"tmp/deep/"}, "tmp/shallow", false},
		{[]string{"a/", "b/"}, "b", true},
		{[]string{"a/", "b/"}, "c", false},
	}
	for _, tc := range cases {
		assert.Equal(t, tc.want, dirInRuleScope(tc.prefixes, tc.key), "prefixes=%v key=%q", tc.prefixes, tc.key)
	}
}

func TestFilerListFunc_PrunesDirsOutsideRulePrefixes(t *testing.T) {
	// Dirs no active rule prefix can reach are never listed. Files are
	// always emitted (prefix matching is walkEntry's job, downstream).
	mtime := time.Now()
	client := &fakeFiler{tree: map[string][]*filer_pb.Entry{
		"/buckets/bkt": {
			dir("logs"), dir("tmp"), dir("other"), file("root.txt", mtime, 1),
		},
		"/buckets/bkt/logs":     {file("a.log", mtime, 1)},
		"/buckets/bkt/tmp":      {dir("deep"), dir("shallow")},
		"/buckets/bkt/tmp/deep": {file("d.txt", mtime, 1)},
		"/buckets/bkt/other":    {file("o.txt", mtime, 1)},
	}}
	view := snapshotForBucketRules(t, "bkt", false,
		&s3lifecycle.Rule{ID: "r1", Status: s3lifecycle.StatusEnabled, Prefix: "logs/", ExpirationDays: 1},
		&s3lifecycle.Rule{ID: "r2", Status: s3lifecycle.StatusEnabled, Prefix: "tmp/deep/", ExpirationDays: 1},
	)
	var paths []string
	require.NoError(t, FilerListFunc(client, "/buckets", view)(context.Background(), "bkt", "", func(e *bootstrap.Entry) error {
		paths = append(paths, e.Path)
		return nil
	}))
	sort.Strings(paths)
	assert.Equal(t, []string{"logs/a.log", "root.txt", "tmp/deep/d.txt"}, paths)
	assert.Equal(t, 4, client.listCalls, "bkt+logs+tmp+tmp/deep listed; other and tmp/shallow pruned")
}

func TestFilerListFunc_NoActiveActionsSkipsWalk(t *testing.T) {
	// Every action inactive (e.g. bootstrap never completed): MatchPath
	// could match nothing, so the whole bucket listing is wasted work.
	client := &fakeFiler{tree: map[string][]*filer_pb.Entry{
		"/buckets/bkt": {file("a", time.Now(), 1)},
	}}
	e := engine.New()
	e.Compile([]engine.CompileInput{{Bucket: "bkt", Rules: []*s3lifecycle.Rule{
		{ID: "r", Status: s3lifecycle.StatusEnabled, ExpirationDays: 1},
	}}}, engine.CompileOptions{})
	var paths []string
	require.NoError(t, FilerListFunc(client, "/buckets", e.Snapshot())(context.Background(), "bkt", "", func(en *bootstrap.Entry) error {
		paths = append(paths, en.Path)
		return nil
	}))
	assert.Empty(t, paths)
	assert.Equal(t, 0, client.listCalls)
}

func TestFilerListFunc_UploadsDirExemptFromPruning(t *testing.T) {
	// AbortMPU rules match DestKey (the user's key), never
	// ".uploads/<id>", so the uploads container stays in scope even
	// when all rule prefixes point elsewhere.
	mtime := time.Now()
	mpuDir := dir("up-1")
	mpuDir.Extended = map[string][]byte{
		s3_constants.ExtMultipartObjectKey: []byte("logs/big.bin"),
	}
	client := &fakeFiler{tree: map[string][]*filer_pb.Entry{
		"/buckets/bkt": {dir(s3_constants.MultipartUploadsFolder), dir("other")},
		"/buckets/bkt/" + s3_constants.MultipartUploadsFolder: {mpuDir},
		"/buckets/bkt/other": {file("o.txt", mtime, 1)},
	}}
	view := snapshotForBucketRules(t, "bkt", false,
		&s3lifecycle.Rule{ID: "r", Status: s3lifecycle.StatusEnabled, Prefix: "logs/", AbortMPUDaysAfterInitiation: 3})
	var paths []string
	require.NoError(t, FilerListFunc(client, "/buckets", view)(context.Background(), "bkt", "", func(e *bootstrap.Entry) error {
		paths = append(paths, e.Path)
		return nil
	}))
	assert.Equal(t, []string{s3_constants.MultipartUploadsFolder + "/up-1"}, paths)
}

func TestFilerListFunc_PrunesVersionsDirsOutsidePrefixes(t *testing.T) {
	// Versioned bucket: stray.versions is out of scope for prefix
	// "data/" — its logical key "stray" can't match — so it is never
	// listed. data.versions still expands to logical "data".
	mtime := time.Now()
	client := &fakeFiler{tree: map[string][]*filer_pb.Entry{
		"/buckets/bkt": {
			versionsDir("data"+s3_constants.VersionsFolder, "v1"),
			versionsDir("stray"+s3_constants.VersionsFolder, "v1"),
			dir("other"),
		},
		"/buckets/bkt/data" + s3_constants.VersionsFolder: {
			fileWithExt("v_v1", mtime, 1, map[string][]byte{s3_constants.ExtVersionIdKey: []byte("v1")}),
		},
		"/buckets/bkt/stray" + s3_constants.VersionsFolder: {
			fileWithExt("v_v1", mtime, 1, map[string][]byte{s3_constants.ExtVersionIdKey: []byte("v1")}),
		},
		"/buckets/bkt/other": {file("x.txt", mtime, 1)},
	}}
	view := snapshotForBucketRules(t, "bkt", true,
		&s3lifecycle.Rule{ID: "r", Status: s3lifecycle.StatusEnabled, Prefix: "data", ExpirationDays: 1})
	var paths []string
	require.NoError(t, FilerListFunc(client, "/buckets", view)(context.Background(), "bkt", "", func(e *bootstrap.Entry) error {
		paths = append(paths, e.Path)
		return nil
	}))
	assert.Equal(t, []string{"data"}, paths)
	assert.Equal(t, 3, client.listCalls, "bkt twice + data.versions; stray.versions and other pruned")
}
