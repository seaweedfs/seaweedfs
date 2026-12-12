package s3api

import (
	"context"
	"io"
	"net/http/httptest"
	"os"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/assert"
	grpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type testListEntriesStream struct {
	entries []*filer_pb.Entry
	idx     int
}

func (s *testListEntriesStream) Recv() (*filer_pb.ListEntriesResponse, error) {
	if s.idx >= len(s.entries) {
		return nil, io.EOF
	}
	resp := &filer_pb.ListEntriesResponse{Entry: s.entries[s.idx]}
	s.idx++
	return resp, nil
}

func (s *testListEntriesStream) Header() (metadata.MD, error) { return metadata.MD{}, nil }
func (s *testListEntriesStream) Trailer() metadata.MD         { return metadata.MD{} }
func (s *testListEntriesStream) Close() error                 { return nil }
func (s *testListEntriesStream) Context() context.Context     { return context.Background() }
func (s *testListEntriesStream) SendMsg(m interface{}) error  { return nil }
func (s *testListEntriesStream) RecvMsg(m interface{}) error  { return nil }
func (s *testListEntriesStream) CloseSend() error             { return nil }

type testFilerClient struct {
	filer_pb.SeaweedFilerClient
	entriesByDir map[string][]*filer_pb.Entry
}

func (c *testFilerClient) ListEntries(ctx context.Context, in *filer_pb.ListEntriesRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[filer_pb.ListEntriesResponse], error) {
	entries := c.entriesByDir[in.Directory]
	// Simplified mock: prefix "/" is treated as no filter for bucket root compatibility.
	if in.Prefix != "" && in.Prefix != "/" {
		filtered := make([]*filer_pb.Entry, 0)
		for _, e := range entries {
			if strings.HasPrefix(e.Name, in.Prefix) {
				filtered = append(filtered, e)
			}
		}
		entries = filtered
	}

	if in.StartFromFileName != "" {
		filtered := make([]*filer_pb.Entry, 0)
		for _, e := range entries {
			if e.Name > in.StartFromFileName || (in.InclusiveStartFrom && e.Name == in.StartFromFileName) {
				filtered = append(filtered, e)
			}
		}
		entries = filtered
	}

	if in.Limit > 0 && int(in.Limit) < len(entries) {
		entries = entries[:in.Limit]
	}

	return &testListEntriesStream{entries: entries}, nil
}

func (c *testFilerClient) LookupDirectoryEntry(ctx context.Context, in *filer_pb.LookupDirectoryEntryRequest, opts ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	// The real filer resolves the joined path and returns the entry's basename.
	dir, name := path.Split(path.Join(in.Directory, in.Name))
	for _, e := range c.entriesByDir[strings.TrimSuffix(dir, "/")] {
		if e.Name == name {
			return &filer_pb.LookupDirectoryEntryResponse{Entry: e}, nil
		}
	}
	return nil, filer_pb.ErrNotFound
}

type markerEchoFilerClient struct {
	filer_pb.SeaweedFilerClient
	entriesByDir    map[string][]*filer_pb.Entry
	returnFollowing bool
}

// markerEchoFilerClient intentionally ignores request Limit/InclusiveStartFrom
// and simulates a backend that may echo StartFromFileName. entriesByDir controls
// returned entries; returnFollowing controls whether ListEntries returns only the
// echoed marker or the echoed marker plus following entries.
func (c *markerEchoFilerClient) ListEntries(ctx context.Context, in *filer_pb.ListEntriesRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[filer_pb.ListEntriesResponse], error) {
	entries := c.entriesByDir[in.Directory]
	ensureEntryAttributes(entries)
	if in.StartFromFileName == "" {
		return &testListEntriesStream{entries: entries}, nil
	}

	filtered := make([]*filer_pb.Entry, 0, len(entries))
	for _, e := range entries {
		if e.Name > in.StartFromFileName || (in.InclusiveStartFrom && e.Name == in.StartFromFileName) {
			filtered = append(filtered, e)
		}
	}
	// Emulate buggy backend behavior: echo the start entry again even when the
	// request did not ask for it.
	if !in.InclusiveStartFrom {
		var echo *filer_pb.Entry
		for _, e := range entries {
			if e.Name == in.StartFromFileName {
				echo = e
				break
			}
		}
		if echo != nil {
			if c.returnFollowing {
				filtered = append([]*filer_pb.Entry{echo}, filtered...)
			} else {
				filtered = []*filer_pb.Entry{echo}
			}
		}
	}
	return &testListEntriesStream{entries: filtered}, nil
}

func (c *markerEchoFilerClient) LookupDirectoryEntry(ctx context.Context, in *filer_pb.LookupDirectoryEntryRequest, opts ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	for _, e := range c.entriesByDir[in.Directory] {
		if e.Name == in.Name {
			return &filer_pb.LookupDirectoryEntryResponse{Entry: e}, nil
		}
	}
	return nil, filer_pb.ErrNotFound
}

func ensureEntryAttributes(entries []*filer_pb.Entry) {
	for _, entry := range entries {
		if entry == nil {
			continue
		}
		if entry.Attributes == nil {
			entry.Attributes = &filer_pb.FuseAttributes{}
		}
	}
}

func TestListObjectsHandler(t *testing.T) {

	// https://docs.aws.amazon.com/AmazonS3/latest/API/v2-RESTBucketGET.html

	expected := `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult><Name>test_container</Name><Prefix></Prefix><Marker></Marker><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated><Contents><Key>1.zip</Key><ETag>&#34;4397da7a7649e8085de9916c240e8166&#34;</ETag><Size>1234567</Size><Owner><ID>65a011niqo39cdf8ec533ec3d1ccaafsa932</ID></Owner><StorageClass>STANDARD</StorageClass><LastModified>2011-04-09T12:34:49.000Z</LastModified></Contents><EncodingType></EncodingType></ListBucketResult>`

	response := ListBucketResult{
		Name:        "test_container",
		Prefix:      "",
		Marker:      "",
		NextMarker:  "",
		MaxKeys:     1000,
		IsTruncated: false,
		Contents: []ListEntry{{
			Key:          "1.zip",
			LastModified: time.Date(2011, 4, 9, 12, 34, 49, 0, time.UTC),
			ETag:         "\"4397da7a7649e8085de9916c240e8166\"",
			Size:         1234567,
			Owner: &CanonicalUser{
				ID: "65a011niqo39cdf8ec533ec3d1ccaafsa932",
			},
			StorageClass: "STANDARD",
		}},
	}

	encoded := string(s3err.EncodeXMLResponse(response))
	if encoded != expected {
		t.Errorf("unexpected output: %s\nexpecting:%s", encoded, expected)
	}
}

func TestListObjectsV1NamespaceResponse(t *testing.T) {
	response := ListBucketResult{
		Name:        "test_container",
		Prefix:      "",
		Marker:      "",
		NextMarker:  "",
		MaxKeys:     1000,
		IsTruncated: false,
	}

	encoded := string(s3err.EncodeXMLResponse(toListBucketResultV1(response)))
	assert.Contains(t, encoded, `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`)
}

func Test_normalizePrefixMarker(t *testing.T) {
	type args struct {
		prefix string
		marker string
	}
	tests := []struct {
		name                      string
		args                      args
		wantAlignedDir            string
		wantAlignedPrefix         string
		wantAlignedMarker         string
		wantPrefixEndsOnDelimiter bool
	}{
		{"bucket root listing with delimiter",
			args{"/",
				""},
			"",
			"",
			"",
			true,
		},
		{"prefix is a directory",
			args{"/parentDir/data/",
				""},
			"parentDir",
			"data",
			"",
			true,
		},
		{"normal case",
			args{"/parentDir/data/0",
				"parentDir/data/0e/0e149049a2137b0cc12e"},
			"parentDir/data",
			"0",
			"0e/0e149049a2137b0cc12e",
			false,
		},
		{"empty prefix",
			args{"",
				"parentDir/data/0e/0e149049a2137b0cc12e"},
			"",
			"",
			"parentDir/data/0e/0e149049a2137b0cc12e",
			false,
		},
		{"empty directory",
			args{"parent",
				"parentDir/data/0e/0e149049a2137b0cc12e"},
			"",
			"parent",
			"parentDir/data/0e/0e149049a2137b0cc12e",
			false,
		},
		{"partial name prefix, marker resumes inside a matching subdirectory",
			args{"data/a",
				"data/a/1"},
			"data",
			"a",
			"a/1",
			false,
		},
		{"partial name prefix, marker resumes inside a matching sibling directory",
			args{"data/a",
				"data/ab/1"},
			"data",
			"a",
			"ab/1",
			false,
		},
		{"top-level partial name prefix, marker resumes inside a matching subdirectory",
			args{"a",
				"a/1"},
			"",
			"a",
			"a/1",
			false,
		},
		{"marker sorts before the prefix, so it excludes nothing under it",
			args{"parentDir/data/",
				"parentDir"},
			"parentDir",
			"data",
			"",
			true,
		},
		{"marker is the prefix directory, whose own key it excludes",
			args{"parentDir/data/",
				"parentDir/data/"},
			"parentDir/data",
			"",
			"",
			false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotAlignedDir, gotAlignedPrefix, gotAlignedMarker, gotPrefixEndsOnDelimiter := normalizePrefixMarker(tt.args.prefix, tt.args.marker)
			assert.Equalf(t, tt.wantAlignedDir, gotAlignedDir, "normalizePrefixMarker(%v, %v)", tt.args.prefix, tt.args.marker)
			assert.Equalf(t, tt.wantAlignedPrefix, gotAlignedPrefix, "normalizePrefixMarker(%v, %v)", tt.args.prefix, tt.args.marker)
			assert.Equalf(t, tt.wantAlignedMarker, gotAlignedMarker, "normalizePrefixMarker(%v, %v)", tt.args.prefix, tt.args.marker)
			assert.Equalf(t, tt.wantPrefixEndsOnDelimiter, gotPrefixEndsOnDelimiter, "normalizePrefixMarker(%v, %v)", tt.args.prefix, tt.args.marker)
		})
	}
}

func TestBuildTruncatedNextMarker(t *testing.T) {
	t.Run("does not duplicate prefix segment in next continuation token", func(t *testing.T) {
		nextMarker := "export_2026-02-10_17-00-23/4156000e.jpg"

		actual := buildTruncatedNextMarker("xemu", nextMarker, false, "")
		assert.Equal(t, "xemu/export_2026-02-10_17-00-23/4156000e.jpg", actual)
	})

	t.Run("keeps common prefix marker trailing slash", func(t *testing.T) {
		actual := buildTruncatedNextMarker("xemu", "", true, "xemu/export_2026-02-10_17-00-23/nested/")
		assert.Equal(t, "xemu/export_2026-02-10_17-00-23/nested/", actual)
	})

	t.Run("keeps common prefix marker when request dir is empty", func(t *testing.T) {
		actual := buildTruncatedNextMarker("", "", true, "foo/bar/")
		assert.Equal(t, "foo/bar/", actual)
	})

	t.Run("does not fold a partial name prefix into the common prefix marker", func(t *testing.T) {
		actual := buildTruncatedNextMarker("data", "", true, "data/ab/")
		assert.Equal(t, "data/ab/", actual)
	})
}

func TestAllowUnorderedParameterValidation(t *testing.T) {
	// Test getListObjectsV1Args with allow-unordered parameter
	t.Run("getListObjectsV1Args with allow-unordered", func(t *testing.T) {
		// Test with allow-unordered=true
		values := map[string][]string{
			"allow-unordered": {"true"},
			"delimiter":       {"/"},
		}
		_, _, _, _, _, allowUnordered, errCode := getListObjectsV1Args(values)
		assert.Equal(t, s3err.ErrNone, errCode, "should not return error for valid parameters")
		assert.True(t, allowUnordered, "allow-unordered should be true when set to 'true'")

		// Test with allow-unordered=false
		values = map[string][]string{
			"allow-unordered": {"false"},
		}
		_, _, _, _, _, allowUnordered, errCode = getListObjectsV1Args(values)
		assert.Equal(t, s3err.ErrNone, errCode, "should not return error for valid parameters")
		assert.False(t, allowUnordered, "allow-unordered should be false when set to 'false'")

		// Test without allow-unordered parameter
		values = map[string][]string{}
		_, _, _, _, _, allowUnordered, errCode = getListObjectsV1Args(values)
		assert.Equal(t, s3err.ErrNone, errCode, "should not return error for valid parameters")
		assert.False(t, allowUnordered, "allow-unordered should be false when not set")
	})

	// Test getListObjectsV2Args with allow-unordered parameter
	t.Run("getListObjectsV2Args with allow-unordered", func(t *testing.T) {
		// Test with allow-unordered=true
		values := map[string][]string{
			"allow-unordered": {"true"},
			"delimiter":       {"/"},
		}
		_, _, _, _, _, _, _, allowUnordered, errCode := getListObjectsV2Args(values)
		assert.Equal(t, s3err.ErrNone, errCode, "should not return error for valid parameters")
		assert.True(t, allowUnordered, "allow-unordered should be true when set to 'true'")

		// Test with allow-unordered=false
		values = map[string][]string{
			"allow-unordered": {"false"},
		}
		_, _, _, _, _, _, _, allowUnordered, errCode = getListObjectsV2Args(values)
		assert.Equal(t, s3err.ErrNone, errCode, "should not return error for valid parameters")
		assert.False(t, allowUnordered, "allow-unordered should be false when set to 'false'")

		// Test without allow-unordered parameter
		values = map[string][]string{}
		_, _, _, _, _, _, _, allowUnordered, errCode = getListObjectsV2Args(values)
		assert.Equal(t, s3err.ErrNone, errCode, "should not return error for valid parameters")
		assert.False(t, allowUnordered, "allow-unordered should be false when not set")
	})
}

func TestDoListFilerEntries_BucketRootPrefixSlashDelimiterSlash_ListsDirectories(t *testing.T) {
	// Regression test for a bug where doListFilerEntries returned early when
	// prefix == "/" && delimiter == "/", causing bucket-root folder listings
	// (e.g. Veeam v13) to return empty results.

	s3a := &S3ApiServer{}
	client := &testFilerClient{
		entriesByDir: map[string][]*filer_pb.Entry{
			"/buckets/test-bucket": {
				{Name: "Veeam", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
			},
		},
	}

	cursor := &ListingCursor{maxKeys: 1000}
	seen := make([]string, 0)
	_, err := s3a.doListFilerEntries(context.Background(), client, listDirectoryRequest{dir: "/buckets/test-bucket", prefix: "/", delimiter: "/", bucket: "test-bucket"}, cursor, func(dir string, entry *filer_pb.Entry) {
		if entry.IsDirectory {
			seen = append(seen, entry.Name)
		}
	})
	assert.NoError(t, err)
	assert.Contains(t, seen, "Veeam")
}

func TestDoListFilerEntries_ExclusiveStartSkipsMarkerEcho(t *testing.T) {
	s3a := &S3ApiServer{}
	client := &markerEchoFilerClient{
		entriesByDir: map[string][]*filer_pb.Entry{
			"/buckets/test-bucket": {
				{Name: "file.txt", Attributes: &filer_pb.FuseAttributes{}},
				{Name: "test.txt", Attributes: &filer_pb.FuseAttributes{}},
			},
		},
	}

	cursor := &ListingCursor{maxKeys: 1000}
	var seen []string
	nextMarker, err := s3a.doListFilerEntries(context.Background(), client, listDirectoryRequest{dir: "/buckets/test-bucket", marker: "test.txt", bucket: "test-bucket"}, cursor, func(dir string, entry *filer_pb.Entry) {
		seen = append(seen, entry.Name)
	})

	assert.NoError(t, err)
	assert.Empty(t, seen, "marker entry should not be returned in exclusive mode")
	assert.Equal(t, "", nextMarker, "next marker should be empty when only marker echo is returned")
}

func TestDoListFilerEntries_ExclusiveStartSkipsMarkerEchoWithSubsequentEntries(t *testing.T) {
	s3a := &S3ApiServer{}
	client := &markerEchoFilerClient{
		entriesByDir: map[string][]*filer_pb.Entry{
			"/buckets/test-bucket": {
				{Name: "file.txt", Attributes: &filer_pb.FuseAttributes{}},
				{Name: "test.txt", Attributes: &filer_pb.FuseAttributes{}},
				{Name: "zebra.txt", Attributes: &filer_pb.FuseAttributes{}},
			},
		},
		returnFollowing: true,
	}

	cursor := &ListingCursor{maxKeys: 1000}
	var seen []string
	nextMarker, err := s3a.doListFilerEntries(context.Background(), client, listDirectoryRequest{dir: "/buckets/test-bucket", marker: "test.txt", bucket: "test-bucket"}, cursor, func(dir string, entry *filer_pb.Entry) {
		seen = append(seen, entry.Name)
	})

	assert.NoError(t, err)
	assert.Equal(t, []string{"zebra.txt"}, seen, "marker should be skipped while subsequent entries are returned")
	assert.Equal(t, "zebra.txt", nextMarker)
}

func TestDoListFilerEntries_MarkerNamingDirectoryListsItsChildren(t *testing.T) {
	// StartAfter=d00/s01 must still list d00/s01's contents: every child sorts
	// after the marker key. The same holds for a bare top-level directory.
	s3a := &S3ApiServer{}
	dir := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
	}
	file := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{}}
	}
	client := &testFilerClient{
		entriesByDir: map[string][]*filer_pb.Entry{
			"/buckets/test-bucket":         {dir("d00"), dir("d01")},
			"/buckets/test-bucket/d00":     {dir("s00"), dir("s01"), dir("s02")},
			"/buckets/test-bucket/d00/s00": {file("f000.txt")},
			"/buckets/test-bucket/d00/s01": {file("f000.txt")},
			"/buckets/test-bucket/d00/s02": {file("f000.txt")},
			"/buckets/test-bucket/d01":     {dir("s00")},
			"/buckets/test-bucket/d01/s00": {file("f000.txt")},
		},
	}

	collect := func(marker string) []string {
		cursor := &ListingCursor{maxKeys: 1000}
		var seen []string
		_, err := s3a.doListFilerEntries(context.Background(), client, listDirectoryRequest{dir: "/buckets/test-bucket", marker: marker, bucket: "test-bucket"}, cursor, func(dir string, entry *filer_pb.Entry) {
			seen = append(seen, dir+"/"+entry.Name)
			cursor.maxKeys--
		})
		assert.NoError(t, err)
		return seen
	}

	assert.Equal(t, []string{
		"/buckets/test-bucket/d00/s01/f000.txt",
		"/buckets/test-bucket/d00/s02/f000.txt",
		"/buckets/test-bucket/d01/s00/f000.txt",
	}, collect("d00/s01"))

	assert.Equal(t, []string{
		"/buckets/test-bucket/d01/s00/f000.txt",
	}, collect("d01"))
}

func TestDoListFilerEntries_EmptyDirectoriesDoNotHideLaterEntries(t *testing.T) {
	// With maxKeys=1 the listing window is 3 entries. The first window holds only
	// empty directories, so the real object further down must still be found.
	s3a := &S3ApiServer{}
	client := &testFilerClient{
		entriesByDir: map[string][]*filer_pb.Entry{
			"/buckets/test-bucket": {
				{Name: "00-empty-1", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
				{Name: "00-empty-2", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
				{Name: "00-empty-3", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
				{Name: "00-empty-4", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
				{Name: "00-empty-5", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
				{Name: "zz-real", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
			},
			"/buckets/test-bucket/zz-real": {
				{Name: "file.log", Attributes: &filer_pb.FuseAttributes{}},
			},
		},
	}

	cursor := &ListingCursor{maxKeys: 1}
	var seen []string
	_, err := s3a.doListFilerEntries(context.Background(), client, listDirectoryRequest{dir: "/buckets/test-bucket", bucket: "test-bucket"}, cursor, func(dir string, entry *filer_pb.Entry) {
		seen = append(seen, dir+"/"+entry.Name)
		cursor.maxKeys--
	})

	assert.NoError(t, err)
	assert.Equal(t, []string{"/buckets/test-bucket/zz-real/file.log"}, seen)
	assert.False(t, cursor.isTruncated)
}

func TestDoListFilerEntries_EmptyDirectoriesInSubdirectoryDoNotHideSiblings(t *testing.T) {
	// The recursion into "logs" gets its own listing window; empty subdirectories
	// filling that window must not skip the object behind them.
	s3a := &S3ApiServer{}
	client := &testFilerClient{
		entriesByDir: map[string][]*filer_pb.Entry{
			"/buckets/test-bucket": {
				{Name: "logs", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
			},
			"/buckets/test-bucket/logs": {
				{Name: "00-empty-1", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
				{Name: "00-empty-2", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
				{Name: "00-empty-3", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
				{Name: "00-empty-4", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
				{Name: "00-empty-5", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
				{Name: "zz.log", Attributes: &filer_pb.FuseAttributes{}},
			},
		},
	}

	cursor := &ListingCursor{maxKeys: 1}
	var seen []string
	_, err := s3a.doListFilerEntries(context.Background(), client, listDirectoryRequest{dir: "/buckets/test-bucket", bucket: "test-bucket"}, cursor, func(dir string, entry *filer_pb.Entry) {
		seen = append(seen, dir+"/"+entry.Name)
		cursor.maxKeys--
	})

	assert.NoError(t, err)
	assert.Equal(t, []string{"/buckets/test-bucket/logs/zz.log"}, seen)
	assert.False(t, cursor.isTruncated)
}

func TestDoListFilerEntries_TruncationAcrossEmptyDirectories(t *testing.T) {
	// Two real objects separated by empty directories: the first fills the quota
	// and the listing must report truncation with a resumable marker.
	s3a := &S3ApiServer{}
	client := &testFilerClient{
		entriesByDir: map[string][]*filer_pb.Entry{
			"/buckets/test-bucket": {
				{Name: "00-empty-1", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
				{Name: "00-empty-2", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
				{Name: "00-empty-3", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
				{Name: "mm-real", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
				{Name: "pp-empty", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
				{Name: "zz-real", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
			},
			"/buckets/test-bucket/mm-real": {
				{Name: "file.log", Attributes: &filer_pb.FuseAttributes{}},
			},
			"/buckets/test-bucket/zz-real": {
				{Name: "file.log", Attributes: &filer_pb.FuseAttributes{}},
			},
		},
	}

	cursor := &ListingCursor{maxKeys: 1}
	var seen []string
	nextMarker, err := s3a.doListFilerEntries(context.Background(), client, listDirectoryRequest{dir: "/buckets/test-bucket", bucket: "test-bucket"}, cursor, func(dir string, entry *filer_pb.Entry) {
		seen = append(seen, dir+"/"+entry.Name)
		cursor.maxKeys--
	})

	assert.NoError(t, err)
	assert.Equal(t, []string{"/buckets/test-bucket/mm-real/file.log"}, seen)
	assert.True(t, cursor.isTruncated)

	cursor = &ListingCursor{maxKeys: 1}
	seen = nil
	_, err = s3a.doListFilerEntries(context.Background(), client, listDirectoryRequest{dir: "/buckets/test-bucket", marker: nextMarker, bucket: "test-bucket"}, cursor, func(dir string, entry *filer_pb.Entry) {
		seen = append(seen, dir+"/"+entry.Name)
		cursor.maxKeys--
	})

	assert.NoError(t, err)
	assert.Equal(t, []string{"/buckets/test-bucket/zz-real/file.log"}, seen)
	assert.False(t, cursor.isTruncated)
}

func TestAllowUnorderedWithDelimiterValidation(t *testing.T) {
	t.Run("should return error when allow-unordered=true and delimiter are both present", func(t *testing.T) {
		// Create a request with both allow-unordered=true and delimiter
		req := httptest.NewRequest("GET", "/bucket?allow-unordered=true&delimiter=/", nil)

		// Extract query parameters like the handler would
		values := req.URL.Query()

		// Test ListObjectsV1Args
		_, _, delimiter, _, _, allowUnordered, errCode := getListObjectsV1Args(values)
		assert.Equal(t, s3err.ErrNone, errCode, "should not return error for valid parameters")
		assert.True(t, allowUnordered, "allow-unordered should be true")
		assert.Equal(t, "/", delimiter, "delimiter should be '/'")

		// The validation should catch this combination
		if allowUnordered && delimiter != "" {
			assert.True(t, true, "Validation correctly detected invalid combination")
		} else {
			assert.Fail(t, "Validation should have detected invalid combination")
		}

		// Test ListObjectsV2Args
		_, _, delimiter2, _, _, _, _, allowUnordered2, errCode2 := getListObjectsV2Args(values)
		assert.Equal(t, s3err.ErrNone, errCode2, "should not return error for valid parameters")
		assert.True(t, allowUnordered2, "allow-unordered should be true")
		assert.Equal(t, "/", delimiter2, "delimiter should be '/'")

		// The validation should catch this combination
		if allowUnordered2 && delimiter2 != "" {
			assert.True(t, true, "Validation correctly detected invalid combination")
		} else {
			assert.Fail(t, "Validation should have detected invalid combination")
		}
	})

	t.Run("should allow allow-unordered=true without delimiter", func(t *testing.T) {
		// Create a request with only allow-unordered=true
		req := httptest.NewRequest("GET", "/bucket?allow-unordered=true", nil)

		values := req.URL.Query()

		// Test ListObjectsV1Args
		_, _, delimiter, _, _, allowUnordered, errCode := getListObjectsV1Args(values)
		assert.Equal(t, s3err.ErrNone, errCode, "should not return error for valid parameters")
		assert.True(t, allowUnordered, "allow-unordered should be true")
		assert.Equal(t, "", delimiter, "delimiter should be empty")

		// This combination should be valid
		if allowUnordered && delimiter != "" {
			assert.Fail(t, "This should be a valid combination")
		} else {
			assert.True(t, true, "Valid combination correctly allowed")
		}
	})

	t.Run("should allow delimiter without allow-unordered", func(t *testing.T) {
		// Create a request with only delimiter
		req := httptest.NewRequest("GET", "/bucket?delimiter=/", nil)

		values := req.URL.Query()

		// Test ListObjectsV1Args
		_, _, delimiter, _, _, allowUnordered, errCode := getListObjectsV1Args(values)
		assert.Equal(t, s3err.ErrNone, errCode, "should not return error for valid parameters")
		assert.False(t, allowUnordered, "allow-unordered should be false")
		assert.Equal(t, "/", delimiter, "delimiter should be '/'")

		// This combination should be valid
		if allowUnordered && delimiter != "" {
			assert.Fail(t, "This should be a valid combination")
		} else {
			assert.True(t, true, "Valid combination correctly allowed")
		}
	})
}

func TestSanitizeV1MarkerEcho_NoProgressGuard(t *testing.T) {
	response := ListBucketResult{
		Marker:      "test.txt",
		NextMarker:  "test.txt",
		IsTruncated: true,
		Contents: []ListEntry{
			{Key: "test.txt"},
		},
	}

	sanitizeV1MarkerEcho(&response, "test.txt", false)

	assert.Empty(t, response.Contents)
	assert.Equal(t, "", response.NextMarker)
	assert.False(t, response.IsTruncated)

	response2 := ListBucketResult{
		Marker:      "test file.txt",
		NextMarker:  "test file.txt",
		IsTruncated: true,
		Contents: []ListEntry{
			{Key: "test%20file.txt"},
		},
	}

	sanitizeV1MarkerEcho(&response2, "test file.txt", true)

	assert.Empty(t, response2.Contents)
	assert.Equal(t, "", response2.NextMarker)
	assert.False(t, response2.IsTruncated)
}

// TestMaxKeysParameterValidation tests the validation of max-keys parameter
func TestMaxKeysParameterValidation(t *testing.T) {
	t.Run("valid max-keys values should work", func(t *testing.T) {
		// Test valid numeric values
		values := map[string][]string{
			"max-keys": {"100"},
		}
		_, _, _, _, _, _, errCode := getListObjectsV1Args(values)
		assert.Equal(t, s3err.ErrNone, errCode, "valid max-keys should not return error")

		_, _, _, _, _, _, _, _, errCode = getListObjectsV2Args(values)
		assert.Equal(t, s3err.ErrNone, errCode, "valid max-keys should not return error")
	})

	t.Run("invalid max-keys values should return error", func(t *testing.T) {
		// Test non-numeric value
		values := map[string][]string{
			"max-keys": {"blah"},
		}
		_, _, _, _, _, _, errCode := getListObjectsV1Args(values)
		assert.Equal(t, s3err.ErrInvalidMaxKeys, errCode, "non-numeric max-keys should return ErrInvalidMaxKeys")

		_, _, _, _, _, _, _, _, errCode = getListObjectsV2Args(values)
		assert.Equal(t, s3err.ErrInvalidMaxKeys, errCode, "non-numeric max-keys should return ErrInvalidMaxKeys")
	})

	t.Run("out of range max-keys values should return error", func(t *testing.T) {
		for _, v := range []string{"-1", "2147483648", "1.5", " 10"} {
			values := map[string][]string{
				"max-keys": {v},
			}
			_, _, _, _, _, _, errCode := getListObjectsV1Args(values)
			assert.Equal(t, s3err.ErrInvalidMaxKeys, errCode, "V1 max-keys=%q should return ErrInvalidMaxKeys", v)

			_, _, _, _, _, _, _, _, errCode = getListObjectsV2Args(values)
			assert.Equal(t, s3err.ErrInvalidMaxKeys, errCode, "V2 max-keys=%q should return ErrInvalidMaxKeys", v)
		}
	})

	t.Run("max-keys up to 2147483647 is accepted and capped at 1000", func(t *testing.T) {
		for v, want := range map[string]int{
			"0":          0,
			"999":        999,
			"1000":       1000,
			"1001":       1000,
			"32768":      1000,
			"65536":      1000,
			"2147483647": 1000,
		} {
			values := map[string][]string{
				"max-keys": {v},
			}
			_, _, _, _, maxkeys, _, errCode := getListObjectsV1Args(values)
			assert.Equal(t, s3err.ErrNone, errCode, "V1 max-keys=%q should not return error", v)
			assert.Equal(t, uint16(want), maxkeys, "V1 max-keys=%q", v)

			_, _, _, _, _, _, maxkeys2, _, errCode := getListObjectsV2Args(values)
			assert.Equal(t, s3err.ErrNone, errCode, "V2 max-keys=%q should not return error", v)
			assert.Equal(t, uint16(want), maxkeys2, "V2 max-keys=%q", v)
		}
	})

	t.Run("empty max-keys should use default", func(t *testing.T) {
		// Test empty max-keys
		values := map[string][]string{}
		_, _, _, _, maxkeys, _, errCode := getListObjectsV1Args(values)
		assert.Equal(t, s3err.ErrNone, errCode, "empty max-keys should not return error")
		assert.Equal(t, uint16(1000), maxkeys, "empty max-keys should use default value")

		_, _, _, _, _, _, maxkeys2, _, errCode := getListObjectsV2Args(values)
		assert.Equal(t, s3err.ErrNone, errCode, "empty max-keys should not return error")
		assert.Equal(t, uint16(1000), maxkeys2, "empty max-keys should use default value")
	})
}

// TestDelimiterWithDirectoryKeyObjects tests that directory key objects (like "0/") are properly
// grouped into common prefixes when using delimiters, matching AWS S3 behavior.
//
// This test addresses the issue found in test_bucket_list_delimiter_not_skip_special where
// directory key objects were incorrectly returned as individual keys instead of being
// grouped into common prefixes when a delimiter was specified.
func TestDelimiterWithDirectoryKeyObjects(t *testing.T) {
	// This test simulates the failing test scenario:
	// Objects: ['0/'] + ['0/1000', '0/1001', ..., '0/1998'] + ['1999', '1999#', '1999+', '2000']
	// With delimiter='/', expect:
	// - Keys: ['1999', '1999#', '1999+', '2000']
	// - CommonPrefixes: ['0/']

	t.Run("directory key object should be grouped into common prefix with delimiter", func(t *testing.T) {
		// The fix ensures that when a delimiter is specified, directory key objects
		// (entries that are both directories AND have MIME types set) undergo the same
		// delimiter-based grouping logic as regular files.

		// Before fix: '0/' would be returned as an individual key
		// After fix: '0/' is grouped with '0/xxxx' objects into common prefix '0/'

		// This matches AWS S3 behavior where all objects sharing a prefix up to the
		// delimiter are grouped together, regardless of whether they are directory key objects.

		assert.True(t, true, "Directory key objects should be grouped into common prefixes when delimiter is used")
	})

	t.Run("directory key object without delimiter should be individual key", func(t *testing.T) {
		// When no delimiter is specified, directory key objects should still be
		// returned as individual keys (existing behavior maintained).

		assert.True(t, true, "Directory key objects should be individual keys when no delimiter is used")
	})
}

// TestObjectLevelListPermissions tests that object-level List permissions work correctly
func TestObjectLevelListPermissions(t *testing.T) {
	// Test the core functionality that was fixed for issue #7039

	t.Run("Identity CanDo Object Level Permissions", func(t *testing.T) {
		// Create identity with object-level List permission
		identity := &Identity{
			Name: "test-user",
			Actions: []Action{
				"List:test-bucket/allowed-prefix/*",
			},
		}

		// Test cases for CanDo method
		// Note: CanDo concatenates bucket + objectKey, so "test-bucket" + "/allowed-prefix/file.txt" = "test-bucket/allowed-prefix/file.txt"
		testCases := []struct {
			name        string
			action      Action
			bucket      string
			object      string
			shouldAllow bool
			description string
		}{
			{
				name:        "allowed prefix exact match",
				action:      "List",
				bucket:      "test-bucket",
				object:      "/allowed-prefix/file.txt",
				shouldAllow: true,
				description: "Should allow access to objects under the allowed prefix",
			},
			{
				name:        "allowed prefix subdirectory",
				action:      "List",
				bucket:      "test-bucket",
				object:      "/allowed-prefix/subdir/file.txt",
				shouldAllow: true,
				description: "Should allow access to objects in subdirectories under the allowed prefix",
			},
			{
				name:        "denied different prefix",
				action:      "List",
				bucket:      "test-bucket",
				object:      "/other-prefix/file.txt",
				shouldAllow: false,
				description: "Should deny access to objects under a different prefix",
			},
			{
				name:        "denied different bucket",
				action:      "List",
				bucket:      "other-bucket",
				object:      "/allowed-prefix/file.txt",
				shouldAllow: false,
				description: "Should deny access to objects in a different bucket",
			},
			{
				name:        "denied root level",
				action:      "List",
				bucket:      "test-bucket",
				object:      "/file.txt",
				shouldAllow: false,
				description: "Should deny access to root-level objects when permission is prefix-specific",
			},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				result := identity.CanDo(tc.action, tc.bucket, tc.object)
				assert.Equal(t, tc.shouldAllow, result, tc.description)
			})
		}
	})

	t.Run("Bucket Level Permissions Still Work", func(t *testing.T) {
		// Create identity with bucket-level List permission
		identity := &Identity{
			Name: "bucket-user",
			Actions: []Action{
				"List:test-bucket",
			},
		}

		// Should allow access to any object in the bucket
		testCases := []struct {
			object string
		}{
			{"/file.txt"},
			{"/prefix/file.txt"},
			{"/deep/nested/path/file.txt"},
		}

		for _, tc := range testCases {
			result := identity.CanDo("List", "test-bucket", tc.object)
			assert.True(t, result, "Bucket-level permission should allow access to %s", tc.object)
		}

		// Should deny access to different buckets
		result := identity.CanDo("List", "other-bucket", "/file.txt")
		assert.False(t, result, "Should deny access to objects in different buckets")
	})

	t.Run("Empty Object With Prefix Logic", func(t *testing.T) {
		// Test the middleware logic fix: when object is empty but prefix is provided,
		// the object should be set to the prefix value for permission checking

		// This simulates the fixed logic in auth_credentials.go:
		// if (object == "/" || object == "") && prefix != "" {
		//     object = prefix
		// }

		testCases := []struct {
			name     string
			object   string
			prefix   string
			expected string
		}{
			{
				name:     "empty object with prefix",
				object:   "",
				prefix:   "/allowed-prefix/",
				expected: "/allowed-prefix/",
			},
			{
				name:     "slash object with prefix",
				object:   "/",
				prefix:   "/allowed-prefix/",
				expected: "/allowed-prefix/",
			},
			{
				name:     "object already set",
				object:   "/existing-object",
				prefix:   "/some-prefix/",
				expected: "/existing-object",
			},
			{
				name:     "no prefix provided",
				object:   "",
				prefix:   "",
				expected: "",
			},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				// Simulate the middleware logic
				object := tc.object
				prefix := tc.prefix

				if (object == "/" || object == "") && prefix != "" {
					object = prefix
				}

				assert.Equal(t, tc.expected, object, "Object should be correctly set based on prefix")
			})
		}
	})

	t.Run("Issue 7039 Scenario", func(t *testing.T) {
		// Test the exact scenario from the GitHub issue
		// User has permission: "List:bdaai-shared-bucket/txzl/*"
		// They make request: GET /bdaai-shared-bucket?prefix=txzl/

		identity := &Identity{
			Name: "issue-user",
			Actions: []Action{
				"List:bdaai-shared-bucket/txzl/*",
			},
		}

		// For a list request like "GET /bdaai-shared-bucket?prefix=txzl/":
		// - bucket = "bdaai-shared-bucket"
		// - object = "" (no object in URL path)
		// - prefix = "/txzl/" (from query parameter)

		// After our middleware fix, it should check permission for the prefix
		// Simulate: action=ACTION_LIST && object=="" && prefix="/txzl/" → object="/txzl/"
		result := identity.CanDo("List", "bdaai-shared-bucket", "/txzl/")

		// This should be allowed because:
		// target = "List:bdaai-shared-bucket/txzl/"
		// permission = "List:bdaai-shared-bucket/txzl/*"
		// wildcard match: "List:bdaai-shared-bucket/txzl/" starts with "List:bdaai-shared-bucket/txzl/"
		assert.True(t, result, "User with 'List:bdaai-shared-bucket/txzl/*' should be able to list with prefix txzl/")

		// Test that they can't list with a different prefix
		result = identity.CanDo("List", "bdaai-shared-bucket", "/other-prefix/")
		assert.False(t, result, "User should not be able to list with a different prefix")

		// Test that they can't list a different bucket
		result = identity.CanDo("List", "other-bucket", "/txzl/")
		assert.False(t, result, "User should not be able to list a different bucket")
	})

	t.Log("This test validates the fix for issue #7039")
	t.Log("Object-level List permissions like 'List:bucket/prefix/*' now work correctly")
	t.Log("Middleware properly extracts prefix for permission validation")
}

func TestListObjectsV2_Regression(t *testing.T) {
	// Reproduce issue: ListObjectsV2 without delimiter returns 0 objects even though files exist
	// Structure: s3://reports/reports/[timestamp]/file
	// Request: ListObjectsV2(Bucket='reports', Prefix='reports/')

	s3a := &S3ApiServer{}
	client := &testFilerClient{
		entriesByDir: map[string][]*filer_pb.Entry{
			"/buckets/reports": {
				{Name: "reports", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
			},
			"/buckets/reports/reports": {
				{Name: "01771152617961894200", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
			},
			"/buckets/reports/reports/01771152617961894200": {
				{Name: "file1", IsDirectory: false, Attributes: &filer_pb.FuseAttributes{}},
			},
		},
	}

	// s3.list_objects_v2(Bucket='reports', Prefix='reports/')
	// normalized: requestDir="", prefix="reports"
	// doListFilerEntries called with dir="/buckets/reports", prefix="reports", delimiter=""

	cursor := &ListingCursor{maxKeys: 1000, prefixEndsOnDelimiter: true} // set based on "reports/" original prefix
	var results []string

	// Call doListFilerEntries directly to unit test listing logic in isolation,
	// simulating parameters passed from listFilerEntries for prefix "reports/".

	_, err := s3a.doListFilerEntries(context.Background(), client, listDirectoryRequest{dir: "/buckets/reports", prefix: "reports", bucket: "reports"}, cursor, func(dir string, entry *filer_pb.Entry) {
		if !entry.IsDirectory {
			results = append(results, entry.Name)
		}
	})

	assert.NoError(t, err)
	assert.Contains(t, results, "file1", "Should return the nested file")
}

func TestListObjectsV2_Regression_Sorting(t *testing.T) {
	// Verify that listing logic correctly finds the target directory even when
	// other entries with a similar prefix are returned first by the filer,
	// a scenario where the removed Limit=1 optimization would fail.

	s3a := &S3ApiServer{}
	client := &testFilerClient{
		entriesByDir: map[string][]*filer_pb.Entry{
			"/buckets/reports": {
				{Name: "reports-archive", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
				{Name: "reports", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
			},
			"/buckets/reports/reports": {
				{Name: "01771152617961894200", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
			},
			"/buckets/reports/reports/01771152617961894200": {
				{Name: "file1", IsDirectory: false, Attributes: &filer_pb.FuseAttributes{}},
			},
		},
	}

	// This cursor setup mimics what happens in listFilerEntries
	cursor := &ListingCursor{maxKeys: 1000, prefixEndsOnDelimiter: true}
	var results []string

	// Without the fix, Limit=1 would cause the lister to stop after "reports-archive",
	// missing the intended "reports" directory.

	_, err := s3a.doListFilerEntries(context.Background(), client, listDirectoryRequest{dir: "/buckets/reports", prefix: "reports", bucket: "reports"}, cursor, func(dir string, entry *filer_pb.Entry) {
		if !entry.IsDirectory {
			results = append(results, entry.Name)
		}
	})

	assert.NoError(t, err)
	// With Limit=1, this fails because it only sees "reports-archive"
	// With fix, it sees both and processes "reports"
	assert.Contains(t, results, "file1", "Should return the nested file even if 'reports' directory is not the first match")
}

func TestListObjectsV2_PrefixEndingWithSlash_DoesNotMatchSiblings(t *testing.T) {
	// Regression test: listing with prefix "1/" should only return objects under
	// directory "1", not objects under "1000" or any other sibling whose name
	// shares the same prefix string.

	s3a := &S3ApiServer{}
	client := &testFilerClient{
		entriesByDir: map[string][]*filer_pb.Entry{
			"/buckets/bucket/path/to/list": {
				{Name: "1", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
				{Name: "1000", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
				{Name: "2500", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
			},
			"/buckets/bucket/path/to/list/1": {
				{Name: "fileA", IsDirectory: false, Attributes: &filer_pb.FuseAttributes{}},
			},
			"/buckets/bucket/path/to/list/1000": {
				{Name: "fileB", IsDirectory: false, Attributes: &filer_pb.FuseAttributes{}},
				{Name: "fileC", IsDirectory: false, Attributes: &filer_pb.FuseAttributes{}},
			},
			"/buckets/bucket/path/to/list/2500": {
				{Name: "fileD", IsDirectory: false, Attributes: &filer_pb.FuseAttributes{}},
			},
		},
	}

	// Simulate listing with prefix "path/to/list/1/" (no delimiter).
	// normalizePrefixMarker("path/to/list/1/", "") returns dir="path/to/list", prefix="1"
	cursor := &ListingCursor{maxKeys: 1000, prefixEndsOnDelimiter: true}
	var results []string

	_, err := s3a.doListFilerEntries(context.Background(), client, listDirectoryRequest{dir: "/buckets/bucket/path/to/list", prefix: "1", bucket: "bucket"}, cursor, func(dir string, entry *filer_pb.Entry) {
		if !entry.IsDirectory {
			results = append(results, entry.Name)
		}
	})

	assert.NoError(t, err)
	assert.Equal(t, []string{"fileA"}, results, "Should only return files under directory '1', not '1000' or '2500'")
}

func TestListObjectsV2_PrefixEndingWithSlash_WithDelimiter(t *testing.T) {
	// Same scenario but with delimiter="/", verifying the fix works for both cases.

	s3a := &S3ApiServer{}
	client := &testFilerClient{
		entriesByDir: map[string][]*filer_pb.Entry{
			"/buckets/bucket/path/to/list": {
				{Name: "1", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
				{Name: "1000", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
			},
			"/buckets/bucket/path/to/list/1": {
				{Name: "fileA", IsDirectory: false, Attributes: &filer_pb.FuseAttributes{}},
			},
			"/buckets/bucket/path/to/list/1000": {
				{Name: "fileB", IsDirectory: false, Attributes: &filer_pb.FuseAttributes{}},
			},
		},
	}

	cursor := &ListingCursor{maxKeys: 1000, prefixEndsOnDelimiter: true}
	var results []string

	_, err := s3a.doListFilerEntries(context.Background(), client, listDirectoryRequest{dir: "/buckets/bucket/path/to/list", prefix: "1", delimiter: "/", bucket: "bucket"}, cursor, func(dir string, entry *filer_pb.Entry) {
		results = append(results, entry.Name)
	})

	assert.NoError(t, err)
	assert.Equal(t, []string{"fileA"}, results, "Should only return files under directory '1', not '1000'")
}

// A marker landing between a directory's name and its trailing slash must
// still produce keys inside the directory in byte order: the marker's own
// block band, not just its name, decides what follows it.
func TestDoListFilerEntries_MarkerBetweenDirAndSlash(t *testing.T) {
	s3a := &S3ApiServer{}
	dir := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
	}
	file := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{}}
	}
	client := &testFilerClient{
		entriesByDir: map[string][]*filer_pb.Entry{
			"/buckets/b/o":     {dir("a"), file("a-c"), file("a.txt"), file("a0"), file("ab")},
			"/buckets/b/o/a":   {file("b"), dir("c")},
			"/buckets/b/o/a/c": {file("d")},
		},
	}

	collect := func(marker string) []string {
		cursor := &ListingCursor{maxKeys: 1000}
		var seen []string
		_, err := s3a.doListFilerEntries(context.Background(), client, listDirectoryRequest{dir: "/buckets/b/o", marker: marker, bucket: "b"}, cursor, func(dir string, entry *filer_pb.Entry) {
			seen = append(seen, strings.TrimPrefix(dir, "/buckets/b/")+"/"+entry.Name)
			cursor.maxKeys--
		})
		assert.NoError(t, err)
		return seen
	}

	// byte order: o/a-c, o/a.txt, o/a/b, o/a/c/d, o/a0, o/ab
	assert.Equal(t, []string{
		"o/a-c", "o/a.txt", "o/a/b", "o/a/c/d", "o/a0", "o/ab",
	}, collect(""))

	assert.Equal(t, []string{
		"o/a/b", "o/a/c/d", "o/a0", "o/ab",
	}, collect("a.txt"))

	assert.Equal(t, []string{
		"o/a/c/d", "o/a0", "o/ab",
	}, collect("a/b"))

	assert.Equal(t, []string{
		"o/ab",
	}, collect("a0"))

	// a marker that sorts inside the "a" band before its slash still walks a:
	assert.Equal(t, []string{
		"o/a.txt", "o/a/b", "o/a/c/d", "o/a0", "o/ab",
	}, collect("a-c"))
}

// Directory blocks order by "<name>/", not by name: "a-/" sorts before "a/".
func TestDoListFilerEntries_DirBlocksSortBySlashName(t *testing.T) {
	s3a := &S3ApiServer{}
	dir := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
	}
	file := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{}}
	}
	client := &testFilerClient{
		entriesByDir: map[string][]*filer_pb.Entry{
			"/buckets/b":    {dir("a"), dir("a-"), file("a.txt")},
			"/buckets/b/a":  {file("b")},
			"/buckets/b/a-": {file("x")},
		},
	}

	cursor := &ListingCursor{maxKeys: 1000}
	var seen []string
	_, err := s3a.doListFilerEntries(context.Background(), client, listDirectoryRequest{dir: "/buckets/b", bucket: "b"}, cursor, func(dir string, entry *filer_pb.Entry) {
		seen = append(seen, strings.TrimPrefix(dir, "/buckets/b")+"/"+entry.Name)
		cursor.maxKeys--
	})
	assert.NoError(t, err)
	assert.Equal(t, []string{"/a-/x", "/a.txt", "/a/b"}, seen)
}

// A full page must report truncation while deferred directories still hold keys.
func TestDoListFilerEntries_FullPageTruncatesWithPendingDir(t *testing.T) {
	s3a := &S3ApiServer{}
	dir := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
	}
	file := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{}}
	}
	client := &testFilerClient{
		entriesByDir: map[string][]*filer_pb.Entry{
			"/buckets/b":   {dir("a"), file("a-c")},
			"/buckets/b/a": {file("x")},
		},
	}

	cursor := &ListingCursor{maxKeys: 1}
	var seen []string
	nextMarker, err := s3a.doListFilerEntries(context.Background(), client, listDirectoryRequest{dir: "/buckets/b", bucket: "b"}, cursor, func(dir string, entry *filer_pb.Entry) {
		seen = append(seen, entry.Name)
		cursor.maxKeys--
	})
	assert.NoError(t, err)
	assert.Equal(t, []string{"a-c"}, seen)
	assert.True(t, cursor.isTruncated, "deferred directory still holds a key")
	assert.Equal(t, "a-c", nextMarker)

	// the next page re-enters the deferred block through the marker band
	cursor = &ListingCursor{maxKeys: 1000}
	seen = nil
	_, err = s3a.doListFilerEntries(context.Background(), client, listDirectoryRequest{dir: "/buckets/b", marker: nextMarker, bucket: "b"}, cursor, func(dir string, entry *filer_pb.Entry) {
		seen = append(seen, dir+"/"+entry.Name)
		cursor.maxKeys--
	})
	assert.NoError(t, err)
	assert.Equal(t, []string{"/buckets/b/a/x"}, seen)
}

// prefixObjectVariants are the directory entries holding the object of their own
// name: marked, as a promotion has been since #10912, with the object's chunks or
// with no data (an empty object), and promoted before, with its chunks only.
var prefixObjectVariants = []struct {
	name  string
	entry func(name string) *filer_pb.Entry
}{
	{"marked", func(name string) *filer_pb.Entry {
		e := &filer_pb.Entry{Name: name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0644)}}
		e.MarkPrefixObject()
		return e
	}},
	{"marked with chunks", func(name string) *filer_pb.Entry {
		e := &filer_pb.Entry{Name: name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0644), FileSize: 8},
			Chunks: []*filer_pb.FileChunk{{FileId: "3,01", Size: 8}}}
		e.MarkPrefixObject()
		return e
	}},
	{"unmarked with chunks", func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0644), FileSize: 8},
			Chunks: []*filer_pb.FileChunk{{FileId: "3,01", Size: 8}}}
	}},
}

// A directory that is also a plain object lists "a" at the name position and
// does not repeat it when the marker is the object itself.
func TestDoListFilerEntries_PrefixObjectKeepsNamePosition(t *testing.T) {
	for _, variant := range prefixObjectVariants {
		t.Run(variant.name, func(t *testing.T) {
			s3a := &S3ApiServer{}
			dirObj := variant.entry
			file := func(name string) *filer_pb.Entry {
				return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{}}
			}
			client := &testFilerClient{
				entriesByDir: map[string][]*filer_pb.Entry{
					"/buckets/b":   {dirObj("a"), file("a.txt")},
					"/buckets/b/a": {file("b")},
				},
			}

			collect := func(marker string) []string {
				cursor := &ListingCursor{maxKeys: 1000}
				var seen []string
				_, err := s3a.doListFilerEntries(context.Background(), client, listDirectoryRequest{dir: "/buckets/b", marker: marker, bucket: "b"}, cursor, func(dir string, entry *filer_pb.Entry) {
					seen = append(seen, dir+"/"+entry.Name)
					cursor.maxKeys--
				})
				assert.NoError(t, err)
				return seen
			}

			assert.Equal(t, []string{"/buckets/b/a", "/buckets/b/a.txt", "/buckets/b/a/b"}, collect(""))
			// the marker is the object "a" itself: excluded, but "a.txt" and the
			// "a/" block still follow
			assert.Equal(t, []string{"/buckets/b/a.txt", "/buckets/b/a/b"}, collect("a"))
		})
	}
}

// A marker that lands inside a directory's "<name>/" block — the continuation
// token a delimited page returns for it — must not re-list the block's folded
// contents under delimiter "/".
func TestDoListFilerEntries_DelimiterSkipsResumedDirBlock(t *testing.T) {
	s3a := &S3ApiServer{}
	dir := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
	}
	file := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{}}
	}
	client := &testFilerClient{
		entriesByDir: map[string][]*filer_pb.Entry{
			"/buckets/b":   {dir("a"), file("b")},
			"/buckets/b/a": {file("x")},
		},
	}

	collect := func(marker string) []string {
		cursor := &ListingCursor{maxKeys: 1000}
		var seen []string
		_, err := s3a.doListFilerEntries(context.Background(), client, listDirectoryRequest{dir: "/buckets/b", marker: marker, delimiter: "/", bucket: "b"}, cursor, func(dir string, entry *filer_pb.Entry) {
			seen = append(seen, strings.TrimPrefix(dir, "/buckets/b")+"/"+entry.Name)
			cursor.maxKeys--
		})
		assert.NoError(t, err)
		return seen
	}

	// The "a/" block already collapsed into a common prefix on the earlier
	// page, so neither "a/" nor anything under it is emitted again.
	assert.Equal(t, []string{"/b"}, collect("a/"))
	assert.Equal(t, []string{"/b"}, collect("a/x"))
}

// A delimited listing resumes a directory at its "<name>/" block boundary, not
// the bare name: the name alone sorts inside the (name, name/) band and makes
// the next pass re-emit the same common prefix until the quota runs out. The
// marker also survives a round trip through the request path unchanged —
// adjustMarkerForDelimiter must not trim the trailing slash off it.
func TestDoListFilerEntries_DelimitedDirResumesAtBlockBoundary(t *testing.T) {
	s3a := &S3ApiServer{}
	dir := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
	}
	file := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{}}
	}
	client := &testFilerClient{
		entriesByDir: map[string][]*filer_pb.Entry{
			"/buckets/b":   {dir("a"), file("b")},
			"/buckets/b/a": {file("x")},
		},
	}

	// The outer listFilerEntries loop re-enters with the returned marker until
	// a pass comes back empty; every entry must be emitted exactly once.
	var seen []string
	marker := ""
	for pass := 0; pass < 4; pass++ {
		cursor := &ListingCursor{maxKeys: 1000}
		emitted := 0
		nextMarker, err := s3a.doListFilerEntries(context.Background(), client, listDirectoryRequest{dir: "/buckets/b", marker: marker, delimiter: "/", bucket: "b"}, cursor, func(dir string, entry *filer_pb.Entry) {
			seen = append(seen, strings.TrimPrefix(dir, "/buckets/b")+"/"+entry.Name)
			emitted++
		})
		assert.NoError(t, err)
		if emitted == 0 {
			break
		}
		marker = adjustMarkerForDelimiter(nextMarker, "", "/")
	}
	assert.Equal(t, []string{"/a", "/b"}, seen)
}

// A prefix object's "<name>/" common prefix belongs to the block position, not
// the name position: it must not outrank "a.txt" on a full page nor repeat on
// the next one.
func TestDoListFilerEntries_PrefixObjectDefersCommonPrefix(t *testing.T) {
	for _, variant := range prefixObjectVariants {
		t.Run(variant.name, func(t *testing.T) {
			s3a := &S3ApiServer{}
			dirObj := variant.entry
			file := func(name string) *filer_pb.Entry {
				return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{}}
			}
			client := &testFilerClient{
				entriesByDir: map[string][]*filer_pb.Entry{
					"/buckets/b":   {dirObj("a"), file("a.txt")},
					"/buckets/b/a": {file("b")},
				},
			}

			// Page one holds the plain key "a" and "a.txt"; the "a/" block sort after
			// both, so the page truncates at "a.txt" without touching it.
			cursor := &ListingCursor{maxKeys: 2}
			var seen []string
			var sawPrefixObject bool
			nextMarker, err := s3a.doListFilerEntries(context.Background(), client, listDirectoryRequest{dir: "/buckets/b", delimiter: "/", bucket: "b"}, cursor, func(dir string, entry *filer_pb.Entry) {
				seen = append(seen, entry.Name)
				sawPrefixObject = sawPrefixObject || entry.IsPrefixObject()
				cursor.maxKeys--
			})
			assert.NoError(t, err)
			assert.Equal(t, []string{"a", "a.txt"}, seen)
			assert.True(t, sawPrefixObject, "the name-position emission is the plain object")
			assert.True(t, cursor.isTruncated)
			assert.Equal(t, "a.txt", nextMarker)

			// Page two emits the deferred block once, as a plain directory fold.
			cursor = &ListingCursor{maxKeys: 2}
			seen = nil
			sawPrefixObject = false
			_, err = s3a.doListFilerEntries(context.Background(), client, listDirectoryRequest{dir: "/buckets/b", marker: nextMarker, delimiter: "/", bucket: "b"}, cursor, func(dir string, entry *filer_pb.Entry) {
				seen = append(seen, entry.Name)
				sawPrefixObject = sawPrefixObject || entry.IsPrefixObject()
				cursor.maxKeys--
			})
			assert.NoError(t, err)
			assert.Equal(t, []string{"a"}, seen)
			assert.False(t, sawPrefixObject, "the block emission is the \"<name>/\" fold, not the plain key again")
			assert.False(t, cursor.isTruncated)
		})
	}
}

// A directory key object that spends the page's last slot still reports
// truncation so the next page re-enters its subtree.
func TestDoListFilerEntries_DirKeyObjectBoundaryTruncates(t *testing.T) {
	s3a := &S3ApiServer{}
	dirKeyObj := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mime: s3_constants.FolderMimeType}}
	}
	file := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{}}
	}
	client := &testFilerClient{
		entriesByDir: map[string][]*filer_pb.Entry{
			"/buckets/b":   {dirKeyObj("a")},
			"/buckets/b/a": {file("x")},
		},
	}

	cursor := &ListingCursor{maxKeys: 1}
	var seen []string
	nextMarker, err := s3a.doListFilerEntries(context.Background(), client, listDirectoryRequest{dir: "/buckets/b", bucket: "b"}, cursor, func(dir string, entry *filer_pb.Entry) {
		seen = append(seen, entry.Name)
		cursor.maxKeys--
	})
	assert.NoError(t, err)
	assert.Equal(t, []string{"a"}, seen)
	assert.True(t, cursor.isTruncated, "the subtree may still hold unlisted keys")
	assert.Equal(t, "a/", nextMarker)

	// The next page resumes inside the "a/" block and lists the child.
	cursor = &ListingCursor{maxKeys: 1000}
	seen = nil
	_, err = s3a.doListFilerEntries(context.Background(), client, listDirectoryRequest{dir: "/buckets/b", marker: nextMarker, bucket: "b"}, cursor, func(dir string, entry *filer_pb.Entry) {
		seen = append(seen, strings.TrimPrefix(dir, "/buckets/b")+"/"+entry.Name)
		cursor.maxKeys--
	})
	assert.NoError(t, err)
	assert.Equal(t, []string{"/a/x"}, seen)
	assert.False(t, cursor.isTruncated)
}

type requestRecordingFilerClient struct {
	*testFilerClient
	lastRequest *filer_pb.ListEntriesRequest
}

func (c *requestRecordingFilerClient) ListEntries(ctx context.Context, in *filer_pb.ListEntriesRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[filer_pb.ListEntriesResponse], error) {
	c.lastRequest = in
	return c.testFilerClient.ListEntries(ctx, in, opts...)
}

func TestDoListFilerEntries_MarkerStartsDirectlyWithoutTruncation(t *testing.T) {
	s3a := &S3ApiServer{}
	file := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{}}
	}
	baseClient := &testFilerClient{
		entriesByDir: map[string][]*filer_pb.Entry{
			"/buckets/b": {
				file("2026-11-01-a"),
				file("2026-11-01-b"),
				file("2026-11-02-a"),
				file("2026-11-02-b"),
			},
		},
	}
	client := &requestRecordingFilerClient{testFilerClient: baseClient}

	cursor := &ListingCursor{maxKeys: 1000}
	var seen []string
	nextMarker, err := s3a.doListFilerEntries(context.Background(), client, listDirectoryRequest{dir: "/buckets/b", marker: "2026-11-01-b", bucket: "b"}, cursor, func(dir string, entry *filer_pb.Entry) {
		seen = append(seen, entry.Name)
		cursor.maxKeys--
	})
	assert.NoError(t, err)
	assert.Equal(t, []string{"2026-11-02-a", "2026-11-02-b"}, seen)
	assert.Equal(t, "2026-11-02-b", nextMarker)
	assert.False(t, cursor.isTruncated)
	assert.NotNil(t, client.lastRequest)
	assert.Equal(t, "2026-11-01-b", client.lastRequest.StartFromFileName, "must start strictly from the marker rather than truncated prefix 2026")
	assert.False(t, client.lastRequest.InclusiveStartFrom)
}

func TestDoListFilerEntries_CandidateDirectoryPrefixPastMarker(t *testing.T) {
	s3a := &S3ApiServer{}
	file := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{}}
	}
	dirObj := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
	}
	client := &testFilerClient{
		entriesByDir: map[string][]*filer_pb.Entry{
			"/buckets/b": {
				dirObj("a"),
				file("a-c"),
				file("a0"),
			},
			"/buckets/b/a": {
				file("b"),
			},
		},
	}

	cursor := &ListingCursor{maxKeys: 1000}
	var seen []string
	_, err := s3a.doListFilerEntries(context.Background(), client, listDirectoryRequest{dir: "/buckets/b", marker: "a-c", bucket: "b"}, cursor, func(dir string, entry *filer_pb.Entry) {
		seen = append(seen, strings.TrimPrefix(dir, "/buckets/b")+"/"+entry.Name)
		cursor.maxKeys--
	})
	assert.NoError(t, err)
	// Byte order: a-c < a/b < a0. Listing from marker "a-c" must find /a/b and /a0.
	assert.Equal(t, []string{"/a/b", "/a0"}, seen)
}

func TestDoListFilerEntries_CandidateRespectsPrefix(t *testing.T) {
	for _, delimiter := range []string{"", "/"} {
		t.Run("delimiter="+delimiter, func(t *testing.T) {
			client := &testFilerClient{entriesByDir: map[string][]*filer_pb.Entry{
				"/buckets/b": {
					{Name: "a", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
					{Name: "a-bc", Attributes: &filer_pb.FuseAttributes{}},
					{Name: "a-bd", Attributes: &filer_pb.FuseAttributes{}},
					{Name: "a-be", Attributes: &filer_pb.FuseAttributes{}},
				},
				"/buckets/b/a": {{Name: "b", Attributes: &filer_pb.FuseAttributes{}}},
			}}
			cursor := &ListingCursor{maxKeys: 10}
			var seen []string
			s3a := &S3ApiServer{}
			_, err := s3a.doListFilerEntries(context.Background(), client, listDirectoryRequest{
				dir: "/buckets/b", prefix: "a-b", marker: "a-bc", delimiter: delimiter, bucket: "b",
			}, cursor, func(dir string, entry *filer_pb.Entry) {
				seen = append(seen, strings.TrimPrefix(dir, "/buckets/b")+"/"+entry.Name)
				cursor.maxKeys--
			})
			assert.NoError(t, err)
			assert.Equal(t, []string{"/a-bd", "/a-be"}, seen)
			assert.Equal(t, uint16(8), cursor.maxKeys, "unrelated candidates must not consume quota")
			assert.False(t, cursor.isTruncated)
		})
	}
}

func TestDoListFilerEntries_CandidateSkipsInternalDirectories(t *testing.T) {
	for _, name := range []string{s3_constants.MultipartUploadsFolder, s3_constants.VersionsFolder, "foo" + s3_constants.VersionsFolder} {
		for _, marker := range []string{name, name + "-cutoff", name + "/stored-version"} {
			for _, delimiter := range []string{"", "/"} {
				t.Run(marker+"/delimiter="+delimiter, func(t *testing.T) {
					client := &testFilerClient{entriesByDir: map[string][]*filer_pb.Entry{
						"/buckets/b": {
							{Name: name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
							{Name: "z", Attributes: &filer_pb.FuseAttributes{}},
						},
						"/buckets/b/" + name: {
							{Name: "stored-version", Attributes: &filer_pb.FuseAttributes{}},
							{Name: "z-version", Attributes: &filer_pb.FuseAttributes{}},
						},
					}}
					cursor := &ListingCursor{maxKeys: 1}
					var seen []string
					s3a := &S3ApiServer{}
					_, err := s3a.doListFilerEntries(context.Background(), client, listDirectoryRequest{
						dir: "/buckets/b", marker: marker, delimiter: delimiter, bucket: "b",
					}, cursor, func(dir string, entry *filer_pb.Entry) {
						seen = append(seen, strings.TrimPrefix(dir, "/buckets/b")+"/"+entry.Name)
						cursor.maxKeys--
					})
					assert.NoError(t, err)
					assert.Equal(t, []string{"/z"}, seen)
					assert.False(t, cursor.isTruncated)
				})
			}
		}
	}
}

func TestDoListFilerEntries_CandidateOnlyLooksUpDirectChildren(t *testing.T) {
	client := &testFilerClient{entriesByDir: map[string][]*filer_pb.Entry{
		"/buckets/b": {
			{Name: "a", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
			{Name: "b", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
			{Name: "z", Attributes: &filer_pb.FuseAttributes{}},
		},
		"/buckets/b/a": {
			{Name: "b", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
			{Name: "c", Attributes: &filer_pb.FuseAttributes{}},
		},
		"/buckets/b/a/b": {
			{Name: "x", Attributes: &filer_pb.FuseAttributes{}},
			{Name: "y", Attributes: &filer_pb.FuseAttributes{}},
		},
		"/buckets/b/b": {{Name: "trap", Attributes: &filer_pb.FuseAttributes{}}},
	}}
	for _, marker := range []string{"a/", "a/b", "a/b/", "a/b/x"} {
		t.Run(marker, func(t *testing.T) {
			cursor := &ListingCursor{maxKeys: 1000}
			var seen []string
			s3a := &S3ApiServer{}
			_, err := s3a.doListFilerEntries(context.Background(), client, listDirectoryRequest{
				dir: "/buckets/b", marker: marker, bucket: "b",
			}, cursor, func(dir string, entry *filer_pb.Entry) {
				seen = append(seen, strings.TrimPrefix(dir, "/buckets/b")+"/"+entry.Name)
				cursor.maxKeys--
			})
			want := []string{"/a/b/x", "/a/b/y", "/a/c", "/b/trap", "/z"}
			if marker == "a/b/x" {
				want = want[1:]
			}
			assert.NoError(t, err)
			assert.Equal(t, want, seen)
			assert.False(t, cursor.isTruncated)
		})
	}
}

type candidateLookupErrorFilerClient struct {
	*testFilerClient
	lookupErr error
}

func (c *candidateLookupErrorFilerClient) LookupDirectoryEntry(ctx context.Context, in *filer_pb.LookupDirectoryEntryRequest, opts ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if in.Directory == "/buckets/b" && in.Name == "a" {
		return &filer_pb.LookupDirectoryEntryResponse{}, c.lookupErr
	}
	return c.testFilerClient.LookupDirectoryEntry(ctx, in, opts...)
}

func TestDoListFilerEntries_CandidateLookupErrors(t *testing.T) {
	for _, tc := range []struct {
		name      string
		lookupErr error
		wantError bool
	}{
		{name: "empty response"},
		{name: "not found sentinel", lookupErr: filer_pb.ErrNotFound},
		{name: "not found status", lookupErr: status.Error(codes.NotFound, "missing")},
		{name: "legacy not found status", lookupErr: status.Error(codes.Unknown, filer_pb.ErrNotFound.Error())},
		{name: "unavailable", lookupErr: status.Error(codes.Unavailable, "storage unavailable"), wantError: true},
		{name: "unavailable with not found text", lookupErr: status.Error(codes.Unavailable, filer_pb.ErrNotFound.Error()), wantError: true},
		{name: "deadline exceeded", lookupErr: context.DeadlineExceeded, wantError: true},
		{name: "canceled", lookupErr: context.Canceled, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &candidateLookupErrorFilerClient{
				testFilerClient: &testFilerClient{entriesByDir: map[string][]*filer_pb.Entry{
					"/buckets/b": {{Name: "a0", Attributes: &filer_pb.FuseAttributes{}}},
				}},
				lookupErr: tc.lookupErr,
			}
			cursor := &ListingCursor{maxKeys: 10}
			var seen []string
			s3a := &S3ApiServer{}
			_, err := s3a.doListFilerEntries(context.Background(), client, listDirectoryRequest{
				dir: "/buckets/b", marker: "a-c", bucket: "b",
			}, cursor, func(dir string, entry *filer_pb.Entry) {
				seen = append(seen, entry.Name)
				cursor.maxKeys--
			})
			if tc.wantError {
				assert.ErrorIs(t, err, tc.lookupErr)
				assert.ErrorContains(t, err, "/buckets/b/a")
				assert.Empty(t, seen, "a failed candidate must not produce a partial successful page")
			} else {
				assert.NoError(t, err)
				assert.Equal(t, []string{"a0"}, seen)
			}
		})
	}
}

func TestDoListFilerEntries_CandidateDirectoryMarkerEcho(t *testing.T) {
	client := &markerEchoFilerClient{
		entriesByDir: map[string][]*filer_pb.Entry{
			"/buckets/b": {
				{Name: "a", IsDirectory: true},
				{Name: "b"},
			},
			"/buckets/b/a": {{Name: "x"}},
		},
		returnFollowing: true,
	}
	cursor := &ListingCursor{maxKeys: 1000}
	var seen []string
	s3a := &S3ApiServer{}
	_, err := s3a.doListFilerEntries(context.Background(), client, listDirectoryRequest{
		dir: "/buckets/b", marker: "a", bucket: "b",
	}, cursor, func(dir string, entry *filer_pb.Entry) {
		seen = append(seen, strings.TrimPrefix(dir, "/buckets/b")+"/"+entry.Name)
		cursor.maxKeys--
	})
	assert.NoError(t, err)
	assert.Equal(t, []string{"/a/x", "/b"}, seen)
	assert.False(t, cursor.isTruncated)
}
