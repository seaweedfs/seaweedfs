package s3api

import (
	"context"
	"fmt"
	"net/url"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Exercise the response builder as well as the directory walker: deferred
// directory resume markers can make the outer loop repeat prefixes.
// Derive the expected response from S3 keys, independently of filer traversal.
func TestListFilerEntriesListingRegression(t *testing.T) {
	keys := []string{
		"a", "a-c", "a.txt", "a/b", "a/c/d", "a0",
		"boo/bar", "boo/baz", "boo/boo", "boo/boo2",
		"foo_bar", "foo_bar_baz", "foo_baz", "logs/", "quux ab", "space dir/value", "z",
	}
	sort.Strings(keys)
	prefixObject := newDir("a")
	prefixObject.MarkPrefixObject()
	file := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{}}
	}
	filer := &fakeBucketDeleteFiler{entriesByDir: map[string][]*filer_pb.Entry{
		"/buckets/test": {
			prefixObject, file("a-c"), file("a.txt"), file("a0"), newDir("boo"),
			file("foo_bar"), file("foo_bar_baz"), file("foo_baz"),
			directoryMarker("logs"), file("quux ab"), newDir("space dir"), file("z"),
		},
		"/buckets/test/a":         {file("b"), newDir("c")},
		"/buckets/test/a/c":       {file("d")},
		"/buckets/test/boo":       {file("bar"), file("baz"), file("boo"), file("boo2")},
		"/buckets/test/logs":      {},
		"/buckets/test/space dir": {file("value")},
	}}
	s3a := newFailoverTestServer(t, startFakeFiler(t, filer))
	s3a.option.BucketsPath = "/buckets"
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	for _, versioning := range []string{"Enabled", "Suspended"} {
		t.Run("versioning="+versioning, func(t *testing.T) {
			s3a.bucketConfigCache.Set("test", &BucketConfig{Name: "test", Versioning: versioning})
			for _, encoded := range []bool{false, true} {
				t.Run(fmt.Sprintf("encoded=%t", encoded), func(t *testing.T) {
					testListingRegressionMatrix(t, s3a, keys, encoded)
				})
			}
		})
	}
}

func testListingRegressionMatrix(t *testing.T, s3a *S3ApiServer, keys []string, encoded bool) {
	t.Helper()
	for _, prefix := range []string{"", "a", "a/", "a/c/", "boo", "boo/", "boo/b", "foo", "foo_", "logs/", "space dir/", "missing/"} {
		for _, delimiter := range []string{"", "/", "_"} {
			for _, pageSize := range []uint16{1, 2, 1000} {
				t.Run(fmt.Sprintf("prefix=%s/delimiter=%s/max=%d", prefix, delimiter, pageSize), func(t *testing.T) {
					var wantKeys, wantPrefixes []string
					prefixes := map[string]bool{}
					for _, key := range keys {
						if !strings.HasPrefix(key, prefix) {
							continue
						}
						if delimiter != "" {
							if i := strings.Index(strings.TrimPrefix(key, prefix), delimiter); i >= 0 {
								prefixes[key[:len(prefix)+i+len(delimiter)]] = true
								continue
							}
						}
						wantKeys = append(wantKeys, key)
					}
					for p := range prefixes {
						wantPrefixes = append(wantPrefixes, p)
					}
					sort.Strings(wantKeys)
					sort.Strings(wantPrefixes)

					var gotKeys, gotPrefixes []string
					marker := ""
					for page := 0; ; page++ {
						require.Less(t, page, len(keys)+1, "listing did not terminate")
						response, err := s3a.listFilerEntries(context.Background(), listObjectsRequest{
							bucket: "test", prefix: prefix, delimiter: delimiter,
							marker:        adjustMarkerForDelimiter(marker, prefix, delimiter),
							requestMarker: marker, maxKeys: pageSize,
							encodingTypeUrl: encoded,
						})
						require.NoError(t, err)
						decode := func(value string) string {
							if !encoded {
								return value
							}
							decoded, err := url.QueryUnescape(value)
							require.NoError(t, err)
							return decoded
						}
						for _, entry := range response.Contents {
							gotKeys = append(gotKeys, decode(entry.Key))
						}
						for _, entry := range response.CommonPrefixes {
							gotPrefixes = append(gotPrefixes, decode(entry.Prefix))
						}
						if !response.IsTruncated {
							break
						}
						require.Greater(t, response.NextMarker, marker, "pagination must advance")
						marker = response.NextMarker
					}
					// Sorting retains duplicates, so repeated prefixes still fail.
					sort.Strings(gotKeys)
					sort.Strings(gotPrefixes)
					assert.Equal(t, wantKeys, gotKeys)
					assert.Equal(t, wantPrefixes, gotPrefixes)
				})
			}
		}
	}
}

// A key's .versions folder streams after the longer keys it prefixes
// ("a.pom.versions" follows "a.pom.sha1.versions"), so a page boundary between
// them must still list the shorter key first and never skip it.
func TestListFilerEntriesVersionedPageBoundary(t *testing.T) {
	versions := func(name string, deleted bool) *filer_pb.Entry {
		e := newDir(name + s3_constants.VersionsFolder)
		e.Extended = map[string][]byte{
			s3_constants.ExtLatestVersionIdKey:    []byte("v1"),
			s3_constants.ExtLatestVersionSizeKey:  []byte("1"),
			s3_constants.ExtLatestVersionMtimeKey: []byte("1"),
			s3_constants.ExtLatestVersionETagKey:  []byte(`"0cc175b9c0f1b6a831c399e269772661"`),
		}
		if deleted {
			e.Extended[s3_constants.ExtLatestVersionIsDeleteMarker] = []byte("true")
		}
		return e
	}
	filer := &fakeBucketDeleteFiler{entriesByDir: map[string][]*filer_pb.Entry{
		"/buckets/test": {
			newDir("d"), versions("f-1", false), versions("f", false), versions("f.x", false),
		},
		"/buckets/test/d": {
			versions("a.pom.sha1", false), versions("a.pom", false),
			versions("c.pdf.txt", false), versions("c.pdf", true),
			newDir("e-1"), versions("e", false),
			{Name: "k.bak", Attributes: &filer_pb.FuseAttributes{}}, versions("k", false),
			newDir("sp ace-1"), versions("sp ace", false), versions("sp+1", false), versions("sp", false),
		},
		"/buckets/test/d/sp ace-1": {versions("x", false)},
		"/buckets/test/d/e-1":      {versions("x", false)},
	}}
	s3a := newFailoverTestServer(t, startFakeFiler(t, filer))
	s3a.option.BucketsPath = "/buckets"
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("test", &BucketConfig{Name: "test", Versioning: "Enabled"})

	all := []string{"d/a.pom", "d/a.pom.sha1", "d/c.pdf.txt", "d/e", "d/e-1/x", "d/k", "d/k.bak", "d/sp", "d/sp ace", "d/sp ace-1/x", "d/sp+1", "f", "f-1", "f.x"}
	for _, prefix := range []string{"", "d/"} {
		for _, delimiter := range []string{"", "/"} {
			var want []string
			for _, key := range all {
				if !strings.HasPrefix(key, prefix) {
					continue
				}
				if i := strings.Index(key[len(prefix):], "/"); delimiter != "" && i >= 0 {
					key = key[:len(prefix)+i+1]
					if len(want) > 0 && want[len(want)-1] == key {
						continue
					}
				}
				want = append(want, key)
			}
			for _, pageSize := range []uint16{1, 2, 3, 1000} {
				for _, encoded := range []bool{false, true} {
					t.Run(fmt.Sprintf("prefix=%s/delimiter=%s/max=%d/encoded=%t", prefix, delimiter, pageSize, encoded), func(t *testing.T) {
						var got []string
						marker := ""
						for page := 0; ; page++ {
							require.Less(t, page, len(all)+1, "listing did not terminate")
							response, err := s3a.listFilerEntries(context.Background(), listObjectsRequest{
								bucket: "test", prefix: prefix, delimiter: delimiter,
								marker: marker, requestMarker: marker, maxKeys: pageSize,
								encodingTypeUrl: encoded,
							})
							require.NoError(t, err)
							var items []string
							for _, entry := range response.Contents {
								key := entry.Key
								if encoded {
									key, err = url.QueryUnescape(key)
									require.NoError(t, err)
								}
								items = append(items, key)
							}
							require.True(t, sort.StringsAreSorted(items), "contents out of order: %v", items)
							for _, entry := range response.CommonPrefixes {
								prefix := entry.Prefix
								if encoded {
									prefix, err = url.QueryUnescape(prefix)
									require.NoError(t, err)
								}
								items = append(items, prefix)
							}
							sort.Strings(items)
							require.LessOrEqual(t, len(items), int(pageSize))
							got = append(got, items...)
							if !response.IsTruncated {
								break
							}
							require.NotContains(t, response.NextMarker, s3_constants.VersionsFolder)
							marker = response.NextMarker
						}
						assert.Equal(t, want, got)
					})
				}
			}
		}
	}
}

// A prefix that reaches into "<key>.versions/" starts the walk among that key's stored
// versions, which belong to ListObjectVersions alone. User keys next to them still list.
func TestListFilerEntriesHidesVersionFiles(t *testing.T) {
	withVersion := func(name, versionId string) *filer_pb.Entry {
		e := plainFile(name)
		e.Extended = map[string][]byte{s3_constants.ExtVersionIdKey: []byte(versionId)}
		return e
	}
	deleteMarker := withVersion("v_a1", "a1")
	deleteMarker.Extended[s3_constants.ExtDeleteMarkerKey] = []byte("true")
	nullMarker := withVersion("v_null", "null")
	nullMarker.Extended[s3_constants.ExtDeleteMarkerKey] = []byte("true")
	// writing a key below a version file makes the file a directory
	promoted := withVersion("v_a3", "a3")
	promoted.MarkPrefixObject()
	promotedUnmarked := withVersion("v_a4", "a4")
	promotedUnmarked.IsDirectory = true
	promotedUnmarked.Content = []byte("body")
	versions := []*filer_pb.Entry{deleteMarker, withVersion("v_a2", "a2"), promoted, promotedUnmarked, nullMarker}
	filer := &fakeBucketDeleteFiler{entriesByDir: map[string][]*filer_pb.Entry{
		"/buckets/test":                 {newDir("d"), newDir("o.versions"), newDir("u.versions")},
		"/buckets/test/d":               {newDir(".versions")},
		"/buckets/test/d/.versions":     versions,
		"/buckets/test/o.versions":      versions,
		"/buckets/test/o.versions/":     versions, // a real filer ignores the trailing slash
		"/buckets/test/u.versions":      append(append([]*filer_pb.Entry{plainFile("v_a")}, versions...), withVersion("very", "null")),
		"/buckets/test/w.versions":      append([]*filer_pb.Entry{plainFile("v_a")}, versions...),
		"/buckets/test/o.versions/v_a3": {plainFile("x")},
		// a key below "v_a2.versions/" lets the version file pass for that history's null object
		"/buckets/test/s.versions":               {withVersion("v_a2", "a2"), plainFile("v_a2.b"), newDir("v_a2.versions"), plainFile("v_a2z")},
		"/buckets/test/s.versions/v_a2.versions": {plainFile("x")},
		"/buckets/test/n.versions":               {withVersion("v_null", "null")}, // a key of its own
		"/buckets/bucket.versions":               {withVersion("v_null", "null")},
	}}
	s3a := newFailoverTestServer(t, startFakeFiler(t, filer))
	s3a.option.BucketsPath = "/buckets"
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)

	for _, versioning := range []string{"Enabled", "Suspended"} {
		for _, bucket := range []string{"test", "bucket.versions"} {
			s3a.bucketConfigCache.Set(bucket, &BucketConfig{Name: bucket, Versioning: versioning})
		}
		for _, tc := range []struct {
			bucket, prefix, marker string
			want                   []string
		}{
			{"test", "o.versions/v", "", nil},
			{"test", "/o.versions/v", "", nil},
			{"test", "o.versions//v", "", nil},
			{"test", "o.versions/v_a2", "", nil},
			{"test", "o.versions/v_a4/", "", nil},
			{"test", "o.versions/", "o.versions/a", nil},
			{"test", "o.versions/v", "o.versions/v_a3", nil},
			{"test", "o.versions/v", "o.versions/v_a4", nil},
			{"test", "d/.versions/v", "", nil},
			{"test", "u.versions/v", "", []string{"u.versions/v_a", "u.versions/very"}},
			{"test", "w.versions/v", "", []string{"w.versions/v_a"}},
			{"test", "s.versions/v_a2", "", []string{"s.versions/v_a2.b", "s.versions/v_a2z"}},
			{"test", "n.versions/v", "", []string{"n.versions/v_null"}},
			{"bucket.versions", "v", "", []string{"v_null"}},
		} {
			for _, delimiter := range []string{"", "/", "a2"} {
				for _, pageSize := range []uint16{1, 1000} {
					t.Run(fmt.Sprintf("versioning=%s/prefix=%s/marker=%s/delimiter=%s/max=%d", versioning, tc.prefix, tc.marker, delimiter, pageSize), func(t *testing.T) {
						var got []string
						marker := tc.marker
						for {
							response, err := s3a.listFilerEntries(context.Background(), listObjectsRequest{
								bucket: tc.bucket, prefix: tc.prefix, delimiter: delimiter,
								marker: marker, requestMarker: marker, maxKeys: pageSize,
							})
							require.NoError(t, err)
							require.Empty(t, response.CommonPrefixes)
							for _, entry := range response.Contents {
								got = append(got, entry.Key)
							}
							if !response.IsTruncated {
								require.Empty(t, response.NextMarker)
								break
							}
							require.Less(t, len(got), len(tc.want), "truncated with no key left to list")
							require.Equal(t, got[len(got)-1], response.NextMarker)
							marker = response.NextMarker
						}
						assert.Equal(t, tc.want, got)
					})
				}
			}
		}
	}
}
