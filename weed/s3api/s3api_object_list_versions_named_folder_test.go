package s3api

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// expectedListing is what a bucket with these keys, in order, lists.
func expectedListing(keys []string, prefix, delimiter string) (listed []string) {
	for _, key := range keys {
		rest, ok := strings.CutPrefix(key, prefix)
		if !ok {
			continue
		}
		if i := strings.Index(rest, "/"); delimiter != "" && i >= 0 {
			key = prefix + rest[:i+1]
		}
		if !slices.Contains(listed, key) {
			listed = append(listed, key)
		}
	}
	return
}

func versionsNamedFolderServer(t *testing.T, tree map[string][]*filer_pb.Entry) (*S3ApiServer, *recursiveFakeFiler) {
	filer := &recursiveFakeFiler{fakeBucketDeleteFiler: &fakeBucketDeleteFiler{entriesByDir: tree}}
	s3a := newFailoverTestServer(t, startFakeFiler(t, filer))
	s3a.option.BucketsPath = "/buckets"
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("test", &BucketConfig{Name: "test"})
	return s3a, filer
}

// In a bucket that never had versioning, "k.versions/x" is a key like any other.
func TestUnversionedBucketListsKeysBelowVersionsNamedFolders(t *testing.T) {
	keys := []string{".versions/x", "a", "a.b", "a.versions/v_null", "a.versions/x", "a.versions/x.versions/y", "a.versions/z",
		"b.versions/c/d", "c.versions", "d/.versions/e", "d/f.versions/g", "d/f0", "e", "k-1", "k.versions/x", "k/b", "k0"}
	slices.Sort(keys)
	tree := filerTreeOf("/buckets/test", keys, nil)
	s3a, _ := versionsNamedFolderServer(t, tree)
	// Apart from the walks: a directory they read ahead can reach their filer
	// after they have answered.
	stored, storedFiler := versionsNamedFolderServer(t, tree)

	for _, prefix := range []string{"", ".v", "a", "a.", "a.versions", "a.versions/", "a.versions/x", "a.versions/x.versions/", "b", "b.versions/c/", "d/", "d/f", "k", "k/"} {
		for _, delimiter := range []string{"", "/"} {
			want := expectedListing(keys, prefix, delimiter)
			for _, maxKeys := range []int{1, 2, 3, 1000} {
				for _, fromStore := range []bool{true, false} {
					server := s3a
					if fromStore && delimiter == "" {
						server = stored
					}
					if fromStore {
						server.recursiveListDeclined.Delete("test")
					} else {
						server.recursiveListDeclined.Store("test", time.Now().Add(time.Hour))
					}
					name := fmt.Sprintf("prefix %q delimiter %q maxKeys %d fromStore %v", prefix, delimiter, maxKeys, fromStore)
					var got []string
					for marker, more := "", true; more; {
						page, err := server.listFilerEntries(context.Background(), listObjectsRequest{bucket: "test", prefix: prefix, delimiter: delimiter, marker: marker, requestMarker: marker, maxKeys: uint16(maxKeys)})
						require.NoError(t, err, name)
						var listed []string
						for _, c := range page.Contents {
							listed = append(listed, c.Key)
						}
						for _, p := range page.CommonPrefixes {
							listed = append(listed, p.Prefix)
						}
						slices.Sort(listed)
						got = append(got, listed...)
						marker, more = page.NextMarker, page.IsTruncated
						require.LessOrEqual(t, len(got), len(want), name)
					}
					require.Equal(t, want, got, name)
					require.Zero(t, storedFiler.directoryCalls.Load(), "%s: the walk listed the page", name)
				}

				name := fmt.Sprintf("versions, prefix %q delimiter %q maxKeys %d", prefix, delimiter, maxKeys)
				var got []string
				for keyMarker, versionIdMarker, more := "", "", true; more; {
					page, err := s3a.listObjectVersions("test", prefix, keyMarker, versionIdMarker, delimiter, maxKeys)
					require.NoError(t, err, name)
					for _, e := range page.Entries {
						if e.Prefix != nil {
							got = append(got, e.Prefix.Prefix)
							continue
						}
						require.NotNil(t, e.Version, name)
						require.True(t, e.Version.IsLatest, "%s: %s", name, e.Version.Key)
						require.Equal(t, "null", e.Version.VersionId, name)
						got = append(got, e.Version.Key)
					}
					keyMarker, versionIdMarker, more = decodeListContinuationToken(page.NextKeyMarker), page.NextVersionIdMarker, page.IsTruncated
					require.LessOrEqual(t, len(got), len(want), name)
				}
				slices.Sort(got)
				require.Equal(t, slices.Sorted(slices.Values(want)), got, name)
			}
		}
	}
}

// Versions that reached the bucket by another way than a PUT, such as a copy
// between filers, keep listing as the key they belong to.
func TestUnversionedBucketListsAKeyWithVersionsAsTheKey(t *testing.T) {
	tree := filerTreeOf("/buckets/test", []string{"b"}, nil)
	history := liveVersionsDir("a")
	tree["/buckets/test"] = append([]*filer_pb.Entry{history}, tree["/buckets/test"]...)
	versionId := string(history.Extended[s3_constants.ExtLatestVersionIdKey])
	version := plainFile("v_" + versionId)
	version.Extended = map[string][]byte{s3_constants.ExtVersionIdKey: []byte(versionId)}
	tree["/buckets/test/a.versions"] = []*filer_pb.Entry{version}
	s3a, _ := versionsNamedFolderServer(t, tree)

	page, err := s3a.listFilerEntries(context.Background(), listObjectsRequest{bucket: "test", maxKeys: 1000})
	require.NoError(t, err)
	var got []string
	for _, c := range page.Contents {
		got = append(got, c.Key)
	}
	require.Equal(t, []string{"a", "b"}, got)

	versions, err := s3a.listObjectVersions("test", "", "", "", "", 1000)
	require.NoError(t, err)
	require.Len(t, versions.Entries, 2)
	require.Equal(t, "a", versions.Entries[0].Version.Key)
	require.Equal(t, versionId, versions.Entries[0].Version.VersionId)
}

// A page that starts inside the folder with the versions of a key does not see the
// folder itself, and is listed as the walk lists it.
func TestUnversionedBucketListingFromInsideAHistoryFolder(t *testing.T) {
	tree := filerTreeOf("/buckets/test", []string{"b", "c.versions/x"}, nil)
	tree["/buckets/test"] = append([]*filer_pb.Entry{liveVersionsDir("a")}, tree["/buckets/test"]...)
	tree["/buckets/test/a.versions"] = []*filer_pb.Entry{plainFile("v_1"), plainFile("v_2")}

	for _, tc := range []struct {
		prefix, marker string
		walked         bool
	}{
		{marker: "a.versions/v_1", walked: true},
		{prefix: "a.versions/v", walked: true},
		{marker: "c.versions/w"},
		{prefix: "c.versions/x"},
	} {
		list := func(fromStore bool) (keys []string, walked bool) {
			s3a, filer := versionsNamedFolderServer(t, tree)
			if !fromStore {
				s3a.recursiveListDeclined.Store("test", time.Now().Add(time.Hour))
			}
			page, err := s3a.listFilerEntries(context.Background(), listObjectsRequest{bucket: "test", prefix: tc.prefix, marker: tc.marker, requestMarker: tc.marker, maxKeys: 1000})
			require.NoError(t, err)
			for _, c := range page.Contents {
				keys = append(keys, c.Key)
			}
			return keys, filer.directoryCalls.Load() > 0
		}
		want, _ := list(false)
		got, walked := list(true)
		require.Equal(t, want, got, "%+v", tc)
		require.Equal(t, tc.walked, walked, "%+v", tc)
	}
}

// A namespace of S3 Tables that ends in "versions" is not the history of a key,
// also in a table bucket with versioning.
func TestVersionedTableBucketListsBelowANamespaceThatEndsInVersions(t *testing.T) {
	keys := []string{"x.versions/t/data/f", "x.versions/t/metadata/v1", "y/t/data/f"}
	tree := filerTreeOf("/buckets/test", keys, nil)
	for _, dir := range []string{"/buckets/test", "/buckets/test/x.versions", "/buckets/test/y"} {
		for _, record := range tree[dir] {
			record.Extended = map[string][]byte{s3_constants.ExtS3TablesPrefix + "metadata": []byte("{}")}
		}
	}
	s3a, _ := versionsNamedFolderServer(t, tree)
	s3a.bucketConfigCache.Set("test", &BucketConfig{Name: "test", Versioning: s3_constants.VersioningEnabled})

	for _, prefix := range []string{"", "x", "x.versions/", "x.versions/t/data/", "y/"} {
		for _, delimiter := range []string{"", "/"} {
			name := fmt.Sprintf("prefix %q delimiter %q", prefix, delimiter)
			want := expectedListing(keys, prefix, delimiter)

			page, err := s3a.listFilerEntries(context.Background(), listObjectsRequest{bucket: "test", prefix: prefix, delimiter: delimiter, maxKeys: 1000})
			require.NoError(t, err, name)
			var got []string
			for _, c := range page.Contents {
				got = append(got, c.Key)
			}
			for _, p := range page.CommonPrefixes {
				got = append(got, p.Prefix)
			}
			assert.Equal(t, want, got, name)

			versions, err := s3a.listObjectVersions("test", prefix, "", "", delimiter, 1000)
			require.NoError(t, err, name)
			got = nil
			for _, e := range versions.Entries {
				if e.Prefix != nil {
					got = append(got, e.Prefix.Prefix)
				} else {
					got = append(got, e.Version.Key)
				}
			}
			assert.Equal(t, want, got, "versions, "+name)
		}
	}
}
