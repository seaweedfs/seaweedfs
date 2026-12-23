package s3api

import (
	"encoding/xml"
	"net/url"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The component handed to the filer must keep every entry that can match or
// descend toward the requested prefix at that directory level, while excluding
// siblings that cannot: a name holds no slash, so a directory not starting
// with the component cannot contain a matching key.
func TestComputeListPrefix(t *testing.T) {
	cases := []struct {
		prefix       string
		relativePath string
		want         string
	}{
		{"", "", ""},
		{"", "a/b", ""},
		{"a/b/c", "", "a"},
		{"a/b/c", "a", "b"},
		{"a/b/c", "a/b", "c"},
		// at or inside the prefix zone: no constraint
		{"a/b/c", "a/b/c", ""},
		{"a/b/", "a/b", ""},
		{"a", "a/sub", ""},
		// partial component narrows the listing but keeps deeper matches
		// ("a/bc" keeps dir "bc", file "bcd", and "bc.versions" at level "a")
		{"a/bc", "a", "bc"},
		{"abc", "", "abc"},
		// a directory off the prefix path is inside the zone by construction
		{"a/b/c", "x", ""},
	}

	for _, tc := range cases {
		vc := &versionCollector{prefix: tc.prefix}
		assert.Equal(t, tc.want, vc.computeListPrefix(tc.relativePath),
			"prefix %q at %q", tc.prefix, tc.relativePath)
	}
}

// A versioned key is stored as the directory "<key>.versions". A prefix or a
// delimiter that only this suffix holds is not in the key.
func TestVersionedListingsMatchTheKey(t *testing.T) {
	const versionId = "67127da8ee8502364d1a8a3dc0e500e4"
	tree := map[string][]*filer_pb.Entry{
		"/buckets": {{Name: "test", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}},
	}
	addKey := func(dir, name string) {
		versionsDir := versionedDir(name, versionId)
		versionsDir.Extended[s3_constants.ExtLatestVersionFileNameKey] = []byte("v_" + versionId)
		tree[dir] = append(tree[dir], versionsDir)
		tree[dir+"/"+versionsDir.Name] = []*filer_pb.Entry{versionFile(versionId, false)}
	}
	// in the order of the directory names
	addKey("/buckets/test", "app.log.1")
	addKey("/buckets/test", "app.log")
	tree["/buckets/test"] = append(tree["/buckets/test"], &filer_pb.Entry{Name: "logs", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}})
	addKey("/buckets/test", "x-1")
	addKey("/buckets/test", "x-2")
	addKey("/buckets/test/logs", "app.log.1")
	addKey("/buckets/test/logs", "app.log")

	s3a := metadataTestServer(t, tree)
	s3a.bucketConfigCache.Set("test", &BucketConfig{Name: "test", Versioning: s3_constants.VersioningEnabled})
	for _, tc := range []struct {
		prefix, delimiter string
		keys, prefixes    []string
	}{
		{prefix: "app.log", keys: []string{"app.log", "app.log.1"}},
		{prefix: "app.log.", keys: []string{"app.log.1"}},
		{prefix: "app.log.", delimiter: "/", keys: []string{"app.log.1"}},
		{prefix: "app.log.v"},
		{prefix: "app.log.versions/"},
		{prefix: "logs/app.log.", keys: []string{"logs/app.log.1"}},
		{prefix: "logs/app.log.", delimiter: "/", keys: []string{"logs/app.log.1"}},
		{delimiter: "-", keys: []string{"app.log", "app.log.1", "logs/app.log", "logs/app.log.1"}, prefixes: []string{"x-"}},
		{delimiter: ".v", keys: []string{"app.log", "app.log.1", "logs/app.log", "logs/app.log.1", "x-1", "x-2"}},
	} {
		t.Run(tc.prefix+" "+tc.delimiter, func(t *testing.T) {
			body, _ := listV2(t, s3a, nil, false, url.Values{"prefix": {tc.prefix}, "delimiter": {tc.delimiter}})
			var page promotedListPage
			require.NoError(t, xml.Unmarshal([]byte(body), &page))
			assert.Equal(t, tc.keys, page.keys(), "ListObjectsV2")
			assert.Equal(t, tc.prefixes, page.prefixes(), "ListObjectsV2")

			result, err := s3a.listObjectVersions("test", tc.prefix, "", "", tc.delimiter, 1000)
			require.NoError(t, err)
			var keys, prefixes []string
			for _, e := range result.Entries {
				if e.Version != nil {
					keys = append(keys, e.Version.Key)
				}
				if e.Prefix != nil {
					prefixes = append(prefixes, e.Prefix.Prefix)
				}
			}
			assert.Equal(t, tc.keys, keys, "ListObjectVersions")
			assert.Equal(t, tc.prefixes, prefixes, "ListObjectVersions")
		})
	}
}
