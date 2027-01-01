package s3api

import (
	"context"
	"fmt"
	"path"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// versionedDir builds the .versions directory entry of a versioned object whose
// latest version has the given id.
func versionedDir(object, latestVersionId string) *filer_pb.Entry {
	return &filer_pb.Entry{
		Name:        object + s3_constants.VersionsFolder,
		IsDirectory: true,
		Attributes:  &filer_pb.FuseAttributes{Mtime: time.Now().Unix()},
		Extended: map[string][]byte{
			s3_constants.ExtLatestVersionIdKey: []byte(latestVersionId),
		},
	}
}

// versionFile builds one version entry inside a .versions directory.
func versionFile(versionId string, deleteMarker bool) *filer_pb.Entry {
	e := &filer_pb.Entry{
		Name:       "v_" + versionId,
		Attributes: &filer_pb.FuseAttributes{Mtime: time.Now().Unix()},
		Extended: map[string][]byte{
			s3_constants.ExtVersionIdKey: []byte(versionId),
		},
	}
	if deleteMarker {
		e.Extended[s3_constants.ExtDeleteMarkerKey] = []byte("true")
	}
	return e
}

func listVersionsPage(t *testing.T, s3a *S3ApiServer, client filer_pb.SeaweedFilerClient, bucketDir string, maxKeys int, keyMarker, versionIdMarker string) ([]versionListItem, string, string, bool) {
	t.Helper()
	var allVersions []interface{}
	vc := &versionCollector{
		s3a:              s3a,
		list:             clientLister(client),
		getEntry:         clientLookup(client),
		bucket:           "b",
		keyMarker:        keyMarker,
		versionIdMarker:  versionIdMarker,
		maxCollect:       maxKeys + 1,
		allVersions:      &allVersions,
		processedObjects: map[string]bool{},
		seenVersionIds:   map[string]bool{},
		commonPrefixes:   map[string]bool{},
	}
	require.NoError(t, vc.collectVersions(bucketDir, ""))
	combined := s3a.buildSortedCombinedList(allVersions, vc.commonPrefixes)
	return s3a.truncateAndSetMarkers(combined, maxKeys)
}

// clientLister adapts a stubbed filer client to the collector's list function.
func clientLister(client filer_pb.SeaweedFilerClient) entryLister {
	return func(parentDirectoryPath, prefix, startFrom string, inclusive bool, limit uint32) (entries []*filer_pb.Entry, isLast bool, err error) {
		err = filer_pb.SeaweedList(context.Background(), client, parentDirectoryPath, prefix, func(entry *filer_pb.Entry, isLastEntry bool) error {
			entries = append(entries, entry)
			if isLastEntry {
				isLast = true
			}
			return nil
		}, startFrom, inclusive, limit)
		if len(entries) == 0 {
			isLast = true
		}
		return
	}
}

// clientLookup adapts a stubbed filer client to the collector's getEntry.
func clientLookup(client filer_pb.SeaweedFilerClient) func(string, string) (*filer_pb.Entry, error) {
	return func(dir, name string) (*filer_pb.Entry, error) {
		resp, err := filer_pb.LookupEntry(context.Background(), client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
		if err != nil {
			return nil, err
		}
		return resp.Entry, nil
	}
}

// A successful partial page could move the marker past the unreadable key.
func TestListObjectVersionsNestedListError(t *testing.T) {
	unavailable := status.Error(codes.Unavailable, "filer unavailable")
	for _, child := range []*filer_pb.Entry{versionedDir("a", "a1"), newDir("a")} {
		t.Run(child.Name, func(t *testing.T) {
			for _, listErr := range []error{unavailable, filer_pb.ErrNotFound} {
				var versions []interface{}
				vc := &versionCollector{
					s3a:              &S3ApiServer{option: &S3ApiServerOption{BucketsPath: "/buckets"}},
					bucket:           "b",
					processedObjects: map[string]bool{},
					seenVersionIds:   map[string]bool{},
					allVersions:      &versions,
					list: func(dir, prefix, start string, inclusive bool, limit uint32) ([]*filer_pb.Entry, bool, error) {
						switch dir {
						case "/buckets/b":
							return []*filer_pb.Entry{child, versionedDir("b", "b1")}, true, nil
						case "/buckets/b/b.versions":
							return []*filer_pb.Entry{versionFile("b1", false)}, true, nil
						default:
							require.Equal(t, "/buckets/b/"+child.Name, dir)
							return nil, false, listErr
						}
					},
				}
				err := vc.collectVersions("/buckets/b", "")
				if listErr == unavailable {
					require.ErrorIs(t, err, unavailable)
					require.Empty(t, versions)
				} else {
					// The child disappeared after the parent was listed.
					require.NoError(t, err)
					require.Len(t, versions, 1)
					require.Equal(t, "b", versions[0].(*VersionEntry).Key)
				}
			}
		})
	}
}

// A null object's reads of its .versions sibling decide whether it is listed and
// whether it is latest, so a failed read must not list it as if the sibling were absent.
func TestListObjectVersionsNullObjectSiblingReadError(t *testing.T) {
	unavailable := status.Error(codes.Unavailable, "filer unavailable")
	plainFile := &filer_pb.Entry{Name: "a", Attributes: &filer_pb.FuseAttributes{}}
	versionedFile := &filer_pb.Entry{Name: "a", Attributes: &filer_pb.FuseAttributes{},
		Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")}}
	cases := []struct {
		name      string
		file      *filer_pb.Entry
		lookupErr bool
		siblingNo bool
	}{
		{name: "lookup", file: plainFile, lookupErr: true},
		{name: "version list", file: plainFile},
		{name: "latest scan", file: versionedFile, siblingNo: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, readErr := range []error{unavailable, filer_pb.ErrNotFound} {
				sibling := versionedDir("a", "a1")
				if tc.siblingNo {
					sibling = versionedDir("a", "")
				}
				failedSiblingList := false
				var versions []interface{}
				vc := &versionCollector{
					s3a:              &S3ApiServer{option: &S3ApiServerOption{BucketsPath: "/buckets"}},
					bucket:           "b",
					processedObjects: map[string]bool{},
					seenVersionIds:   map[string]bool{},
					allVersions:      &versions,
					list: func(dir, prefix, start string, inclusive bool, limit uint32) ([]*filer_pb.Entry, bool, error) {
						switch dir {
						case "/buckets/b":
							// the sibling is on the next page, so it is looked up
							if start == "" {
								return []*filer_pb.Entry{tc.file}, false, nil
							}
							return []*filer_pb.Entry{sibling}, true, nil
						case "/buckets/b/a.versions":
							if !tc.lookupErr && !failedSiblingList {
								failedSiblingList = true
								return nil, false, readErr
							}
							return []*filer_pb.Entry{versionFile("a1", false)}, true, nil
						}
						t.Fatalf("unexpected list of %s", dir)
						return nil, false, nil
					},
					getEntry: func(dir, name string) (*filer_pb.Entry, error) {
						if name == "a" { // no pointer says which one is current
							return tc.file, nil
						}
						require.Equal(t, "a.versions", name)
						if tc.lookupErr {
							return nil, readErr
						}
						return sibling, nil
					},
				}
				err := vc.collectVersions("/buckets/b", "")
				if readErr == unavailable {
					require.ErrorIs(t, err, unavailable)
					continue
				}
				require.NoError(t, err)
				require.NotEmpty(t, versions)
				require.Equal(t, "null", versions[0].(*VersionEntry).VersionId)
			}
		})
	}
}

// The listed page tells whether an object has a .versions sibling, unless the
// sibling can be on another page. Elasticsearch does not list by name.
func TestListObjectVersionsFindsSiblingsInThePage(t *testing.T) {
	var byName []*filer_pb.Entry
	want := map[string]bool{}
	for i := range 40 {
		key := fmt.Sprintf("key%02d", i)
		byName = append(byName, &filer_pb.Entry{Name: key, Attributes: &filer_pb.FuseAttributes{Mtime: 1}})
		versioned := i%7 == 5
		want[key+":null"] = !versioned
		if versioned {
			byName = append(byName, versionedDir(key, key+"v"))
			want[key+":"+key+"v"] = true
		}
	}
	otherOrder := slices.Clone(byName)
	slices.SortStableFunc(otherOrder, func(a, b *filer_pb.Entry) int { return len(a.Name) - len(b.Name) })
	slices.Reverse(otherOrder[:40])

	for _, tc := range []struct {
		name     string
		entries  []*filer_pb.Entry
		pageSize int
		lookups  int // -1: any number
	}{
		{"by name, one page", byName, 100, 0},
		{"by name, several pages", byName, 22, 3}, // key19 and key38 end a page, key39 is alone on the last
		{"by name, short pages", byName, 3, -1},
		{"other order, one page", otherOrder, 100, 0},
		{"other order, several pages", otherOrder, 22, -1},
		{"other order, short pages", otherOrder, 3, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			latest, lookups := collectListedVersions(t, tc.entries, tc.pageSize)
			assert.Equal(t, want, latest)
			if tc.lookups >= 0 {
				assert.Equal(t, tc.lookups, lookups, "lookups")
			}
		})
	}
}

// ArangoDB lists in ICU order, which can put a name between an object and its
// .versions sibling although the page looks sorted by bytes.
func TestListObjectVersionsSiblingPastAnICUSortedPage(t *testing.T) {
	for _, tc := range []struct{ object, between string }{
		{"report", "report_final"},
		{"A", "a_"},
		{"e", "é"},
	} {
		t.Run(tc.between, func(t *testing.T) {
			var keys []string
			for i := range 20 {
				keys = append(keys, fmt.Sprintf("%03d", i))
			}
			var entries []*filer_pb.Entry
			want := map[string]bool{}
			for _, key := range append(keys, tc.object, tc.between) {
				entries = append(entries, &filer_pb.Entry{Name: key, Attributes: &filer_pb.FuseAttributes{Mtime: 1}})
				want[key+":null"] = key != tc.object
			}
			entries = append(entries, versionedDir(tc.object, tc.object+"v"))
			want[tc.object+":"+tc.object+"v"] = true

			latest, lookups := collectListedVersions(t, entries, 22)
			assert.Equal(t, want, latest)
			assert.Equal(t, 2, lookups, "lookups")
		})
	}
}

// collectListedVersions lists a folder that holds entries, in that order, a
// page of pageSize at a time, and returns the IsLatest of each key:version.
func collectListedVersions(t *testing.T, entries []*filer_pb.Entry, pageSize int) (latest map[string]bool, lookups int) {
	t.Helper()
	var versions []interface{}
	vc := &versionCollector{
		s3a: &S3ApiServer{option: &S3ApiServerOption{BucketsPath: "/buckets"}},
		list: func(dir, prefix, start string, inclusive bool, limit uint32) ([]*filer_pb.Entry, bool, error) {
			if key, ok := strings.CutSuffix(dir, s3_constants.VersionsFolder); ok {
				return []*filer_pb.Entry{versionFile(path.Base(key)+"v", false)}, true, nil
			}
			rest := entries[slices.IndexFunc(entries, func(e *filer_pb.Entry) bool { return e.Name == start })+1:]
			return rest[:min(len(rest), pageSize)], len(rest) <= pageSize, nil
		},
		getEntry: func(dir, name string) (*filer_pb.Entry, error) {
			lookups++
			for _, e := range entries {
				if e.Name == name {
					return e, nil
				}
			}
			return nil, filer_pb.ErrNotFound
		},
		bucket:           "b",
		processedObjects: map[string]bool{},
		seenVersionIds:   map[string]bool{},
		allVersions:      &versions,
	}
	require.NoError(t, vc.collectVersions("/buckets/b", ""))

	latest = map[string]bool{}
	for _, v := range versions {
		v := v.(*VersionEntry)
		latest[v.Key+":"+v.VersionId] = v.IsLatest
	}
	return latest, lookups
}

func itemId(item versionListItem) string {
	return item.key + ":" + item.versionId
}

// TestListObjectVersionsPagination covers issue 11594: "a.copy.versions" sorts
// before "a.versions" in the filer even though key "a.copy" sorts after "a", so
// cutting the walk at maxKeys+1 can put the later key on the first page and the
// marker then skips the earlier key for good. Directory "d" and file "d.x"
// exercise the mirror-image resume case: a marker on "d.x" must not skip the
// subtree of "d", whose keys all sort after it.
func TestListObjectVersionsPagination(t *testing.T) {
	client := &testFilerClient{
		entriesByDir: map[string][]*filer_pb.Entry{
			"/buckets/b": {
				newDir(".hidden"),
				versionedDir("a.copy", "c2"),
				versionedDir("a", "a2"),
				newDir("d"),
				{Name: "d.x", Attributes: &filer_pb.FuseAttributes{Mtime: time.Now().Unix()}},
			},
			"/buckets/b/.hidden": {
				versionedDir("file", "h1"),
				versionedDir("z", "z1"),
			},
			"/buckets/b/.hidden/file.versions": {versionFile("h1", false)},
			"/buckets/b/.hidden/z.versions":    {versionFile("z1", false)},
			"/buckets/b/a.copy.versions":       {versionFile("c1", false), versionFile("c2", true)},
			"/buckets/b/a.versions":            {versionFile("a1", false), versionFile("a2", false)},
			"/buckets/b/d": {
				versionedDir("f", "f1"),
				versionedDir("g", "g1"),
			},
			"/buckets/b/d/f.versions": {versionFile("f1", false)},
			"/buckets/b/d/g.versions": {versionFile("g1", false)},
		},
	}
	s3a := &S3ApiServer{option: &S3ApiServerOption{BucketsPath: "/buckets"}}

	want, _, _, truncated := listVersionsPage(t, s3a, client, "/buckets/b", 100, "", "")
	require.False(t, truncated)
	wantIds := make([]string, 0, len(want))
	for _, item := range want {
		wantIds = append(wantIds, itemId(item))
	}
	require.Equal(t, []string{".hidden/file:h1", ".hidden/z:z1", "a:a2", "a:a1", "a.copy:c2", "a.copy:c1", "d.x:null", "d/f:f1", "d/g:g1"}, wantIds)

	for maxKeys := 1; maxKeys <= len(wantIds)+1; maxKeys++ {
		var got []string
		keyMarker, versionIdMarker := "", ""
		for i := 0; i < 20; i++ {
			page, nextKey, nextVersion, trunc := listVersionsPage(t, s3a, client, "/buckets/b", maxKeys, keyMarker, versionIdMarker)
			for _, item := range page {
				got = append(got, itemId(item))
			}
			if !trunc {
				break
			}
			keyMarker, versionIdMarker = nextKey, nextVersion
		}
		assert.Equal(t, wantIds, got, "maxKeys=%d", maxKeys)
	}
}
