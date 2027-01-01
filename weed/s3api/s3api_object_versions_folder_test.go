package s3api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// The keys "a" and "a.versions/x" share the folder "a.versions": an object below it is
// not a version of "a", whatever its name.
func TestObjectsInAVersionsFolderAreNoVersions(t *testing.T) {
	const versionsDir = "/buckets/b/a" + s3_constants.VersionsFolder
	old := time.Now().Add(-3 * staleVersionPointerGrace)
	id := invertedVersionId(old)
	file := func(name, versionId string) *filer_pb.Entry {
		entry := &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{Mtime: old.Unix(), FileSize: 5}, Content: []byte("other"), Extended: map[string][]byte{}}
		if versionId != "" {
			entry.Extended[s3_constants.ExtVersionIdKey] = []byte(versionId)
		}
		return entry
	}
	for _, other := range []*filer_pb.Entry{
		file("x", "null"),
		file("v_null", "null"),
		file("v_foo", "null"),
		file("v_"+invertedVersionId(old.Add(time.Minute)), "null"),
		file("v_foo", ""),
		file("v_null", ""),
	} {
		for _, pointed := range []bool{false, true} {
			for _, history := range []bool{false, true} {
				name := other.Name + " stamped " + string(other.Extended[s3_constants.ExtVersionIdKey])
				if pointed {
					name += ", named by the pointer"
				}
				if history {
					name += ", beside a version"
				}
				t.Run(name, func(t *testing.T) {
					folder := &filer_pb.Entry{Name: "a.versions", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{}}
					if pointed {
						folder.Extended[s3_constants.ExtLatestVersionIdKey] = []byte("null")
						folder.Extended[s3_constants.ExtLatestVersionFileNameKey] = []byte(other.Name)
						setCachedListMetadata(folder, other)
					}
					f := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{
						versionsDir:                    folder,
						versionsDir + "/" + other.Name: other,
					}}
					if history {
						f.entries[versionsDir+"/v_"+id] = file("v_"+id, id)
					}
					s3a := newPutTestServer(t, startFakeFiler(t, f))

					listed, listErr := s3a.getLatestVersionEntryFromDirectoryEntry("b", "a", folder, true)
					vc := &versionCollector{s3a: s3a, list: s3a.list, getEntry: s3a.getEntry, bucket: "b"}
					versions, err := vc.getObjectVersionList("a", folder)
					require.NoError(t, err)
					s3a.removeNullVersionFile("b", "a")
					read, readErr := s3a.doGetLatestObjectVersion("b", "a", 1)
					if history {
						require.NoError(t, listErr)
						require.Equal(t, id, string(listed.Extended[s3_constants.ExtVersionIdKey]))
						require.Len(t, versions, 1)
						require.Equal(t, id, versions[0].VersionId)
						require.True(t, versions[0].IsLatest)
						require.NoError(t, readErr)
						require.Equal(t, "v_"+id, read.Name)
					} else {
						require.ErrorIs(t, listErr, filer_pb.ErrNotFound)
						require.Empty(t, versions)
						require.ErrorIs(t, readErr, filer_pb.ErrNotFound)
					}
					f.mu.Lock()
					defer f.mu.Unlock()
					require.Contains(t, f.entries, versionsDir+"/"+other.Name)
					if stored := f.entries[versionsDir]; stored != nil {
						require.NotEqual(t, other.Name, string(stored.Extended[s3_constants.ExtLatestVersionFileNameKey]))
					}
				})
			}
		}
	}
}

// A pointer that names the object of another key decides nothing: the current version
// is the newer one of the newest version and the null object.
func TestVersionListingWithAPointerToAnotherKey(t *testing.T) {
	const versionsDir = "/buckets/b/a" + s3_constants.VersionsFolder
	now := time.Now().Add(-time.Hour)
	older, newer := invertedVersionId(now.Add(-time.Minute)), invertedVersionId(now)
	version := func(id string, at time.Time) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "v_" + id, Attributes: &filer_pb.FuseAttributes{Mtime: at.Unix()}, Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(id)}}
	}
	for _, tc := range []struct {
		name    string
		regular *filer_pb.Entry
		want    string
	}{
		{"no null object", nil, newer},
		{"older null object", &filer_pb.Entry{Name: "a", Attributes: &filer_pb.FuseAttributes{Mtime: now.Add(-time.Hour).Unix()}}, newer},
		{"newer null object", &filer_pb.Entry{Name: "a", Attributes: &filer_pb.FuseAttributes{Mtime: now.Add(time.Minute).Unix()}}, "null"},
		{"a folder", &filer_pb.Entry{Name: "a", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: now.Add(time.Minute).Unix()}}, newer},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{
				"/buckets/b": {Name: "b", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{s3_constants.ExtVersioningKey: []byte(s3_constants.VersioningEnabled)}},
				versionsDir: {Name: "a.versions", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
					s3_constants.ExtLatestVersionIdKey:       []byte("null"),
					s3_constants.ExtLatestVersionFileNameKey: []byte("x"),
				}},
				versionsDir + "/x":          {Name: "x", Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")}},
				versionsDir + "/v_" + older: version(older, now.Add(-time.Minute)),
				versionsDir + "/v_" + newer: version(newer, now),
			}}
			if tc.regular != nil {
				f.entries["/buckets/b/a"] = tc.regular
			}
			s3a := newPutTestServer(t, startFakeFiler(t, f))
			page, err := s3a.listObjectVersions("b", "", "", "", "", 1000)
			require.NoError(t, err)
			var latest []string
			for _, e := range page.Entries {
				if e.Version != nil && e.Version.Key == "a" && e.Version.IsLatest {
					latest = append(latest, e.Version.VersionId)
				}
			}
			require.Equal(t, []string{tc.want}, latest)

			current, err := s3a.isCurrentLatestVersion("b", "a", newer)
			require.NoError(t, err)
			require.Equal(t, tc.want == newer, current)
			read, err := s3a.getLatestObjectVersion("b", "a")
			require.NoError(t, err)
			require.Equal(t, tc.want, versionIdOrNull(read))
		})
	}
}

// The object of the key "a.versions/v_foo" has the name of a version, so only the folder
// tells that a pointer to it names none.
func TestVersionListingWithAPointerToAnObjectNamedLikeAVersion(t *testing.T) {
	const versionsDir = "/buckets/b/a" + s3_constants.VersionsFolder
	now := time.Now().Add(-time.Hour)
	id := invertedVersionId(now)
	for name, tc := range map[string]struct {
		nullTime time.Time
		foo      *filer_pb.Entry
		want     string
	}{
		"older null object": {now.Add(-time.Hour), &filer_pb.Entry{}, id},
		"newer null object": {now.Add(time.Second), &filer_pb.Entry{}, "null"},
		"a folder":          {now.Add(time.Second), &filer_pb.Entry{IsDirectory: true}, "null"},
		"a version":         {now.Add(time.Second), &filer_pb.Entry{Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte("foo")}}, "foo"},
	} {
		t.Run(name, func(t *testing.T) {
			tc.foo.Name, tc.foo.Attributes = "v_foo", &filer_pb.FuseAttributes{Mtime: now.Add(time.Minute).Unix(), FileSize: 7}
			folder := &filer_pb.Entry{Name: "a.versions", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
				s3_constants.ExtLatestVersionIdKey:       []byte("foo"),
				s3_constants.ExtLatestVersionFileNameKey: []byte("v_foo"),
			}}
			setCachedListMetadata(folder, tc.foo)
			f := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{
				"/buckets/b":             {Name: "b", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{s3_constants.ExtVersioningKey: []byte(s3_constants.VersioningEnabled)}},
				"/buckets/b/a":           {Name: "a", Attributes: &filer_pb.FuseAttributes{Mtime: tc.nullTime.Unix()}},
				versionsDir:              folder,
				versionsDir + "/v_foo":   tc.foo,
				versionsDir + "/v_" + id: {Name: "v_" + id, Attributes: &filer_pb.FuseAttributes{Mtime: now.Unix()}, Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(id)}},
			}}
			s3a := newPutTestServer(t, startFakeFiler(t, f))
			page, err := s3a.listObjectVersions("b", "", "", "", "", 1000)
			require.NoError(t, err)
			latest := map[string]bool{}
			for _, e := range page.Entries {
				if e.Version != nil && e.Version.Key == "a" {
					latest[e.Version.VersionId] = e.Version.IsLatest
				}
			}
			want := map[string]bool{id: false, "null": false}
			want[tc.want] = true
			require.Equal(t, want, latest)
			for _, useCached := range []bool{false, true} {
				listed, err := s3a.getLatestVersionEntryFromDirectoryEntry("b", "a", folder, useCached)
				require.NoError(t, err)
				require.Equal(t, tc.want, versionIdOrNull(listed))
			}
			// asked before a read, which repairs the pointer
			for version := range want {
				current, err := s3a.isCurrentLatestVersion("b", "a", version)
				require.NoError(t, err)
				require.Equal(t, version == tc.want, current, version)
			}
			read, err := s3a.getLatestObjectVersion("b", "a")
			require.NoError(t, err)
			require.Equal(t, tc.want, versionIdOrNull(read))
		})
	}
}

// The key "a.versions/v_<id>" can have the id of a version of "a", whose file its object
// then replaced. The file may also be gone.
func TestPointerToAVersionThatIsGone(t *testing.T) {
	const versionsDir = "/buckets/b/a" + s3_constants.VersionsFolder
	now := time.Now().Add(-time.Hour)
	id, gone := invertedVersionId(now), invertedVersionId(now.Add(time.Minute))
	replaced := &filer_pb.Entry{Name: "v_" + gone, Attributes: &filer_pb.FuseAttributes{Mtime: now.Add(time.Minute).Unix()}, Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")}}
	for name, tc := range map[string]struct {
		nullTime time.Time
		file     *filer_pb.Entry
		want     string
	}{
		"replaced, older null object": {now.Add(-time.Hour), replaced, id},
		"replaced, newer null object": {now.Add(time.Second), replaced, "null"},
		"no file, older null object":  {now.Add(-time.Hour), nil, id},
	} {
		t.Run(name, func(t *testing.T) {
			folder := &filer_pb.Entry{Name: "a.versions", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
				s3_constants.ExtLatestVersionIdKey:       []byte(gone),
				s3_constants.ExtLatestVersionFileNameKey: []byte("v_" + gone),
			}}
			f := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{
				"/buckets/b":             {Name: "b", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{s3_constants.ExtVersioningKey: []byte(s3_constants.VersioningEnabled)}},
				"/buckets/b/a":           {Name: "a", Attributes: &filer_pb.FuseAttributes{Mtime: tc.nullTime.Unix()}},
				versionsDir:              folder,
				versionsDir + "/v_" + id: {Name: "v_" + id, Attributes: &filer_pb.FuseAttributes{Mtime: now.Unix()}, Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(id)}},
			}}
			if tc.file != nil {
				f.entries[versionsDir+"/v_"+gone] = tc.file
			}
			s3a := newPutTestServer(t, startFakeFiler(t, f))
			page, err := s3a.listObjectVersions("b", "", "", "", "", 1000)
			require.NoError(t, err)
			latest := map[string]bool{}
			for _, e := range page.Entries {
				if e.Version != nil && e.Version.Key == "a" {
					latest[e.Version.VersionId] = e.Version.IsLatest
				}
			}
			require.Equal(t, map[string]bool{id: tc.want == id, "null": tc.want == "null"}, latest)
			listed, err := s3a.getLatestVersionEntryFromDirectoryEntry("b", "a", folder, false)
			require.NoError(t, err)
			require.Equal(t, tc.want, versionIdOrNull(listed))
			// asked before a read, which repairs the pointer
			current, err := s3a.isCurrentLatestVersion("b", "a", id)
			require.NoError(t, err)
			require.Equal(t, tc.want == id, current)
			read, err := s3a.getLatestObjectVersion("b", "a")
			require.NoError(t, err)
			require.Equal(t, tc.want, versionIdOrNull(read))
		})
	}
}

// A version written outside the normal PUT path has its id only in its name. A listing
// has it, as a GET does.
func TestVersionListingHasAVersionWithoutAnIdAttribute(t *testing.T) {
	const versionsDir = "/buckets/b/a" + s3_constants.VersionsFolder
	now := time.Now().Add(-time.Hour)
	older, newer := invertedVersionId(now.Add(-time.Minute)), invertedVersionId(now)
	for _, tc := range []struct {
		name     string
		imported string
		extended map[string][]byte
	}{
		{"the newest, without attributes", newer, nil},
		{"the newest, with other attributes", newer, map[string][]byte{s3_constants.ExtETagKey: []byte("abc")}},
		{"an older one", older, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{
				versionsDir: {Name: "a.versions", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
			}}
			for id, at := range map[string]time.Time{older: now.Add(-time.Minute), newer: now} {
				entry := &filer_pb.Entry{Name: "v_" + id, Attributes: &filer_pb.FuseAttributes{Mtime: at.Unix()}, Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(id)}}
				if id == tc.imported {
					entry.Extended = tc.extended
				}
				f.entries[versionsDir+"/v_"+id] = entry
			}
			s3a := newPutTestServer(t, startFakeFiler(t, f))
			s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningEnabled})
			page, err := s3a.listObjectVersions("b", "", "", "", "", 1000)
			require.NoError(t, err)
			latest := map[string]bool{}
			for _, e := range page.Entries {
				require.NotNil(t, e.Version)
				require.Equal(t, "a", e.Version.Key)
				latest[e.Version.VersionId] = e.Version.IsLatest
			}
			require.Equal(t, map[string]bool{newer: true, older: false}, latest)
			read, err := s3a.getLatestObjectVersion("b", "a")
			require.NoError(t, err)
			require.Equal(t, "v_"+newer, read.Name)
			read, err = s3a.getSpecificObjectVersion("b", "a", tc.imported)
			require.NoError(t, err)
			require.Equal(t, "v_"+tc.imported, read.Name)
		})
	}
}

// The null delete marker of "k" and the object of the key "k.versions/v_null" have the
// same path. A PUT of "k" in a suspended bucket removes only the marker.
func TestSuspendedRoutedPutKeepsTheObjectOfAnotherKey(t *testing.T) {
	const path = "/buckets/b/k.versions/v_null"
	for _, marker := range []bool{false, true} {
		f, s3a := newVersionedPutFiler(t)
		f.entries["/buckets/b"].Extended[s3_constants.ExtVersioningKey] = []byte(s3_constants.VersioningSuspended)
		f.entries[path] = &filer_pb.Entry{Name: "v_null", Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")}}
		if marker {
			f.entries[path].Extended[s3_constants.ExtDeleteMarkerKey] = []byte("true")
		}
		routeToOwner(s3a)
		r := httptest.NewRequest(http.MethodPut, "/b/k", strings.NewReader("new"))
		_, code, _ := s3a.putSuspendedVersioningObject(r, "b", "k", r.Body, "")
		require.Equal(t, s3err.ErrNone, code)
		require.Equal(t, 1, f.txnCount)
		require.Equal(t, !marker, f.entries[path] != nil, "marker %v", marker)
		require.Empty(t, latestVersionId(f))
	}
}

// A read of "a" and the delete of a version of "a" clean up the folder "a.versions",
// but not an object that is stored at that path.
func TestVersionCleanupKeepsAnObjectAtTheFolder(t *testing.T) {
	const versionsPath = "/buckets/b/a" + s3_constants.VersionsFolder
	old := time.Now().Add(-3 * staleVersionPointerGrace)
	id := invertedVersionId(old)
	marker := func(keys ...string) *filer_pb.Entry {
		entry := &filer_pb.Entry{Name: "a.versions", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mime: s3_constants.FolderMimeType}, Extended: map[string][]byte{}}
		for _, key := range keys {
			entry.Extended[key] = []byte("x")
		}
		return entry
	}
	stale := func(entry *filer_pb.Entry) *filer_pb.Entry {
		entry.Extended[s3_constants.ExtLatestVersionIdKey] = []byte(id)
		entry.Extended[s3_constants.ExtLatestVersionFileNameKey] = []byte("v_" + id)
		return entry
	}
	folder := marker()
	folder.Attributes.Mime = ""
	for _, tc := range []struct {
		name  string
		entry *filer_pb.Entry
		kept  bool
	}{
		{"file", &filer_pb.Entry{Name: "a.versions", Attributes: &filer_pb.FuseAttributes{FileSize: 4}, Content: []byte("data"), Extended: map[string][]byte{s3_constants.ExtETagKey: []byte("x")}}, true},
		{"file without metadata", &filer_pb.Entry{Name: "a.versions", Attributes: &filer_pb.FuseAttributes{FileSize: 4}, Content: []byte("data")}, true},
		{"marker", marker(s3_constants.ExtAmzOwnerKey), true},
		{"marker without metadata", marker(), true},
		{"marker with a stale pointer", stale(marker(s3_constants.ExtAmzOwnerKey)), true},
		{"typed folder with a stale pointer", stale(marker()), false},
		{"folder", folder, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			newServer := func() (*S3ApiServer, *ambiguousPutFiler) {
				f := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{versionsPath: proto.Clone(tc.entry).(*filer_pb.Entry)}}
				return newPutTestServer(t, startFakeFiler(t, f)), f
			}
			check := func(f *ambiguousPutFiler) {
				f.mu.Lock()
				defer f.mu.Unlock()
				if tc.kept {
					require.Contains(t, f.entries, versionsPath)
				} else {
					require.NotContains(t, f.entries, versionsPath)
				}
			}

			s3a, f := newServer()
			_, err := s3a.doGetLatestObjectVersion("b", "a", 1)
			require.ErrorIs(t, err, filer_pb.ErrNotFound)
			check(f)

			if tc.name == "marker without metadata" {
				return // the folder of an old release, once a version was deleted from it
			}
			s3a, f = newServer()
			require.NoError(t, s3a.updateLatestVersionAfterDeletion(context.Background(), "b", "a"))
			check(f)
		})
	}
}

// Every move of the latest pointer of "a" writes the entry "a.versions" back, with the
// body of an object that is stored there.
func TestPointerUpdateKeepsTheObjectAtTheFolder(t *testing.T) {
	const versionsPath = "/buckets/b/a" + s3_constants.VersionsFolder
	older, latest := invertedVersionId(time.Now().Add(-2*time.Hour)), invertedVersionId(time.Now().Add(-time.Hour))
	version := func(id string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "v_" + id, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(id)}}
	}
	for name, update := range map[string]func(s3a *S3ApiServer) error{
		"before a delete": func(s3a *S3ApiServer) error {
			_, _, err := s3a.repointLatestBeforeDeletion(context.Background(), "b", "a", latest)
			return err
		},
		"after a delete": func(s3a *S3ApiServer) error {
			return s3a.updateLatestVersionAfterDeletion(context.Background(), "b", "a")
		},
		"suspended put": func(s3a *S3ApiServer) error {
			return s3a.updateIsLatestFlagsForSuspendedVersioning("b", "a")
		},
		"put": func(s3a *S3ApiServer) error {
			return s3a.updateLatestVersionInDirectory("b", "a", latest, "v_"+latest, version(latest))
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{
				versionsPath: {
					Name: "a.versions", IsDirectory: true, Content: []byte("body"), WormEnforcedAtTsNs: 7,
					RemoteEntry: &filer_pb.RemoteEntry{StorageName: "cloud", RemoteSize: 4},
					Attributes:  &filer_pb.FuseAttributes{Mime: s3_constants.FolderMimeType, FileSize: 4},
					Extended: map[string][]byte{
						s3_constants.ExtAmzOwnerKey:              []byte("alice"),
						s3_constants.ExtLatestVersionIdKey:       []byte(latest),
						s3_constants.ExtLatestVersionFileNameKey: []byte("v_" + latest),
					},
				},
				versionsPath + "/v_" + older:  version(older),
				versionsPath + "/v_" + latest: version(latest),
			}}
			require.NoError(t, update(newPutTestServer(t, startFakeFiler(t, f))))

			f.mu.Lock()
			defer f.mu.Unlock()
			require.Positive(t, f.stores, "the pointer was written")
			entry := f.entries[versionsPath]
			require.Equal(t, "body", string(entry.Content))
			require.Equal(t, "cloud", entry.GetRemoteEntry().GetStorageName())
			require.EqualValues(t, 7, entry.WormEnforcedAtTsNs)
			require.Equal(t, "alice", string(entry.Extended[s3_constants.ExtAmzOwnerKey]))
		})
	}
}

// The folder "a.versions" is removed only as it was read: a marker "a.versions/" that is
// written in between stays, and a folder that only changed is read again.
func TestVersionCleanupKeepsAMarkerWrittenMeanwhile(t *testing.T) {
	const versionsPath = "/buckets/b/a" + s3_constants.VersionsFolder
	folder := func() *filer_pb.Entry {
		return &filer_pb.Entry{Name: "a.versions", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: 1}}
	}
	marker := folder()
	marker.Attributes.Mtime = 5
	marker.Attributes.Mime = s3_constants.FolderMimeType
	marker.Extended = map[string][]byte{s3_constants.ExtETagKey: []byte("x"), s3_constants.ExtAmzOwnerKey: []byte("alice")}
	touched := folder()
	touched.Attributes.Mtime = 5

	afterDelete := func(s3a *S3ApiServer) error { return s3a.rmVersionsDir(context.Background(), "b", "a") }
	read := func(s3a *S3ApiServer) error {
		_, err := s3a.doGetLatestObjectVersion("b", "a", 1)
		if errors.Is(err, filer_pb.ErrNotFound) {
			return nil
		}
		return err
	}
	for _, tc := range []struct {
		name      string
		cleanup   func(s3a *S3ApiServer) error
		meanwhile *filer_pb.Entry
		noTxn     bool
		wantErr   error
		kept      bool
	}{
		{name: "delete, marker written", cleanup: afterDelete, meanwhile: marker, wantErr: errNotVersionsFolder, kept: true},
		{name: "delete, folder changed", cleanup: afterDelete, meanwhile: touched},
		{name: "delete, filer without transactions", cleanup: afterDelete, noTxn: true},
		{name: "delete, marker written, filer without transactions", cleanup: afterDelete, meanwhile: marker, noTxn: true, kept: true},
		{name: "read, marker written", cleanup: read, meanwhile: marker, kept: true},
		{name: "read, nothing written", cleanup: read},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{versionsPath: folder()}}
			write := func() {
				if tc.meanwhile != nil {
					f.entries[versionsPath], tc.meanwhile = tc.meanwhile, nil
				}
			}
			f.txnCheck = func(*filer_pb.ObjectTransactionRequest) { write() }
			f.beforeDelete = write
			if tc.noTxn {
				f.txnCheck = nil
				f.txnErr, f.txnNoApply = status.Error(codes.Unimplemented, "no transactions"), true
			}
			require.ErrorIs(t, tc.cleanup(newPutTestServer(t, startFakeFiler(t, f))), tc.wantErr)

			f.mu.Lock()
			defer f.mu.Unlock()
			if tc.kept {
				require.Contains(t, f.entries, versionsPath)
			} else {
				require.NotContains(t, f.entries, versionsPath)
			}
		})
	}
}

// The marker "a.versions/" commits on the write owner of its own path. The write owner of
// "a" may still have the folder there, and its removal would replicate over the marker.
func TestReadKeepsAMarkerStoredOnAnotherFiler(t *testing.T) {
	for _, tc := range []struct {
		name          string
		pointer       bool
		stored        bool // the marker is on its owner before the read
		duringLock    bool // or is stored by the writer that holds the lock the read waits for
		lookupErr     error
		orphan        bool
		handover      bool
		changesInLock bool
		removed       bool
		lockExpected  bool
	}{
		{name: "nothing stored", removed: true, lockExpected: true},
		{name: "nothing stored, stale pointer", pointer: true, removed: true, lockExpected: true},
		{name: "marker stored", stored: true, lockExpected: true},
		{name: "marker stored, stale pointer", pointer: true, stored: true, lockExpected: true},
		{name: "marker being stored", duringLock: true, lockExpected: true},
		{name: "its owner does not answer", pointer: true, lookupErr: status.Error(codes.Internal, "store"), lockExpected: true},
		{name: "another key in the folder", orphan: true},
		{name: "its owner changes", pointer: true, handover: true},
		{name: "its owner changes while the read waits for the lock", pointer: true, changesInLock: true, lockExpected: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			keyFiler := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{}}
			markerFiler := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{}}
			keyOwner, markerOwner := startFakeFiler(t, keyFiler), startFakeFiler(t, markerFiler)
			s3a := newPutTestServer(t, keyOwner)
			s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, keyOwner)
			s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{keyOwner, markerOwner}, 1)

			object := ""
			for i := 0; object == ""; i++ {
				candidate := fmt.Sprintf("a%d", i)
				if s3a.routableWriteOwner("b", candidate) == keyOwner && s3a.routableWriteOwner("b", candidate+".versions/") == markerOwner {
					object = candidate
				}
			}
			name := object + s3_constants.VersionsFolder
			versionsPath := "/buckets/b/" + name
			folder := &filer_pb.Entry{Name: name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: 1}}
			if tc.pointer {
				folder.Extended = map[string][]byte{s3_constants.ExtLatestVersionIdKey: []byte("gone"), s3_constants.ExtLatestVersionFileNameKey: []byte("v_gone")}
			}
			keyFiler.entries[versionsPath] = proto.Clone(folder).(*filer_pb.Entry)
			if tc.orphan {
				keyFiler.entries[versionsPath+"/x"] = &filer_pb.Entry{Name: "x", Attributes: &filer_pb.FuseAttributes{}}
			}
			storeMarker := func() {
				markerFiler.mu.Lock()
				defer markerFiler.mu.Unlock()
				markerFiler.entries[versionsPath] = &filer_pb.Entry{Name: name, IsDirectory: true,
					Attributes: &filer_pb.FuseAttributes{Mtime: 5, Mime: s3_constants.FolderMimeType},
					Extended:   map[string][]byte{s3_constants.ExtETagKey: []byte("x"), s3_constants.ExtAmzOwnerKey: []byte("alice")}}
			}
			if tc.stored {
				storeMarker()
			}
			markerFiler.lookupErr, markerFiler.lookupFailKey = tc.lookupErr, versionsPath
			var locked []string
			s3a.newObjectWriteLock = func(bucket, key string) (objectWriteLock, error) {
				locked = append(locked, s3a.objectRouteKey(bucket, key))
				if tc.duringLock {
					storeMarker()
				}
				if tc.changesInLock {
					s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{keyOwner}, 2)
				}
				return nil, nil
			}

			if tc.handover {
				s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{keyOwner}, 2)
			}

			_, err := s3a.doGetLatestObjectVersion("b", object, 1)
			require.ErrorIs(t, err, filer_pb.ErrNotFound)

			keyFiler.mu.Lock()
			defer keyFiler.mu.Unlock()
			if tc.removed {
				require.NotContains(t, keyFiler.entries, versionsPath)
			} else {
				require.True(t, proto.Equal(folder, keyFiler.entries[versionsPath]), "the folder is not written either: %v", keyFiler.entries[versionsPath])
			}
			if tc.lockExpected {
				require.Equal(t, []string{s3a.objectRouteKey("b", name+"/")}, locked)
			} else {
				require.Empty(t, locked)
			}
		})
	}
}
