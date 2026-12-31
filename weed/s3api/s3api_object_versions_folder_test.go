package s3api

import (
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/require"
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
					vc := &versionCollector{s3a: s3a, list: s3a.list, bucket: "b"}
					versions, err := vc.getObjectVersionList("a", folder)
					require.NoError(t, err)
					s3a.removeNullVersionFile("b", "a")
					read, readErr := s3a.doGetLatestObjectVersion("b", "a", 1)
					if history {
						require.NoError(t, listErr)
						require.Equal(t, id, string(listed.Extended[s3_constants.ExtVersionIdKey]))
						require.Len(t, versions, 1)
						require.Equal(t, id, versions[0].VersionId)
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
