package filersink

import (
	"fmt"
	"path"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

func (c *moveCluster) holdsEntries(dir string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for p := range c.entries {
		if path.Dir(p) == dir {
			return true
		}
	}
	return false
}

// The source uses a name again at which the target keeps its own entry.
func TestEventsOnAKeptName(t *testing.T) {
	const mode, until = s3_constants.ExtObjectLockModeKey, s3_constants.ExtRetentionUntilDateKey
	locked := []string{mode, "COMPLIANCE", until, "4070908800"}
	own, ownLocked, ownFile := entryAt("d", true, 2), entryAt("d", true, 2, locked...), entryAt("d", false, 2, locked...)
	create := func(entry *filer_pb.Entry) func(fs *FilerSink) error {
		return func(fs *FilerSink) error { return fs.CreateEntry("/buckets/b/d", entry, nil) }
	}
	update := func(from, to *filer_pb.Entry) func(fs *FilerSink) error {
		return func(fs *FilerSink) error {
			found, err := fs.UpdateEntry("/buckets/b/d", from, "/buckets/b", to, true, nil)
			require.True(t, found, "else the caller deletes what is there")
			return err
		}
	}
	move := func(from, to string, entry *filer_pb.Entry) func(fs *FilerSink) error {
		return func(fs *FilerSink) error {
			renamed := entryAt(to, entry.IsDirectory, 1)
			return fs.MoveEntry("/buckets/b/"+from, "/buckets/b/"+to, entry, renamed, nil)
		}
	}
	for _, test := range []struct {
		name  string
		kept  *filer_pb.Entry
		child bool
		event func(fs *FilerSink) error
		// what is at the other names then
		there, gone []string
	}{
		{name: "file in place of a folder", kept: own, child: true, event: create(entryAt("d", false, 5))},
		{name: "folder in place of a file", kept: ownFile, event: create(entryAt("d", true, 5))},
		{name: "file in place of a locked file", kept: ownFile, event: create(sourceFile("d", 5, 5, "a"))},
		{name: "file updated", kept: own, child: true, event: update(entryAt("d", false, 5), entryAt("d", false, 6))},
		{name: "file updated, a locked one here", kept: ownFile, event: update(sourceFile("d", 5, 5, "a"), sourceFile("d", 6, 6, "ab"))},
		{name: "file moved there", kept: own, child: true, event: move("f", "d", entryAt("f", false, 1)), there: []string{"f"}},
		{name: "file moved over a locked file", kept: ownFile, event: move("f", "d", entryAt("f", false, 1)), there: []string{"f"}},
		{name: "folder moved there", kept: own, child: true, event: move("e", "d", entryAt("e", true, 1)), there: []string{"e", "e/x"}},
		{name: "folder moved over a locked marker", kept: ownLocked, event: move("e", "d", entryAt("e", true, 1)), there: []string{"e", "e/x"}},
		{name: "what was in the folder moved", kept: own, child: true, event: move("e/x", "d/x", entryAt("x", false, 1)), there: []string{"d/x"}, gone: []string{"e/x"}},
		{name: "file moved on from there", kept: own, child: true, event: move("d", "g", entryAt("d", false, 1)), there: []string{"g"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			target, fs := newMoveCluster(t, nil)
			target.put("/buckets", entryAt("b", true, 1, s3_constants.ExtObjectLockEnabledKey, s3_constants.ObjectLockEnabled))
			target.put("/buckets/b", entryAt("f", false, 1))
			target.put("/buckets/b", entryAt("e", true, 1))
			target.put("/buckets/b/e", entryAt("x", false, 1))
			target.put("/buckets/b", test.kept)
			if test.child {
				target.put("/buckets/b/d", entryAt("new", false, 2))
			}
			require.NoError(t, test.event(fs), "a failed event holds up the sync")
			require.Len(t, target.at("/buckets/b/d").GetExtended(), len(test.kept.Extended))
			require.Equal(t, test.kept.IsDirectory, target.at("/buckets/b/d").GetIsDirectory())
			require.Equal(t, test.kept.Attributes.Mtime, target.at("/buckets/b/d").GetAttributes().GetMtime())
			require.Equal(t, test.child, target.at("/buckets/b/d/new") != nil)
			for _, name := range test.there {
				require.NotNil(t, target.at("/buckets/b/"+name), name)
			}
			for _, name := range test.gone {
				require.Nil(t, target.at("/buckets/b/"+name), name)
			}
			require.Zero(t, target.copied)
		})
	}

	t.Run("nothing of its own there", func(t *testing.T) {
		target, fs := newMoveCluster(t, nil)
		target.put("/buckets/b", entryAt("e", true, 1))
		target.put("/buckets/b", entryAt("d", true, 2))
		require.NoError(t, move("e", "d", entryAt("e", true, 1))(fs))
		require.Nil(t, target.at("/buckets/b/e"))
	})
}

// The write of a hard-linked file can come with another name of it, or with the
// move of one. All its names on the target show it, unless they share a locked file.
func TestWriteOfAHardLinkedFile(t *testing.T) {
	const bucket = "/buckets/b"
	linkId := filer.NewHardLinkId()
	linked := func(entry *filer_pb.Entry, linkId []byte) *filer_pb.Entry {
		entry = proto.Clone(entry).(*filer_pb.Entry)
		entry.HardLinkId, entry.HardLinkCounter = linkId, 2
		return entry
	}
	source := func(name string) *filer_pb.Entry { return linked(sourceFile(name, 50, 50, "abc"), linkId) }
	for name, test := range map[string]struct {
		event func(fs *FilerSink) error
		names []string
	}{
		"moved to a kept name": {func(fs *FilerSink) error {
			return fs.MoveEntry(bucket+"/f", bucket+"/d", source("f"), source("d"), nil)
		}, []string{"f"}},
		"created at a kept name": {func(fs *FilerSink) error {
			return fs.CreateEntry(bucket+"/d", source("d"), nil)
		}, []string{"f"}},
		"created": {func(fs *FilerSink) error {
			return fs.CreateEntry(bucket+"/g", source("g"), nil)
		}, []string{"f", "g"}},
		"a file linked since": {func(fs *FilerSink) error {
			_, err := fs.UpdateEntry(bucket+"/h", sourceFile("h", 30, 30, "b"), bucket, source("h"), true, nil)
			return err
		}, []string{"f", "h"}},
	} {
		for _, locked := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, locked=%v", name, locked), func(t *testing.T) {
				target, fs := newMoveCluster(t, nil)
				targetId := fs.targetLinkId(linkId)
				stale := linked(copyOf(sourceFile("f", 40, 40, "a")), targetId)
				if locked {
					stale.Extended = map[string][]byte{s3_constants.ExtLegalHoldKey: []byte(s3_constants.LegalHoldOn)}
				}
				target.put("/buckets", entryAt("b", true, 1, s3_constants.ExtObjectLockEnabledKey, s3_constants.ObjectLockEnabled))
				target.put(bucket, stale)
				require.NoError(t, target.putLinked(stale))
				target.put(bucket, entryAt("d", true, 2))
				target.put(bucket+"/d", entryAt("new", false, 2))
				target.put(bucket, copyOf(sourceFile("h", 30, 30, "b")))

				require.NoError(t, test.event(fs), "a failed event holds up the sync")

				require.NoError(t, fs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
					file, err := linkedFile(client, bucket+"/f", targetId)
					if locked {
						require.Len(t, file.GetChunks(), 1)
						require.Contains(t, file.GetExtended(), s3_constants.ExtLegalHoldKey)
						require.Zero(t, target.copied)
					} else {
						require.Len(t, file.GetChunks(), 3)
						require.EqualValues(t, 50, file.GetAttributes().GetMtime())
					}
					return err
				}))
				for _, name := range test.names {
					require.Equal(t, targetId, target.at(bucket+"/"+name).GetHardLinkId(), name)
				}
				require.True(t, target.at(bucket+"/d").GetIsDirectory())
				for path := range target.entries {
					require.NotContains(t, path, ".sync-")
				}
			})
		}
	}
}
