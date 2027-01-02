package topology

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBucketNameBelongsToOneGroup(t *testing.T) {
	var names BucketNames
	change := func(c BucketNamesChange) {
		c.TableVersion = names.Version()
		names.Apply(&c)
	}
	claim := func(filerGroup, bucket string) BucketName {
		change(BucketNamesChange{Claims: []BucketName{{Bucket: bucket, FilerGroup: filerGroup}}})
		return names.Get(bucket)[0]
	}

	first := claim("east", "photos")
	require.Equal(t, BucketName{Bucket: "photos", FilerGroup: "east", Version: 1}, first)
	require.Equal(t, first, claim("west", "photos"), "another group has the name")
	require.Equal(t, first, claim("", "photos"), "another group has the name")

	// deleted and made again: the delete that ends late gives nothing back
	again := claim("east", "photos")
	require.NotEqual(t, first, again)
	change(BucketNamesChange{Releases: []BucketName{first}})
	require.Equal(t, []BucketName{again}, names.Get("photos"))
	change(BucketNamesChange{Releases: []BucketName{again}})
	require.Empty(t, names.Get("photos"))

	// one change can pass a name on
	west := claim("west", "photos")
	change(BucketNamesChange{Releases: []BucketName{west}, Claims: []BucketName{{Bucket: "photos"}}})
	require.Equal(t, "", names.Get("photos")[0].FilerGroup)
}

// A master that starts from a snapshot may get log entries again that the
// snapshot has already.
func TestBucketNamesTakeNoChangeTwice(t *testing.T) {
	log := []*BucketNamesChange{
		{TableVersion: 0, Claims: []BucketName{{Bucket: "docs", FilerGroup: "west"}}},
		{TableVersion: 1, Claims: []BucketName{{Bucket: "photos", FilerGroup: "east"}}},
		{TableVersion: 2, Releases: []BucketName{{Bucket: "photos", FilerGroup: "east", Version: 2}}},
		{TableVersion: 3, Claims: []BucketName{{Bucket: "photos", FilerGroup: "west"}}},
		{TableVersion: 3, Claims: []BucketName{{Bucket: "photos", FilerGroup: "east"}, {Bucket: "docs"}}}, // of a leader that did not know
	}
	var names BucketNames
	for _, change := range log {
		names.Apply(change)
	}
	require.Equal(t, []BucketName{{Bucket: "docs", FilerGroup: "west", Version: 1}, {Bucket: "photos", FilerGroup: "west", Version: 4}}, names.Get())

	snapshot, err := json.Marshal(names.Table())
	require.NoError(t, err)
	for from := range log {
		var restored BucketNames
		var table BucketNameTable
		require.NoError(t, json.Unmarshal(snapshot, &table))
		restored.Restore(&table)
		for _, change := range log[from:] {
			restored.Apply(change)
		}
		require.Equal(t, names.Table(), restored.Table(), "log from %d", from)
	}
	var none BucketNames
	require.Nil(t, none.Table())
	names.Restore(nil)
	require.Nil(t, names.Table())
}
