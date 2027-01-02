package filer

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestStoreBelongsToOneFilerGroup(t *testing.T) {
	store := newStubFilerStore()
	claim := func(filerGroup string) error {
		f := newUnconfiguredFiler(t)
		f.MasterClient.FilerGroup = filerGroup
		_, err := f.claimStoreForGroup(store)
		return err
	}
	for _, tc := range []struct{ owner, other string }{{"", "east"}, {"east", ""}, {"east", "west"}} {
		delete(store.kv, FilerStoreGroup)
		require.NoError(t, claim(tc.owner))
		require.NoError(t, claim(tc.owner), "a second filer, or a restart")
		require.ErrorContains(t, claim(tc.other), "-filerGroup="+tc.owner+" ")

		// what fs.group.rename does
		store.kv[FilerStoreGroup] = FilerStoreGroupValue(tc.other)
		require.NoError(t, claim(tc.other))
		require.Error(t, claim(tc.owner))
	}
}

func TestFilerGroupNames(t *testing.T) {
	var names FilerGroupNames
	names.Rename("east", 100)
	names.Rename("east", 100) // by another filer with the same store
	names.Rename("west", 200)
	names.Rename("east", 300)
	require.Len(t, names.Former, 3)
	for _, tc := range []struct {
		filerGroup string
		atNs       int64
		want       bool
	}{
		{"east", 0, false}, // not known when
		{"east", 50, true},
		{"east", 150, false},
		{"east", 250, true},
		{"east", 350, false},
		{"west", 50, false},
		{"west", 150, true},
		{"", 50, false},
	} {
		require.Equal(t, tc.want, WasNamed(names.Former, tc.filerGroup, tc.atNs), "%q at %d", tc.filerGroup, tc.atNs)
	}
}

// Only a new store has no chunks from before its first filer.
func TestNewStoreNotesWhenItGotItsGroup(t *testing.T) {
	for _, isNew := range []bool{true, false} {
		configureTestStore(t, "leveldb2")
		if !isNew {
			configuredTest.store.kv[FilerStoreId] = []byte{0, 0, 0, 7}
		}
		before := time.Now().UnixNano()
		newUnconfiguredFiler(t).LoadConfiguration(util.GetViper())

		names, err := ParseFilerGroupNames(configuredTest.store.kv[FilerStoreGroupNames])
		require.NoError(t, err)
		require.Equal(t, isNew, names.SinceNs >= before, "since %d", names.SinceNs)
	}
}
