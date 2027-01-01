package filer

import (
	"testing"

	"github.com/stretchr/testify/require"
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
