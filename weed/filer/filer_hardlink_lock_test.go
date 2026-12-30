package filer

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Names may hold any byte, so a path of the right length can end as a link id does.
func TestLockOfAPathThatEndsLikeALinkId(t *testing.T) {
	for name, id := range map[string]HardLinkId{
		"file":   FirstLinkLock("/1234567890\x01"),
		"folder": FirstLinksLock("/12345678901\x01"),
	} {
		t.Run(name, func(t *testing.T) {
			wrapper := countingWrapper(newStubFilerStore())
			var bounded, lost bool
			wrapper.linkLock = func(ctx context.Context, _ HardLinkId) (func(), func() bool, error) {
				_, bounded = ctx.Deadline()
				return func() {}, func() bool { return !lost }, nil
			}
			held, release, err := wrapper.holdLink(context.Background(), id)
			require.NoError(t, err)
			defer release()

			_, releaseNext, err := wrapper.holdLink(held, NewHardLinkId())
			require.NoError(t, err)
			defer releaseNext()
			assert.False(t, bounded, "the wait for the next lock is bounded as after a hard link")

			require.NoError(t, wrapper.InsertEntry(held, &Entry{FullPath: "/kept"}))
			lost = true
			assert.Error(t, wrapper.InsertEntry(held, &Entry{FullPath: "/lost"}))
		})
	}
}
