package filer

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Names may hold any byte, so a path of the right length can end as a link id does.
func TestLockOfAPathThatEndsLikeALinkId(t *testing.T) {
	for name, id := range map[string]HardLinkId{
		"file":   FirstLinkLock("/123456/f\x01"),
		"folder": FirstLinkLock("/123456\x01/f"),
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

// Another filer holds the last lock and waits for the first one.
func TestLocksTakenAtOnceAreGivenUpForAnotherThatWaits(t *testing.T) {
	wrapper := countingWrapper(newStubFilerStore())
	locks := map[string]chan struct{}{}
	ids := AllFirstLinkLocks("/dir")[:4]
	for _, id := range ids {
		locks[string(id)] = make(chan struct{}, 1)
	}
	wrapper.linkLock = func(ctx context.Context, id HardLinkId) (func(), func() bool, error) {
		select {
		case locks[string(id)] <- struct{}{}:
			return func() { <-locks[string(id)] }, func() bool { return true }, nil
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
	}
	first, last := locks[string(ids[0])], locks[string(ids[3])]
	last <- struct{}{}
	go func() {
		time.Sleep(firstLinksWait / 4) // the others are taken by then
		first <- struct{}{}
		<-first
		<-last
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	held, release, err := (&Filer{Store: wrapper}).HoldFirstLinks(ctx, ids)
	require.NoError(t, err)
	for _, id := range ids {
		assert.True(t, HoldsLink(held, id))
		assert.Len(t, locks[string(id)], 1)
	}
	release()
	for _, id := range ids {
		assert.Empty(t, locks[string(id)])
	}
}

// The record of a file is changed while those of any number of others are.
func TestLinkRecordsDoNotWaitForEachOther(t *testing.T) {
	wrapper := countingWrapper(newStubFilerStore())
	id := NewHardLinkId()
	release := wrapper.holdLinkRecord(id)
	others := make(chan struct{})
	go func() {
		defer close(others)
		for range 1000 {
			wrapper.holdLinkRecord(NewHardLinkId())()
		}
	}()
	select {
	case <-others:
	case <-time.After(10 * time.Second):
		t.Fatal("the record of another file waits")
	}

	if _, acquired := wrapper.linkLocks.TryAcquireLock("test", string(id), util.ExclusiveLock); acquired {
		t.Error("two changes of one record at the same time")
	}
	release()
	lock, acquired := wrapper.linkLocks.TryAcquireLock("test", string(id), util.ExclusiveLock)
	if !acquired {
		t.Fatal("the record is still held after its release")
	}
	wrapper.linkLocks.ReleaseLock(string(id), lock)
}

// The lock of a contended file would be let go before the commit of a transaction that
// is open already, and the wait for it would use up the time such a transaction has.
func TestContendedLinkIsNotLockedInsideATransaction(t *testing.T) {
	wrapper := countingWrapper(newVersionedStore())
	var locks int
	wrapper.linkLock = func(context.Context, HardLinkId) (func(), func() bool, error) {
		locks++
		return func() {}, func() bool { return true }, nil
	}
	id := NewHardLinkId()
	wrapper.contendedLinks.note(id)

	_, release, err := wrapper.holdLink(context.Background(), id)
	require.NoError(t, err)
	release()
	require.Equal(t, 1, locks)

	f := &Filer{Store: wrapper}
	txCtx, err := f.BeginTransaction(context.Background())
	require.NoError(t, err)
	defer f.RollbackTransaction(txCtx)
	_, release, err = wrapper.holdLink(txCtx, id)
	require.NoError(t, err)
	release()
	require.Equal(t, 1, locks)
}
