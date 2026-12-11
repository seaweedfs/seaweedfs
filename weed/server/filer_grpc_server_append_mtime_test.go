package weed_server

import (
	"context"
	"testing"
	"time"
)

func storedMtime(t *testing.T, store *appendHoldStore) time.Time {
	t.Helper()
	entry, err := store.renameTestStore.FindEntry(context.Background(), appendLockTestPath)
	if err != nil {
		t.Fatalf("FindEntry: %v", err)
	}
	return entry.Attr.Mtime
}

// An append changes the file's content, so it moves the file's mtime, as the
// ordinary flush of the writer's entry does: tail -F, rsync, make and backups
// read it.
func TestAppendMovesMtime(t *testing.T) {
	fs, store := newAppendConditionServer(t, false)
	before := storedMtime(t, store)
	if _, err := conditionalAppend(fs, true, 5); err != nil {
		t.Fatalf("append: %v", err)
	}
	if after := storedMtime(t, store); !after.After(before) {
		t.Fatalf("mtime after the append = %v, want later than %v", after, before)
	}
}

// An mtime ahead of the filer's clock (set by utimes, or another clock) is not
// moved back by an append.
func TestAppendDoesNotMoveMtimeBack(t *testing.T) {
	fs, store := newAppendConditionServer(t, false)
	ahead := time.Now().Add(time.Hour).Truncate(time.Second)
	store.entries[appendLockTestPath].Attr.Mtime = ahead
	if _, err := conditionalAppend(fs, true, 5); err != nil {
		t.Fatalf("append: %v", err)
	}
	if after := storedMtime(t, store); after.Before(ahead) {
		t.Fatalf("mtime after the append = %v, moved back from %v", after, ahead)
	}
}
