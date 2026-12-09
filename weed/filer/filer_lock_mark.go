package filer

import (
	"context"
	"fmt"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

type heldLockKey struct{}

// WithHeldLock marks ctx as a write applied under the named lock, its token
// checked by the lock's primary.
func WithHeldLock(ctx context.Context, lockName string) context.Context {
	return context.WithValue(ctx, heldLockKey{}, lockName)
}

// HeldLock returns the lock that WithHeldLock gave ctx, or "".
func HeldLock(ctx context.Context) string {
	name, _ := ctx.Value(heldLockKey{}).(string)
	return name
}

func lockMark(entry *Entry) string {
	if entry == nil {
		return ""
	}
	return string(entry.Extended[filer_pb.ExtLockRequiredKey])
}

// CheckLockMark refuses a write that replaces oldEntry with newEntry (nil for
// a delete) unless ctx holds the lock oldEntry is marked with, or, for an
// entry not yet marked, the lock newEntry marks it with.
func CheckLockMark(ctx context.Context, oldEntry, newEntry *Entry) error {
	required := lockMark(oldEntry)
	if required == "" {
		required = lockMark(newEntry)
	}
	if required == "" || required == HeldLock(ctx) {
		return nil
	}
	path := oldEntry
	if path == nil {
		path = newEntry
	}
	return fmt.Errorf("%w: %s requires lock %s", filer_pb.ErrLockNotHeld, path.FullPath, required)
}
