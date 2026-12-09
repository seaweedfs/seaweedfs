package weed_server

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func markedEntry(name, lockName string) *filer_pb.Entry {
	entry := &filer_pb.Entry{
		Name:       name,
		Attributes: &filer_pb.FuseAttributes{Mtime: 1700000000, FileMode: 0644, Inode: 1},
	}
	if lockName != "" {
		entry.Extended = map[string][]byte{filer_pb.ExtLockRequiredKey: []byte(lockName)}
	}
	return entry
}

// changed is entry with a later mtime, so an update writes it.
func changed(entry *filer_pb.Entry) *filer_pb.Entry {
	entry.Attributes.Mtime++
	return entry
}

func (c *twoFilers) call(t *testing.T, fn func(ctx context.Context, client filer_pb.SeaweedFilerClient) error) error {
	t.Helper()
	var callErr error
	if err := pb.WithFilerClient(false, 0, c.addrA, c.dial, func(client filer_pb.SeaweedFilerClient) error {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		callErr = fn(ctx, client)
		return nil
	}); err != nil {
		t.Fatalf("dial: %v", err)
	}
	return callErr
}

func streamRenameVia(ctx context.Context, client filer_pb.SeaweedFilerClient, req *filer_pb.StreamRenameEntryRequest) error {
	stream, err := client.StreamRenameEntry(ctx, req)
	if err != nil {
		return err
	}
	for {
		if _, err := stream.Recv(); err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
	}
}

func (c *twoFilers) mark(p util.FullPath) string {
	entry, err := c.store.FindEntry(context.Background(), p)
	if err != nil {
		return "<missing>"
	}
	return string(entry.Extended[filer_pb.ExtLockRequiredKey])
}

func requireLockNotHeld(t *testing.T, what string, err error) {
	t.Helper()
	if status.Code(err) != codes.FailedPrecondition || !errors.Is(filer_pb.FilerErrorFromStatus(err), filer_pb.ErrLockNotHeld) {
		t.Fatalf("%s: err=%v, want FailedPrecondition LOCK_NOT_HELD", what, err)
	}
}

// An entry carrying the lock-required mark is written, renamed, deleted or
// unmarked only by a write naming its lock.
func TestLockMarkRefusesUnlockedWrites(t *testing.T) {
	c := newTwoFilers(t)
	setRing(c.fsA, 0, []pb.ServerAddress{c.addrA})
	name := lockNameServedBy(t, c.fsA.filer.Dlm.LockRing, c.addrA)
	otherName := name + ".other"
	token := c.lock(t, c.fsA, name, "", 60)
	otherToken := c.lock(t, c.fsA, otherName, "", 60)
	const marked = util.FullPath("/t/marked")

	create := func(entry *filer_pb.Entry, lockName, lockToken string) *filer_pb.CreateEntryResponse {
		t.Helper()
		var resp *filer_pb.CreateEntryResponse
		if err := c.call(t, func(ctx context.Context, client filer_pb.SeaweedFilerClient) (err error) {
			resp, err = client.CreateEntry(ctx, &filer_pb.CreateEntryRequest{Directory: "/t", Entry: entry, LockName: lockName, LockToken: lockToken})
			return err
		}); err != nil {
			t.Fatalf("create %s: %v", entry.Name, err)
		}
		return resp
	}

	if resp := create(markedEntry("unlocked-mark", name), "", ""); resp.ErrorCode != filer_pb.FilerError_LOCK_NOT_HELD {
		t.Fatalf("marking without the lock: %v", resp)
	}
	if resp := create(markedEntry("marked", name), otherName, otherToken); resp.ErrorCode != filer_pb.FilerError_LOCK_NOT_HELD {
		t.Fatalf("marking under another lock: %v", resp)
	}
	if resp := create(markedEntry("marked", name), name, token); resp.ErrorCode != filer_pb.FilerError_OK || resp.Error != "" {
		t.Fatalf("marking under the lock: %v", resp)
	}
	if resp := create(markedEntry("plain", ""), "", ""); resp.ErrorCode != filer_pb.FilerError_OK || resp.Error != "" {
		t.Fatalf("unmarked create: %v", resp)
	}

	if resp := create(markedEntry("marked", name), "", ""); resp.ErrorCode != filer_pb.FilerError_LOCK_NOT_HELD {
		t.Fatalf("unlocked create over a marked entry: %v", resp)
	}
	if resp := create(markedEntry("marked", ""), otherName, otherToken); resp.ErrorCode != filer_pb.FilerError_LOCK_NOT_HELD {
		t.Fatalf("create naming another lock over a marked entry: %v", resp)
	}
	requireLockNotHeld(t, "update", c.call(t, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		_, err := client.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{Directory: "/t", Entry: changed(markedEntry("marked", name))})
		return err
	}))
	requireLockNotHeld(t, "update removing the mark", c.call(t, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		_, err := client.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{Directory: "/t", Entry: changed(markedEntry("marked", ""))})
		return err
	}))
	requireLockNotHeld(t, "update marking an entry", c.call(t, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		_, err := client.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{Directory: "/t", Entry: changed(markedEntry("plain", name))})
		return err
	}))
	requireLockNotHeld(t, "delete", c.call(t, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		_, err := client.DeleteEntry(ctx, &filer_pb.DeleteEntryRequest{Directory: "/t", Name: "marked"})
		return err
	}))
	requireLockNotHeld(t, "atomic rename", c.call(t, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		_, err := client.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{OldDirectory: "/t", OldName: "marked", NewDirectory: "/t", NewName: "moved"})
		return err
	}))
	requireLockNotHeld(t, "stream rename", c.call(t, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		return streamRenameVia(ctx, client, &filer_pb.StreamRenameEntryRequest{OldDirectory: "/t", OldName: "marked", NewDirectory: "/t", NewName: "moved"})
	}))
	requireLockNotHeld(t, "rename over a marked entry", c.call(t, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		_, err := client.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{OldDirectory: "/t", OldName: "plain", NewDirectory: "/t", NewName: "marked"})
		return err
	}))
	if got := c.mark(marked); got != name {
		t.Fatalf("marked entry after refused writes: mark %q", got)
	}
	if got := c.mark("/t/plain"); got != "" {
		t.Fatalf("plain entry after refused writes: mark %q", got)
	}
	if c.exists("/t/moved") || c.exists("/t/unlocked-mark") {
		t.Fatal("a refused write was stored")
	}

	if err := c.call(t, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		_, err := client.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{Directory: "/t", Entry: changed(markedEntry("plain", ""))})
		return err
	}); err != nil {
		t.Fatalf("unmarked update: %v", err)
	}
	if resp := create(markedEntry("marked", ""), name, token); resp.ErrorCode != filer_pb.FilerError_OK || resp.Error != "" {
		t.Fatalf("unmarking under the lock: %v", resp)
	}
	if got := c.mark(marked); got != "" {
		t.Fatalf("mark %q after unmarking under the lock", got)
	}
}
