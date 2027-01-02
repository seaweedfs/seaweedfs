package weed_server

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// comparingStore deletes an entry only while it is what was looked at, as the Redis
// stores do.
type comparingStore struct {
	*lateWriteStore
}

func (s comparingStore) DeleteEntryIf(ctx context.Context, p util.FullPath, condition func(entry *filer.Entry) bool) (gone bool, err error) {
	seen, err := s.FindEntry(ctx, p)
	if errors.Is(err, filer_pb.ErrNotFound) {
		return true, nil
	}
	if err != nil || !condition(seen) {
		return false, err
	}
	s.step()
	if now, err := s.racingStore.FindEntry(ctx, p); err != nil || !now.Crtime.Equal(seen.Crtime) {
		return errors.Is(err, filer_pb.ErrNotFound), nil
	}
	return true, s.racingStore.DeleteEntry(ctx, p)
}

// A file has expired. While one filer looks it up, or lists its folder, a client writes
// it again through another filer, before each store call of the first one once. What was
// written stays, and nobody who follows the events is told that it is gone.
func TestFileWrittenAgainAsItExpiresStays(t *testing.T) {
	ctx := context.Background()
	const p = util.FullPath("/ckpt/heartbeat")
	for _, s3 := range []bool{false, true} {
		for _, store := range []struct {
			name     string
			shared   func() filer.FilerStore
			locks    bool
			compares bool
		}{
			{name: "locks what it reads", shared: func() filer.FilerStore { return newTxnRenameStore() }, locks: true},
			{name: "compares what it deletes", shared: func() filer.FilerStore { return newRenameTestStore() }, compares: true},
		} {
			for _, op := range []string{"lookup", "listing"} {
				for at, written := 1, true; written; at++ {
					t.Run(fmt.Sprintf("s3 %v, a store that %s, %s, before call %d", s3, store.name, op, at), func(t *testing.T) {
						queue := &captureQueue{}
						swapNotificationQueue(t, queue)
						shared := store.shared()
						h := newRacingFilers(t, shared)
						old := time.Now().Add(-time.Hour)
						expired := &filer.Entry{FullPath: p, Attr: filer.Attr{Mode: 0644, Crtime: old, Mtime: old, TtlSec: 60}}
						if s3 {
							expired.Extended = map[string][]byte{s3_constants.SeaweedFSExpiresS3: []byte("true")}
						}
						if err := shared.InsertEntry(ctx, expired); err != nil {
							t.Fatal(err)
						}
						written = false
						overwritten := false // the expired file was still stored when it was written again
						late := &lateWriteStore{racingStore: &racingStore{shared}, path: p, locks: store.locks, at: at, write: func() {
							_, err := shared.FindEntry(ctx, p)
							written, overwritten = true, err == nil
							if err := createOf(h.b, p, true)(); err != nil {
								t.Errorf("write it again: %v", err)
							}
						}}
						h.a.filer.Store = filer.NewFilerStoreWrapper(late)
						if store.compares {
							h.a.filer.Store = filer.NewFilerStoreWrapper(comparingStore{late})
						}

						if op == "lookup" {
							if _, err := h.a.filer.FindEntry(ctx, p); err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
								t.Errorf("lookup: %v", err)
							}
						} else if _, _, err := h.a.filer.ListDirectoryEntries(ctx, "/ckpt", "", false, 10, "", "", ""); err != nil {
							t.Errorf("listing: %v", err)
						}

						entry, err := shared.FindEntry(ctx, p)
						if !written {
							if !errors.Is(err, filer_pb.ErrNotFound) {
								t.Errorf("the expired file is still stored: %v %v", entry, err)
							}
							return
						}
						if err != nil || entry.TtlSec != 0 {
							t.Errorf("what was written is not there: %v %v", entry, err)
						}
						if events := queue.snapshot(); overwritten && events[len(events)-1].notification.NewEntry == nil {
							t.Error("the last event says that the file is gone")
						}
					})
				}
			}
		}
	}
}
