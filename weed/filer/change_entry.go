package filer

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// maxChangeAttempts bounds how often ChangeEntry starts over. Each time another writer has
// changed the entry, so this is about how many can come at once.
const maxChangeAttempts = 30

// ChangeEntry writes what change makes of an entry on the filer, or of an empty one without
// attributes if there is none. If another writer changes the entry before that, change runs
// again on the new one. Nothing is written if change leaves the entry as it is.
func ChangeEntry(ctx context.Context, client filer_pb.SeaweedFilerClient, dir, name string, change func(entry *filer_pb.Entry) error) error {
	for attempt := 1; ; attempt++ {
		entry := &filer_pb.Entry{Name: name}
		unchanged := &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS}
		resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
		if err == nil {
			entry = resp.Entry
		} else if !errors.Is(err, filer_pb.ErrNotFound) {
			return fmt.Errorf("read %s/%s: %w", dir, name, err)
		}
		before := proto.Clone(entry).(*filer_pb.Entry)
		if err == nil {
			unchanged = &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: before}
		}
		if err := change(entry); err != nil || proto.Equal(entry, before) {
			return err
		}
		err = filer_pb.CreateEntry(ctx, client, &filer_pb.CreateEntryRequest{
			Directory: dir,
			Entry:     entry,
			Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{unchanged}},
		})
		if !errors.Is(err, filer_pb.ErrPreconditionFailed) && status.Code(err) != codes.FailedPrecondition {
			return err
		}
		if attempt == maxChangeAttempts {
			return fmt.Errorf("gave up after %d attempts, %s/%s keeps changing: %w", attempt, dir, name, err)
		}
		// Those that came together would read and fail together again. A filer with its
		// own store may still have to receive the change that landed.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(attempt)*time.Millisecond + rand.N(time.Duration(attempt)*10*time.Millisecond)):
		}
	}
}
