package rowchannel

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// Disable turns row ingestion off for the table at tablePath. It closes
// admission under a fence of its own, waits up to wait for the worker to
// commit every admitted row, then removes the lock-required mark in the
// write that releases the fence. Rows still pending reopen admission and
// return s3tables.ErrRowsPending. The channel stays, closed, so enabling
// the table again continues its sequence. Disabling a table without
// ingestion changes nothing.
func Disable(ctx context.Context, client filer_pb.SeaweedFilerClient, tablePath, requester string, wait time.Duration) error {
	tablePath = path.Clean(tablePath)
	hold, err := s3tables.CloseFence(ctx, client, tablePath, s3tables.IngestState{}, requester, false, wait)
	if errors.Is(err, s3tables.ErrIngestNotEnabled) {
		return nil
	}
	if err != nil {
		return err
	}
	err = s3tables.MutateCatalogEntry(ctx, client, tablePath, nil, func(entry *filer_pb.Entry) error {
		if err := hold.Publish(entry.Extended); err != nil {
			return err
		}
		delete(entry.Extended, filer_pb.ExtLockRequiredKey)
		return nil
	})
	// the release outlives the command's cancellation: once unmarked, a
	// retry finds the table not enabled and cannot finish it
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), lockWait)
	defer cancel()
	if err != nil {
		if releaseErr := s3tables.ReleaseFence(releaseCtx, client, tablePath, hold.State); releaseErr != nil {
			err = errors.Join(err, releaseErr)
		}
		return fmt.Errorf("disable ingestion on %s: %w", tablePath, err)
	}
	// unmarked now: the release leaves the channel closed
	return s3tables.ReleaseFence(releaseCtx, client, tablePath, hold.State)
}

// Status is a table's row ingestion as the catalog and the channel record it.
type Status struct {
	Enabled bool
	Table   Table
	Ingest  s3tables.IngestState
	// Channel is nil before ingestion was first enabled.
	Channel *State
}

// PendingRows are the rows admitted and not yet committed.
func (s *Status) PendingRows() uint64 {
	if s.Channel == nil || s.Channel.Head.Rows < s.Ingest.Watermark.Rows {
		return 0
	}
	return s.Channel.Head.Rows - s.Ingest.Watermark.Rows
}

func (s *Status) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "enabled: %v\n", s.Enabled)
	fmt.Fprintf(&b, "table: %s incarnation %s\n", s.Table.TableUUID, s.Table.Incarnation)
	fence := s.Ingest.Fence
	fmt.Fprintf(&b, "fence: %s at epoch %d", fence.State, fence.Epoch)
	if fence.State != s3tables.FenceOpen {
		fmt.Fprintf(&b, " held by %q until %s", fence.Requester, time.Unix(0, fence.DeadlineNs).UTC().Format(time.RFC3339))
	}
	w := s.Ingest.Watermark
	fmt.Fprintf(&b, "\ncommitted: sequence %d, %d rows, %d bytes\n", w.Sequence, w.Rows, w.Bytes)
	if s.Channel == nil {
		b.WriteString("channel: none\n")
		return b.String()
	}
	c := s.Channel
	fmt.Fprintf(&b, "channel: %s at epoch %d, generation %d, root %s\n", c.State, c.Epoch, c.Generation, s.Table.Root())
	fmt.Fprintf(&b, "admitted: sequence %d, %d rows, %d bytes\n", c.Head.Sequence, c.Head.Rows, c.Head.Bytes)
	fmt.Fprintf(&b, "pending: %d batches, %d rows\n", c.Head.Sequence-min(c.Head.Sequence, w.Sequence), s.PendingRows())
	fmt.Fprintf(&b, "ring: %d of %d references, paged through %d; %d reservations\n", len(c.Ring), c.Limits.withDefaults().RingCapacity, c.PagedThrough, len(c.Reservations))
	return b.String()
}

// ReadStatus reads the row ingestion status of the table at tablePath.
func ReadStatus(ctx context.Context, client filer_pb.SeaweedFilerClient, tablePath string) (*Status, error) {
	tablePath = path.Clean(tablePath)
	resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: path.Dir(tablePath), Name: path.Base(tablePath)})
	if err != nil {
		return nil, fmt.Errorf("look up table %s: %w", tablePath, err)
	}
	record, err := ReadRecord(resp.Entry)
	if err != nil {
		return nil, err
	}
	if !record.HasIngest {
		return &Status{}, nil
	}
	status := &Status{Enabled: record.Enabled(resp.Entry), Table: record.Table(), Ingest: record.Ingest}
	state, _, err := readChannel(ctx, client, status.Table)
	if errors.Is(err, ErrNotEnabled) {
		return status, nil
	}
	if err != nil {
		return nil, err
	}
	status.Channel = state
	return status, nil
}
