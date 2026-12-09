package rowchannel

import (
	"context"
	"errors"
	"fmt"
	"path"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// discardWait bounds how long a discard waits for the uploads under
// reservations of the closed generation to give up before the ingest root
// goes.
var discardWait = 5 * time.Second

func init() { s3tables.RegisterIngestChannels(fenceChannels{}) }

// fenceChannels is the channel side of the closing handshake.
type fenceChannels struct{}

func channelOf(table *filer_pb.Entry) (Table, error) {
	record, err := ReadRecord(table)
	if err != nil {
		return Table{}, err
	}
	if !record.HasIngest {
		return Table{}, s3tables.ErrIngestNotEnabled
	}
	t := record.Table()
	return t, t.validate()
}

// Close stops admission at epoch and bumps the generation, so a request
// validated before must validate again. It closes from an older epoch, or
// again at epoch while not reopened.
func (fenceChannels) Close(ctx context.Context, client filer_pb.SeaweedFilerClient, table *filer_pb.Entry, epoch uint64, deleting bool) (uint64, error) {
	t, err := channelOf(table)
	if err != nil {
		return 0, err
	}
	want := StateClosed
	if deleting {
		want = StateDeleting
	}
	state, err := mutateChannel(ctx, client, t, func(s *State) (bool, error) {
		if s.Epoch > epoch || s.Epoch == epoch && s.State == StateOpen {
			return false, fmt.Errorf("%w: the channel is %s at %d", s3tables.ErrFenceLost, s.State, s.Epoch)
		}
		if s.Epoch == epoch && s.State == want {
			return false, nil
		}
		if s.Epoch != epoch {
			s.Generation++
		}
		s.Epoch, s.State = epoch, want
		return true, nil
	})
	if err != nil {
		return 0, err
	}
	return state.Head.Sequence, nil
}

// Open reopens admission at epoch in a new generation; requests validate
// against the catalog as it is now. A channel at a later epoch, or already
// open at epoch, is left alone.
func (fenceChannels) Open(ctx context.Context, client filer_pb.SeaweedFilerClient, table *filer_pb.Entry, epoch uint64) error {
	t, err := channelOf(table)
	if err != nil {
		return err
	}
	_, err = mutateChannel(ctx, client, t, func(s *State) (bool, error) {
		if s.Epoch > epoch || s.Epoch == epoch && s.State == StateOpen {
			return false, nil
		}
		s.Epoch, s.State = epoch, StateOpen
		s.Generation++
		return true, nil
	})
	if errors.Is(err, ErrNotEnabled) {
		return nil
	}
	return err
}

// Discard removes the channel of a deleted table and its private ingest
// root with every batch and page in it.
func (fenceChannels) Discard(ctx context.Context, client filer_pb.SeaweedFilerClient, table *filer_pb.Entry) error {
	t, err := channelOf(table)
	if err != nil {
		return err
	}
	return discardChannel(ctx, client, t)
}

func discardChannel(ctx context.Context, client filer_pb.SeaweedFilerClient, t Table) error {
	deadline := time.Now().Add(discardWait)
	for {
		state, err := mutateChannel(ctx, client, t, func(s *State) (bool, error) {
			if s.State == StateDeleting {
				return false, nil
			}
			s.State = StateDeleting
			s.Generation++
			return true, nil
		})
		if errors.Is(err, ErrNotEnabled) {
			break
		}
		if err != nil {
			return err
		}
		// an upload whose publication now fails deletes its own batch
		if len(state.Reservations) == 0 || !time.Now().Before(deadline) {
			if err := deleteChannelEntry(ctx, client, t); err != nil {
				return err
			}
			break
		}
		if err := pause(ctx); err != nil {
			return err
		}
	}
	err := filer_pb.DoRemove(ctx, client, path.Dir(t.Root()), path.Base(t.Root()), true, true, true, false, nil)
	if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return fmt.Errorf("remove ingest root %s: %w", t.Root(), err)
	}
	glog.V(0).Infof("row ingest: discarded the channel of deleted table %s.%s", t.TableUUID, t.Incarnation)
	return nil
}

// deleteChannelEntry deletes the marked channel entry, naming the table
// lock, so the rest of the root goes by an ordinary recursive delete.
func deleteChannelEntry(ctx context.Context, client filer_pb.SeaweedFilerClient, t Table) error {
	lock, err := cluster.NewLockClientVia(client).NewBlockingLongLivedLockContext(ctx, t.LockName(), lockOwner, 0, lockWait)
	if err != nil {
		return fmt.Errorf("take table lock %s: %w", t.LockName(), err)
	}
	defer lock.Stop()
	resp, err := client.DeleteEntry(ctx, &filer_pb.DeleteEntryRequest{
		Directory: t.Root(),
		Name:      channelName,
		LockName:  t.LockName(),
		LockToken: lock.Token(),
	})
	if err != nil {
		if coded := filer_pb.FilerErrorFromStatus(err); coded != nil {
			return fmt.Errorf("delete channel %s: %w", t.Root(), coded)
		}
		return fmt.Errorf("delete channel %s: %w", t.Root(), err)
	}
	if resp.GetError() != "" {
		return fmt.Errorf("delete channel %s: %s", t.Root(), resp.Error)
	}
	return nil
}
