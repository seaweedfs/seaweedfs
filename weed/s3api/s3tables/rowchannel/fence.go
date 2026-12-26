package rowchannel

import (
	"context"
	"errors"
	"fmt"
	"math"
	"path"
	"time"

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
func (fenceChannels) Close(ctx context.Context, client filer_pb.SeaweedFilerClient, tablePath string, table *filer_pb.Entry, epoch uint64, deleting bool) (uint64, error) {
	t, err := channelOf(table)
	if err != nil {
		return 0, err
	}
	want, deletedFrom := StateClosed, ""
	if deleting {
		want, deletedFrom = StateDeleting, path.Clean(tablePath)
	}
	state, err := mutateChannel(ctx, client, t, func(s *State) (bool, error) {
		if s.Epoch > epoch || s.Epoch == epoch && s.State == StateOpen {
			return false, fmt.Errorf("%w: the channel is %s at %d", s3tables.ErrFenceLost, s.State, s.Epoch)
		}
		if s.Epoch == epoch && s.State == want && s.DeletedFrom == deletedFrom {
			return false, nil
		}
		if s.Epoch != epoch {
			s.Generation++
		}
		s.Epoch, s.State, s.DeletedFrom = epoch, want, deletedFrom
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
		s.Epoch, s.State, s.DeletedFrom = epoch, StateOpen, ""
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
			// the channel goes last, so a discard cut short leaves it
			// deleting for SweepDeleted to finish
			for _, dir := range []string{batchesDir, pagesDir, trimmedDir} {
				if err := removeAll(ctx, client, t.Root(), dir); err != nil {
					return err
				}
			}
			if err := deleteChannelEntry(ctx, client, t); err != nil {
				return err
			}
			break
		}
		if err := pause(ctx); err != nil {
			return err
		}
	}
	if err := removeAll(ctx, client, path.Dir(t.Root()), path.Base(t.Root())); err != nil {
		return err
	}
	glog.V(0).Infof("row ingest: discarded the channel of deleted table %s.%s", t.TableUUID, t.Incarnation)
	return nil
}

// deleteChannelEntry deletes the marked channel entry, naming the table
// lock, so the rest of the root goes by an ordinary recursive delete.
func deleteChannelEntry(ctx context.Context, client filer_pb.SeaweedFilerClient, t Table) error {
	lock, err := NewLockClient(client).NewBlockingLongLivedLockContext(ctx, t.LockName(), lockOwner, 0, lockWait)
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
			if errors.Is(coded, filer_pb.ErrNotFound) {
				return nil
			}
			return fmt.Errorf("delete channel %s: %w", t.Root(), coded)
		}
		return fmt.Errorf("delete channel %s: %w", t.Root(), err)
	}
	if resp.GetError() != "" {
		return fmt.Errorf("delete channel %s: %s", t.Root(), resp.Error)
	}
	return nil
}

func removeAll(ctx context.Context, client filer_pb.SeaweedFilerClient, dir, name string) error {
	err := filer_pb.DoRemove(ctx, client, dir, name, true, true, true, false, nil)
	if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return fmt.Errorf("remove %s/%s: %w", dir, name, err)
	}
	return nil
}

// SweepDeleted finishes the discard of t's channel when its table's delete
// removed the catalog record and stopped before the discard did. It
// discards only a channel left deleting whose catalog record is gone or
// holds another incarnation, and reports whether it did. A record's
// incarnation never comes back once removed: recreating a table makes a new
// one, and a rename needs the fence the delete holds.
func SweepDeleted(ctx context.Context, client filer_pb.SeaweedFilerClient, t Table) (bool, error) {
	orphaned, err := Orphaned(ctx, client, t)
	if !orphaned || err != nil {
		return false, err
	}
	if err := discardChannel(ctx, client, t); err != nil {
		return false, err
	}
	return true, nil
}

// Orphaned reports whether t's channel was left deleting by a delete that
// removed its catalog record.
func Orphaned(ctx context.Context, client filer_pb.SeaweedFilerClient, t Table) (bool, error) {
	if err := t.validate(); err != nil {
		return false, err
	}
	state, _, err := readChannel(ctx, client, t)
	if errors.Is(err, ErrNotEnabled) {
		return false, nil
	}
	if err != nil || state.State != StateDeleting {
		return false, err
	}
	// only the discard of a table deleted while disabled, which runs after
	// the record is gone, marks a channel deleting without its path
	if state.DeletedFrom == "" {
		return true, nil
	}
	resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: path.Dir(state.DeletedFrom), Name: path.Base(state.DeletedFrom)})
	if errors.Is(err, filer_pb.ErrNotFound) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("look up %s: %w", state.DeletedFrom, err)
	}
	// a delete that keeps the table's data keeps its directory, without the
	// record; a view may take the name after it
	if _, ok := resp.Entry.GetExtended()[s3tables.ExtendedKeyMetadata]; !ok || s3tables.EntryType(resp.Entry.GetExtended()) == s3tables.EntryTypeView {
		return true, nil
	}
	record, err := ReadRecord(resp.Entry)
	if err != nil {
		return false, err
	}
	return !record.HasIngest || record.Table() != t, nil
}

// DeletedChannels lists the channels under IngestRoot that Orphaned
// reports, passing over and reporting those it cannot read.
func DeletedChannels(ctx context.Context, client filer_pb.SeaweedFilerClient) ([]Table, error) {
	var found []Table
	var errs []error
	owners, err := listDirs(ctx, client, IngestRoot)
	if err != nil {
		return nil, err
	}
	for _, owner := range owners {
		uuids, err := listDirs(ctx, client, path.Join(IngestRoot, owner))
		if err != nil {
			errs = append(errs, err)
			continue
		}
		for _, uuid := range uuids {
			incarnations, err := listDirs(ctx, client, path.Join(IngestRoot, owner, uuid))
			if err != nil {
				errs = append(errs, err)
				continue
			}
			for _, incarnation := range incarnations {
				t := Table{Owner: owner, TableUUID: uuid, Incarnation: incarnation}
				if t.validate() != nil {
					continue
				}
				orphaned, err := Orphaned(ctx, client, t)
				if err != nil {
					errs = append(errs, fmt.Errorf("channel %s: %w", t.Root(), err))
					continue
				}
				if orphaned {
					found = append(found, t)
				}
			}
		}
	}
	return found, errors.Join(errs...)
}

func listDirs(ctx context.Context, client filer_pb.SeaweedFilerClient, dir string) ([]string, error) {
	var names []string
	err := filer_pb.SeaweedList(ctx, client, dir, "", func(entry *filer_pb.Entry, isLast bool) error {
		if entry.IsDirectory {
			names = append(names, entry.Name)
		}
		return nil
	}, "", false, math.MaxUint32)
	if errors.Is(err, filer_pb.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("list %s: %w", dir, err)
	}
	return names, nil
}
