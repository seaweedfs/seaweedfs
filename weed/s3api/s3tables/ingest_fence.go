package s3tables

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// IngestChannels are the channel side of the closing handshake, kept by
// package rowchannel. table is the catalog entry of a table with row
// ingestion enabled, as last read.
type IngestChannels interface {
	// Close stops admission on the table's channel at epoch and returns the
	// channel's head sequence. It closes from an older epoch, or again at
	// epoch while still closed; a channel already reopened at epoch or later
	// refuses with ErrFenceLost. deleting marks a channel whose table, at
	// tablePath, is being deleted.
	Close(ctx context.Context, client filer_pb.SeaweedFilerClient, tablePath string, table *filer_pb.Entry, epoch uint64, deleting bool) (head uint64, err error)
	// Open reopens admission at epoch, against the schema and spec the
	// catalog holds now. A channel at a later epoch is left alone.
	Open(ctx context.Context, client filer_pb.SeaweedFilerClient, table *filer_pb.Entry, epoch uint64) error
	// Discard removes the channel and every batch of a deleted table.
	Discard(ctx context.Context, client filer_pb.SeaweedFilerClient, table *filer_pb.Entry) error
}

var (
	ingestChannelsMu sync.RWMutex
	ingestChannels   IngestChannels
)

// RegisterIngestChannels installs the channel side of the handshake.
func RegisterIngestChannels(c IngestChannels) {
	ingestChannelsMu.Lock()
	defer ingestChannelsMu.Unlock()
	ingestChannels = c
}

func registeredIngestChannels() (IngestChannels, error) {
	ingestChannelsMu.RLock()
	defer ingestChannelsMu.RUnlock()
	if ingestChannels == nil {
		return nil, errors.New("row ingestion channels are not available in this process")
	}
	return ingestChannels, nil
}

var (
	// ErrRowsPending is an external change refused because rows admitted
	// before it closed admission were not committed within its wait.
	ErrRowsPending = fmt.Errorf("%w: rows admitted to the table are not committed yet; retry the request", ErrConcurrentUpdate)
	// ErrFenceBusy is a table whose fence another change holds.
	ErrFenceBusy = fmt.Errorf("%w: another change to the table holds its ingestion fence; retry the request", ErrConcurrentUpdate)
	// ErrFenceLost is a fence released or taken over before its holder
	// published.
	ErrFenceLost = fmt.Errorf("%w: the table's ingestion fence moved on", ErrConcurrentUpdate)
	// ErrIngestNotEnabled is a table without row ingestion enabled.
	ErrIngestNotEnabled = errors.New("row ingestion is not enabled for the table")
)

var (
	// IngestDrainWait bounds how long an external commit waits for the
	// row-ingest worker to commit the rows admitted before it.
	IngestDrainWait = 10 * time.Second
	// fenceGrace is how long past its wait a fence holder may still publish
	// before anyone may abort its fence.
	fenceGrace = 2 * time.Minute
	// fencePoll spaces the reads of the watermark during a drain.
	fencePoll = 200 * time.Millisecond
	fenceNow  = time.Now
)

// EnabledIngestState returns the ingestion record of a table catalog entry
// that has row ingestion enabled: the entry carries the lock-required mark
// of the record's lock.
func EnabledIngestState(extended map[string][]byte) (IngestState, bool) {
	data, ok := extended[ExtendedKeyIngest]
	if !ok {
		return IngestState{}, false
	}
	state, err := DecodeIngestState(data)
	if err != nil {
		return IngestState{}, false
	}
	return state, string(extended[filer_pb.ExtLockRequiredKey]) == state.LockName()
}

func ingestStateOf(entry *filer_pb.Entry) (IngestState, error) {
	data, ok := entry.GetExtended()[ExtendedKeyIngest]
	if !ok {
		return IngestState{}, ErrIngestNotEnabled
	}
	return DecodeIngestState(data)
}

func setIngestState(entry *filer_pb.Entry, state IngestState) error {
	data, err := state.Encode()
	if err != nil {
		return err
	}
	entry.Extended[ExtendedKeyIngest] = data
	return nil
}

func sameIncarnation(a, b IngestState) bool {
	return a.TableUUID == b.TableUUID && a.Incarnation == b.Incarnation
}

// FenceHold is a fence an external change took on a table: closing(Epoch)
// with the channel closed at its head.
type FenceHold struct {
	// Path is where the table's catalog entry is; a rename moves it.
	Path  string
	Entry *filer_pb.Entry
	State IngestState
	Head  uint64
	// Deleting is a hold of a delete, which does not wait for the rows.
	Deleting bool
}

// Drained reports whether state's watermark covers the head the channel
// was closed at.
func (f *FenceHold) Drained(state IngestState) bool {
	return state.Watermark.Sequence >= f.Head
}

// Check verifies that extended, a catalog entry's attributes, still holds
// this fence, and for a change that waited, that its rows are committed.
func (f *FenceHold) Check(extended map[string][]byte) (IngestState, error) {
	state, err := f.held(extended)
	if err != nil {
		return IngestState{}, err
	}
	if !f.Deleting && !f.Drained(state) {
		return IngestState{}, ErrRowsPending
	}
	return state, nil
}

func (f *FenceHold) held(extended map[string][]byte) (IngestState, error) {
	data, ok := extended[ExtendedKeyIngest]
	if !ok {
		return IngestState{}, ErrFenceLost
	}
	state, err := DecodeIngestState(data)
	if err != nil {
		return IngestState{}, err
	}
	if !sameIncarnation(state, f.State) || state.Fence.State != FenceClosing || state.Fence.Epoch != f.State.Fence.Epoch {
		return IngestState{}, fmt.Errorf("%w: %s(%d), held at closing(%d)", ErrFenceLost, state.Fence.State, state.Fence.Epoch, f.State.Fence.Epoch)
	}
	return state, nil
}

// Publish is the fence's part of the write that applies the external
// change: it checks the fence as Check does and moves it to
// releasing(Epoch) in the same write.
func (f *FenceHold) Publish(extended map[string][]byte) error {
	state, err := f.Check(extended)
	if err != nil {
		return err
	}
	state.Fence.State = FenceReleasing
	data, err := state.Encode()
	if err != nil {
		return err
	}
	extended[ExtendedKeyIngest] = data
	return nil
}

// CloseFence starts the closing handshake on the table at tablePath, which
// must have row ingestion enabled: open(e) to closing(E) on the catalog
// entry, then the channel closed at E. A change other than a delete then
// waits up to wait for the watermark to reach the channel's head; rows still
// pending then release the fence and return ErrRowsPending. A fence another
// change holds is recovered once it expires, and returns ErrFenceBusy until
// then. A table naming a table refuses any other incarnation at tablePath.
func CloseFence(ctx context.Context, client filer_pb.SeaweedFilerClient, tablePath string, table IngestState, requester string, deleting bool, wait time.Duration) (*FenceHold, error) {
	channels, err := registeredIngestChannels()
	if err != nil {
		return nil, err
	}
	hold := &FenceHold{Path: tablePath, Deleting: deleting}
	token := uuid.NewString()
	for attempt := 0; ; attempt++ {
		var busy bool
		err := MutateCatalogEntry(ctx, client, tablePath, nil, func(entry *filer_pb.Entry) error {
			busy = false
			state, enabled := EnabledIngestState(entry.Extended)
			if !enabled {
				return ErrIngestNotEnabled
			}
			if table.TableUUID != "" && !sameIncarnation(state, table) {
				return fmt.Errorf("%w: the table was replaced", ErrConcurrentUpdate)
			}
			if state.Fence.State != FenceOpen {
				busy = true
				return ErrFenceBusy
			}
			state.Fence = Fence{
				State:      FenceClosing,
				Epoch:      state.Fence.Epoch + 1,
				Requester:  requester,
				DeadlineNs: fenceNow().Add(wait + fenceGrace).UnixNano(),
				Token:      token,
			}
			hold.State = state
			return setIngestState(entry, state)
		})
		if err == nil {
			break
		}
		if !busy || attempt > 0 {
			return nil, releaseUnconfirmed(ctx, client, hold, err)
		}
		// a fence left by a holder that is gone is released, then taken
		recovered, err := RecoverFence(ctx, client, tablePath)
		if err != nil {
			return nil, err
		}
		if !recovered {
			return nil, ErrFenceBusy
		}
	}
	entry, err := lookupCatalogEntry(ctx, client, tablePath)
	if err != nil {
		return nil, releaseAfter(ctx, client, hold, err)
	}
	if _, err := hold.held(entry.Extended); err != nil {
		return nil, releaseAfter(ctx, client, hold, err)
	}
	hold.Entry = entry
	head, err := channels.Close(ctx, client, tablePath, entry, hold.State.Fence.Epoch, deleting)
	if err != nil {
		return nil, releaseAfter(ctx, client, hold, fmt.Errorf("close the channel: %w", err))
	}
	hold.Head = head
	if deleting {
		return hold, nil
	}
	deadline := fenceNow().Add(wait)
	for {
		entry, err := lookupCatalogEntry(ctx, client, tablePath)
		if err != nil {
			return nil, releaseAfter(ctx, client, hold, err)
		}
		state, err := hold.Check(entry.Extended)
		if err == nil {
			hold.Entry, hold.State = entry, state
			return hold, nil
		}
		if !errors.Is(err, ErrRowsPending) || !fenceNow().Before(deadline) {
			if errors.Is(err, ErrRowsPending) {
				if current, decodeErr := ingestStateOf(entry); decodeErr == nil {
					err = fmt.Errorf("%w (committed through %d of %d)", err, current.Watermark.Sequence, head)
				}
			}
			return nil, releaseAfter(ctx, client, hold, err)
		}
		timer := time.NewTimer(fencePoll)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, releaseAfter(ctx, client, hold, ctx.Err())
		case <-timer.C:
		}
	}
}

// releaseAfter releases a fence its holder gives up, and returns err.
func releaseAfter(ctx context.Context, client filer_pb.SeaweedFilerClient, hold *FenceHold, err error) error {
	ctx, cancel := fenceCleanupContext(ctx)
	defer cancel()
	return releaseWithin(ctx, client, hold, err)
}

// releaseWithin is releaseAfter under ctx, a cleanup context already taken.
func releaseWithin(ctx context.Context, client filer_pb.SeaweedFilerClient, hold *FenceHold, err error) error {
	if releaseErr := ReleaseFence(ctx, client, hold.Path, hold.State); releaseErr != nil {
		glog.Warningf("release the ingestion fence of %s at %d: %v", hold.Path, hold.State.Fence.Epoch, releaseErr)
	}
	return err
}

// ReleaseFence finishes the handshake held carries on the table at
// tablePath: a fence still closing at held's epoch is aborted to releasing,
// a releasing fence reopens the channel while the table stays enabled, and
// the catalog returns to open at the epoch. A table of another incarnation
// or at a later epoch is left alone.
func ReleaseFence(ctx context.Context, client filer_pb.SeaweedFilerClient, tablePath string, held IngestState) error {
	epoch := held.Fence.Epoch
	step := func(from, to FenceState) (*filer_pb.Entry, error) {
		var current *filer_pb.Entry
		err := MutateCatalogEntry(ctx, client, tablePath, nil, func(entry *filer_pb.Entry) error {
			current = nil
			state, err := ingestStateOf(entry)
			if err != nil {
				return err
			}
			if !sameIncarnation(state, held) || state.Fence.Epoch != epoch || state.Fence.State != from {
				current = entry
				return errFenceStep
			}
			state.Fence.State = to
			if to == FenceOpen {
				state.Fence.Requester, state.Fence.DeadlineNs, state.Fence.Token = "", 0, ""
			}
			return setIngestState(entry, state)
		})
		if errors.Is(err, errFenceStep) {
			return current, errFenceStep
		}
		return nil, err
	}
	if _, err := step(FenceClosing, FenceReleasing); err != nil && !errors.Is(err, errFenceStep) {
		return notFoundIsDone(err)
	}
	entry, err := lookupCatalogEntry(ctx, client, tablePath)
	if err != nil {
		return notFoundIsDone(err)
	}
	state, err := ingestStateOf(entry)
	if err != nil || !sameIncarnation(state, held) || state.Fence.Epoch != epoch || state.Fence.State != FenceReleasing {
		return notFoundIsDone(err)
	}
	if _, enabled := EnabledIngestState(entry.Extended); enabled {
		channels, err := registeredIngestChannels()
		if err != nil {
			return err
		}
		if err := channels.Open(ctx, client, entry, epoch); err != nil {
			return fmt.Errorf("reopen the channel at %d: %w", epoch, err)
		}
	}
	if _, err := step(FenceReleasing, FenceOpen); err != nil && !errors.Is(err, errFenceStep) {
		return notFoundIsDone(err)
	}
	return nil
}

// releaseUnconfirmed releases the fence a failed acquisition may still
// have written, when the table holds exactly that fence, and returns err.
func releaseUnconfirmed(ctx context.Context, client filer_pb.SeaweedFilerClient, hold *FenceHold, err error) error {
	if hold.State.Fence.State != FenceClosing {
		return err
	}
	ctx, cancel := fenceCleanupContext(ctx)
	defer cancel()
	entry, lookupErr := lookupCatalogEntry(ctx, client, hold.Path)
	if lookupErr != nil {
		return err
	}
	if state, decodeErr := ingestStateOf(entry); decodeErr != nil || !sameIncarnation(state, hold.State) || state.Fence != hold.State.Fence {
		return err
	}
	return releaseWithin(ctx, client, hold, err)
}

// fenceCleanupContext outlives the request's cancellation but not the
// fence's grace, past which recovery finishes the fence anyway.
func fenceCleanupContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), fenceGrace)
}

var errFenceStep = errors.New("the fence is not where the step starts")

func notFoundIsDone(err error) error {
	if errors.Is(err, filer_pb.ErrNotFound) || errors.Is(err, ErrIngestNotEnabled) {
		return nil
	}
	return err
}

// RecoverFence finishes a fence its holder left on the table at tablePath:
// a releasing fence at once, a closing fence once past its deadline. It
// reports whether the fence is open now.
func RecoverFence(ctx context.Context, client filer_pb.SeaweedFilerClient, tablePath string) (bool, error) {
	entry, err := lookupCatalogEntry(ctx, client, tablePath)
	if err != nil {
		return false, err
	}
	state, err := ingestStateOf(entry)
	if err != nil {
		return false, err
	}
	switch state.Fence.State {
	case FenceOpen:
		return true, nil
	case FenceClosing:
		if fenceNow().UnixNano() < state.Fence.DeadlineNs {
			return false, nil
		}
		glog.V(0).Infof("abort the ingestion fence of %s held by %q at %d past its deadline", tablePath, state.Fence.Requester, state.Fence.Epoch)
	}
	if err := ReleaseFence(ctx, client, tablePath, state); err != nil {
		return false, err
	}
	entry, err = lookupCatalogEntry(ctx, client, tablePath)
	if err != nil {
		return false, err
	}
	state, err = ingestStateOf(entry)
	return err == nil && state.Fence.State == FenceOpen, err
}

func lookupCatalogEntry(ctx context.Context, client filer_pb.SeaweedFilerClient, tablePath string) (*filer_pb.Entry, error) {
	dir, name := splitPath(tablePath)
	resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
	if err != nil {
		return nil, err
	}
	return resp.Entry, nil
}
