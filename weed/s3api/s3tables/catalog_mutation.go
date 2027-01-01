package s3tables

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// TableLock is a table lock its caller holds for longer than one mutation,
// such as a *cluster.LiveLock taken with NewBlockingLongLivedLockWithin
// under TableLockName.
type TableLock interface {
	Key() string
	Token() string
}

var (
	// ErrTableLockLost is a write the filer refused because the lock it
	// named is no longer held. Nothing was written.
	ErrTableLockLost = fmt.Errorf("table lock lost: %w", filer_pb.ErrLockNotHeld)
	// ErrTableLockMismatch is a held lock that is not the entry's table lock,
	// for example one taken before the table was deleted and created again.
	ErrTableLockMismatch = errors.New("held lock is not the table's lock")
)

const (
	tableLockOwner = "s3tables.catalog"
	// tableLockWait bounds how long a mutation waits for another holder of
	// the table lock, such as a worker committing.
	tableLockWait = time.Minute
	// retryPause spaces the retries of a write the filer could not apply
	// while the table lock moved between primaries.
	retryPause = 200 * time.Millisecond
	// writeLimit ends a catalog write that its caller set no deadline for. It
	// leaves time to wait for the table lock and for an ingest fence.
	writeLimit = 3 * time.Minute
)

// isCatalogEntryPath reports whether p is where a table or view record
// lives: <TablesPath>/<bucket>/<namespace>/<name>.
func isCatalogEntryPath(p string) bool {
	rel, ok := strings.CutPrefix(path.Clean(p), TablesPath+"/")
	return ok && strings.Count(rel, "/") == 2
}

// TableLockName is the lock a write of the catalog entry must name: the one
// its lock-required mark names, or "" for an unmarked entry.
func TableLockName(entry *filer_pb.Entry) string {
	return string(entry.GetExtended()[filer_pb.ExtLockRequiredKey])
}

// MutateCatalogEntry applies mutate to the table or view catalog entry at
// tablePath and writes it back. It is the one writer of these entries.
// mutate runs again on every retry, on the entry as it is then.
//
// An entry that carries the lock-required mark is written by a durable
// CreateEntry conditioned on the whole entry as read and naming the table
// lock, so the filer refuses it once the lock is no longer held. held is the
// caller's lock, used as is; with none the mutation takes the lock for its
// own length. An unmarked entry takes the route every release writes it by,
// UpdateEntry conditioned on its attributes at the path's write owner, so
// older and newer writers serialize at one place.
//
// A table record without an ingest attribute gets one when it is created
// or commits new metadata. A precondition that keeps failing returns
// ErrConcurrentUpdate; a refused held lock returns ErrTableLockLost.
func MutateCatalogEntry(ctx context.Context, client filer_pb.SeaweedFilerClient, tablePath string, held TableLock, mutate func(entry *filer_pb.Entry) error) error {
	return mutateCatalogEntry(ctx, client, tablePath, held, nil, mutate)
}

func mutateCatalogEntry(ctx context.Context, client filer_pb.SeaweedFilerClient, tablePath string, held TableLock, absent []string, mutate func(entry *filer_pb.Entry) error) error {
	dir, name := splitPath(tablePath)
	locks := &tableLocks{client: client, held: held}
	defer locks.release()
	var refused, unavailable error
	for attempt := 0; attempt < 2*extendedAttributeUpdateAttempts; attempt++ {
		readCtx, cancel := context.WithTimeout(ctx, writeLimit)
		resp, err := filer_pb.LookupEntry(readCtx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
		cancel()
		if err != nil {
			return err
		}
		entry := resp.Entry
		expected := proto.Clone(entry).(*filer_pb.Entry)
		if entry.Extended == nil {
			entry.Extended = make(map[string][]byte)
		}
		if err := mutate(entry); err != nil {
			return err
		}
		if err := settleIngestState(expected.Extended, entry.Extended); err != nil {
			return fmt.Errorf("%s: %w", tablePath, err)
		}
		// A write that marks the entry names the lock it marks it with.
		lockName := TableLockName(expected)
		if lockName == "" {
			lockName = TableLockName(entry)
		}
		var retry bool
		if lockName != "" {
			retry, err = locks.write(ctx, tablePath, lockName, expected, entry)
			if unavailable = nil; retry && err != nil {
				if ctx.Err() != nil {
					return err
				}
				unavailable = err
				continue
			}
		} else {
			if refused != nil {
				// Refused for a lock, yet read again without a mark.
				return refused
			}
			retry, err = updateEntryIfUnchanged(ctx, client, tablePath, entry, snapshotExtended(expected.Extended, absent...))
			if retry && err != nil {
				refused = err
				continue
			}
		}
		if !retry {
			return err
		}
	}
	if unavailable != nil {
		return unavailable
	}
	return fmt.Errorf("%w: %s", ErrConcurrentUpdate, tablePath)
}

// pauseForRetry waits a moment before a retry, and returns err; it ends early
// with the context's error.
func pauseForRetry(ctx context.Context, err error) error {
	timer := time.NewTimer(retryPause)
	defer timer.Stop()
	select {
	case <-timer.C:
		return err
	case <-ctx.Done():
		return fmt.Errorf("%w: %w", ctx.Err(), err)
	}
}

// WriteContext is ctx for one change of the catalog. It drops the cancel, which
// would fail the call but not a write the filer already has, and keeps the
// deadline, or sets one when ctx has none. A write that the deadline ends may
// still land.
func WriteContext(ctx context.Context) (context.Context, context.CancelFunc) {
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(writeLimit)
	}
	return context.WithDeadline(context.WithoutCancel(ctx), deadline)
}

// updateEntryIfUnchanged writes entry while the stored attributes are still
// expected, and asks for a retry when they are not.
func updateEntryIfUnchanged(ctx context.Context, client filer_pb.SeaweedFilerClient, p string, entry *filer_pb.Entry, expected map[string][]byte) (retry bool, err error) {
	dir, name := splitPath(p)
	writeCtx, cancel := WriteContext(ctx)
	defer cancel()
	_, err = client.UpdateEntry(writeCtx, &filer_pb.UpdateEntryRequest{
		Directory:        dir,
		Entry:            entry,
		ExpectedExtended: expected,
	})
	switch status.Code(err) {
	case codes.OK:
		return false, nil
	case codes.NotFound:
		// The filer answers an entry removed since the lookup with
		// codes.NotFound; report it as the lookup's own miss.
		return false, fmt.Errorf("%w: %s", filer_pb.ErrNotFound, p)
	case codes.FailedPrecondition:
		switch coded := filer_pb.FilerErrorFromStatus(err); {
		case errors.Is(coded, filer_pb.ErrStoreNotShared):
			return false, fmt.Errorf("write %s: %w", p, coded)
		case errors.Is(coded, filer_pb.ErrLockNotHeld):
			// The entry was marked since the lookup: the next read takes
			// the lock route.
			return true, fmt.Errorf("write %s: %w", p, coded)
		}
		return true, nil
	}
	if writeLanded(ctx, client, dir, name, entry) {
		return false, nil
	}
	return false, err
}

// tableLocks is the table lock a mutation writes under: the caller's, or one
// it takes, and gives back when done.
type tableLocks struct {
	client filer_pb.SeaweedFilerClient
	held   TableLock
	taken  *cluster.LiveLock
}

func (l *tableLocks) release() {
	if l.taken != nil {
		l.taken.Stop()
		l.taken = nil
	}
}

func (l *tableLocks) lock(ctx context.Context, lockName string) (TableLock, error) {
	if l.held != nil {
		if l.held.Key() != lockName {
			return nil, fmt.Errorf("%w: the entry takes %s, not %s", ErrTableLockMismatch, lockName, l.held.Key())
		}
		return l.held, nil
	}
	if l.taken != nil && l.taken.Key() == lockName {
		return l.taken, nil
	}
	l.release()
	taken, err := cluster.NewLockClientVia(l.client).NewBlockingLongLivedLockContext(ctx, lockName, tableLockOwner, 0, tableLockWait)
	if err != nil {
		return nil, fmt.Errorf("take table lock %s: %w", lockName, err)
	}
	l.taken = taken
	return taken, nil
}

// nameTableLock makes req, a delete of an entry expected to carry the
// lock-required mark, name the table lock, taken until release.
func nameTableLock(ctx context.Context, client filer_pb.SeaweedFilerClient, req *filer_pb.DeleteEntryRequest, expected *filer_pb.Entry) (release func(), err error) {
	locks := &tableLocks{client: client}
	lockName := TableLockName(expected)
	if lockName == "" {
		return locks.release, nil
	}
	lock, err := locks.lock(ctx, lockName)
	if err != nil {
		return nil, err
	}
	req.LockName, req.LockToken = lockName, lock.Token()
	return locks.release, nil
}

// write stores entry by a durable create conditioned on expected, naming the
// table lock. The entry read before the lock was taken is written as is: one
// that changed meanwhile fails the compare and is read again.
func (l *tableLocks) write(ctx context.Context, p, lockName string, expected, entry *filer_pb.Entry) (retry bool, err error) {
	lock, err := l.lock(ctx, lockName)
	if err != nil {
		return false, err
	}
	dir, name := splitPath(p)
	writeCtx, cancel := WriteContext(ctx)
	defer cancel()
	created, err := l.client.CreateEntry(writeCtx, &filer_pb.CreateEntryRequest{
		Directory: dir,
		Entry:     entry,
		Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
			Kind:          filer_pb.WriteCondition_IF_ENTRY_EQUAL,
			ExpectedEntry: expected,
		}}},
		Fsync:     true,
		LockName:  lockName,
		LockToken: lock.Token(),
	})
	if err != nil {
		if coded := filer_pb.FilerErrorFromStatus(err); errors.Is(coded, filer_pb.ErrStoreNotShared) || errors.Is(coded, filer_pb.ErrLockNotHeld) {
			return false, fmt.Errorf("write %s: %w", p, coded)
		}
		// A lost reply does not say whether the write landed: one that did
		// is not applied again.
		if writeLanded(ctx, l.client, dir, name, entry) {
			return false, nil
		}
		if filer_pb.IsLockUnsettled(err) {
			// Turned down unapplied while the lock had no settled primary.
			return true, pauseForRetry(ctx, fmt.Errorf("write %s: %w", p, err))
		}
		return false, fmt.Errorf("write %s: %w", p, err)
	}
	switch created.ErrorCode {
	case filer_pb.FilerError_OK:
		if created.Error != "" {
			return false, fmt.Errorf("write %s: %s", p, created.Error)
		}
		return false, nil
	case filer_pb.FilerError_PRECONDITION_FAILED:
		return true, nil
	case filer_pb.FilerError_LOCK_NOT_HELD:
		if l.held != nil {
			return false, fmt.Errorf("%w: %s", ErrTableLockLost, created.Error)
		}
		l.release()
		return true, nil
	}
	if sentinel := filer_pb.FilerErrorToSentinel(created.ErrorCode); sentinel != nil {
		return false, fmt.Errorf("write %s: %w: %s", p, sentinel, created.Error)
	}
	return false, fmt.Errorf("write %s: %s", p, created.Error)
}

// writeLanded reads the entry after a write whose reply was lost, and
// reports whether it holds the attributes the write carried.
func writeLanded(ctx context.Context, client filer_pb.SeaweedFilerClient, dir, name string, written *filer_pb.Entry) bool {
	ctx, cancel := context.WithTimeout(ctx, writeLimit)
	defer cancel()
	resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
	return err == nil && extendedEqual(resp.Entry.Extended, written.Extended)
}

func extendedEqual(a, b map[string][]byte) bool {
	if len(a) != len(b) {
		return false
	}
	for key, value := range a {
		other, ok := b[key]
		if !ok || !bytes.Equal(value, other) {
			return false
		}
	}
	return true
}

// settleIngestState keeps the ingest attribute with the table record it
// belongs to. A write that removes the record drops it and the lock-required
// mark, ending the incarnation. A write that creates a table record, or
// commits new metadata to one written before the attribute existed, starts
// one. Any other change to it must be a valid transition.
func settleIngestState(before, after map[string][]byte) error {
	metadata, isRecord := after[ExtendedKeyMetadata]
	if !isRecord {
		delete(after, ExtendedKeyIngest)
		delete(after, filer_pb.ExtLockRequiredKey)
		return nil
	}
	prev, hadPrev := before[ExtendedKeyIngest]
	if _, wasRecord := before[ExtendedKeyMetadata]; !wasRecord || string(before[ExtendedKeyDeleting]) == createClaim {
		// What a removed record or an abandoned create left is over.
		prev, hadPrev = nil, false
	}
	next, hasNext := after[ExtendedKeyIngest]
	if !hasNext {
		if EntryType(after) != EntryTypeTable {
			return nil
		}
		if previous, wasRecord := before[ExtendedKeyMetadata]; wasRecord && bytes.Equal(previous, metadata) {
			if hadPrev {
				after[ExtendedKeyIngest] = prev
			}
			return nil
		}
		data, err := newIngestState(after).Encode()
		if err != nil {
			return err
		}
		after[ExtendedKeyIngest] = data
		return nil
	}
	if bytes.Equal(prev, next) {
		return nil
	}
	nextState, err := DecodeIngestState(next)
	if err != nil || !hadPrev {
		return err
	}
	prevState, err := DecodeIngestState(prev)
	if err != nil {
		return err
	}
	return prevState.ValidateTransition(nextState)
}
