package filer

import (
	"context"
	"errors"
	"fmt"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

type suppressMetadataEventsKey struct{}

type createdParentsKey struct{}

// WithSuppressedMetadataEvents disables automatic metadata event emission for
// nested filer operations that are part of a larger logical change, such as a
// rename implemented via create+delete.
func WithSuppressedMetadataEvents(ctx context.Context) context.Context {
	return context.WithValue(ctx, suppressMetadataEventsKey{}, true)
}

func metadataEventsSuppressed(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	suppressed, _ := ctx.Value(suppressMetadataEventsKey{}).(bool)
	return suppressed
}

// WithCreatedParents suppresses events like WithSuppressedMetadataEvents and
// collects the parent directories created, or promoted from files, on the way.
// No event of the caller covers them, so it announces them once its change
// commits.
func WithCreatedParents(ctx context.Context, created *[]*Entry) context.Context {
	return context.WithValue(WithSuppressedMetadataEvents(ctx), createdParentsKey{}, created)
}

func recordCreatedParent(ctx context.Context, dirEntry *Entry) bool {
	created, _ := ctx.Value(createdParentsKey{}).(*[]*Entry)
	if created == nil {
		return false
	}
	*created = append(*created, dirEntry)
	return true
}

type failedStampKeptKey struct{}

// WithFailedStampKept has a CreateEntry that fails leave the entry's commit stamp
// in flight. The write may have taken effect, and the caller's event for it then
// has to carry the stamp of the stored entry; else the caller releases it.
func WithFailedStampKept(ctx context.Context) context.Context {
	return context.WithValue(ctx, failedStampKeptKey{}, true)
}

type replacedChunksKeptKey struct{}

// WithReplacedChunksKept has CreateEntry leave the replaced entry's chunks for
// the caller to delete after its transaction commits.
func WithReplacedChunksKept(ctx context.Context) context.Context {
	return context.WithValue(ctx, replacedChunksKeptKey{}, true)
}

func replacedChunksKept(ctx context.Context) bool {
	kept, _ := ctx.Value(replacedChunksKeptKey{}).(bool)
	return kept
}

type takenAwayKey struct{}

// WithTakenAwayNoted has CreateEntry add to takenAway each file that it was about to
// replace and that another filer deletes or renames meanwhile. Their chunks are not the
// caller's to delete then, and the directory can be gone as well.
func WithTakenAwayNoted(ctx context.Context, takenAway *[]*Entry) context.Context {
	return context.WithValue(ctx, takenAwayKey{}, takenAway)
}

func noteTakenAway(ctx context.Context, entry *Entry) {
	if takenAway, _ := ctx.Value(takenAwayKey{}).(*[]*Entry); takenAway != nil {
		*takenAway = append(*takenAway, entry)
	}
}

type replacedRequiredKey struct{}

// WithReplacedRequired has CreateEntry fail with ErrPreconditionFailed if another filer
// deletes or renames the file that it was about to replace: the caller's check was on it.
func WithReplacedRequired(ctx context.Context) context.Context {
	return context.WithValue(ctx, replacedRequiredKey{}, true)
}

func replacedRequired(ctx context.Context) bool {
	return ctx.Value(replacedRequiredKey{}) == true
}

type linkableRefusedKey struct{}

// ErrReplacesLinkable is of a write that WithLinkableRefused has refused.
var ErrReplacesLinkable = errors.New("the replaced file may be getting its first hard link")

// WithLinkableRefused has a write that takes chunks from a file without a hard
// link return ErrReplacesLinkable before it stores anything. Another filer may
// give the file its first link meanwhile, and the new name has those chunks.
func WithLinkableRefused(ctx context.Context) context.Context {
	return context.WithValue(ctx, linkableRefusedKey{}, true)
}

// CheckLinkableRefused returns ErrReplacesLinkable if ctx refuses to write
// chunks over the entry replaced.
func CheckLinkableRefused(ctx context.Context, replaced *Entry, chunks []*filer_pb.FileChunk) error {
	if ctx.Value(linkableRefusedKey{}) == nil || replaced == nil || replaced.IsDirectory() || len(replaced.HardLinkId) > 0 ||
		len(DoMinusChunks(replaced.GetChunks(), chunks)) == 0 {
		return nil
	}
	return ErrReplacesLinkable
}

type expiredParentsRefusedKey struct{}

// WithExpiredParentsRefused has CreateEntry return ExpiredEntryError for an
// expired parent instead of making a directory over it inside a transaction.
func WithExpiredParentsRefused(ctx context.Context) context.Context {
	return context.WithValue(ctx, expiredParentsRefusedKey{}, true)
}

// ExpiredEntryError is an expired entry still stored inside a transaction; a
// lookup outside one removes it.
type ExpiredEntryError struct {
	Path util.FullPath
}

func (e *ExpiredEntryError) Error() string {
	return fmt.Sprintf("%s expired, and stays stored inside the transaction", e.Path)
}

type peerLogFilesKey struct{}

// WithPeerLogFiles makes persisted-log reads under ctx also list the log
// files of followed peers that keep their own store. The aggregated stream
// needs them: those files never reach this filer's store.
func WithPeerLogFiles(ctx context.Context) context.Context {
	return context.WithValue(ctx, peerLogFilesKey{}, true)
}

func readsPeerLogFiles(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	peers, _ := ctx.Value(peerLogFilesKey{}).(bool)
	return peers
}

type ownLogFilesKey struct{}

// WithOwnLogFiles makes persisted-log reads under ctx skip the log files other
// filers wrote to a shared store. The local stream needs it: a peer follows
// every filer's local stream, and each already carries its own filer's files.
// A filer following itself still reads those of filers it does not follow, such
// as one that has left: no stream carries them.
func WithOwnLogFiles(ctx context.Context, followingSelf bool) context.Context {
	return context.WithValue(ctx, ownLogFilesKey{}, followingSelf)
}

func readsOwnLogFiles(ctx context.Context) (own, followingSelf bool) {
	if ctx == nil {
		return false, false
	}
	followingSelf, own = ctx.Value(ownLogFilesKey{}).(bool)
	return own, followingSelf
}
