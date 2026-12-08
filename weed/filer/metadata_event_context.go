package filer

import (
	"context"
	"fmt"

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

type replacedChunksKeptKey struct{}

// WithReplacedChunksKept has CreateEntry leave the chunks of the entry it
// replaces in place. A caller creating inside a store transaction deletes them
// with DeleteChunksIfNotNew once the transaction has committed: deleted before,
// they are gone from the entry that stays when the commit is refused.
func WithReplacedChunksKept(ctx context.Context) context.Context {
	return context.WithValue(ctx, replacedChunksKeptKey{}, true)
}

func replacedChunksKept(ctx context.Context) bool {
	kept, _ := ctx.Value(replacedChunksKeptKey{}).(bool)
	return kept
}

type expiredParentsRefusedKey struct{}

// WithExpiredParentsRefused is for a caller that creates inside a store
// transaction and can expire an entry with a lookup outside it. A parent the
// store holds but a lookup inside the transaction reports absent, an entry
// that expired, stays stored until the commit; CreateEntry answers it with
// ExpiredEntryError instead of making a directory over it unseen.
func WithExpiredParentsRefused(ctx context.Context) context.Context {
	return context.WithValue(ctx, expiredParentsRefusedKey{}, true)
}

// ExpiredEntryError is an entry that expired but stays stored inside a store
// transaction, where a lookup reports it absent. A lookup outside a transaction
// removes it, telling subscribers.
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
