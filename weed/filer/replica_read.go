package filer

import (
	"context"
	"sync/atomic"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

type replicaReadKey struct{}

// WithReplicaRead marks the lookups and listings made with ctx as allowed to
// read a store replica that may lag behind the primary: set only by handlers
// that write nothing based on what they read.
func WithReplicaRead(ctx context.Context) context.Context {
	return context.WithValue(ctx, replicaReadKey{}, true)
}

// WithPrimaryRead undoes WithReplicaRead, for the reads a write is decided on.
func WithPrimaryRead(ctx context.Context) context.Context {
	return context.WithValue(ctx, replicaReadKey{}, false)
}

// ReplicaReadingStore is implemented by a store that can serve the reads marked
// by WithReplicaRead from a replica.
type ReplicaReadingStore interface {
	ReadsReplicas() bool
}

// ReadsReplicas reports whether a read of p with ctx may see a replica that
// lags. A listing passes its directory with a trailing slash.
func (f *Filer) ReadsReplicas(ctx context.Context, p util.FullPath) bool {
	if !IsReplicaRead(ctx) {
		return false
	}
	store, _ := f.storeAt(p)
	replicas, ok := store.(ReplicaReadingStore)
	return ok && replicas.ReadsReplicas()
}

// storeAt is the store that holds p, and p as that store names it.
func (f *Filer) storeAt(p util.FullPath) (FilerStore, util.FullPath) {
	var store FilerStore = f.Store
	if fsw, ok := store.(*FilerStoreWrapper); ok {
		store = fsw.getActualStore(p)
	}
	if t, ok := store.(*FilerStorePathTranslator); ok {
		return t.actualStore, t.translatePath(p)
	}
	return store, p
}

// IsReplicaRead reports whether ctx was marked by WithReplicaRead.
func IsReplicaRead(ctx context.Context) bool {
	replica, _ := ctx.Value(replicaReadKey{}).(bool)
	return replica
}

type answeredByKey struct{}

// AnsweredBy tells which nodes of the store served the reads of a context.
type AnsweredBy struct {
	primary, replica atomic.Bool
}

// WithAnsweredBy has a store that reads from replicas note in the result where
// it read.
func WithAnsweredBy(ctx context.Context) (context.Context, *AnsweredBy) {
	by := &AnsweredBy{}
	return context.WithValue(ctx, answeredByKey{}, by), by
}

// NoteAnsweredBy is for the store: an entry was read, on a replica or not.
func NoteAnsweredBy(ctx context.Context, replica bool) {
	by, _ := ctx.Value(answeredByKey{}).(*AnsweredBy)
	switch {
	case by == nil:
	case replica:
		by.replica.Store(true)
	default:
		by.primary.Store(true)
	}
}

// OnlyPrimary reports whether the store said that all it read was on the
// primary.
func (by *AnsweredBy) OnlyPrimary() bool {
	return by.primary.Load() && !by.replica.Load()
}

// peerWriteNoter is a store that reads from replicas, except what was written a
// moment ago. It learns of a peer's writes from the peer's events.
type peerWriteNoter interface {
	NotePeerWrite(path util.FullPath)
}

// notePeerWrites tells the store which entries a peer's event is about. It
// comes before the event goes to anyone who may look them up for it.
func (f *Filer) notePeerWrites(event *filer_pb.SubscribeMetadataResponse) {
	if event.GetEventNotification().GetOldEntry() != nil {
		f.notePeerWrite(util.FullPath(filer_pb.MetadataEventSourceFullPath(event)))
	}
	if event.GetEventNotification().GetNewEntry() != nil {
		f.notePeerWrite(util.FullPath(filer_pb.MetadataEventTargetFullPath(event)))
	}
}

func (f *Filer) notePeerWrite(p util.FullPath) {
	store, storePath := f.storeAt(p)
	if noter, ok := store.(peerWriteNoter); ok {
		noter.NotePeerWrite(storePath)
	}
}
