package storage

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	. "github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// PendingWrite is a write that has not returned yet, an upload from before its
// body is read. A delete of its needle in that window cancels it: the write may
// still be parsed or queued behind the volume locks, and landing after the
// delete would revive the needle on this copy alone.
type PendingWrite struct {
	v         *Volume
	n         *needle.Needle
	id        NeedleId
	cookie    Cookie
	cancelled bool
	// rewrite is what a write that entered the volume learned, before the
	// volume locks, about the record of its id it replaces (nil for a new id);
	// see checkRewrite.
	rewrite *rewriteCheck
	// done is closed when a write that entered the volume returns (nil for an
	// upload tracked before its body is read); earlier is done of the latest
	// write of the same id that had entered the volume when this one did. That
	// write waited for its own latest predecessor before returning, so waiting
	// for it alone waits for every write of the id that entered before.
	done    chan struct{}
	earlier chan struct{}
}

type pendingWrites struct {
	sync.Mutex
	byId map[NeedleId][]*PendingWrite
}

func (v *Volume) TrackPendingWrite(n *needle.Needle) *PendingWrite {
	w := &PendingWrite{v: v, n: n, id: n.Id, cookie: n.Cookie}
	v.pendingWrites.Lock()
	defer v.pendingWrites.Unlock()
	if v.pendingWrites.byId == nil {
		v.pendingWrites.byId = make(map[NeedleId][]*PendingWrite)
	}
	v.pendingWrites.byId[n.Id] = append(v.pendingWrites.byId[n.Id], w)
	return w
}

// trackVolumeWrite tracks a write as it enters the volume. Only such writes
// are waited for by a later write of the same id: an upload tracked before its
// body is read may itself be waiting to enter, behind this one.
func (v *Volume) trackVolumeWrite(n *needle.Needle) *PendingWrite {
	w := &PendingWrite{v: v, n: n, id: n.Id, cookie: n.Cookie, done: make(chan struct{})}
	v.pendingWrites.Lock()
	defer v.pendingWrites.Unlock()
	if v.pendingWrites.byId == nil {
		v.pendingWrites.byId = make(map[NeedleId][]*PendingWrite)
	}
	writes := v.pendingWrites.byId[n.Id]
	for i := len(writes) - 1; i >= 0; i-- {
		if writes[i].done != nil {
			w.earlier = writes[i].done
			break
		}
	}
	v.pendingWrites.byId[n.Id] = append(v.pendingWrites.byId[n.Id], w)
	return w
}

type pendingWriteKey struct{}

// ContextWithPendingWrite returns ctx carrying an upload tracked before its
// body is read. A zero w stands for an upload that found no volume mounted.
func ContextWithPendingWrite(ctx context.Context, w *PendingWrite) context.Context {
	return context.WithValue(ctx, pendingWriteKey{}, w)
}

// BindPendingWrite ties the upload ctx carries, if any, to the needle parsed
// from its body. It reports false when v is not the volume that was mounted
// when the upload came in: a delete reaching v could not cancel it.
func BindPendingWrite(ctx context.Context, v *Volume, n *needle.Needle) bool {
	w, _ := ctx.Value(pendingWriteKey{}).(*PendingWrite)
	if w == nil {
		return true
	}
	if w.v != v {
		return false
	}
	if v == nil {
		return true
	}
	v.pendingWrites.Lock()
	defer v.pendingWrites.Unlock()
	w.n = n
	return true
}

func (w *PendingWrite) Untrack() {
	if w == nil || w.v == nil {
		return
	}
	v, id := w.v, w.id
	v.pendingWrites.Lock()
	defer v.pendingWrites.Unlock()
	if w.done != nil {
		close(w.done)
	}
	writes := v.pendingWrites.byId[id]
	for i, x := range writes {
		if x == w {
			writes = append(writes[:i], writes[i+1:]...)
			break
		}
	}
	if len(writes) == 0 {
		delete(v.pendingWrites.byId, id)
	} else {
		v.pendingWrites.byId[id] = writes
	}
}

// CancelPendingWrites cancels the writes of the needle that are in flight. A
// caller that found the needle missing must look it up again afterwards: a
// write that finished in between is no longer pending.
func (v *Volume) CancelPendingWrites(id NeedleId, cookie Cookie) {
	v.pendingWrites.Lock()
	defer v.pendingWrites.Unlock()
	for _, w := range v.pendingWrites.byId[id] {
		if w.cookie == cookie {
			w.cancelled = true
		}
	}
}

// CheckCancelledWrite returns ErrorDeleted for a write a delete has cancelled.
func (v *Volume) CheckCancelledWrite(n *needle.Needle) error {
	v.pendingWrites.Lock()
	defer v.pendingWrites.Unlock()
	for _, w := range v.pendingWrites.byId[n.Id] {
		if w.n == n && w.cancelled {
			return fmt.Errorf("needle %s: %w", needle.NewFileIdFromNeedle(v.Id, n), ErrorDeleted)
		}
	}
	return nil
}

// dropCancelledWrite tombstones a cancelled write right after it is published,
// under the same dataFileSyncLock and dataFileAccessLock hold, so no reader,
// later write or compaction sees it live in between.
func (v *Volume) dropCancelledWrite(n *needle.Needle, offset uint64) error {
	cancelled := v.CheckCancelledWrite(n)
	if cancelled == nil {
		return nil
	}
	if nv, ok, err := v.lookup(n.Id); err != nil || !ok || nv.Size.IsDeleted() || nv.Offset != ToOffset(int64(offset)) {
		return err
	}
	tombstone := &needle.Needle{Id: n.Id, Cookie: n.Cookie, LastModified: uint64(time.Now().Unix())}
	_, tombstoneOffset, tombstoned, err := v.appendDeleteRequest(tombstone)
	if err == nil && tombstoned {
		// The delete was answered already, so the tombstone stays in any case.
		err = v.publishDeleteRequest(tombstone, tombstoneOffset, nil)
	}
	if err != nil {
		return err
	}
	return cancelled
}
