package weed_server

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/leveldb_handle"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
)

// heldFileIdsMax bounds one row of file ids.
const heldFileIdsMax = 10_000

// bucketDeletions holds back the deletion of chunks in the buckets this filer
// owns, until each copy that may take over knows that the chunks are gone. The
// file ids are stored in the bucket: the next owner deletes them, and one that
// lost its last changes to it does not.
type bucketDeletions struct {
	mu       sync.Mutex // taken after bucketCopies.mu
	wake     chan struct{}
	buckets  map[string]*heldBucket
	unloaded []string
	dirty    map[string]bool
	waiting  map[string]bool // dirty again in a while, or once a copy has more
}

type heldBucket struct {
	term     uint64
	isLoaded bool // the rows of an earlier run or owner
	isGone   bool // this filer does not log the bucket any more
	isFree   bool // and no other filer owns it
	storing  bool
	queued   []heldFileIds
	held     []heldFileIds
	done     []uint64 // rows to remove
	lastId   uint64
}

type heldFileIds struct {
	id       uint64
	position uint64 // of the log when they were stored
	fsync    bool
	fileIds  []string
}

func (h heldFileIds) value() []byte {
	kind := "0"
	if h.fsync {
		kind = "1"
	}
	return []byte(kind + strings.Join(h.fileIds, "\n"))
}

func toHeldFileIds(id uint64, value []byte) heldFileIds {
	if len(value) < 2 {
		return heldFileIds{id: id}
	}
	return heldFileIds{id: id, fsync: value[0] == '1', fileIds: strings.Split(string(value[1:]), "\n")}
}

// setDirty has mu held.
func (d *bucketDeletions) setDirty(bucket string) {
	if d.dirty == nil {
		d.dirty = make(map[string]bool)
	}
	d.dirty[bucket] = true
	d.notify()
}

func (d *bucketDeletions) notify() {
	select {
	case d.wake <- struct{}{}:
	default:
	}
}

// progress is for a copy of the bucket that has more than before.
func (d *bucketDeletions) progress(bucket string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.waiting[bucket] {
		d.setDirty(bucket)
	}
}

// isStored reports whether the bucket's db has all file ids that came.
func (d *bucketDeletions) isStored(bucket string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	b := d.buckets[bucket]
	return b == nil || len(b.queued) == 0 && !b.storing
}

// next returns a bucket to look at, empty for none.
func (d *bucketDeletions) next() (string, *heldBucket) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for bucket := range d.dirty {
		delete(d.dirty, bucket)
		if held, found := d.buckets[bucket]; found {
			return bucket, held
		}
		delete(d.waiting, bucket)
	}
	for len(d.unloaded) > 0 {
		bucket := d.unloaded[0]
		d.unloaded = d.unloaded[1:]
		if held, found := d.buckets[bucket]; found && !held.isLoaded {
			return bucket, held
		}
	}
	return "", nil
}

// holdDeletionsOf has the terms of the logs of this filer's buckets, 0 for
// copies, and the buckets of other filers.
func (fs *FilerServer) holdDeletionsOf(logs map[string]uint64, ofOthers map[string]bool) {
	d := &fs.bucketCopies.deletions
	var free []heldFileIds
	d.mu.Lock()
	for bucket, held := range d.buckets {
		if logs[bucket] == held.term {
			continue
		}
		delete(d.buckets, bucket)
		held.isGone, held.isFree = true, !ofOthers[bucket] && logs[bucket] == 0
		if held.isFree {
			free = append(free, append(held.held, held.queued...)...)
		}
		held.held, held.queued = nil, nil
	}
	for bucket, term := range logs {
		if term == 0 || d.buckets[bucket] != nil {
			continue
		}
		if d.buckets == nil {
			d.buckets = make(map[string]*heldBucket)
		}
		d.buckets[bucket] = &heldBucket{term: term}
		d.unloaded = append(d.unloaded, bucket)
	}
	d.notify()
	d.mu.Unlock()
	fs.deleteHeld(free)
}

func (fs *FilerServer) deleteHeld(all []heldFileIds) {
	for _, held := range all {
		fs.filer.DeleteFileIds(held.fsync, held.fileIds...)
	}
}

// holdDeletions is filer.Filer.HoldDeletions.
func (fs *FilerServer) holdDeletions(bucket string, fsync bool, fileIds []string) bool {
	if fs.bucketLogStore() == nil {
		return false
	}
	d := &fs.bucketCopies.deletions
	d.mu.Lock()
	held, found := d.buckets[bucket]
	if found {
		held.queued = append(held.queued, heldFileIds{fsync: fsync, fileIds: fileIds})
		d.setDirty(bucket)
	}
	d.mu.Unlock()
	if found {
		return true
	}
	shard, _, _ := fs.bucketShards.get(bucket)
	if shard == nil || fs.option.Host.Equals(pb.ServerAddress(shard.Owner)) {
		return false
	}
	glog.V(0).Infof("bucket %s has gone to %s, which may still need the chunks: %v", bucket, shard.Owner, fileIds)
	return true
}

func (fs *FilerServer) keepBucketDeletions(ctx context.Context) {
	store := fs.bucketLogStore()
	if store == nil {
		return
	}
	d, wake := &fs.bucketCopies.deletions, make(chan struct{}, 1)
	d.mu.Lock()
	d.wake = wake
	d.mu.Unlock()
	ticker := time.NewTicker(bucketCopiesInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		bucket, held := d.next()
		if held != nil {
			if err := fs.keepDeletions(ctx, store, bucket, held); err != nil {
				glog.V(1).Infof("chunks to delete of bucket %s: %v", bucket, err)
			}
			continue
		}
		select {
		case <-ctx.Done():
		case <-wake:
		case <-ticker.C:
			d.mu.Lock()
			for bucket := range d.waiting {
				d.setDirty(bucket)
			}
			d.mu.Unlock()
		}
	}
}

// keepDeletions stores the file ids that came for a bucket, and deletes those
// that no copy needs any more.
func (fs *FilerServer) keepDeletions(ctx context.Context, store bucketLogStore, bucket string, b *heldBucket) error {
	d := &fs.bucketCopies.deletions
	defer func() {
		d.mu.Lock()
		defer d.mu.Unlock()
		if !b.isGone && (!b.isLoaded || len(b.queued)+len(b.held)+len(b.done) > 0) {
			if d.waiting == nil {
				d.waiting = make(map[string]bool)
			}
			d.waiting[bucket] = true
		} else {
			delete(d.waiting, bucket)
		}
	}()
	db, err := store.BucketLog(bucket)
	if err != nil {
		return err
	}
	var loaded []heldFileIds
	if !b.isLoaded {
		if err := db.EachDeletions(func(id uint64, value []byte) {
			loaded, b.lastId = append(loaded, toHeldFileIds(id, value)), id
		}); err != nil {
			return err
		}
	}

	d.mu.Lock()
	queued, done := splitHeld(b.queued), b.done
	b.queued, b.done, b.storing = nil, nil, true
	d.mu.Unlock()
	defer func() {
		d.mu.Lock()
		defer d.mu.Unlock()
		b.storing = false
	}()
	for i := range queued {
		if b.lastId++; b.lastId < uint64(time.Now().UnixNano()) {
			b.lastId = uint64(time.Now().UnixNano())
		}
		queued[i].id = b.lastId
		if err = store.Write(ctx, db, [][]byte{leveldb_handle.DeletionsKey(b.lastId)}, [][]byte{queued[i].value()}); err != nil {
			break
		}
	}
	if errors.Is(err, filer.ErrFollowsLog) {
		// dropped once the bucket is another filer's, which may not know that
		// the chunks are gone
		d.mu.Lock()
		defer d.mu.Unlock()
		if !b.isGone {
			b.queued, b.done = append(queued, b.queued...), append(done, b.done...)
		}
		return err
	}
	if err == nil && len(done) > 0 {
		keys := make([][]byte, 0, len(done))
		for _, id := range done {
			keys = append(keys, leveldb_handle.DeletionsKey(id))
		}
		if err = store.Write(ctx, db, keys, make([][]byte, len(keys))); err == nil {
			done = nil
		}
	}
	last, lastErr := db.LastLog()
	held := append(loaded, queued...)
	for i := range held {
		held[i].position = last.Position
	}

	d.mu.Lock()
	switch {
	case b.isGone && b.isFree:
		d.mu.Unlock()
		fs.deleteHeld(queued)
		return err
	case b.isGone:
		d.mu.Unlock()
		return err
	case lastErr != nil:
		b.queued, b.done = append(queued, b.queued...), append(done, b.done...)
		d.mu.Unlock()
		return lastErr
	}
	b.isLoaded = true
	b.held, b.done = append(b.held, held...), append(done, b.done...)
	held = b.held
	d.mu.Unlock()

	known := held[:fs.knownByCopies(bucket, held)]
	d.mu.Lock()
	if b.isGone {
		d.mu.Unlock()
		return err
	}
	for _, h := range known {
		b.done = append(b.done, h.id)
	}
	b.held = slices.Clone(held[len(known):])
	d.mu.Unlock()
	fs.deleteHeld(known)
	return err
}

// knownByCopies returns how many of held, which are in the order of the log,
// each copy that may take over knows of.
func (fs *FilerServer) knownByCopies(bucket string, held []heldFileIds) (count int) {
	shard, _, _ := fs.bucketShards.get(bucket)
	if len(held) == 0 || shard == nil || !fs.option.Host.Equals(pb.ServerAddress(shard.Owner)) {
		return 0
	}
	c, reached := &fs.bucketCopies, uint64(math.MaxUint64)
	c.mu.Lock()
	defer c.mu.Unlock()
	b := c.bucket(bucket)
	for _, name := range shard.Copies {
		if copied := b.of(pb.ServerAddress(name)); copied.claimed || slices.Contains(shard.UpToDate, name) {
			if copied.reached < reached {
				reached = copied.reached
			}
		}
	}
	for count < len(held) && held[count].position <= reached {
		b.released = held[count].position
		count++
	}
	return count
}

func splitHeld(all []heldFileIds) (split []heldFileIds) {
	for _, held := range all {
		n := len(split) - 1
		if n >= 0 && split[n].fsync == held.fsync && len(split[n].fileIds)+len(held.fileIds) <= heldFileIdsMax {
			split[n].fileIds = append(split[n].fileIds, held.fileIds...)
			continue
		}
		for len(held.fileIds) > heldFileIdsMax {
			split = append(split, heldFileIds{fsync: held.fsync, fileIds: held.fileIds[:heldFileIdsMax:heldFileIdsMax]})
			held.fileIds = held.fileIds[heldFileIdsMax:]
		}
		split = append(split, heldFileIds{fsync: held.fsync, fileIds: append([]string(nil), held.fileIds...)})
	}
	return split
}
