package weed_server

import (
	"context"
	"errors"
	"math"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/leveldb_handle"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const (
	bucketCopiesInterval = time.Second
	// bucketCopyMaxDelay is how far behind the owner an up-to-date copy may be.
	bucketCopyMaxDelay    = 10 * time.Second
	bucketLogTrimInterval = 10 * time.Second
	bucketLogMaxSize      = 1 << 30
	bucketLogMessageSize  = 1 << 20
)

// bucketLogStore is a store that logs the changes of a bucket, as leveldb3.
type bucketLogStore interface {
	filer.BucketLogStore
	SetBucketLogs(logs map[string]uint64, onRecord func(bucket string, position uint64), hasLease func() bool)
	SetBucketLogClock(now func() time.Time)
	BucketLog(bucket string) (*leveldb_handle.DB, error)
	BucketSize(bucket string) (size int64, isBucket bool)
	CopyBucket(ctx context.Context, bucket string, each func(changes []byte) error) (leveldb_handle.LogRecord, error)
	ReplaceBucket(ctx context.Context, bucket string, fill func(add func(changes []byte) error) (leveldb_handle.LogRecord, error)) error
	ApplyBucketLog(ctx context.Context, bucket string, record leveldb_handle.LogRecord) error
	FormerChanges(bucket string, within time.Duration) (paths map[util.FullPath]bool, from uint64, err error)
	Write(ctx context.Context, db *leveldb_handle.DB, keys, values [][]byte) error
}

// bucketCopies is what this filer knows of the copies of the buckets it owns.
type bucketCopies struct {
	logs map[string]uint64 // guarded by bucketShardTable.renewing

	mu      sync.Mutex
	buckets map[string]*copiedBucket
	streams map[*followStream]struct{}
	repeats map[string]bool // buckets this filer got, until their last events are sent again

	deletions bucketDeletions
}

type copiedBucket struct {
	last      uint64 // position of the last record since this filer runs, 0 for none
	trimmedAt uint64 // last when the log was trimmed
	released  uint64 // chunks are deleted that copies behind this may list
	copies    map[pb.ServerAddress]*bucketCopy
	waits     []*copiedWait
}

type bucketCopy struct {
	reached    uint64 // 0 if it does not follow the log
	end        uint64 // of the log when it was last sent to its end
	endAt      time.Time
	caughtUpAt time.Time // when the copy last had all there was
	caughtUp   bool      // false while caughtUpAt is only when it was first named
	claimed    bool      // the master may take it for up to date
}

// followStream is a filer that has copies of buckets this one owns.
type followStream struct {
	filer pb.ServerAddress
	wake  chan struct{}

	// guarded by bucketCopies.mu
	sent    map[string]sentLog
	pending map[string]bool
	trimmed map[string]uint64
}

type sentLog struct {
	position, term uint64
	isStart        bool // the copy says that it has this, and nothing was sent yet
}

func (c *bucketCopies) bucket(name string) *copiedBucket {
	b, found := c.buckets[name]
	if !found {
		if c.buckets == nil {
			c.buckets = make(map[string]*copiedBucket)
		}
		b = &copiedBucket{copies: make(map[pb.ServerAddress]*bucketCopy)}
		c.buckets[name] = b
	}
	return b
}

// of returns the state of a copy. One not heard of has as long to come as one
// that falls behind now.
func (b *copiedBucket) of(filer pb.ServerAddress) *bucketCopy {
	key := pb.ServerAddress(filer.ToHttpAddress())
	copied, found := b.copies[key]
	if !found {
		copied = &bucketCopy{caughtUpAt: time.Now()}
		b.copies[key] = copied
	}
	return copied
}

func (s *followStream) notify() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (c *bucketCopies) onRecord(bucket string, position uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	b := c.bucket(bucket)
	for _, copied := range b.copies {
		if copied.reached != 0 && copied.reached >= b.last {
			copied.caughtUpAt, copied.caughtUp = time.Now(), true
		}
	}
	if position > b.last {
		b.last = position
	}
	for s := range c.streams {
		if _, follows := s.sent[bucket]; follows {
			s.pending[bucket] = true
			s.notify()
		}
	}
}

// startOver is for a copy that needs all of the bucket again.
func (b *copiedBucket) startOver(filer pb.ServerAddress) {
	copied := b.of(filer)
	*copied = bucketCopy{claimed: copied.claimed}
}

// isUpToDate has mu held.
func (b *copiedBucket) isUpToDate(filer pb.ServerAddress, was bool) bool {
	copied := b.of(filer)
	if copied.reached != 0 && copied.reached >= b.last {
		return true
	}
	return (was || copied.caughtUp && copied.reached >= b.released) && time.Since(copied.caughtUpAt) < bucketCopyMaxDelay
}

func (fs *FilerServer) bucketLogStore() bucketLogStore {
	store, _ := fs.filer.BucketLogStore().(bucketLogStore)
	return store
}

// logBuckets tells the store which buckets to log. Before this filer serves by
// a new shard table it starts the logs of the buckets it got, and only
// afterwards ends those of the buckets it lost.
func (fs *FilerServer) logBuckets(shards []*master_pb.BucketShard, onlyStart bool) {
	store := fs.bucketLogStore()
	if store == nil {
		return
	}
	c, logs, ofOthers := &fs.bucketCopies, make(map[string]uint64), make(map[string]bool)
	if onlyStart {
		for bucket, term := range c.logs {
			logs[bucket] = term
		}
	}
	for _, shard := range shards {
		if shard.Starting {
			continue
		}
		isOwner := fs.option.Host.Equals(pb.ServerAddress(shard.Owner))
		ofOthers[shard.Bucket] = !isOwner
		switch {
		case isOwner: // also without copies: file ids to delete may have come with the bucket
			logs[shard.Bucket] = shard.Term
		case !isOwner && !onlyStart && hasFiler(shard.Copies, fs.option.Host):
			logs[shard.Bucket] = 0
		}
	}
	c.mu.Lock()
	for bucket := range c.buckets {
		if logs[bucket] == 0 || logs[bucket] != c.logs[bucket] {
			delete(c.buckets, bucket)
		}
	}
	for bucket, term := range logs {
		if term != 0 && term != c.logs[bucket] {
			if c.repeats == nil {
				c.repeats = make(map[string]bool)
			}
			c.repeats[bucket] = true
		}
	}
	c.mu.Unlock()
	c.logs = logs
	// The events of the changes are stamped by the same clock.
	store.SetBucketLogClock(fs.filer.Now)
	store.SetBucketLogs(logs, c.onRecord, fs.bucketShards.hasLease)
	fs.holdDeletionsOf(logs, ofOthers)
}

func hasFiler(filers []string, filer pb.ServerAddress) bool {
	return slices.ContainsFunc(filers, func(f string) bool { return filer.Equals(pb.ServerAddress(f)) })
}

// ownedShardFor returns the shard of a bucket this filer serves, nil if it does
// not, or if copy has none of the bucket.
func (fs *FilerServer) ownedShardFor(bucket string, copy pb.ServerAddress) *master_pb.BucketShard {
	shard, _, _ := fs.bucketShards.get(bucket)
	if shard == nil || !fs.option.Host.Equals(pb.ServerAddress(shard.Owner)) || !hasFiler(shard.Copies, copy) || fs.bucketShards.isStarting(bucket) {
		return nil
	}
	return shard
}

func (fs *FilerServer) FollowBuckets(stream filer_pb.SeaweedFiler_FollowBucketsServer) error {
	store := fs.bucketLogStore()
	if store == nil {
		return status.Error(codes.Unimplemented, "the filer store has no bucket logs")
	}
	req, err := stream.Recv()
	if err != nil {
		return err
	}
	c, s := &fs.bucketCopies, &followStream{
		filer:   pb.ServerAddress(req.Filer),
		wake:    make(chan struct{}, 1),
		sent:    make(map[string]sentLog),
		pending: make(map[string]bool),
		trimmed: make(map[string]uint64),
	}
	c.mu.Lock()
	if c.streams == nil {
		c.streams = make(map[*followStream]struct{})
	}
	c.streams[s] = struct{}{}
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		delete(c.streams, s)
	}()

	received := make(chan error, 1)
	go func() {
		for {
			c.report(s, req)
			var err error
			if req, err = stream.Recv(); err != nil {
				received <- err
				return
			}
		}
	}()
	for {
		c.mu.Lock()
		pending, trimmed := s.pending, s.trimmed
		s.pending, s.trimmed = make(map[string]bool), make(map[string]uint64)
		c.mu.Unlock()
		for bucket := range pending {
			if err := fs.sendBucketLog(store, s, bucket, stream); err != nil {
				return err
			}
		}
		for bucket, before := range trimmed {
			if err := stream.Send(&filer_pb.FollowBucketsResponse{Bucket: bucket, TrimmedBefore: before}); err != nil {
				return err
			}
		}
		select {
		case err := <-received:
			return err
		case <-fs.masterCtx.Done():
			return status.Error(codes.Unavailable, "filer is stopping")
		case <-s.wake:
		}
	}
}

// report takes up what a copy says that it has.
func (c *bucketCopies) report(s *followStream, req *filer_pb.FollowBucketsRequest) {
	if req.Bucket == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if req.Start {
		s.sent[req.Bucket] = sentLog{position: req.Last.GetPosition(), term: req.Last.GetTerm(), isStart: true}
		s.pending[req.Bucket] = true
		s.notify()
		return
	}
	if _, follows := s.sent[req.Bucket]; !follows {
		return
	}
	b := c.bucket(req.Bucket)
	copied := b.of(s.filer)
	if position := req.Last.GetPosition(); position > copied.reached {
		b.progress(copied.reached, position)
		copied.reached = position
		c.deletions.progress(req.Bucket)
	}
	if copied.end != 0 && copied.reached >= copied.end {
		copied.caughtUpAt, copied.caughtUp = copied.endAt, true
	}
}

// sendBucketLog sends one message of what a copy does not have yet, so that a
// busy bucket does not hold up the others.
func (fs *FilerServer) sendBucketLog(store bucketLogStore, s *followStream, bucket string, stream filer_pb.SeaweedFiler_FollowBucketsServer) error {
	c := &fs.bucketCopies
	c.mu.Lock()
	sent, follows := s.sent[bucket]
	c.mu.Unlock()
	if !follows {
		return nil
	}
	var end leveldb_handle.LogRecord
	resp, size, more, readAt := &filer_pb.FollowBucketsResponse{Bucket: bucket}, 0, false, time.Now()
	last := sentLog{position: sent.position, term: sent.term}
	if fs.ownedShardFor(bucket, s.filer) == nil {
		resp.Refused = true
	} else {
		db, err := store.BucketLog(bucket)
		if err == nil {
			err = db.ReadLog(leveldb_handle.LogRecord{Position: sent.position, Term: sent.term}, func(record leveldb_handle.LogRecord) bool {
				if more = size >= bucketLogMessageSize; more {
					return false
				}
				resp.Records, size = append(resp.Records, toBucketLogRecord(record)), size+len(record.Changes)
				last.position, last.term = record.Position, record.Term
				return true
			})
		}
		if err == nil {
			end, err = db.LastLog()
		}
		if errors.Is(err, leveldb_handle.ErrLogTrimmed) {
			resp.CopyFirst, resp.Records = true, nil
		} else if err != nil {
			return err
		}
	}

	c.mu.Lock()
	if s.sent[bucket] != sent { // the copy started again
		s.pending[bucket] = true
		s.notify()
		c.mu.Unlock()
		return nil
	}
	if resp.Refused || resp.CopyFirst {
		delete(s.sent, bucket)
		if resp.CopyFirst {
			c.bucket(bucket).startOver(s.filer)
		}
	} else {
		s.sent[bucket] = last
		b := c.bucket(bucket)
		if end.Position > b.last {
			b.last = end.Position
		}
		copied := b.of(s.filer)
		if sent.isStart {
			b.progress(copied.reached, sent.position)
			copied.reached = sent.position
		}
		if !more {
			copied.end, copied.endAt = last.position, readAt
		} else {
			s.pending[bucket] = true
			s.notify()
		}
	}
	c.mu.Unlock()
	if !resp.Refused && !resp.CopyFirst && len(resp.Records) == 0 {
		return nil
	}
	return stream.Send(resp)
}

// CopyBucket sends all that a bucket has. A copy that needs it is behind for as
// long as it takes, and may not become the owner meanwhile.
func (fs *FilerServer) CopyBucket(req *filer_pb.CopyBucketRequest, stream filer_pb.SeaweedFiler_CopyBucketServer) error {
	store, copy := fs.bucketLogStore(), pb.ServerAddress(req.Filer)
	if store == nil {
		return status.Error(codes.Unimplemented, "the filer store has no bucket logs")
	}
	if fs.ownedShardFor(req.Bucket, copy) == nil {
		return notWriteOwnerError(req.Bucket, fs.bucketOwner(util.FullPath(fs.filer.DirBucketsPath).Child(req.Bucket)))
	}
	c := &fs.bucketCopies
	c.mu.Lock()
	c.bucket(req.Bucket).startOver(copy)
	c.mu.Unlock()
	if err := fs.updateUpToDate(stream.Context(), req.Bucket); err != nil {
		return err
	}
	last, err := store.CopyBucket(stream.Context(), req.Bucket, func(changes []byte) error {
		return stream.Send(&filer_pb.CopyBucketResponse{Changes: changes})
	})
	if err != nil {
		return err
	}
	return stream.Send(&filer_pb.CopyBucketResponse{Last: toBucketLogRecord(last)})
}

// updateUpToDate tells the master which copies of a bucket may take over.
func (fs *FilerServer) updateUpToDate(ctx context.Context, bucket string) error {
	ctx, cancel := context.WithTimeout(ctx, bucketLeaseRenewTimeout)
	defer cancel()
	c := &fs.bucketCopies
	for {
		shard, _, _ := fs.bucketShards.get(bucket)
		if shard == nil || !fs.option.Host.Equals(pb.ServerAddress(shard.Owner)) {
			return notWriteOwnerError(bucket, pb.ServerAddress(shard.GetOwner()))
		}
		var upToDate []string
		c.mu.Lock()
		b, found := c.buckets[bucket]
		for _, copied := range shard.Copies {
			was := slices.Contains(shard.UpToDate, copied)
			if found && b.isUpToDate(pb.ServerAddress(copied), was) || !found && was {
				upToDate = append(upToDate, copied)
			}
		}
		isStored := len(upToDate) == len(shard.UpToDate) && !slices.ContainsFunc(upToDate, func(f string) bool { return !slices.Contains(shard.UpToDate, f) })
		if found {
			for _, copied := range shard.Copies {
				state := b.of(pb.ServerAddress(copied))
				state.claimed = slices.Contains(upToDate, copied) || state.claimed && !isStored
			}
		}
		c.mu.Unlock()
		if isStored {
			return nil
		}
		next := &master_pb.BucketShard{Bucket: bucket, Version: shard.Version, Owner: shard.Owner, Copies: shard.Copies, UpToDate: upToDate, Home: shard.Home}
		if err := fs.filer.MasterClient.WithClient(ctx, false, func(client master_pb.SeaweedClient) error {
			_, err := client.UpdateBucketShard(ctx, &master_pb.UpdateBucketShardRequest{FilerGroup: fs.option.FilerGroup, Shard: next, Filer: string(fs.option.Host)})
			return err
		}); err != nil {
			return err
		}
		// this filer or another one has changed the shard: read it again
		if err := fs.renewBucketLease(ctx); err != nil {
			return err
		}
	}
}

// keepBucketCopies names the copies that are up to date, and trims the logs.
func (fs *FilerServer) keepBucketCopies(ctx context.Context) {
	store := fs.bucketLogStore()
	if store == nil {
		return
	}
	ticker := time.NewTicker(bucketCopiesInterval)
	defer ticker.Stop()
	for trimmedAt := time.Now(); ; {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		isTrimming := time.Since(trimmedAt) >= bucketLogTrimInterval
		if isTrimming {
			trimmedAt = time.Now()
		}
		for _, bucket := range fs.bucketCopies.names() {
			if fs.bucketShards.isStarting(bucket) {
				continue
			}
			err := fs.updateUpToDate(ctx, bucket)
			if err == nil && isTrimming {
				err = fs.trimBucketLog(store, bucket)
			}
			if err != nil {
				glog.V(1).Infof("copies of bucket %s: %v", bucket, err)
			}
		}
	}
}

func (c *bucketCopies) names() (names []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for name := range c.buckets {
		names = append(names, name)
	}
	return names
}

// trimBucketLog deletes what every copy has, here and in the copies.
func (fs *FilerServer) trimBucketLog(store bucketLogStore, bucket string) error {
	shard, _, _ := fs.bucketShards.get(bucket)
	c, before := &fs.bucketCopies, uint64(math.MaxUint64)
	c.mu.Lock()
	if c.repeats[bucket] {
		c.mu.Unlock()
		return nil
	}
	b := c.bucket(bucket)
	last := b.last
	for _, copied := range shard.GetCopies() {
		if reached := b.of(pb.ServerAddress(copied)).reached; reached < before {
			before = reached
		}
	}
	before = min(before, uint64(fs.filer.Now().Add(-bucketEventsRepeated).UnixNano()))
	isDone := b.trimmedAt == last && before >= last
	c.mu.Unlock()
	if isDone {
		return nil
	}
	db, err := store.BucketLog(bucket)
	if err != nil {
		return err
	}
	if err = db.TrimLog(before, bucketLogMaxSize); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if before >= last {
		b.trimmedAt = last
	}
	for s := range c.streams {
		if _, follows := s.sent[bucket]; follows {
			s.trimmed[bucket] = before
			s.notify()
		}
	}
	return nil
}

func toBucketLogRecord(record leveldb_handle.LogRecord) *filer_pb.BucketLogRecord {
	return &filer_pb.BucketLogRecord{Position: record.Position, After: record.After, Term: record.Term, Changes: record.Changes}
}

func toLogRecord(record *filer_pb.BucketLogRecord) leveldb_handle.LogRecord {
	return leveldb_handle.LogRecord{Position: record.GetPosition(), After: record.GetAfter(), Term: record.GetTerm(), Changes: record.GetChanges()}
}
