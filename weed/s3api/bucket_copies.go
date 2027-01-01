package s3api

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/hashicorp/golang-lru/v2/expirable"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const (
	// bucketCopyTTL is how long a copy is kept over an older one that the filers
	// answer. After that the filers are believed: one may have been restored.
	bucketCopyTTL = time.Hour
	// bucketDeletedTTL is the same for a bucket that was deleted.
	bucketDeletedTTL = bucketCopyTTL / 4
	// bucketAskTimeout bounds how long one of several filers is waited for.
	bucketAskTimeout = 10 * time.Second
	// bucketUnlockedTTL is how long a filer's answer that a bucket has no Object Lock
	// counts for what cannot be undone.
	bucketUnlockedTTL = time.Second
	// maxBucketLoadAttempts is how often a bucket is read while it keeps changing.
	maxBucketLoadAttempts = 30
)

// bucketCopy is the newest version of a bucket's entry that this gateway has
// heard of. It is not changed once it is shared, but replaced.
type bucketCopy struct {
	// stampNs is the commit stamp of the version. The filers decide by it, too,
	// which of two changes is the later one. It is 0 for filers that do not stamp.
	stampNs int64
	entry   *filer_pb.Entry // nil if the version is not at hand
	deleted bool            // the version is gone, and so are those before it
	// reread: the bucket was changed from here, and another filer than the owner
	// of its entry may not have the change yet.
	reread    bool
	change    uint64    // bucketCopies.changes when it was last changed
	confirmed time.Time // when the filers last had nothing newer
}

// takes reports whether an entry with this stamp is as new as the copy.
func (c *bucketCopy) takes(stampNs int64) bool {
	return c == nil || stampNs > c.stampNs || stampNs == c.stampNs && (!c.deleted || stampNs == 0)
}

// settled reports whether the copy still counts more than an older one.
func (c *bucketCopy) settled() bool {
	if c == nil {
		return false
	}
	return c.entry != nil && time.Since(c.confirmed) < bucketCopyTTL || c.deleted && time.Since(c.confirmed) < bucketDeletedTTL
}

func (c *bucketCopy) stamp() int64 {
	if c == nil {
		return 0
	}
	return c.stampNs
}

// atHand reports whether the copy tells what the bucket is like.
func (c *bucketCopy) atHand() bool {
	return c != nil && (c.entry != nil || c.deleted)
}

func (c *bucketCopy) hasPolicy() bool {
	return c != nil && c.entry != nil && len(c.entry.Extended[BUCKET_POLICY_METADATA_KEY]) > 0
}

// bucketCopies orders the versions of bucket entries that reach this gateway: by
// reads, by its own writes and by metadata events, from filers that can be behind
// each other. The config cache, the policy engine, the bucket registry and the
// caches of missing buckets are filled from here alone, under the bucket's lock.
// No filer is called under that lock.
type bucketCopies struct {
	once    sync.Once
	locks   *util.LockTable[string]
	newest  *lru.Cache[string, *bucketCopy]
	changes atomic.Uint64
	// dropped is the last change of a copy that there was no room for any more.
	dropped atomic.Uint64
	// unlocked holds the buckets that had no Object Lock when a filer was asked.
	unlocked *expirable.LRU[string, struct{}]
}

func (bc *bucketCopies) init() {
	bc.once.Do(func() {
		bc.locks = util.NewLockTable[string]()
		bc.unlocked = expirable.NewLRU[string, struct{}](bucketCacheCapacity, nil, bucketUnlockedTTL)
		bc.newest, _ = lru.NewWithEvict(bucketCacheCapacity, func(_ string, c *bucketCopy) {
			for last := bc.dropped.Load(); c.change > last && !bc.dropped.CompareAndSwap(last, c.change); last = bc.dropped.Load() {
			}
		})
	})
}

func (bc *bucketCopies) lock(bucket string) (unlock func()) {
	bc.init()
	lock := bc.locks.AcquireLock("bucketCopies", bucket, util.ExclusiveLock)
	return func() { bc.locks.ReleaseLock(bucket, lock) }
}

func (bc *bucketCopies) get(bucket string) *bucketCopy {
	bc.init()
	c, _ := bc.newest.Get(bucket)
	return c
}

// installBucketCopy makes c what this gateway knows of the bucket. The caller
// holds the bucket's lock and has compared c with the copy before.
func (s3a *S3ApiServer) installBucketCopy(bucket string, c *bucketCopy) {
	before := s3a.bucketCopies.get(bucket)
	s3a.bucketCopies.newest.Add(bucket, c)
	if c.entry == nil {
		if s3a.bucketRegistry != nil {
			s3a.bucketRegistry.RemoveBucketMetadata(bucket)
		}
		if s3a.bucketConfigCache != nil {
			s3a.bucketConfigCache.Remove(bucket)
			s3a.bucketConfigCache.RemoveNegativeCache(bucket)
		}
		if c.deleted {
			s3a.syncBucketPolicyToEngine(bucket, nil)
		}
		return
	}
	if before != nil && before.entry != nil && before.stampNs == c.stampNs && c.stampNs > 0 {
		return
	}
	// Only what is resident is refreshed: cold buckets load on first access, so
	// the caches hold this gateway's working set.
	if s3a.bucketRegistry != nil {
		s3a.bucketRegistry.LoadBucketMetadata(c.entry)
	}
	config := s3a.newBucketConfigFromEntry(bucket, c.entry)
	s3a.syncBucketPolicyToEngine(bucket, config.BucketPolicy)
	if s3a.bucketConfigCache != nil {
		s3a.bucketConfigCache.RemoveNegativeCache(bucket)
		if s3a.bucketConfigCache.Contains(bucket) {
			s3a.bucketConfigCache.Set(bucket, config)
		}
	}
}

// bucketFilersAsked tells which filers an answer comes from.
type bucketFilersAsked int

const (
	askedOneFiler bucketFilersAsked = iota
	askedReachableFilers
	askedAllFilers
)

type bucketReadOutcome int

const (
	bucketReadSettled   bucketReadOutcome = iota
	bucketReadOvertaken                   // the bucket changed meanwhile: read it again
	bucketReadBehind                      // this filer lacks a change: ask the others
)

// settleBucketRead compares what a filer answered with the newest copy, and
// installs it unless it is older. since is bucketCopies.changes from before the
// read, and entry is nil if there was no bucket. cache runs under the bucket's lock
// with what counts now, which is nil if there is no bucket.
func (s3a *S3ApiServer) settleBucketRead(bucket string, entry *filer_pb.Entry, since uint64, asked bucketFilersAsked, cache func(c *bucketCopy)) bucketReadOutcome {
	defer s3a.bucketCopies.lock(bucket)()
	c := s3a.bucketCopies.get(bucket)
	changed := c != nil && c.change > since
	stampNs := entry.GetCommitTsNs()

	switch {
	case c == nil && s3a.bucketCopies.dropped.Load() > since:
		return bucketReadOvertaken
	case entry == nil && (c == nil || (c.deleted || c.stampNs == 0) && (asked != askedOneFiler || !c.reread)):
		if changed {
			return bucketReadOvertaken
		}
		if c != nil && !c.deleted {
			s3a.installBucketCopy(bucket, &bucketCopy{deleted: true, change: c.change, confirmed: time.Now()})
		}
		c = nil
	case entry != nil && c.takes(stampNs):
		if stampNs == 0 && changed {
			return bucketReadOvertaken
		}
		next := &bucketCopy{stampNs: stampNs, entry: entry, confirmed: time.Now()}
		if c != nil {
			next.change = c.change
		}
		s3a.installBucketCopy(bucket, next)
		c = next
	case (entry != nil || asked == askedReachableFilers) && c.settled():
		// Only all filers together can say that a known bucket is gone.
		if c.deleted {
			c = nil
		}
	case changed:
		return bucketReadOvertaken
	case asked == askedOneFiler:
		return bucketReadBehind
	case entry == nil:
		next := &bucketCopy{deleted: true, change: s3a.bucketCopies.changes.Add(1)}
		// Else the copy may come back with a filer that did not answer.
		if asked == askedAllFilers {
			next.stampNs, next.confirmed = c.stampNs, time.Now()
		}
		s3a.installBucketCopy(bucket, next)
		c = nil
	default:
		// No filer has the newer version any more.
		glog.Warningf("bucket %s: the filers have a version of %v only, not the one of %v", bucket, time.Unix(0, stampNs), time.Unix(0, c.stampNs))
		c = &bucketCopy{stampNs: stampNs, entry: entry, change: s3a.bucketCopies.changes.Add(1), confirmed: time.Now()}
		s3a.installBucketCopy(bucket, c)
	}
	if cache != nil {
		cache(c)
	}
	return bucketReadSettled
}

// loadBucket reads the bucket from the filer and hands cache the newest copy, as
// settleBucketRead does.
func (s3a *S3ApiServer) loadBucket(bucket string, cache func(c *bucketCopy)) error {
	// .system and the like are no buckets, as for getBucketEntry.
	if strings.HasPrefix(bucket, ".") {
		if cache != nil {
			cache(nil)
		}
		return nil
	}
	outcome := bucketReadSettled
	for attempt := 0; attempt < maxBucketLoadAttempts; attempt++ {
		since := s3a.bucketCopies.changes.Load()
		asked := askedOneFiler
		var entry *filer_pb.Entry
		var err error
		if outcome == bucketReadBehind {
			entry, asked, err = s3a.askFilersForBucket(bucket)
		} else {
			entry, err = s3a.readBucketEntry(bucket)
		}
		if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
			return err
		}
		if outcome = s3a.settleBucketRead(bucket, entry, since, asked, cache); outcome == bucketReadSettled {
			return nil
		}
	}
	return fmt.Errorf("bucket %s kept changing while it was read", bucket)
}

// bucketWriteOwner returns the filer that changes of the bucket's entry go to, if known.
func (s3a *S3ApiServer) bucketWriteOwner(bucket string) pb.ServerAddress {
	if s3a.objectWriteLockClient == nil {
		return ""
	}
	return s3a.objectWriteLockClient.PrimaryForKey(objectWriteRouteKeyPrefix + s3a.bucketDir(bucket))
}

func (s3a *S3ApiServer) readBucketEntry(bucket string) (*filer_pb.Entry, error) {
	if c := s3a.bucketCopies.get(bucket); c != nil && c.reread {
		if owner := s3a.bucketWriteOwner(bucket); owner != "" && !s3a.ownerRecentlyUnreachable(owner) {
			if entry, err := s3a.askFilerForBucket(owner, bucket); err == nil || errors.Is(err, filer_pb.ErrNotFound) {
				return entry, err
			}
		}
	}
	return s3a.getBucketEntry(bucket)
}

func (s3a *S3ApiServer) askFilerForBucket(filer pb.ServerAddress, bucket string) (*filer_pb.Entry, error) {
	ctx, cancel := context.WithTimeout(context.Background(), bucketAskTimeout)
	defer cancel()
	return s3a.lookupEntryOnFiler(ctx, filer, s3a.bucketRoot(bucket), bucket)
}

// askFilersForBucket returns the newest entry that any filer has. It fails only if
// none of them answers.
func (s3a *S3ApiServer) askFilersForBucket(bucket string) (newest *filer_pb.Entry, asked bucketFilersAsked, err error) {
	asked = askedAllFilers
	filers := slices.Clone(s3a.option.Filers)
	if s3a.filerClient != nil {
		filers = s3a.filerClient.GetAllFilers()
	}
	if owner := s3a.bucketWriteOwner(bucket); owner != "" && !slices.Contains(filers, owner) {
		filers = append(filers, owner)
	}
	answered := false
	for _, filer := range filers {
		if s3a.ownerRecentlyUnreachable(filer) {
			asked = askedReachableFilers
			continue
		}
		entry, askErr := s3a.askFilerForBucket(filer, bucket)
		if askErr != nil && !errors.Is(askErr, filer_pb.ErrNotFound) {
			glog.V(1).Infof("ask filer %s for bucket %s: %v", filer, bucket, askErr)
			asked = askedReachableFilers
			continue
		}
		answered = true
		if entry != nil && (newest == nil || entry.CommitTsNs > newest.CommitTsNs) {
			newest = entry
		}
	}
	if !answered {
		newest, err = s3a.getBucketEntry(bucket)
		return newest, askedReachableFilers, err
	}
	return newest, asked, nil
}

// installBucketWrite installs what this gateway stored over expected. event is the
// filer's. There is none if nothing changed, and expected keeps its stamp then.
func (s3a *S3ApiServer) installBucketWrite(bucket string, expected, stored *filer_pb.Entry, event *filer_pb.SubscribeMetadataResponse) {
	stored.CommitTsNs = max(event.GetEventNotification().GetNewEntry().GetCommitTsNs(), expected.GetCommitTsNs())
	c := s3a.replaceBucketCopy(bucket, stored)
	if c == nil {
		return
	}
	s3a.mirrorBucketPolicyToIAM(expected, stored)
	s3a.settleBucketPolicyMirror(bucket, c)
}

// replaceBucketCopy installs an entry written here, unless a newer one is known.
func (s3a *S3ApiServer) replaceBucketCopy(bucket string, entry *filer_pb.Entry) *bucketCopy {
	defer s3a.bucketCopies.lock(bucket)()
	if !s3a.bucketCopies.get(bucket).takes(entry.CommitTsNs) {
		return nil
	}
	c := &bucketCopy{stampNs: entry.CommitTsNs, entry: entry, change: s3a.bucketCopies.changes.Add(1), confirmed: time.Now()}
	s3a.installBucketCopy(bucket, c)
	return c
}

// rereadBucket has the next request read the bucket, which was changed from here
// with a result that is not at hand. replacedNs is the stamp of a version that the
// change came after, or 0.
func (s3a *S3ApiServer) rereadBucket(bucket string, replacedNs int64) {
	defer s3a.bucketCopies.lock(bucket)()
	next := &bucketCopy{reread: true, change: s3a.bucketCopies.changes.Add(1)}
	if replacedNs > 0 {
		next.stampNs = replacedNs + 1
	}
	if c := s3a.bucketCopies.get(bucket); c != nil && c.stampNs >= next.stampNs {
		next.stampNs, next.deleted, next.confirmed = c.stampNs, c.deleted, c.confirmed
	}
	s3a.installBucketCopy(bucket, next)
}

// removeBucketCopy is for a bucket that was deleted from here. event is the
// filer's and tells which version was deleted. Without it the bucket is read: it
// may have been gone already, and made again since.
func (s3a *S3ApiServer) removeBucketCopy(bucket string, event *filer_pb.SubscribeMetadataResponse) {
	deleted := event.GetEventNotification().GetOldEntry()
	if deleted.GetName() != bucket || event.GetDirectory() != s3a.option.BucketsPath || deleted.GetCommitTsNs() == 0 {
		s3a.rereadBucket(bucket, 0)
		return
	}
	defer s3a.bucketCopies.lock(bucket)()
	if s3a.bucketCopies.get(bucket).stamp() > deleted.CommitTsNs {
		return // it was made again
	}
	s3a.installBucketCopy(bucket, &bucketCopy{stampNs: deleted.CommitTsNs, deleted: true, change: s3a.bucketCopies.changes.Add(1), confirmed: time.Now()})
}

type bucketEventOutcome int

const (
	bucketEventApplied   bucketEventOutcome = iota
	bucketEventLate                         // a newer version is known
	bucketEventUnordered                    // the bucket has to be read
)

// applyBucketEvent takes the version of a metadata event: entry as it was stored,
// or as it was when it was deleted. An event can be handled long after the change.
func (s3a *S3ApiServer) applyBucketEvent(entry *filer_pb.Entry, deleted bool) (*bucketCopy, bucketEventOutcome) {
	bucket, stampNs := entry.Name, entry.CommitTsNs
	defer s3a.bucketCopies.lock(bucket)()
	c := s3a.bucketCopies.get(bucket)
	resident := s3a.bucketConfigCache != nil && s3a.bucketConfigCache.Contains(bucket) ||
		s3a.bucketRegistry != nil && s3a.bucketRegistry.metadataCache.Contains(bucket)

	next := &bucketCopy{stampNs: stampNs, deleted: deleted, confirmed: time.Now()}
	outcome := bucketEventApplied
	switch {
	case c == nil && stampNs > 0 && resident || c != nil && c.stampNs > 0 && stampNs == 0:
		next.reread, outcome = true, bucketEventUnordered
		if stampNs == 0 {
			next.deleted = false
		}
	case deleted && c != nil && c.stampNs > stampNs || !deleted && !c.takes(stampNs):
		return c, bucketEventLate
	case deleted:
	case resident || c != nil && c.entry != nil:
		next.entry = entry
	case c != nil:
		next.reread = c.reread
	}
	next.change = s3a.bucketCopies.changes.Add(1)
	s3a.installBucketCopy(bucket, next)
	return next, outcome
}
