package weed_server

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// defaultFilerCopies is how many copies have a change when its request returns.
const defaultFilerCopies = 1

// bucketCopyFirstWait is what copies have to follow a filer that has just begun
// to serve their bucket.
const bucketCopyFirstWait = 5 * time.Second

type filerCopiesKey struct{}

// filerCopies is what the request asks for with ?filerCopies= or in its
// metadata.
func filerCopies(ctx context.Context) (count int, isSet bool, err error) {
	if count, isSet = ctx.Value(filerCopiesKey{}).(int); isSet {
		return count, true, nil
	}
	values := metadata.ValueFromIncomingContext(ctx, filer_pb.FilerCopiesKey)
	if len(values) == 0 {
		return defaultFilerCopies, false, nil
	}
	count, err = parseFilerCopies(values[0])
	return count, err == nil, err
}

func parseFilerCopies(value string) (int, error) {
	count, err := strconv.ParseUint(value, 10, 8)
	if err != nil {
		return 0, status.Errorf(codes.InvalidArgument, "bad number of filer copies %q", value)
	}
	return int(count), nil
}

func withForwardedFilerCopies(ctx context.Context) context.Context {
	if count, isSet, _ := filerCopies(ctx); isSet {
		return metadata.AppendToOutgoingContext(ctx, filer_pb.FilerCopiesKey, strconv.Itoa(count))
	}
	return ctx
}

// copiedWait is a request that is answered once copies have position.
type copiedWait struct {
	position uint64
	progress chan struct{}
}

// awaitCopied returns once the bucket would keep all that is written to it now
// if this filer died: as many copies as asked for have it, or all that may take
// over if they are fewer. An error leaves open whether it does.
func (fs *FilerServer) awaitCopied(ctx context.Context, path util.FullPath) error {
	bucket, c := fs.filer.DetectBucket(path), &fs.bucketCopies
	count, isSet, err := filerCopies(ctx)
	if !isSet && fs.filer.FilerConf != nil {
		if rule := fs.filer.FilerConf.MatchStorageRule(string(path)); rule.FilerCopies != nil {
			count = int(rule.GetFilerCopies())
		}
	}
	if err != nil || count == 0 {
		return err
	}
	c.mu.Lock()
	b, found := c.buckets[bucket]
	if !found || b.last == 0 {
		c.mu.Unlock()
		return nil
	}
	wait := &copiedWait{position: b.last, progress: make(chan struct{}, 1)}
	b.waits = append(b.waits, wait)
	c.mu.Unlock()
	defer c.stopWaiting(bucket, wait)

	var ticker *time.Ticker
	var term uint64
	var leasedAt time.Time
	for {
		changed := fs.bucketShards.changedChan()
		shard, leased, _ := fs.bucketShards.get(bucket)
		if shard == nil {
			return nil // the bucket is gone, or never had an owner
		}
		isOwner := fs.option.Host.Equals(pb.ServerAddress(shard.Owner))
		if ticker == nil {
			term = shard.Term
		}
		// a bucket that came back may lack what was written before it went
		cameBack := isOwner && shard.Term != term
		if !cameBack && c.isCopied(bucket, shard, wait.position, count) {
			return nil
		}
		if !isOwner || cameBack {
			return fmt.Errorf("bucket %s got another owner, which may not have the change", bucket)
		}
		// it may have run out only because no master led
		if leased || leasedAt.IsZero() {
			leasedAt = time.Now()
		} else if time.Since(leasedAt) > notWriteOwnerRetryLimit {
			return fmt.Errorf("the lease of bucket %s ran out, and another owner may not have the change", bucket)
		}
		if ticker == nil {
			ticker = time.NewTicker(bucketCopiesInterval)
			defer ticker.Stop()
		}
		select {
		case <-wait.progress:
		case <-changed:
		case <-ticker.C:
			c.giveUpCopies(bucket, shard, count)
		case <-ctx.Done():
			return fmt.Errorf("too few copies of bucket %s have the change yet: %w", bucket, ctx.Err())
		}
	}
}

func (c *bucketCopies) isCopied(bucket string, shard *master_pb.BucketShard, position uint64, count int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	b, count := c.bucket(bucket), min(count, len(shard.UpToDate))
	for _, copied := range shard.UpToDate {
		if b.of(pb.ServerAddress(copied)).reached >= position {
			count--
		}
	}
	return count <= 0
}

func (c *bucketCopies) stopWaiting(bucket string, wait *copiedWait) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if b := c.buckets[bucket]; b != nil {
		if i := slices.Index(b.waits, wait); i >= 0 {
			b.waits = slices.Delete(b.waits, i, i+1)
		}
	}
}

// progress has mu held. The waits are in the order of their positions.
func (b *copiedBucket) progress(from, to uint64) {
	for _, wait := range b.waits {
		if wait.position > to {
			return
		}
		if wait.position > from {
			select {
			case wait.progress <- struct{}{}:
			default:
			}
		}
	}
}

// giveUpCopies has the master no longer take for up to date what does not
// follow this filer, if requests wait for it.
func (c *bucketCopies) giveUpCopies(bucket string, shard *master_pb.BucketShard, count int) {
	silent := slices.DeleteFunc(slices.Clone(shard.UpToDate), func(copied string) bool { return c.isFollowedBy(pb.ServerAddress(copied)) })
	if len(shard.UpToDate)-len(silent) >= count {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, copied := range silent {
		state := c.bucket(bucket).of(pb.ServerAddress(copied))
		if !state.caughtUp && state.reached == 0 && time.Since(state.caughtUpAt) < bucketCopyFirstWait {
			continue
		}
		state.caughtUp, state.caughtUpAt = false, time.Time{}
	}
}

// changesBucket reports whether the answer to req has to wait for copies.
func changesBucket(req any) bool {
	switch req.(type) {
	case *filer_pb.LookupDirectoryEntryRequest, *filer_pb.LookupDirectoryEntriesRequest, *filer_pb.TouchAccessTimeRequest, *filer_pb.KvGetRequest, *filer_pb.LookupInodeRequest:
		return false
	}
	return true
}

// copiedWriter answers a request that succeeded once copies have its changes.
type copiedWriter struct {
	http.ResponseWriter
	r     *http.Request
	await func() error

	hasBegun, hasFailed bool
}

func (w *copiedWriter) WriteHeader(status int) {
	if !w.hasBegun && status >= http.StatusOK {
		w.hasBegun = true
		if status < http.StatusBadRequest {
			if err := w.await(); err != nil {
				glog.V(0).InfofCtx(w.r.Context(), "%s %s: %v", w.r.Method, w.r.URL.Path, err)
				w.hasFailed = true
				for _, name := range []string{"Content-Length", "Etag", "Location"} {
					w.Header().Del(name)
				}
				writeJsonError(w.ResponseWriter, w.r, http.StatusServiceUnavailable, err)
			}
		}
	}
	if !w.hasFailed {
		w.ResponseWriter.WriteHeader(status)
	}
}

func (w *copiedWriter) Write(p []byte) (int, error) {
	if !w.hasBegun {
		w.WriteHeader(http.StatusOK)
	}
	if w.hasFailed {
		return len(p), nil
	}
	return w.ResponseWriter.Write(p)
}

func (w *copiedWriter) Flush() {
	if !w.hasBegun {
		w.WriteHeader(http.StatusOK)
	}
	http.NewResponseController(w.ResponseWriter).Flush()
}

func (w *copiedWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
