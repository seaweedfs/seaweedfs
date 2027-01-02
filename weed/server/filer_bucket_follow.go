package weed_server

import (
	"context"
	"io"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/filer/leveldb_handle"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

const (
	concurrentBucketCopies = 2
	bucketFollowRetryWait  = 2 * time.Second // below bucketCopyFirstWait
	bucketFollowOldFiler   = time.Minute     // has no FollowBuckets
)

// ownerFollower keeps the copies of the buckets that one filer owns.
type ownerFollower struct {
	fs     *FilerServer
	store  bucketLogStore
	owner  pb.ServerAddress
	client filer_pb.SeaweedFilerClient
	stream filer_pb.SeaweedFiler_FollowBucketsClient
	copies chan struct{} // limits the buckets that are copied at a time

	sending sync.Mutex

	mu        sync.Mutex
	following map[string]*leveldb_handle.DB
	copying   map[string]bool
	trimming  map[string]bool
}

// copiesByOwner returns the buckets this filer has copies of.
func (t *bucketShardTable) copiesByOwner(filer pb.ServerAddress) map[pb.ServerAddress][]string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	copies := make(map[pb.ServerAddress][]string)
	for bucket, shard := range t.shards {
		if owner := pb.ServerAddress(shard.Owner); !owner.Equals(filer) && hasFiler(shard.Copies, filer) {
			copies[owner] = append(copies[owner], bucket)
		}
	}
	return copies
}

// followBucketOwners has one stream to each filer that owns buckets which this
// one has copies of.
func (fs *FilerServer) followBucketOwners(ctx context.Context) {
	store := fs.bucketLogStore()
	if store == nil {
		return
	}
	ticker := time.NewTicker(bucketCopiesInterval)
	defer ticker.Stop()
	var following sync.Map
	copies := make(chan struct{}, concurrentBucketCopies)
	for !fs.isLeaving.Load() {
		changed := fs.bucketShards.changedChan()
		for owner := range fs.bucketShards.copiesByOwner(fs.option.Host) {
			if _, found := following.LoadOrStore(owner, true); found {
				continue
			}
			go func() {
				defer following.Delete(owner)
				err := fs.followBucketOwner(ctx, store, owner, copies)
				if err == nil || ctx.Err() != nil {
					return
				}
				wait := bucketFollowRetryWait
				if status.Code(err) == codes.Unimplemented {
					wait = bucketFollowOldFiler
				}
				glog.V(0).Infof("follow the buckets of %s: %v", owner, err)
				select {
				case <-ctx.Done():
				case <-changed: // it may have got a bucket
				case <-time.After(wait):
				}
			}()
		}
		select {
		case <-ctx.Done():
			return
		case <-changed:
		case <-ticker.C:
		}
	}
}

// followBucketOwner returns nil once owner has no bucket to copy.
func (fs *FilerServer) followBucketOwner(ctx context.Context, store bucketLogStore, owner pb.ServerAddress, copies chan struct{}) error {
	ctx, cancel := context.WithCancel(fs.peerContext(ctx))
	defer cancel()
	return pb.WithFilerClient(true, 0, owner, fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
		var running sync.WaitGroup
		defer running.Wait()
		defer cancel()
		if err := fs.filer.CheckPeerProof(ctx, client, owner); err != nil {
			return err
		}
		stream, err := client.FollowBuckets(ctx)
		if err != nil {
			return err
		}
		f := &ownerFollower{fs: fs, store: store, owner: owner, client: client, stream: stream, copies: copies,
			following: make(map[string]*leveldb_handle.DB), copying: make(map[string]bool), trimming: make(map[string]bool)}
		if err = f.send(&filer_pb.FollowBucketsRequest{Filer: string(fs.option.Host)}); err != nil {
			return err
		}
		received := make(chan error, 1)
		running.Add(1)
		go func() {
			defer running.Done()
			received <- f.receive(ctx, &running)
		}()
		ticker := time.NewTicker(bucketCopiesInterval)
		defer ticker.Stop()
		for {
			changed := fs.bucketShards.changedChan()
			buckets := fs.bucketShards.copiesByOwner(fs.option.Host)[owner]
			if len(buckets) == 0 || fs.isLeaving.Load() {
				return nil
			}
			for _, bucket := range buckets {
				if err = f.start(bucket); err != nil {
					return err
				}
			}
			select {
			case err = <-received:
				return err
			case <-changed:
			case <-ticker.C:
			}
		}
	})
}

func (f *ownerFollower) send(req *filer_pb.FollowBucketsRequest) error {
	f.sending.Lock()
	defer f.sending.Unlock()
	return f.stream.Send(req)
}

// start asks for the changes of a bucket, again after its db was replaced or a
// change did not fit.
func (f *ownerFollower) start(bucket string) error {
	db, err := f.store.BucketLog(bucket)
	if err != nil {
		return nil // the shards have changed
	}
	f.mu.Lock()
	isStarted := f.following[bucket] == db || f.copying[bucket]
	if !isStarted {
		f.following[bucket] = db
	}
	f.mu.Unlock()
	if isStarted {
		return nil
	}
	last, err := db.LastLog()
	if err != nil {
		f.stop(bucket)
		glog.Warningf("copy of bucket %s: %v", bucket, err)
		return nil
	}
	return f.send(&filer_pb.FollowBucketsRequest{Bucket: bucket, Last: toBucketLogRecord(last), Start: true})
}

func (f *ownerFollower) stop(bucket string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.following, bucket)
}

func (f *ownerFollower) receive(ctx context.Context, running *sync.WaitGroup) error {
	for {
		resp, err := f.stream.Recv()
		if err != nil {
			return err
		}
		f.mu.Lock()
		db := f.following[resp.Bucket]
		f.mu.Unlock()
		switch {
		case db == nil:
		case resp.Refused:
			f.stop(resp.Bucket)
			go f.fs.renewBucketLease(ctx) // it may have a new owner
		case resp.CopyFirst:
			f.mu.Lock()
			f.copying[resp.Bucket] = true
			f.mu.Unlock()
			running.Add(1)
			go func() {
				defer running.Done()
				f.copyBucket(ctx, resp.Bucket)
			}()
		case resp.TrimmedBefore > 0 || len(resp.Records) == 0:
			f.mu.Lock()
			isTrimming := f.trimming[resp.Bucket]
			f.trimming[resp.Bucket] = true
			f.mu.Unlock()
			if isTrimming { // the next one makes up for it
				continue
			}
			running.Add(1)
			go func() { // writes wait for the changes that come after this
				defer running.Done()
				if err := db.TrimLog(resp.TrimmedBefore, bucketLogMaxSize); err != nil {
					glog.Warningf("copy of bucket %s: trim its log: %v", resp.Bucket, err)
				}
				f.mu.Lock()
				defer f.mu.Unlock()
				delete(f.trimming, resp.Bucket)
			}()
		default:
			last, err := f.apply(ctx, db, resp)
			if err != nil {
				glog.V(0).Infof("copy of bucket %s: %v", resp.Bucket, err)
				f.stop(resp.Bucket)
				continue
			}
			if err = f.send(&filer_pb.FollowBucketsRequest{Bucket: resp.Bucket, Last: toBucketLogRecord(last)}); err != nil {
				return err
			}
		}
	}
}

func (f *ownerFollower) apply(ctx context.Context, db *leveldb_handle.DB, resp *filer_pb.FollowBucketsResponse) (last leveldb_handle.LogRecord, err error) {
	if last, err = db.LastLog(); err != nil {
		return last, err
	}
	for _, sent := range resp.Records {
		if sent.Position <= last.Position { // sent before the bucket started again
			continue
		}
		record := toLogRecord(sent)
		if err = f.store.ApplyBucketLog(ctx, resp.Bucket, record); err != nil {
			return last, err
		}
		last = record
		last.Changes = nil
	}
	return last, nil
}

func (f *ownerFollower) copyBucket(ctx context.Context, bucket string) {
	defer func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		delete(f.following, bucket)
		delete(f.copying, bucket)
	}()
	select {
	case f.copies <- struct{}{}:
		defer func() { <-f.copies }()
	case <-ctx.Done():
		return
	}
	began, size := time.Now(), 0
	err := f.store.ReplaceBucket(ctx, bucket, func(add func(changes []byte) error) (last leveldb_handle.LogRecord, err error) {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		stream, err := f.client.CopyBucket(ctx, &filer_pb.CopyBucketRequest{Filer: string(f.fs.option.Host), Bucket: bucket})
		if err != nil {
			return last, err
		}
		for {
			resp, err := stream.Recv()
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			if err != nil {
				return last, err
			}
			if resp.Last != nil {
				return toLogRecord(resp.Last), nil
			}
			size += len(resp.Changes)
			if err = add(resp.Changes); err != nil {
				return last, err
			}
		}
	})
	if err == nil {
		glog.V(0).Infof("copied bucket %s from %s: %d bytes in %v", bucket, f.owner, size, time.Since(began))
		return
	}
	if ctx.Err() == nil {
		glog.Warningf("copy bucket %s from %s: %v", bucket, f.owner, err)
	}
	select {
	case <-ctx.Done():
	case <-time.After(bucketFollowRetryWait):
	}
}
