package weed_server

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const (
	bucketLeaseRenewInterval = 2 * time.Second
	bucketLeaseRenewTimeout  = 5 * time.Second
	// bucketShardVersionKey marks a request forwarded to the owner of its
	// bucket, with the version of the shard that names the owner.
	bucketShardVersionKey = pb.BucketShardVersionKey
)

// bucketShardTable is what this filer knows of the master's bucket shards. It
// serves the buckets it owns only until leaseEnd.
type bucketShardTable struct {
	mu       sync.RWMutex
	version  uint64
	shards   map[string]*master_pb.BucketShard
	starting map[string]*master_pb.BucketShard // not in shards yet
	ready    []string                          // of starting
	compares map[string]bool                   // own buckets that a copy may have more of
	leaseEnd time.Time
	lapsed   []string                 // owners whose lease has run out
	taken    map[string]*takenBuckets // by the owner that died
	refused  bool                     // the master has shards that this filer may not read
	changed  chan struct{}            // closed at the next change

	renewing  sync.Mutex
	renewedAt time.Time // start of the last renewal, guarded by renewing

	usesMu sync.Mutex
	uses   map[string]*bucketUse

	// guarded by usesMu
	requests     map[string]uint64 // nil unless the master wants to know
	countedSince time.Time
	loads        map[string]*master_pb.BucketLoad // for the next renewal
	loadsMs      int64
}

func (t *bucketShardTable) get(bucket string) (shard *master_pb.BucketShard, leased bool, version uint64) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.shards[bucket], time.Now().Before(t.leaseEnd), t.version
}

func (t *bucketShardTable) isStarting(bucket string) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.starting[bucket] != nil || t.compares[bucket]
}

func (t *bucketShardTable) hasLease() bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return time.Now().Before(t.leaseEnd)
}

func (t *bucketShardTable) changedChan() <-chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.changed == nil {
		t.changed = make(chan struct{})
	}
	return t.changed
}

func (t *bucketShardTable) notifyChanged() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.changed != nil {
		close(t.changed)
		t.changed = nil
	}
}

func (t *bucketShardTable) owners() (owners []pb.ServerAddress) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	for _, shard := range t.shards {
		if owner := pb.ServerAddress(shard.Owner); !slices.Contains(owners, owner) {
			owners = append(owners, owner)
		}
	}
	return owners
}

func (t *bucketShardTable) refuse(refused bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.refused = refused
}

func (t *bucketShardTable) isRefused() bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.refused
}

func (t *bucketShardTable) update(resp *master_pb.LeaseBucketShardsResponse, asked time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if end := asked.Add(time.Duration(resp.LeaseMs) * time.Millisecond); end.After(t.leaseEnd) {
		t.leaseEnd = end
	}
	t.lapsed, t.ready = resp.LapsedOwners, resp.ReadyBuckets
	if resp.TableVersion == t.version {
		return
	}
	before := t.shards
	t.version, t.shards = resp.TableVersion, make(map[string]*master_pb.BucketShard, len(resp.Shards))
	t.starting = make(map[string]*master_pb.BucketShard)
	for _, shard := range resp.Shards {
		if shard.Starting {
			t.starting[shard.Bucket] = shard
			continue
		}
		t.shards[shard.Bucket] = shard
		if known := before[shard.Bucket]; known != nil && known.Term != shard.Term && shard.TakenFrom != "" {
			t.noteTaken(shard)
		}
	}
}

// renewBucketLease renews the lease and learns of changed shards. Callers that
// arrive while one renewal runs share its result.
func (fs *FilerServer) renewBucketLease(ctx context.Context) error {
	t, arrived := &fs.bucketShards, time.Now()
	t.renewing.Lock()
	defer t.renewing.Unlock()
	if t.renewedAt.After(arrived) {
		return nil
	}
	t.mu.RLock()
	version := t.version
	t.mu.RUnlock()
	ctx, cancel := context.WithTimeout(ctx, bucketLeaseRenewTimeout)
	defer cancel()
	return fs.filer.MasterClient.WithClient(ctx, false, func(client master_pb.SeaweedClient) error {
		loads, loadsMs := t.takeLoads()
		asked := time.Now()
		resp, err := client.LeaseBucketShards(ctx, &master_pb.LeaseBucketShardsRequest{
			FilerGroup:   fs.option.FilerGroup,
			Filer:        string(fs.option.Host),
			TableVersion: version,

			BusyBuckets:   t.busyStarting(),
			HasBucketLogs: fs.bucketLogStore() != nil,
			Loads:         loads,
			LoadsMs:       loadsMs,
		})
		if status.Code(err) == codes.PermissionDenied {
			t.refuse(true)
		}
		if err != nil {
			return err
		}
		t.renewedAt = asked
		if resp.TableVersion != version {
			fs.logBuckets(resp.Shards, true)
			defer func() {
				fs.logBuckets(resp.Shards, false)
				t.notifyChanged()
			}()
		}
		t.update(resp, asked)
		fs.dropDeadOwners()
		t.countRequests(resp.WantsLoads)
		t.refuse(false)
		return nil
	})
}

// startBucketLease returns once this filer knows the shards, or that the master
// keeps none.
func (fs *FilerServer) startBucketLease(ctx context.Context) {
	for {
		err := fs.renewBucketLease(ctx)
		if code := status.Code(err); err == nil || code == codes.Unimplemented || code == codes.FailedPrecondition {
			break
		}
		glog.Warningf("%s cannot read the bucket shards: %v; retrying", fs.option.Host, err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
	if fs.bucketShards.compareOwn(fs.option.Host) {
		go fs.compareBuckets(ctx)
	}
	go func() {
		ticker := time.NewTicker(bucketLeaseRenewInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := fs.renewBucketLease(ctx); err != nil {
					glog.V(1).Infof("renew bucket lease: %v", err)
				}
			}
		}
	}()
}

// bucketOwner returns the filer that owns the bucket of path, "" when it has
// no owner. The owner of a bucket has the bucket's own entry as well.
func (fs *FilerServer) bucketOwner(path util.FullPath) pb.ServerAddress {
	shard, _, _ := fs.bucketShards.get(fs.filer.DetectBucket(path))
	return pb.ServerAddress(shard.GetOwner())
}

func (fs *FilerServer) ownedElsewhere(path util.FullPath) bool {
	owner := fs.bucketOwner(path)
	return owner != "" && !owner.Equals(fs.option.Host)
}

// createEntryAtOwner is CreateEntry on the filer that owns the bucket. The
// caller has authorized the entry and its chunks.
func (fs *FilerServer) createEntryAtOwner(ctx context.Context, entry *filer.Entry, maxFilenameLength uint32) error {
	return fs.atBucketOwner(ctx, entry.FullPath, func() error {
		unlock, _, err := fs.lockEntryCreate(ctx, "CreateEntry", entry.FullPath)
		if err != nil {
			return err
		}
		if err := fs.checkNotWriteOnce(ctx, entry.FullPath, false); err != nil {
			unlock()
			return err
		}
		unlockPath := sync.OnceFunc(unlock)
		defer unlockPath()
		if err := fs.keepStoredGatewayAttributes(ctx, entry); err != nil {
			return err
		}
		if _, err := fs.createEntryOverLinkable(ctx, unlockPath, entry, nil, false, false, maxFilenameLength); err != nil {
			return err
		}
		return fs.awaitCopied(ctx, entry.FullPath)
	}, func(ctx context.Context, owner pb.ServerAddress) error {
		// The owner does not know the scope of the token.
		if err := fs.keepStoredGatewayAttributes(ctx, entry); err != nil {
			return err
		}
		return fs.withBucketOwner(owner, func(client filer_pb.SeaweedFilerClient) error {
			dir, _ := entry.DirAndName()
			return fs.createUnlessWriteOnce(ctx, client, entry.FullPath, &filer_pb.CreateEntryRequest{Directory: dir, Entry: entry.ToProtoEntry()})
		})
	})
}

// createUnlessWriteOnce sends req to the owner of the bucket, which does not know
// that the caller keeps write-once files. Under a WORM rule it is to apply only to
// the entry that was checked here, as that can become write-once in between.
func (fs *FilerServer) createUnlessWriteOnce(ctx context.Context, client filer_pb.SeaweedFilerClient, path util.FullPath, req *filer_pb.CreateEntryRequest) error {
	worm := fs.filer.FilerConf.MatchStorageRule(string(path)).GetWorm()
	for range 3 {
		if worm {
			clause := &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL}
			if existing, err := fs.findEntryAtOwner(ctx, path); err == nil {
				clause.ExpectedEntry = existing.ToProtoEntry()
			} else if !errors.Is(err, filer_pb.ErrNotFound) {
				return err
			}
			req.Condition = &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{clause}}
		}
		if err := fs.checkNotWriteOnce(ctx, path, false); err != nil {
			return err
		}
		if err := filer_pb.CreateEntry(fs.peerContext(ctx), client, req); !worm || !errors.Is(err, filer_pb.ErrPreconditionFailed) {
			return err
		}
	}
	return fmt.Errorf("entry %s changed during the upload; retry the request", path)
}

// servedBucketKey has the bucket of the HTTP request that a call is part of.
type servedBucketKey struct{}

// errHandedOver is of a request that changed nothing and can run at the new
// owner of its bucket.
var errHandedOver = errors.New("the bucket was handed over")

// errNotSent is of a request that did not get to the owner of its bucket.
var errNotSent = errors.New("the owner of the bucket can not be reached")

// atBucketOwner calls here if this filer serves path, or else send with the
// owner of its bucket. While the owner changes, or is gone until a copy takes
// over, no filer serves the bucket: a request that was refused, or never sent,
// changed nothing, so it is sent again.
func (fs *FilerServer) atBucketOwner(ctx context.Context, path util.FullPath, here func() error, send func(ctx context.Context, owner pb.ServerAddress) error) error {
	bucket := fs.filer.DetectBucket(path)
	forwarded, isForwarded := forwardedShardVersion(ctx)
	deadline := time.Now().Add(notWriteOwnerRetryLimit)
	retryCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	for wait := notWriteOwnerRetryWait; ; wait = min(2*wait, 10*notWriteOwnerRetryWait) {
		shard, leased, version := fs.bucketShards.get(bucket)
		if bucket == "" || shard == nil && ctx.Value(servedBucketKey{}) == bucket {
			return here()
		}
		if shard == nil && !isForwarded && !fs.bucketShards.isRefused() {
			if served, err := fs.serve(bucket, here); served {
				return err
			}
		}
		owner := pb.ServerAddress(shard.GetOwner())
		isOwner := shard != nil && owner.Equals(fs.option.Host)
		if isOwner && leased && version >= forwarded {
			if ctx.Value(servedBucketKey{}) == bucket {
				return here()
			}
			if served, err := fs.serve(bucket, here); served && !errors.Is(err, errHandedOver) {
				return err
			}
		}
		err := notWriteOwnerError(bucket, owner)
		// each filer on the way knows of a later owner than the one before
		isLater := shard.GetVersion() > forwarded
		if !isOwner && isForwarded && version >= forwarded && !isLater {
			return err
		}
		if shard != nil && !isOwner && (!isForwarded || isLater) {
			sendCtx := ctx
			if _, isGrpc := metadata.FromIncomingContext(ctx); isGrpc {
				sendCtx = fs.withCallerAuthContext(ctx)
			}
			if err = send(withForwardedShardVersion(withForwardedFilerCopies(sendCtx), shard.Version), owner); !filer_pb.IsNotWriteOwner(err) && !errors.Is(err, errNotSent) {
				return err
			}
		}
		if time.Now().Add(wait).After(deadline) {
			return err
		}
		if renewErr := fs.renewBucketLease(retryCtx); renewErr != nil {
			glog.V(1).InfofCtx(ctx, "renew bucket lease: %v", renewErr)
		}
		if _, _, now := fs.bucketShards.get(bucket); now != version && retryCtx.Err() == nil {
			continue
		}
		select {
		case <-retryCtx.Done():
			return cmp.Or(ctx.Err(), err)
		case <-time.After(wait):
		}
	}
}

// nameBucketOwner tells the client that sent a request which was forwarded here
// that it can come directly.
func (fs *FilerServer) nameBucketOwner(ctx context.Context, path util.FullPath) metadata.MD {
	bucket := fs.filer.DetectBucket(path)
	if _, isForwarded := forwardedShardVersion(ctx); !isForwarded || bucket == "" {
		return nil
	}
	return pb.BucketOwnerHeader(string(util.FullPath(fs.filer.DirBucketsPath).Child(bucket)), fs.option.Host, fs.filer.Signature)
}

func forwardedShardVersion(ctx context.Context) (version uint64, isForwarded bool) {
	md, _ := metadata.FromIncomingContext(ctx)
	values := md.Get(bucketShardVersionKey)
	if len(values) == 0 {
		return 0, false
	}
	version, _ = strconv.ParseUint(values[0], 10, 64)
	return version, true
}

func withIncomingShardVersion(ctx context.Context, version string) context.Context {
	md, _ := metadata.FromIncomingContext(ctx)
	return metadata.NewIncomingContext(ctx, metadata.Join(md, metadata.Pairs(bucketShardVersionKey, version)))
}

func withForwardedShardVersion(ctx context.Context, version uint64) context.Context {
	return metadata.AppendToOutgoingContext(ctx, bucketShardVersionKey, strconv.FormatUint(version, 10))
}

// requestPath returns a path in the bucket a request is about, "" when it is
// about none, or about several: their handlers ask for each path.
func (fs *FilerServer) requestPath(req any) (common util.FullPath) {
	for i, path := range filer_pb.RequestPaths(req) {
		if i > 0 && fs.filer.DetectBucket(path) != fs.filer.DetectBucket(common) {
			return ""
		}
		common = path
	}
	return common
}

// findEntryAtOwner is FindEntry on the filer that owns the bucket. The caller
// has authorized what it needs the entry for.
func (fs *FilerServer) findEntryAtOwner(ctx context.Context, path util.FullPath) (entry *filer.Entry, err error) {
	err = fs.atBucketOwner(ctx, path, func() (err error) {
		entry, err = fs.filer.FindEntry(ctx, path)
		return err
	}, func(ctx context.Context, owner pb.ServerAddress) (err error) {
		entry, err = fs.lookupEntryAt(fs.peerContext(ctx), owner, path)
		return err
	})
	return entry, err
}

// fencedFindEntryAtOwner is fencedFindEntry on the filer that owns the bucket.
// The log position of another filer means nothing here, and is left out.
// The caller has authorized the lookup.
func (fs *FilerServer) fencedFindEntryAtOwner(ctx context.Context, path util.FullPath) (entry *filer.Entry, logTsNs int64, err error) {
	err = fs.atBucketOwner(ctx, path, func() (err error) {
		entry, logTsNs, err = fs.fencedFindEntry(ctx, path)
		return err
	}, func(ctx context.Context, owner pb.ServerAddress) (err error) {
		entry, err = fs.lookupEntryAt(fs.peerContext(ctx), owner, path)
		return err
	})
	return entry, logTsNs, err
}

func (fs *FilerServer) lookupEntryAt(ctx context.Context, owner pb.ServerAddress, path util.FullPath) (entry *filer.Entry, err error) {
	err = fs.withBucketOwner(owner, func(client filer_pb.SeaweedFilerClient) error {
		dir, name := path.DirAndName()
		resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
		if err == nil {
			entry = filer.FromPbEntry(dir, resp.Entry)
		}
		return err
	})
	return entry, err
}

// linkRecordAtOwner reads the record of a hard link, or another of its
// filer.LinkKeys, which name no bucket. A filer that is asked by another one
// answers only for the buckets it owns.
func (fs *FilerServer) linkRecordAtOwner(ctx context.Context, key []byte) ([]byte, error) {
	record := filer.LinkRecordKey(key)
	if !filer.IsHardLinkId(record) || len(fs.bucketShards.owners()) == 0 {
		return fs.filer.Store.KvGet(ctx, key)
	}
	bucket, err := fs.filer.LinkBucket(ctx, record)
	if err != nil {
		return nil, err
	}
	shard, _, version := fs.bucketShards.get(bucket)
	if asked, isForwarded := forwardedShardVersion(ctx); isForwarded {
		if version < asked {
			err = fs.renewBucketLease(ctx)
			var leased bool
			shard, leased, _ = fs.bucketShards.get(bucket)
			if err != nil && leased && pb.ServerAddress(shard.GetOwner()).Equals(fs.option.Host) {
				return fs.filer.Store.KvGet(ctx, key) // the change was not of this bucket
			}
			if err != nil {
				return nil, err
			}
		}
		// the caller knows this owner, and asks it as well
		isKnown := shard.GetVersion() <= asked && !pb.ServerAddress(shard.GetOwner()).Equals(fs.option.Host)
		if shard == nil || isKnown {
			return nil, filer.ErrKvNotFound
		}
	}
	var value []byte
	if bucket != "" {
		err = fs.atBucketOwner(ctx, util.FullPath(fs.filer.DirBucketsPath).Child(bucket), func() (err error) {
			value, err = fs.filer.Store.KvGet(ctx, key)
			return err
		}, func(ctx context.Context, owner pb.ServerAddress) (err error) {
			value, err = fs.linkRecordElsewhere(ctx, key, []pb.ServerAddress{owner})
			if err == nil && len(value) == 0 {
				err = filer.ErrKvNotFound
			}
			return err
		})
		return value, err
	}
	deadline := time.Now().Add(notWriteOwnerRetryLimit)
	retryCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	for wait := notWriteOwnerRetryWait; ; wait = min(2*wait, 10*notWriteOwnerRetryWait) {
		value, err = fs.linkRecordElsewhere(withForwardedShardVersion(ctx, version), key, fs.bucketShards.owners())
		if len(value) > 0 {
			return value, nil
		}
		isWaiting := false // for the next owner of a bucket that may have it
		if errors.Is(err, errNotSent) && time.Now().Add(wait).Before(deadline) {
			_, localErr := fs.filer.Store.KvGet(ctx, key)
			isWaiting = errors.Is(localErr, filer.ErrKvNotFound)
		}
		if !isWaiting && !filer_pb.IsNotWriteOwner(err) {
			break
		}
		renewErr := fs.renewBucketLease(retryCtx)
		asked := version
		if _, _, version = fs.bucketShards.get(bucket); renewErr == nil && version != asked {
			continue
		}
		if !isWaiting {
			break
		}
		select {
		case <-retryCtx.Done():
			return nil, cmp.Or(ctx.Err(), err)
		case <-time.After(wait):
		}
	}
	value, localErr := fs.filer.Store.KvGet(ctx, key)
	if err != nil && errors.Is(localErr, filer.ErrKvNotFound) {
		return nil, err
	}
	return value, localErr
}

// linkRecordElsewhere asks the owners for the record of a hard link, nil when
// none has it. A filer that cannot be reached fails the read only if no other
// one has the record.
func (fs *FilerServer) linkRecordElsewhere(ctx context.Context, key []byte, owners []pb.ServerAddress) (value []byte, err error) {
	for _, owner := range owners {
		if owner.Equals(fs.option.Host) {
			continue
		}
		askErr := fs.withBucketOwner(owner, func(client filer_pb.SeaweedFilerClient) error {
			resp, err := client.KvGet(fs.peerContext(ctx), &filer_pb.KvGetRequest{Key: key})
			value = resp.GetValue()
			if err == nil && resp.GetError() != "" {
				err = errors.New(resp.Error)
			}
			return err
		})
		if askErr == nil && len(value) > 0 {
			return value, nil
		}
		if err == nil {
			err = askErr
		}
	}
	return nil, err
}
