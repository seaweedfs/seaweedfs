package filer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3bucket"

	"github.com/seaweedfs/seaweedfs/weed/cluster/lock_manager"
	"github.com/seaweedfs/seaweedfs/weed/filer/empty_folder_cleanup"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"golang.org/x/sync/singleflight"
)

const (
	LogFlushInterval = time.Minute
	PaginationSize   = 1024
	FilerStoreId     = "filer.store.id"
	// FilerStoreCopyPending marks a store that has its id, but not yet the
	// entries of a peer, as none of those found could be copied from.
	FilerStoreCopyPending = "filer.store.copy.pending"
	// maxPathForNewParents is the longest path whose missing parents are created
	// along with it. Each of them holds its own path until the one above is there.
	maxPathForNewParents = 4096
)

var (
	OS_UID = uint32(os.Getuid())
	OS_GID = uint32(os.Getgid())
)

// DialOptions selects the outbound dial option per target kind. Empty fields
// fall back to the filer option, so sharing one option keeps past behavior.
type DialOptions struct {
	Filer  grpc.DialOption
	Master grpc.DialOption
	Volume grpc.DialOption
}

// No bucket maps to this collection: bucket names cannot contain "_", and a
// filer group's buckets map to "<group>_<bucket>", with a "_" after the group.
const DefaultMetaLogCollection = "_meta"

// groupCollection gives each filer group its own collection for the metadata
// logs, named the way those of its buckets are.
func groupCollection(filerGroup, collection string) string {
	if filerGroup == "" || collection == "" {
		return collection
	}
	return filerGroup + "_" + collection
}

// MetaLogCollectionGroup returns the filer group whose metadata logs are kept in
// a collection by default, and whether it is such a collection.
func MetaLogCollectionGroup(collection string) (filerGroup string, ok bool) {
	if collection == DefaultMetaLogCollection {
		return "", true
	}
	return strings.CutSuffix(collection, "_"+DefaultMetaLogCollection)
}

type Filer struct {
	UniqueFilerId       int32
	UniqueFilerEpoch    int32
	inodes              util.InodeRun
	Store               VirtualFilerStore
	MasterClient        *wdclient.MasterClient
	FileIdDeletionQueue *util.UnboundedQueue
	GrpcDialOption      grpc.DialOption
	// FindBucketOwner returns the filer that owns the bucket of a path, or empty,
	// and whether this filer has its lease.
	FindBucketOwner func(util.FullPath) (owner pb.ServerAddress, leased bool)

	// ClaimBucketName is called before a bucket is made, and fails with
	// ErrBucketNameTaken if another filer group has its name.
	ClaimBucketName func(ctx context.Context, bucket string) error
	// HoldBucketName is called before a bucket is deleted. release gives the name
	// back, unless the bucket was made again meanwhile.
	HoldBucketName func(ctx context.Context, bucket string) (release func(context.Context))
	knownBuckets   sync.Map // names of buckets that were seen

	// HoldDeletions takes over the deletion of chunks that a bucket had, and
	// calls DeleteFileIds once no filer can list them any more. False leaves
	// them to the caller.
	HoldDeletions func(bucket string, fsync bool, fileIds []string) bool
	// EndMountsUnder takes the mounts on and below a bucket out of the mount table,
	// and returns where the bucket itself was mounted.
	EndMountsUnder func(ctx context.Context, bucket util.FullPath) (*remote_pb.RemoteStorageLocation, error)
	// PeerContext supplies fresh per-call authentication for filer-owned RPCs.
	// Set it before bootstrap or peer aggregation starts.
	PeerContext func(context.Context) context.Context
	// PeerPingContext authenticates a Ping when a peer refuses PeerContext, as it
	// does when the clock of this host is far off; nil: nothing does.
	PeerPingContext func(context.Context) context.Context
	// PeerProofKeys returns the keys of which a peer has to have one before its
	// metadata is taken (ReadPeerConfiguration); none: any peer will do.
	PeerProofKeys func() []security.SigningKey
	// PeerSubscriptionContext authenticates peer metadata subscriptions; when
	// nil, PeerContext is used.
	PeerSubscriptionContext func(context.Context) context.Context
	dialOptions             *DialOptions
	DirBucketsPath          string
	Cipher                  bool
	LocalMetaLogBuffer      *log_buffer.LogBuffer
	metaLogCollection       string
	metaLogReplication      string
	// Where system metadata-log chunks are assigned, keeping the internal log
	// out of the default collection; empty follows the filer's collection.
	// Set via viper: filer.options.metaLog.collection / .replication.
	metaLogTargetCollection       string
	metaLogTargetReplication      string
	metaLogVolumeGrowthCount      uint32
	metaLogOwnAssignPausedUntil   atomic.Int64
	DefaultDiskType               string
	MetaAggregator                *MetaAggregator
	Signature                     int32
	FilerConf                     *FilerConf
	filerConfMu                   sync.Mutex // for the next one, and to publish filer.conf; not held while it is read
	filerConfUpdates              int64      // counts what makes a filer.conf read before it outdated
	placementOverlay              PlacementOverlay
	RemoteStorage                 *FilerRemoteStorage
	BuildGuardedRemoteClient      RemoteStorageClientBuilder
	AllowUntrustedRemoteEndpoints bool
	DisableRemoteLazyFetch        bool // nothing is imported from a remote on access: no stat on a lookup that misses, no lazy listing
	SkipEmptyMembershipConfirm    bool // the leader's first empty peer list is final: this filer is the only member its cluster can have yet
	webhooks                      managedWebhooks
	lazyFetchGroup                singleflight.Group
	lazyListGroup                 singleflight.Group
	Dlm                           *lock_manager.DistributedLockManager
	MaxFilenameLength             uint32
	deletionQuit                  chan struct{}
	DeletionRetryQueue            *DeletionRetryQueue
	EmptyFolderCleaner            *empty_folder_cleanup.EmptyFolderCleaner
	EmptyFolderCleanupDelay       time.Duration
	manifestRetryOnce             sync.Once
	manifestRetryQueue            *DeletionRetryQueue
	persistedLogCache             *persistedLogCache
	metaLogInflight               metaLogInflight
	metaLogClock                  keptMetaLogClock
	restoredMetaLog               restoredMetaLog
	remoteTombstones              *remoteDeletionTombstones
	replayedDeletes               replayedDeletes
	// EntryLockTable serializes mutations per entry path. The filer server
	// holds it across local read-modify-write mutations and the meta
	// aggregator across a replayed peer change's check-and-apply, so the two
	// cannot interleave on the same path.
	EntryLockTable *util.LockTable[util.FullPath]

	storeShared func() bool // see SetStoreShared
	// directoryCreateLock covers a directory row's re-check and insert, so a
	// missing parent filled in by a nested create cannot replace a directory
	// created at the same time.
	directoryCreateLock *util.LockTable[util.FullPath]
	// remoteTombstonesDone, when non-nil, is closed once the startup tombstone
	// rebuild finishes; lazy remote reads wait on it so a pending delete
	// cannot resurrect in the gap.
	remoteTombstonesDone atomic.Pointer[chan struct{}]

	// Durable deletion ledger (see filer_deletion_persist.go). The set of
	// fileIds that still need deleting but are not yet confirmed gone, mirrored
	// to the store so a restart does not leak chunks. Guarded by
	// deletionLedgerLock; nil-safe for Filer literals in tests.
	// pendingDeletions maps each id to its enqueue epoch so an expiry-forget
	// cannot erase a re-queued id. fsyncDeletions marks pending ids whose
	// volume deletes must be durable.
	deletionLedgerLock  sync.Mutex
	pendingDeletions    map[string]uint64
	fsyncDeletions      map[string]struct{}
	deletionSeq         uint64
	deletionLedgerDirty bool
	deletionLedgerParts int
	deletionLedgerGen   int
	// deletionLedgerStale holds orphan part keys from abandoned multipart
	// writes, retried on the next snapshot.
	deletionLedgerStale []string
	// deletionSnapshotLock serializes ledger writes in copy order so an
	// in-flight timer snapshot cannot overwrite a newer shutdown snapshot.
	deletionSnapshotLock sync.Mutex
	// deletionLedgerBlocked is set when the startup ledger read fails: the
	// persisted set is then unknown, so snapshots retry the read instead of
	// overwriting the unread ledger with a partial set.
	deletionLedgerBlocked atomic.Bool
	deletionLedgerFlush   chan struct{}
	// flushCtx is the context metadata-log flushes append under. It stays
	// live for the process lifetime and is cancelled once during Shutdown,
	// bounding every retry - in-flight and queued alike - to one deadline.
	// Nil for Filer literals built without NewFiler.
	flushCtx    context.Context
	flushCancel context.CancelFunc
	// assignPool hands out the file ids of uploads, drawn from the master in
	// batches. Nil until InitAssignPool.
	assignPool *assignPool
	// sharedCollections has true for the collections known to have a mark in
	// SharedCollectionsDir.
	sharedCollections sync.Map
	// startedTsNs is when this process started. UniqueFilerId is new on every
	// start, so log files named before it may be an earlier run's.
	startedTsNs int64
}

func NewFiler(masters pb.ServerDiscovery, dialOptions *DialOptions, filerHost pb.ServerAddress, filerGroup string, collection string, replication string, dataCenter string, maxFilenameLength uint32, notifyFn func()) *Filer {
	f := &Filer{
		MasterClient:        wdclient.NewMasterClient(dialOptions.master(), filerGroup, cluster.FilerType, filerHost, dataCenter, "", masters),
		FileIdDeletionQueue: util.NewUnboundedQueue(),
		GrpcDialOption:      dialOptions.filer(),
		dialOptions:         dialOptions,
		FilerConf:           NewFilerConf(),
		RemoteStorage:       NewFilerRemoteStorage(),
		UniqueFilerId:       util.RandomInt32(),
		startedTsNs:         time.Now().UnixNano(),
		Dlm:                 lock_manager.NewDistributedLockManager(filerHost),
		MaxFilenameLength:   maxFilenameLength,
		deletionQuit:        make(chan struct{}),
		deletionLedgerFlush: make(chan struct{}, 1),
		DeletionRetryQueue:  NewDeletionRetryQueue(),
		persistedLogCache:   newPersistedLogCache(persistedLogCacheMaxBytes),
		remoteTombstones:    newRemoteDeletionTombstones(),
		EntryLockTable:      util.NewLockTable[util.FullPath](),
		directoryCreateLock: util.NewLockTable[util.FullPath](),
	}
	f.flushCtx, f.flushCancel = context.WithCancel(context.Background())
	if f.UniqueFilerId < 0 {
		f.UniqueFilerId = -f.UniqueFilerId
	}

	// ReadFromDiskFn is intentionally nil here.  SubscribeLocalMetadata already
	// manages disk reads explicitly with shouldReadFromDisk / lastCheckedFlushTsNs
	// tracking.  Setting ReadFromDiskFn would cause LoopProcessLogData to issue a
	// redundant ReadPersistedLogBuffer call (ListDirectoryEntries + readahead
	// goroutine) on every 250ms health-check tick when a subscriber encounters
	// ResumeFromDiskError, adding significant CPU and GC pressure even when idle.
	f.LocalMetaLogBuffer = log_buffer.NewLogBuffer("local", LogFlushInterval, f.logFlushFunc, nil, notifyFn)
	f.metaLogCollection = collection
	f.metaLogReplication = replication

	v := util.GetViper()
	v.SetDefault("filer.options.metaLog.collection", DefaultMetaLogCollection)
	v.SetDefault("filer.options.metaLog.replication", "")
	v.SetDefault("filer.options.metaLog.volumeGrowthCount", 2)
	f.metaLogTargetCollection = groupCollection(filerGroup, v.GetString("filer.options.metaLog.collection"))
	f.metaLogTargetReplication = v.GetString("filer.options.metaLog.replication")
	f.metaLogVolumeGrowthCount = v.GetUint32("filer.options.metaLog.volumeGrowthCount")
	if f.metaLogTargetCollection != "" {
		glog.V(0).Infof("system metadata logs will be stored in collection %q", f.metaLogTargetCollection)
	}

	if newPlacementOverlay != nil {
		f.placementOverlay = newPlacementOverlay(f)
	}

	go f.loopProcessingDeletion()

	return f
}

func (o *DialOptions) filer() grpc.DialOption {
	if o == nil {
		return nil
	}
	return o.Filer
}

func (o *DialOptions) master() grpc.DialOption {
	if o == nil {
		return nil
	}
	if o.Master != nil {
		return o.Master
	}
	return o.Filer
}

func (o *DialOptions) volume() grpc.DialOption {
	if o == nil {
		return nil
	}
	if o.Volume != nil {
		return o.Volume
	}
	return o.Filer
}

func (f *Filer) masterGrpcDialOption() grpc.DialOption {
	if f.dialOptions != nil && f.dialOptions.Master != nil {
		return f.dialOptions.Master
	}
	return f.GrpcDialOption
}

func (f *Filer) volumeGrpcDialOption() grpc.DialOption {
	if f.dialOptions != nil && f.dialOptions.Volume != nil {
		return f.dialOptions.Volume
	}
	return f.GrpcDialOption
}

func (f *Filer) buildRemoteStorageClient(ctx context.Context, remoteConf *remote_pb.RemoteConf) (remote_storage.RemoteStorageClient, error) {
	if f.BuildGuardedRemoteClient != nil {
		return f.BuildGuardedRemoteClient(ctx, remoteConf, f.AllowUntrustedRemoteEndpoints)
	}
	return remote_storage.GetRemoteStorage(remoteConf)
}

// CheckPeerDigests compares the digests of the cluster's other filers with
// this filer's, on every start and before the fresh-store bootstrap. Checking
// only at bootstrap is not enough: the store signature is written when the
// store opens, so a fresh filer refused at bootstrap would restart as an
// initialized store, skip the bootstrap and serve without its peers' files.
// A peer that cannot be reached, does not answer within peerDigestReadTimeout
// or is not followed (ErrPeerUnproven) is skipped; checkPeerDigest decides the rest.
func (f *Filer) CheckPeerDigests(ctx context.Context, self pb.ServerAddress, nodes []*master_pb.ClusterNodeUpdate) error {
	for _, node := range nodes {
		peer := pb.ServerAddress(node.Address)
		if peer.Equals(self) {
			continue
		}
		signature, digest, err := f.readPeerDigest(ctx, peer)
		if err != nil {
			glog.Warningf("check digest of peer filer %s: %v", peer, err)
			continue
		}
		if err := checkPeerDigest(peer, digest, signature == f.Signature); err != nil {
			return err
		}
	}
	return nil
}

// peerDigestReadTimeout bounds each peer's configuration read at startup, so a
// peer that accepts the connection but never answers is skipped rather than
// holding the filer's startup. A variable so tests can shorten it.
var peerDigestReadTimeout = 10 * time.Second

// readPeerDigest reads a peer filer's store signature and digest within
// peerDigestReadTimeout.
func (f *Filer) readPeerDigest(ctx context.Context, peer pb.ServerAddress) (signature int32, digest string, err error) {
	ctx, cancel := context.WithTimeout(ctx, peerDigestReadTimeout)
	defer cancel()
	err = pb.WithFilerClient(false, f.UniqueFilerId, peer, f.GrpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
		resp, err := f.ReadPeerConfiguration(ctx, client, peer)
		if err != nil {
			return err
		}
		signature, digest = resp.Signature, resp.Digest
		return nil
	})
	return
}

// BootstrapNewStore is MaybeBootstrapFromOnePeer for a filer that starts, if its
// store is new: isFresh, or refused all peers (ErrPeerUnproven) when it started
// before, as the store has its id since then. That start stays pending while there
// is no other filer: one that restarts for its upgrade is not listed for a while.
func (f *Filer) BootstrapNewStore(ctx context.Context, isFresh bool, self pb.ServerAddress, existingNodes []*master_pb.ClusterNodeUpdate, snapshotTime time.Time) (isNew bool, err error) {
	pending, err := f.IsStoreCopyPending(ctx)
	if err != nil {
		return isFresh, err
	}
	if !isFresh && !pending {
		return false, nil
	}
	if pending {
		existingNodes = slices.DeleteFunc(slices.Clone(existingNodes), func(node *master_pb.ClusterNodeUpdate) bool {
			return pb.ServerAddress(node.Address).Equals(self)
		})
		if len(existingNodes) == 0 {
			return true, nil
		}
	}
	err = f.MaybeBootstrapFromOnePeer(ctx, self, existingNodes, snapshotTime)
	if errors.Is(err, ErrPeerUnproven) {
		if markErr := f.Store.KvPut(context.WithoutCancel(ctx), []byte(FilerStoreCopyPending), []byte{1}); markErr != nil {
			err = fmt.Errorf("%w; set %s: %w", err, FilerStoreCopyPending, markErr)
		}
	} else if err == nil && pending {
		err = f.EndStoreCopyPending(ctx)
	}
	return true, err
}

// IsStoreCopyPending reports whether the store still lacks what the other filers
// have, as this filer refused them (FilerStoreCopyPending).
func (f *Filer) IsStoreCopyPending(ctx context.Context) (bool, error) {
	_, err := f.Store.KvGet(ctx, []byte(FilerStoreCopyPending))
	if errors.Is(err, ErrKvNotFound) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read %s: %w", FilerStoreCopyPending, err)
	}
	return true, nil
}

func (f *Filer) EndStoreCopyPending(ctx context.Context) error {
	if err := f.Store.KvDelete(ctx, []byte(FilerStoreCopyPending)); err != nil {
		return fmt.Errorf("delete %s: %w", FilerStoreCopyPending, err)
	}
	return nil
}

func (f *Filer) MaybeBootstrapFromOnePeer(ctx context.Context, self pb.ServerAddress, existingNodes []*master_pb.ClusterNodeUpdate, snapshotTime time.Time) error {
	if len(existingNodes) == 0 {
		return nil
	}
	var refused error
	sort.Slice(existingNodes, func(i, j int) bool {
		return existingNodes[i].CreatedAtNs < existingNodes[j].CreatedAtNs
	})
	for _, node := range existingNodes {
		if pb.ServerAddress(node.Address).Equals(self) {
			if refused != nil {
				continue // an older peer may have what this filer has not
			}
			return nil
		}
		err := f.bootstrapFromPeer(ctx, pb.ServerAddress(node.Address), snapshotTime)
		if err == nil {
			return nil
		}
		if !errors.Is(err, ErrPeerUnproven) {
			return errors.Join(refused, err)
		}
		glog.Warningf("not bootstrapping: %v", err)
		refused = err
	}
	return refused
}

func (f *Filer) bootstrapFromPeer(ctx context.Context, peer pb.ServerAddress, snapshotTime time.Time) error {
	glog.V(0).Infof("bootstrap from %v clientId:%d", peer, f.UniqueFilerId)

	return pb.WithFilerClient(false, f.UniqueFilerId, peer, f.GrpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
		resp, err := f.ReadPeerConfiguration(ctx, client, peer)
		if err != nil {
			return fmt.Errorf("read configuration of %s: %w", peer, err)
		}
		if err := checkPeerDigest(peer, resp.Digest, false); err != nil {
			return err
		}
		return filer_pb.StreamBfs(f.peerCallContext(ctx), client, "/", snapshotTime.UnixNano(), func(parentPath util.FullPath, pbEntry *filer_pb.Entry, entryTsNs int64) error {
			if !pbEntry.IsCleanlyPlaced(string(parentPath)) {
				return nil
			}
			entry := FromPbEntry(string(parentPath), pbEntry)
			peerTsNs := entryTsNs
			if peerTsNs == 0 {
				peerTsNs = entry.Attr.Mtime.UnixNano()
			}
			return f.applyTraversedEntry(ctx, peer, entry, peerTsNs)
		})
	})
}

func (f *Filer) AggregateFromPeers(self pb.ServerAddress, existingNodes []*master_pb.ClusterNodeUpdate, startFrom time.Time) {

	var snapshot []pb.ServerAddress
	for _, node := range existingNodes {
		address := pb.ServerAddress(node.Address)
		snapshot = append(snapshot, address)
	}
	f.Dlm.LockRing.SetSnapshot(snapshot, 0)
	glog.V(0).Infof("%s aggregate from peers %+v", self, snapshot)

	// Initialize the empty folder cleaner using the same LockRing as Dlm for consistent hashing
	f.EmptyFolderCleaner = empty_folder_cleanup.NewEmptyFolderCleaner(f, f.Dlm.LockRing, self, f.DirBucketsPath, f.EmptyFolderCleanupDelay)

	f.MetaAggregator = NewMetaAggregator(f, self, f.GrpcDialOption)
	// The ring starts empty while peer history sits on disk: mark the pre-startFrom
	// range evicted so a cursor there reads disk, not the ring's earliest entry.
	f.MetaAggregator.MetaLogBuffer.MarkEvictedThrough(startFrom.UnixNano())
	f.keepMetaLogClock(LogFlushInterval)
	go f.loopKeepMetaLogClock()
	f.MasterClient.SetOnPeerUpdateFn(func(update *master_pb.ClusterNodeUpdate, _ time.Time) {
		if update.NodeType != cluster.FilerType {
			return
		}
		// Lock ring is now managed by the master via LockRingUpdate,
		// so we no longer call AddServer/RemoveServer here.
		f.MetaAggregator.OnPeerUpdate(update, f.Now())
	})
	f.MasterClient.SetOnLockRingUpdateFn(func(update *master_pb.LockRingUpdate) {
		var servers []pb.ServerAddress
		for _, s := range update.Servers {
			servers = append(servers, pb.ServerAddress(s))
		}
		glog.V(0).Infof("LockRing: applying master ring update v%d: %v", update.Version, servers)
		f.Dlm.LockRing.SetSnapshot(servers, update.Version)
	})
	f.MasterClient.SetOnMasterChangeFn(func(previous, current pb.ServerAddress) {
		glog.V(0).Infof("LockRing: master changed %s -> %s, resetting ring", previous, current)
		f.Dlm.LockRing.Reset()
	})

	// Subscribe to the local filer first: its events reach the aggregated
	// buffer only through this subscription, and the peer watermarks must
	// account for it before any remote peer - a remotes-only watermark set
	// would claim completeness without self. existingNodes can omit self
	// (master registration races this bootstrap); duplicate adds are no-ops.
	f.MetaAggregator.OnPeerUpdate(&master_pb.ClusterNodeUpdate{
		NodeType: cluster.FilerType,
		Address:  string(self),
		IsAdd:    true,
	}, startFrom)
	for _, peerUpdate := range existingNodes {
		f.MetaAggregator.OnPeerUpdate(peerUpdate, startFrom)
	}

}

// peerLookupTimeout bounds each master query so one unresponsive master
// cannot stall the peer scan.
const peerLookupTimeout = 10 * time.Second

// leaderSettleTimeout bounds how long an empty peer list from the leader is
// re-polled: a freshly elected leader may not yet have the filers' reconnects,
// so an immediate empty answer can just mean membership has not migrated yet.
// It must stay below the health window a fresh filer gets to start serving
// (weed mini allows 6s) — a filerless cluster pays the whole window per start,
// unless the filer is the only member its cluster can have yet.
const leaderSettleTimeout = 3 * time.Second
const leaderSettleInterval = time.Second

// ListExistingPeerUpdates returns the peer list to bootstrap from. The
// leader's list is authoritative: after a leader change an old master keeps
// its registrations until its streams end, so the longest answer is not
// necessarily the current one. A non-empty answer from the leader wins; a
// leader that is unreachable or reports an empty list falls back to the
// fullest answer from the other masters. It returns an error when
// no master answers, so a failed lookup is not mistaken for an empty cluster.
func (f *Filer) ListExistingPeerUpdates(ctx context.Context) (existingNodes []*master_pb.ClusterNodeUpdate, err error) {
	masters := f.MasterClient.ListMasters()
	var queryErrs []error

	var leader pb.ServerAddress
	for _, master := range masters {
		if ctx.Err() != nil {
			break
		}
		lookupCtx, cancel := context.WithTimeout(ctx, peerLookupTimeout)
		l, lookErr := cluster.LookupClusterLeader(lookupCtx, master, f.masterGrpcDialOption())
		cancel()
		if lookErr != nil {
			queryErrs = append(queryErrs, lookErr)
			continue
		}
		if l != "" {
			leader = l
			break
		}
	}
	if leader != "" {
		settleDeadline := time.Now()
		if !f.SkipEmptyMembershipConfirm {
			settleDeadline = settleDeadline.Add(leaderSettleTimeout)
		}
		for {
			lookupCtx, cancel := context.WithTimeout(ctx, peerLookupTimeout)
			nodes, listErr := cluster.ListExistingPeerUpdates(lookupCtx, leader, f.masterGrpcDialOption(), f.MasterClient.FilerGroup, cluster.FilerType)
			cancel()
			if listErr != nil {
				queryErrs = append(queryErrs, fmt.Errorf("list peers from leader %s: %w", leader, listErr))
				break
			}
			if len(nodes) > 0 {
				return nodes, nil
			}
			if ctx.Err() != nil || !time.Now().Before(settleDeadline) {
				break
			}
			select {
			case <-ctx.Done():
			case <-time.After(leaderSettleInterval):
			}
		}
	}

	answered := false
	for _, master := range masters {
		if ctx.Err() != nil {
			break
		}
		lookupCtx, cancel := context.WithTimeout(ctx, peerLookupTimeout)
		nodes, listErr := cluster.ListExistingPeerUpdates(lookupCtx, master, f.masterGrpcDialOption(), f.MasterClient.FilerGroup, cluster.FilerType)
		cancel()
		if listErr != nil {
			queryErrs = append(queryErrs, listErr)
			continue
		}
		answered = true
		if len(nodes) > len(existingNodes) {
			existingNodes = nodes
		}
	}
	if !answered {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if err = errors.Join(queryErrs...); err == nil {
			err = fmt.Errorf("no masters configured")
		}
		return nil, fmt.Errorf("list existing peers: %w", err)
	}
	return existingNodes, nil
}

func (f *Filer) SetStore(store FilerStore) (isFresh bool) {
	wrapper := NewFilerStoreWrapper(store)
	// this store holds every name of a hard-linked file: it counts them
	wrapper.countsLinks = true
	f.Store = wrapper

	isFresh = f.setOrLoadFilerStoreSignature(store)

	// Recover deletions that were pending when a previous process died, and keep
	// the durable ledger snapshotted while running (see filer_deletion_persist.go).
	// A failed ledger read leaves writes blocked until a snapshot retries and
	// the read succeeds, so the unread ledger is never overwritten.
	f.reloadDeletionLedger()
	f.startDeletionLedgerSnapshotter()

	return isFresh
}

// localStores keep their data in this filer's own files, so that no other filer
// can start on the same one.
var localStores = []string{"leveldb", "leveldb2", "leveldb3", "rocksdb", "sqlite"}

// storeSignatureSettleTime is how long a filer that starts on an empty store
// waits before it reads the store's id again. Every id is written by a filer that
// looked for one before the first was there, so by then the last one is.
const storeSignatureSettleTime = time.Second

// settleFilerStoreSignature makes filers that start together on one empty store
// use one id. Those that find none each write their own, and only the last one
// stays. A filer that went on with another would take its peers for filers with
// a store of their own, and replay their changes into the store it shares with
// them. A store with entries got its id before them, and is not waited for, unless
// this filer just set the id or the group of it.
func (f *Filer) settleFilerStoreSignature(store FilerStore, justSet bool) {
	if slices.Contains(localStores, store.GetName()) {
		return
	}
	if !justSet {
		inUse := false
		_, err := f.Store.ListDirectoryEntries(context.Background(), "/", "", false, 1, func(*Entry) (bool, error) {
			inUse = true
			return false, nil
		})
		if err == nil && inUse {
			return
		}
	}
	time.Sleep(storeSignatureSettleTime)
	f.setOrLoadFilerStoreSignature(store)
}

func (f *Filer) setOrLoadFilerStoreSignature(store FilerStore) (isFresh bool) {
	storeIdBytes, err := store.KvGet(context.Background(), []byte(FilerStoreId))
	if err == ErrKvNotFound || err == nil && len(storeIdBytes) == 0 {
		f.Signature = util.RandomInt32()
		storeIdBytes = make([]byte, 4)
		util.Uint32toBytes(storeIdBytes, uint32(f.Signature))
		if err = store.KvPut(context.Background(), []byte(FilerStoreId), storeIdBytes); err != nil {
			glog.Fatalf("set %s=%d : %v", FilerStoreId, f.Signature, err)
		}
		glog.V(0).Infof("create %s to %d", FilerStoreId, f.Signature)
		return true
	} else if err == nil && len(storeIdBytes) == 4 {
		f.Signature = int32(util.BytesToUint32(storeIdBytes))
		glog.V(0).Infof("existing %s = %d", FilerStoreId, f.Signature)
	} else {
		glog.Fatalf("read %v=%v : %v", FilerStoreId, string(storeIdBytes), err)
	}
	return false
}

func (f *Filer) GetStore() (store FilerStore) {
	return f.Store
}

func (fs *Filer) GetMaster(ctx context.Context) pb.ServerAddress {
	return fs.MasterClient.GetMaster(ctx)
}

// storeTransactionKey marks a context inside BeginTransaction, whatever key
// the store keeps its own transaction under.
type storeTransactionKey struct{}

func (f *Filer) BeginTransaction(ctx context.Context) (context.Context, error) {
	txCtx, err := f.Store.BeginTransaction(ctx)
	if err != nil {
		return txCtx, err
	}
	return context.WithValue(txCtx, storeTransactionKey{}, true), nil
}

// TransactionCovers reports whether ctx is inside a store transaction that
// covers the writes to the entries at paths: the default store isolates its
// transactions and holds those entries. Such writes show to no other reader
// before the commit, and a refused commit leaves none of them behind.
func (f *Filer) TransactionCovers(ctx context.Context, paths ...util.FullPath) bool {
	if ctx.Value(storeTransactionKey{}) == nil {
		return false
	}
	fsw, ok := f.Store.(*FilerStoreWrapper)
	return ok && fsw.transactionCovers(paths...)
}

// prefetchTimeout bounds PrefetchEntries. The lookups after it have the store's own, longer
// limits, and a caller that holds locks should not wait for a store that is down twice.
const prefetchTimeout = time.Second

// PrefetchEntries reads the entries at paths for the lookups that the transaction of ctx
// makes next, with one request instead of one for each. A store that cannot do that is
// left alone, and after a failure the lookups ask for themselves.
func (f *Filer) PrefetchEntries(ctx context.Context, paths ...util.FullPath) {
	fsw, ok := f.Store.(*FilerStoreWrapper)
	if !ok || ctx.Value(storeTransactionKey{}) == nil {
		return
	}
	prefetching, ok := fsw.defaultStore.(PrefetchingStore)
	if !ok {
		return
	}
	paths = slices.DeleteFunc(paths, func(p util.FullPath) bool {
		return p == "/" || fsw.getActualStore(p) != fsw.defaultStore
	})
	if len(paths) < 2 {
		return
	}
	prefetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), prefetchTimeout)
	defer cancel()
	if err := prefetching.PrefetchEntries(prefetchCtx, paths); err != nil {
		glog.V(1).InfofCtx(ctx, "read %v ahead: %v", paths, err)
	}
}

// HasTransaction reports whether the store began a transaction for ctx, which is
// from BeginTransaction. A store without transactions keeps what is written under
// ctx, also when that is rolled back.
func (f *Filer) HasTransaction(ctx context.Context) bool {
	transaction, _ := ctx.Value(transactionBegunKey{}).(*begunTransaction)
	return transaction != nil
}

// RefusesConflictingCommits reports whether a store transaction begun under ctx
// that reads the entry at path and writes it is refused when another writer
// commits that entry meanwhile: the default store holds the entry and says
// that its commits are, or that they are on request and ctx asks for it
// (WithConflictsRefused).
func (f *Filer) RefusesConflictingCommits(ctx context.Context, path util.FullPath) bool {
	fsw, ok := f.Store.(*FilerStoreWrapper)
	return ok && fsw.refusesConflictingCommits(ctx, path)
}

// DefaultStoreHolds reports whether the entry at path, and everything under
// it, is kept in the default store, the one whose signature peers compare.
func (f *Filer) DefaultStoreHolds(path util.FullPath) bool {
	fsw, ok := f.Store.(*FilerStoreWrapper)
	return !ok || fsw.defaultStoreHoldsTree(path)
}

// CountLinkName counts entry's name once more among its file's names, where
// a rename could not delete it after storing the moved name.
func (f *Filer) CountLinkName(ctx context.Context, entry *Entry) error {
	fsw, ok := f.Store.(*FilerStoreWrapper)
	if !ok {
		return nil
	}
	return fsw.CountLinkName(ctx, entry)
}

// CanAddLink reports whether a name at path would share the record of the file
// hardLinkId names, and not start another one for a file in another bucket.
// isFirst tells that no other name is known to the caller.
func (f *Filer) CanAddLink(ctx context.Context, path util.FullPath, hardLinkId HardLinkId, isFirst bool) (bool, error) {
	fsw, ok := f.Store.(*FilerStoreWrapper)
	if !ok {
		return true, nil
	}
	if scoped, ok := fsw.defaultStore.(BucketLinkStore); !ok || !scoped.KeepsLinksInBucket() {
		return true, nil
	}
	_, err := fsw.KvGet(WithKvPath(ctx, path), hardLinkId)
	if !errors.Is(err, ErrKvNotFound) {
		return err == nil, err
	}
	if owner, _ := f.BucketOwner(path); owner != "" { // the file may be with another filer
		return isFirst, nil
	}
	if _, err = fsw.KvGet(ctx, hardLinkId); errors.Is(err, ErrKvNotFound) {
		return true, nil
	}
	return false, err
}

// LinkBucket returns the bucket that has the record of a hard link, empty when
// the store keeps it in none.
func (f *Filer) LinkBucket(ctx context.Context, hardLinkId HardLinkId) (string, error) {
	if fsw, ok := f.Store.(*FilerStoreWrapper); ok {
		if scoped, ok := fsw.defaultStore.(BucketLinkStore); ok {
			return scoped.LinkBucket(ctx, hardLinkId)
		}
	}
	return "", nil
}

// ListsInNameOrder reports whether the store serving dir lists its children
// in ascending name order.
func (f *Filer) ListsInNameOrder(dir util.FullPath) bool {
	fsw, ok := f.Store.(*FilerStoreWrapper)
	return ok && fsw.listsInNameOrder(dir)
}

// OverwritesAtOnce reports whether an entry inserted at path replaces what is
// stored there at once and whole: the default store says that its inserts do,
// and it holds the entry.
func (f *Filer) OverwritesAtOnce(path util.FullPath) bool {
	fsw, ok := f.Store.(*FilerStoreWrapper)
	return ok && fsw.overwritesAtOnce(path)
}

func (f *Filer) CommitTransaction(ctx context.Context) error {
	return f.Store.CommitTransaction(ctx)
}

func (f *Filer) RollbackTransaction(ctx context.Context) error {
	return f.Store.RollbackTransaction(ctx)
}

type syncWriteKey struct{}

// WithSyncWrite marks the entry writes under ctx durable-on-ack: a store that
// buffers writes by default must flush them before returning.
func WithSyncWrite(ctx context.Context) context.Context {
	return context.WithValue(ctx, syncWriteKey{}, true)
}

// SyncWrite reports whether ctx carries a durability request for entry writes.
func SyncWrite(ctx context.Context) bool {
	return ctx.Value(syncWriteKey{}) != nil
}

// syncWriteContext flags ctx when the storage rule on p asks for fsync, so the
// store write is held to the same durability as the data path.
func (f *Filer) syncWriteContext(ctx context.Context, p util.FullPath) context.Context {
	if f.FilerConf != nil && f.FilerConf.MatchStorageRule(string(p)).GetFsync() {
		return WithSyncWrite(ctx)
	}
	return ctx
}

type nothingAtKey struct{}

// WithNothingAt tells a CreateEntry at p that FindEntryForCreate has found nothing there
// since the caller locked the path. It does not look again then.
func WithNothingAt(ctx context.Context, p util.FullPath) context.Context {
	return context.WithValue(ctx, nothingAtKey{}, p)
}

// foundNothingAt reports whether WithNothingAt says so of p. A store transaction goes by
// what it reads itself.
func foundNothingAt(ctx context.Context, p util.FullPath) bool {
	nothing, ok := ctx.Value(nothingAtKey{}).(util.FullPath)
	return ok && nothing == p && ctx.Value(storeTransactionKey{}) == nil
}

// FindEntryForCreate is FindEntry for a caller that holds the lock of p and may create an
// entry there. nothing is for WithNothingAt: the store has no entry at p, not even an
// expired one, and no remote mount can have one.
func (f *Filer) FindEntryForCreate(ctx context.Context, p util.FullPath) (entry *Entry, nothing bool, err error) {
	entry, fromStore, err := f.findEntry(ctx, p)
	return entry, fromStore && errors.Is(err, filer_pb.ErrNotFound) && !f.IsUnderRemoteMount(p), err
}

// CreateEntry creates or replaces an entry. When existing is non-nil the caller
// has already fetched the current entry at this path under a path lock, and it
// is reused instead of looking the store up again; pass nil to have CreateEntry
// look it up itself, unless WithNothingAt says that there is none.
func (f *Filer) CreateEntry(ctx context.Context, entry *Entry, existing *Entry, o_excl bool, isFromOtherCluster bool, signatures []int32, skipCreateParentDir bool, maxFilenameLength uint32) error {

	if string(entry.FullPath) == "/" {
		return nil
	}

	ctx = f.syncWriteContext(ctx, entry.FullPath)

	if entry.FullPath.IsLongerFileName(maxFilenameLength) {
		return filer_pb.ErrEntryNameTooLong
	}

	if entry.FullPath.HasDotSegment() {
		return fmt.Errorf("invalid path %s", entry.FullPath)
	}

	if entry.IsDirectory() {
		entry.Attr.TtlSec = 0
		if err := f.takeDirectoryOffLink(ctx, entry); err != nil {
			return err
		}
	}

	if entry.Attr.Atime.IsZero() {
		entry.Attr.Atime = entryInitialAtime(entry.Attr)
	}

	unlockDirectory := func() {}
	oldEntry := existing
	// Whether oldEntry is what the store holds at the path, so that the write
	// below can take its word for the hard link the name leaves behind instead
	// of reading the path a second time. An entry a caller fetched is not that:
	// this cannot tell how its lookup read.
	oldFromStore := false
	checkBucket := func(overwrite bool) error { return f.CheckExistingBucket(ctx, entry.FullPath, overwrite) }
	if oldEntry == nil {
		checkBucket = f.lookUpExistingBucket(ctx, entry.FullPath)
		var findErr error
		if foundNothingAt(ctx, entry.FullPath) {
			oldFromStore = true
		} else {
			// A lazy fetch here would persist outside the transaction and wait on
			// the lock it holds for a target it just deleted; a non-exclusive
			// create writes the path either way.
			findCtx := ctx
			if ctx.Value(storeTransactionKey{}) != nil && !o_excl {
				findCtx = context.WithValue(ctx, lazyFetchContextKey{}, true)
			}
			oldEntry, oldFromStore, findErr = f.findEntry(findCtx, entry.FullPath)
			if findErr != nil && !errors.Is(findErr, filer_pb.ErrNotFound) {
				// A create cannot decide whether the path exists when the lookup
				// itself failed; proceeding would upsert over it.
				return fmt.Errorf("find entry %s: %w", entry.FullPath, findErr)
			}
		}
		if oldEntry == nil && entry.IsDirectory() {
			unlockDirectory = f.lockDirectoryCreate(ctx, entry.FullPath)
			defer unlockDirectory()
			if oldEntry, oldFromStore, findErr = f.findEntry(context.WithValue(ctx, lazyFetchContextKey{}, true), entry.FullPath); findErr != nil && !errors.Is(findErr, filer_pb.ErrNotFound) {
				return fmt.Errorf("find entry %s: %w", entry.FullPath, findErr)
			}
		}
	}

	if !o_excl {
		if err := CheckLinkableRefused(ctx, oldEntry, entry.GetChunks()); err != nil {
			return err
		}
	}

	if !isFromOtherCluster {
		if err := CheckLockMark(ctx, oldEntry, entry); err != nil {
			return err
		}
	}

	/*
		if !hasWritePermission(lastDirectoryEntry, entry) {
			glog.V(0).Infof("directory %s: %v, entry: uid=%d gid=%d",
				lastDirectoryEntry.FullPath, lastDirectoryEntry.Attr, entry.Uid, entry.Gid)
			return fmt.Errorf("no write permission in folder %v", lastDirectoryEntry.FullPath)
		}
	*/

	emitted := false
	stamped := false
	// On abort, release the stamp this call made — one the entry already
	// carried is a concurrent mutation's and stays for its own event.
	defer func() {
		if !emitted && stamped && ctx.Value(failedStampKeptKey{}) == nil {
			f.releaseEntryCommitTsNs(entry.CommitTsNs)
		}
	}()

	if err := checkBucket(oldEntry != nil); err != nil {
		return err
	}

	if oldEntry == nil {
		if !skipCreateParentDir {
			if err := f.checkPathForNewParents(ctx, entry.FullPath); err != nil {
				return err
			}
		}
		if ctx.Value(storeTransactionKey{}) == nil {
			if err := f.NoteNewBucket(ctx, entry); err != nil {
				return err
			}
		}
		f.ensureEntryInode(entry)
		f.stampEntryCommitTsNs(entry)
		stamped = true

		if err := f.claimNewBucket(ctx, entry); err != nil {
			return err
		}
		glog.V(4).InfofCtx(ctx, "InsertEntry %s: new entry: %v", entry.FullPath, entry.Name())
		// A lookup that read the store and found the path empty answers what the
		// write otherwise reads it for: the hard link the name leaves behind. An
		// entry that carries a link keeps the write's own read, which runs inside
		// the change of its record: another filer storing the same name between
		// this lookup and the write would otherwise have it counted twice.
		insert := f.Store.InsertEntry
		if oldFromStore && len(entry.HardLinkId) == 0 {
			insert = f.Store.InsertEntryKnownAbsent
		}
		if err := insert(ctx, entry); err != nil {
			glog.ErrorfCtx(ctx, "insert entry %s: %v", entry.FullPath, err)
			return fmt.Errorf("insert entry %s: %w", entry.FullPath, err)
		}
		unlockDirectory()

		// Parents go after the entry: one checked first can be taken by the
		// empty-folder cleaner before the entry lands, and nothing would look again.
		if !skipCreateParentDir {
			dirParts := strings.Split(string(entry.FullPath), "/")
			if err := f.ensureParentDirectoryEntry(ctx, entry, dirParts, len(dirParts)-1, isFromOtherCluster); err != nil {
				// The entry stays: deleting by path would destroy a concurrent create
				// that already succeeded through the update branch, and the update keeps
				// the inode and crtime while mtime only survives the store to the second.
				// It is not announced - the aggregator replicates creates into peer
				// stores, so a failed write would land on all of them rather than on the
				// one filer whose next write into that folder repairs it.
				glog.ErrorfCtx(ctx, "create parent directories of %s: %v", entry.FullPath, err)
				if errors.Is(err, filer_pb.ErrBucketDeleted) && ctx.Value(storeTransactionKey{}) == nil {
					// ErrBucketDeleted tells the caller that nothing was stored.
					return fmt.Errorf("%s was stored while its bucket was deleted", entry.FullPath)
				}
				return err
			}
		}

		if !entry.IsDirectory() {
			stats.FilerObjectSizeBytesHistogram.Observe(float64(entry.Size()))
		}
	} else {
		unlockDirectory()
		if o_excl {
			glog.V(3).InfofCtx(ctx, "EEXIST: entry %s already exists", entry.FullPath)
			return fmt.Errorf("%s: %w", entry.FullPath, filer_pb.ErrEntryAlreadyExists)
		}
		updateCtx, sent := ctx, *entry
		if isPlainFile(oldEntry) && isPlainFile(entry) {
			updateCtx = WithUpdateOnly(ctx)
		}
		// An object landing on a directory (prefix object) replaces the object
		// data only: the directory keeps its own mode, owner and xattrs. Only
		// xattr- keys merge — FUSE stores them on the directory itself — while a
		// marker's other fields (encryption, version, etag) belong to the
		// object it held, not to the directory.
		if oldEntry.IsDirectory() && entry.IsDirectory() {
			if _, marked := entry.Extended[s3_constants.SeaweedFSPrefixObject]; marked {
				// The directory can be an object itself, the marker "dir/".
				if !isFromOtherCluster && oldEntry.ToProtoEntry().IsDirectoryMarker() {
					return fmt.Errorf("%s: %w", entry.FullPath, filer_pb.ErrExistingIsDirectory)
				}
				entry.Attr.Mode = oldEntry.Attr.Mode
				entry.Attr.Uid = oldEntry.Attr.Uid
				entry.Attr.Gid = oldEntry.Attr.Gid
				entry.Attr.UserName = oldEntry.Attr.UserName
				entry.Attr.GroupNames = oldEntry.Attr.GroupNames
				for key, value := range oldEntry.Extended {
					if _, ok := entry.Extended[key]; !ok && strings.HasPrefix(key, "xattr-") {
						entry.Extended[key] = value
					}
				}
			}
		}
		// a replicated entry keeps the TTL its source gave it
		if !isFromOtherCluster {
			entry.countTtlFromWrite(oldEntry)
		}
		glog.V(4).InfofCtx(ctx, "UpdateEntry %s: old entry: %v", entry.FullPath, oldEntry.Name())
		f.stampEntryCommitTsNs(entry)
		stamped = true
		err := f.updateEntry(updateCtx, oldEntry, entry, isFromOtherCluster, oldFromStore)
		gone := IsUpdateOnly(updateCtx) && errors.Is(err, filer_pb.ErrNotFound)
		if err != nil && !gone {
			if errors.Is(err, filer_pb.ErrExistingIsDirectory) || errors.Is(err, filer_pb.ErrExistingIsFile) {
				glog.V(2).InfofCtx(ctx, "update entry %s: %v", entry.FullPath, err)
			} else {
				glog.ErrorfCtx(ctx, "update entry %s: %v", entry.FullPath, err)
			}
			return fmt.Errorf("update entry %s: %w", entry.FullPath, err)
		}
		if gone {
			f.releaseEntryCommitTsNs(entry.CommitTsNs)
			stamped = false
			*entry = sent
			if again, err := f.CreatesAgain(ctx, oldEntry, entry, o_excl); err != nil || !again {
				return err
			}
			return f.CreateEntry(ctx, entry, nil, o_excl, isFromOtherCluster, signatures, skipCreateParentDir, maxFilenameLength)
		}
	}

	f.NotifyUpdateEvent(ctx, oldEntry, entry, true, isFromOtherCluster, signatures)
	emitted = true

	if !replacedChunksKept(ctx) {
		f.DeleteChunksIfNotNew(ctx, oldEntry, entry)
	}

	glog.V(4).InfofCtx(ctx, "CreateEntry %s: created", entry.FullPath)

	return nil
}

func isPlainFile(entry *Entry) bool {
	return !entry.IsDirectory() && len(entry.HardLinkId) == 0 && entry.Remote == nil
}

// CreatesAgain decides about entry, a write over old, if another filer has deleted or
// renamed that since it was looked up. The chunks of old belong to its new name then, or
// whoever deleted it sees to them. What has none of them is created, as if it came
// later. What goes on with some, like an append, is refused. A change of attributes is
// gone with the file: false, nil.
func (f *Filer) CreatesAgain(ctx context.Context, old, entry *Entry, exclusive bool) (bool, error) {
	noteTakenAway(ctx, old)
	if replacedRequired(ctx) {
		return false, fmt.Errorf("%s was deleted or renamed after it was checked: %w", entry.FullPath, filer_pb.ErrPreconditionFailed)
	}
	if exclusive || !isPlainFile(old) || !isPlainFile(entry) {
		return true, nil
	}
	if chunksEqual(old.GetChunks(), entry.GetChunks()) && bytes.Equal(old.Content, entry.Content) && old.Size() == entry.Size() {
		return false, nil
	}
	goesOn, err := sharesChunks(ctx, f.MasterClient.GetLookupFileIdFunction(), old.GetChunks(), entry.GetChunks(), f.MasterClient)
	if goesOn || err != nil {
		return false, fmt.Errorf("%s was deleted or renamed while it was written: %w", entry.FullPath, errors.Join(filer_pb.ErrPreconditionFailed, err))
	}
	return true, nil
}

// ReplaceFileForRename stores a file renamed over an existing file at the
// target's path with one store write, on a store whose insert replaces an
// entry at once and whole (OverwritesAtOnce). Deleting the target first would
// leave the path empty there for anyone reading it until the new entry lands.
// Apart from that it does what CreateEntry does for a new entry: it refuses a
// name the filer would not create, and it creates missing parents after the
// write. The store drops the replaced entry's hard link, if it had one, after
// the write.
//
// The target was a file when the rename looked it up. Another filer may have
// turned it into a directory since, by creating a child under it, and writing
// over that would strand its children; or it may have deleted the target's
// directory. So the target is read again right before the write and a
// directory is refused, as the lookup would have refused it. Such a store has
// no conditional write: this leaves the window that a delete-first rename has
// between its own read of the target and its delete. That last read is returned
// as replaced.
func (f *Filer) ReplaceFileForRename(ctx context.Context, entry *Entry, maxFilenameLength uint32) (replaced *Entry, err error) {
	ctx = f.syncWriteContext(ctx, entry.FullPath)
	if entry.FullPath.IsLongerFileName(maxFilenameLength) {
		return nil, filer_pb.ErrEntryNameTooLong
	}
	if entry.FullPath.HasDotSegment() {
		return nil, fmt.Errorf("invalid path %s", entry.FullPath)
	}
	if err := f.checkPathForNewParents(ctx, entry.FullPath); err != nil {
		return nil, err
	}
	current, currentFromStore, findErr := f.findEntry(context.WithValue(ctx, lazyFetchContextKey{}, true), entry.FullPath)
	if findErr != nil && !errors.Is(findErr, filer_pb.ErrNotFound) {
		return nil, fmt.Errorf("find entry %s: %w", entry.FullPath, findErr)
	}
	if current != nil && current.IsDirectory() {
		return nil, fmt.Errorf("%s: %w", entry.FullPath, filer_pb.ErrExistingIsDirectory)
	}
	if err := CheckLockMark(ctx, current, entry); err != nil {
		return nil, err
	}
	if entry.Attr.Atime.IsZero() {
		entry.Attr.Atime = entryInitialAtime(entry.Attr)
	}
	f.ensureEntryInode(entry)
	// What this lookup found is what the write otherwise reads the path for
	// again: the hard link the replaced name had. An entry that carries a link
	// keeps the write's own read, as in CreateEntry.
	insert := f.Store.InsertEntry
	switch {
	case current == nil && currentFromStore && len(entry.HardLinkId) == 0:
		insert = f.Store.InsertEntryKnownAbsent
	case current != nil:
		insert = func(ctx context.Context, e *Entry) error {
			return f.Store.InsertEntryReplaces(ctx, e, current)
		}
	}
	if err := insert(ctx, entry); err != nil {
		glog.ErrorfCtx(ctx, "replace entry %s: %v", entry.FullPath, err)
		return current, fmt.Errorf("replace entry %s: %w", entry.FullPath, err)
	}
	// as in CreateEntry, parents go after the entry
	dirParts := strings.Split(string(entry.FullPath), "/")
	if err := f.ensureParentDirectoryEntry(ctx, entry, dirParts, len(dirParts)-1, false); err != nil {
		glog.ErrorfCtx(ctx, "create parent directories of %s: %v", entry.FullPath, err)
		return current, err
	}
	stats.FilerObjectSizeBytesHistogram.Observe(float64(entry.Size()))
	return current, nil
}

// lockDirectoryCreate holds the path's directoryCreateLock; the returned
// unlock may be called more than once. A store transaction keeps its
// connection until it commits, and a holder may need that connection, so
// writes inside one do not take the lock.
func (f *Filer) lockDirectoryCreate(ctx context.Context, p util.FullPath) (unlock func()) {
	if f.directoryCreateLock == nil || ctx.Value(storeTransactionKey{}) != nil {
		return func() {}
	}
	lock := f.directoryCreateLock.AcquireLock("createDirectory", p, util.ExclusiveLock)
	return sync.OnceFunc(func() { f.directoryCreateLock.ReleaseLock(p, lock) })
}

// checkPathForNewParents refuses an entry, before it is stored, whose missing
// parents ensureParentDirectoryEntry would not create.
func (f *Filer) checkPathForNewParents(ctx context.Context, p util.FullPath) error {
	if len(p) <= maxPathForNewParents {
		return nil
	}
	dir, _ := p.DirAndName()
	_, err := f.FindEntry(context.WithValue(ctx, lazyFetchContextKey{}, true), util.FullPath(dir))
	if errors.Is(err, filer_pb.ErrNotFound) {
		return filer_pb.ErrEntryNameTooLong
	}
	return err
}

// EnsureParentDirectories creates the directories missing above entry.
func (f *Filer) EnsureParentDirectories(ctx context.Context, entry *Entry, isFromOtherCluster bool) error {
	ctx = f.syncWriteContext(ctx, entry.FullPath)
	dirParts := strings.Split(string(entry.FullPath), "/")
	return f.ensureParentDirectoryEntry(ctx, entry, dirParts, len(dirParts)-1, isFromOtherCluster)
}

func (f *Filer) ensureParentDirectoryEntry(ctx context.Context, entry *Entry, dirParts []string, level int, isFromOtherCluster bool) (err error) {

	if level == 0 {
		return nil
	}

	dirPath := "/" + util.Join(dirParts[:level]...)
	// fmt.Printf("%d dirPath: %+v\n", level, dirPath)

	// check the store directly
	glog.V(4).InfofCtx(ctx, "find uncached directory: %s", dirPath)
	findCtx := ctx
	if ctx.Value(storeTransactionKey{}) != nil {
		// Read the store only, so no remote stat holds the transaction open;
		// the caller ran FetchMissingRemoteParents before it began.
		findCtx = context.WithValue(ctx, lazyFetchContextKey{}, true)
	}
	dirEntry, findErr := f.FindEntry(findCtx, util.FullPath(dirPath))
	if findErr != nil && !errors.Is(findErr, filer_pb.ErrNotFound) {
		return findErr
	}
	if dirEntry == nil && ctx.Value(expiredParentsRefusedKey{}) != nil {
		// An expired parent is hidden from the lookup but still stored.
		if _, rowErr := f.Store.FindEntry(ctx, util.FullPath(dirPath)); rowErr == nil {
			return &ExpiredEntryError{Path: util.FullPath(dirPath)}
		} else if !errors.Is(rowErr, filer_pb.ErrNotFound) {
			return rowErr
		}
	}

	// no such existing directory
	if dirEntry == nil {
		if util.FullPath(dirPath) == f.bucketAbove(entry.FullPath) {
			if err := f.CheckExistingBucket(ctx, entry.FullPath, false); err != nil {
				return err
			}
		}
		if len(entry.FullPath) > maxPathForNewParents {
			return filer_pb.ErrEntryNameTooLong
		}

		// fmt.Printf("dirParts: %v %v %v\n", dirParts[0], dirParts[1], dirParts[2])
		// dirParts[0] == "" and dirParts[1] == "buckets"
		isUnderBuckets := len(dirParts) >= 3 && dirParts[1] == "buckets"
		if isUnderBuckets {
			if !strings.HasPrefix(dirParts[2], ".") {
				if err := s3bucket.VerifyS3BucketName(dirParts[2]); err != nil {
					return fmt.Errorf("invalid bucket name %s: %v", dirParts[2], err)
				}
			}
		}

		// ensure parent directory
		if err = f.ensureParentDirectoryEntry(ctx, entry, dirParts, level-1, isFromOtherCluster); err != nil {
			return err
		}

		// create the directory
		now := time.Now()

		// The directory takes the entry's permission bits, not its type: with
		// a symlink's type bit as well, a mount shows the directory as a
		// regular file.
		dirEntry = &Entry{
			FullPath: util.FullPath(dirPath),
			Attr: Attr{
				Mtime:      now,
				Crtime:     now,
				Mode:       os.ModeDir | entry.Mode&restorableModeBits | 0111,
				Uid:        entry.Uid,
				Gid:        entry.Gid,
				UserName:   entry.UserName,
				GroupNames: entry.GroupNames,
			},
		}
		f.ensureEntryInode(dirEntry)
		if isUnderBuckets && level > 3 {
			// Parent directories under buckets are created automatically; no additional logging.
		}

		glog.V(2).InfofCtx(ctx, "create directory: %s %v", dirPath, dirEntry.Mode)
		unlock := f.lockDirectoryCreate(ctx, dirEntry.FullPath)
		if current, findErr := f.FindEntry(context.WithValue(ctx, lazyFetchContextKey{}, true), dirEntry.FullPath); current != nil || (findErr != nil && !errors.Is(findErr, filer_pb.ErrNotFound)) {
			unlock()
			if current == nil {
				return findErr
			}
			// Created since the lookup above: take it as found.
			return f.ensureParentDirectoryEntry(ctx, entry, dirParts, level, isFromOtherCluster)
		}
		if f.IsBucket(dirEntry) {
			if err := f.claimNewBucket(ctx, dirEntry); err != nil {
				unlock()
				return err
			}
		}
		f.stampEntryCommitTsNs(dirEntry)
		mkdirErr := f.Store.InsertEntry(ctx, dirEntry)
		unlock()
		made := mkdirErr == nil
		if !made {
			fEntry, err := f.FindEntry(findCtx, util.FullPath(dirPath))
			// the row can be this write's own, stored before it failed
			made = fEntry != nil && fEntry.CommitTsNs == dirEntry.CommitTsNs
			if !made {
				f.releaseEntryCommitTsNs(dirEntry.CommitTsNs)
			}
			if err == filer_pb.ErrNotFound || fEntry == nil {
				glog.V(3).InfofCtx(ctx, "mkdir %s: %v", dirPath, mkdirErr)
				return fmt.Errorf("mkdir %s: %w", dirPath, mkdirErr)
			}
		}
		// a directory another writer made is announced by that writer
		if made {
			if !metadataEventsSuppressed(ctx) && !strings.HasPrefix("/"+util.Join(dirParts[:]...), SystemLogDir) {
				f.NotifyUpdateEvent(ctx, nil, dirEntry, false, isFromOtherCluster, nil)
			} else if !recordCreatedParent(ctx, dirEntry) {
				// No event adopts this stamp: a suppressing caller covers only its
				// own entry, unless it collects the parents created on the way.
				f.releaseEntryCommitTsNs(dirEntry.CommitTsNs)
			}
		}
		if !f.TransactionCovers(ctx, dirEntry.FullPath) {
			// Its parent was looked up before this directory was stored, so
			// another filer can have found that one empty and deleted it.
			return f.ensureParentDirectoryEntry(ctx, entry, dirParts, level-1, isFromOtherCluster)
		}

	} else if !dirEntry.IsDirectory() && len(dirEntry.HardLinkId) > 0 {
		// The file's other names have the same chunks, so this one stays a name of it.
		glog.V(1).InfofCtx(ctx, "%s is a hard-linked file and stays one above %s", dirPath, entry.FullPath)
	} else if !dirEntry.IsDirectory() {
		// S3 allows both "foo/bar" (object) and "foo/bar/xyzzy" (another
		// object) to coexist because S3 has a flat key space. Promote the
		// existing file to a directory, preserving its content/chunks so
		// the original object data remains accessible.
		glog.V(2).InfofCtx(ctx, "promoting %s from file to directory for %s", dirPath, entry.FullPath)
		// A promoted symlink keeps no type bit but the directory's: with both,
		// a mount shows the directory as a regular file.
		dirEntry.Attr.Mode = os.ModeDir | dirEntry.Attr.Mode&restorableModeBits | 0111
		dirEntry.Attr.SymlinkTarget = ""
		if f.IsBucket(dirEntry) {
			if err := f.claimNewBucket(ctx, dirEntry); err != nil {
				return err
			}
		}
		// Expiring the entry now deletes the directory row and strands the keys under
		// it, so the prefix object gives up its lazy TTL. The lifecycle worker still
		// expires it, through the delete that leaves the directory behind.
		dirEntry.Attr.TtlSec = 0
		// An empty object leaves no chunks, content or mime behind, so without the
		// mark the promotion would hide it.
		if dirEntry.Extended == nil {
			dirEntry.Extended = make(map[string][]byte)
		}
		dirEntry.Extended[s3_constants.SeaweedFSPrefixObject] = []byte("true")
		f.stampEntryCommitTsNs(dirEntry)
		if updateErr := f.Store.UpdateEntry(ctx, dirEntry); updateErr != nil {
			f.releaseEntryCommitTsNs(dirEntry.CommitTsNs)
			return fmt.Errorf("promote %s to directory: %w", dirPath, updateErr)
		}
		if metadataEventsSuppressed(ctx) {
			if !recordCreatedParent(ctx, dirEntry) {
				f.releaseEntryCommitTsNs(dirEntry.CommitTsNs)
			}
		} else {
			f.NotifyUpdateEvent(ctx, nil, dirEntry, false, isFromOtherCluster, nil)
		}
	}

	return nil
}

// restorableModeBits is everything but the type bits: ModePerm alone would drop
// setgid, setuid and sticky, quietly changing group inheritance and delete semantics.
const restorableModeBits = os.ModePerm | os.ModeSetuid | os.ModeSetgid | os.ModeSticky

// DirectoryAttributes reads what a directory would need to be recreated as it is.
func (f *Filer) DirectoryAttributes(ctx context.Context, dirPath util.FullPath) (attrs empty_folder_cleanup.DirectoryAttributes, err error) {
	entry, err := f.FindEntry(ctx, dirPath)
	if err != nil {
		return attrs, err
	}
	if entry == nil {
		return attrs, filer_pb.ErrNotFound
	}
	// A file has no children either, so it must not pass for an empty folder.
	if !entry.IsDirectory() {
		return attrs, fmt.Errorf("%s is not a directory", dirPath)
	}
	return empty_folder_cleanup.DirectoryAttributes{
		Mode:       entry.Mode & restorableModeBits,
		Uid:        entry.Uid,
		Gid:        entry.Gid,
		UserName:   entry.UserName,
		GroupNames: entry.GroupNames,
	}, nil
}

// EnsureDirectoryEntry recreates dirPath, and any missing ancestor, for entries that
// outlived the directory holding them. dirPath comes back with the attributes it was
// deleted with, so a restore cannot hand back a directory more permissive than the one
// it replaces - including when someone else already put it back with wider ones.
func (f *Filer) EnsureDirectoryEntry(ctx context.Context, dirPath util.FullPath, attrs empty_folder_cleanup.DirectoryAttributes) error {
	ctx = f.syncWriteContext(ctx, dirPath)
	existing, err := f.FindEntry(ctx, dirPath)
	if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return err
	}
	if existing != nil {
		// A writer recreating its own missing parent infers the mode from the entry it
		// is inserting, so it can come back wider. Intersect rather than replace, or a
		// mode holding a bit the saved one lacks would be granted the ones it lacks.
		kept := existing.Mode & attrs.Mode & restorableModeBits
		if existing.Mode&restorableModeBits == kept {
			return nil
		}
		narrowed := existing.ShallowClone()
		narrowed.Mode = existing.Mode&^restorableModeBits | kept
		glog.V(1).InfofCtx(ctx, "restore directory %s: narrowing %v to %v", dirPath, existing.Mode, narrowed.Mode)
		f.stampEntryCommitTsNs(narrowed)
		if err := f.UpdateEntry(ctx, existing, narrowed, false); err != nil {
			f.releaseEntryCommitTsNs(narrowed.CommitTsNs)
			return err
		}
		f.NotifyUpdateEvent(ctx, existing, narrowed, false, false, nil)
		return nil
	}

	holder := &Entry{FullPath: dirPath, Attr: Attr{
		Mode: attrs.Mode, Uid: attrs.Uid, Gid: attrs.Gid,
		UserName: attrs.UserName, GroupNames: attrs.GroupNames,
	}}
	dirParts := strings.Split(string(dirPath), "/")
	if err := f.ensureParentDirectoryEntry(ctx, holder, dirParts, len(dirParts)-1, false); err != nil {
		return err
	}

	now := time.Now()
	dirEntry := &Entry{FullPath: dirPath, Attr: Attr{
		Mtime: now, Crtime: now,
		Mode:     os.ModeDir | attrs.Mode,
		Uid:      attrs.Uid,
		Gid:      attrs.Gid,
		UserName: attrs.UserName, GroupNames: attrs.GroupNames,
	}}
	f.ensureEntryInode(dirEntry)
	f.stampEntryCommitTsNs(dirEntry)
	if err := f.Store.InsertEntry(ctx, dirEntry); err != nil {
		f.releaseEntryCommitTsNs(dirEntry.CommitTsNs)
		return fmt.Errorf("restore directory %s: %v", dirPath, err)
	}
	f.NotifyUpdateEvent(ctx, nil, dirEntry, false, false, nil)

	return nil
}

// UpdateEntry replaces the entry a caller read as oldEntry at entry's path.
func (f *Filer) UpdateEntry(ctx context.Context, oldEntry, entry *Entry, isFromOtherCluster bool) (err error) {
	return f.updateEntry(ctx, oldEntry, entry, isFromOtherCluster, false)
}

// updateEntry writes entry over oldEntry, which is what the store holds at its
// path when oldFromStore: the write can then take the hard link it replaces
// from oldEntry instead of reading the path again. See CreateEntry for the
// lookup that sets it.
func (f *Filer) updateEntry(ctx context.Context, oldEntry, entry *Entry, isFromOtherCluster bool, oldFromStore bool) (err error) {
	if entry.FullPath.HasDotSegment() {
		return fmt.Errorf("invalid path %s", entry.FullPath)
	}
	if !isFromOtherCluster {
		if err := CheckLockMark(ctx, oldEntry, entry); err != nil {
			return err
		}
	}
	ctx = f.syncWriteContext(ctx, entry.FullPath)
	if oldEntry != nil {
		entry.Attr.Crtime = oldEntry.Attr.Crtime
		f.inheritInode(oldEntry, entry)
		// A type conflict is reported through the sentinel, and callers act on it -
		// an S3 write of a key other keys are nested under retries as a prefix object -
		// so it is the caller's outcome that decides whether anything went wrong.
		if oldEntry.IsDirectory() && !entry.IsDirectory() {
			glog.V(2).InfofCtx(ctx, "existing %s is a directory", oldEntry.FullPath)
			return fmt.Errorf("%s: %w", oldEntry.FullPath, filer_pb.ErrExistingIsDirectory)
		}
		if !oldEntry.IsDirectory() && entry.IsDirectory() {
			glog.V(2).InfofCtx(ctx, "existing %s is a file", oldEntry.FullPath)
			return fmt.Errorf("%s: %w", oldEntry.FullPath, filer_pb.ErrExistingIsFile)
		}
		if err := f.takeDirectoryOffLink(ctx, entry); err != nil {
			return err
		}
		// A local write to a remote-backed entry leaves the copy on remote
		// stale until a sync re-uploads it. Content changes that arrive
		// without a fresh sync stamp are unsynced; clear the stamp so nothing
		// mistakes the still-local chunks for a re-fetchable cache copy.
		// Replicated updates carry the writer's authoritative stamp.
		if !isFromOtherCluster && oldEntry.Remote != nil && entry.Remote != nil &&
			oldEntry.Remote.LastLocalSyncTsNs == entry.Remote.LastLocalSyncTsNs &&
			(!chunksEqual(oldEntry.Chunks, entry.Chunks) || !bytes.Equal(oldEntry.Content, entry.Content)) {
			entry.Remote = proto.Clone(entry.Remote).(*filer_pb.RemoteEntry)
			entry.Remote.LastLocalSyncTsNs = 0
		}
		if len(entry.HardLinkId) > 0 && bytes.Equal(entry.HardLinkId, oldEntry.HardLinkId) {
			ctx = WithLinkCountRead(ctx, oldEntry.HardLinkCounter)
		}
	}
	if entry.Attr.Atime.IsZero() {
		entry.Attr.Atime = entryInitialAtime(entry.Attr)
	}
	if ctx.Value(storeTransactionKey{}) == nil { // its commit can be refused: the caller does this after it
		if err := f.DeleteRemovedPrefixObject(ctx, oldEntry, entry, isFromOtherCluster); err != nil {
			return err
		}
		f.NoteRemovedPrefixObject(oldEntry, entry, isFromOtherCluster)
	}
	if oldFromStore {
		return f.Store.UpdateEntryReplaces(ctx, entry, oldEntry)
	}
	return f.Store.UpdateEntry(ctx, entry)
}

func entryInitialAtime(attr Attr) time.Time {
	if !attr.Mtime.IsZero() {
		return attr.Mtime
	}
	return attr.Crtime
}

var (
	Root = &Entry{
		FullPath: "/",
		Attr: Attr{
			Mtime:  time.Now(),
			Crtime: time.Now(),
			Mode:   os.ModeDir | 0755,
			Uid:    OS_UID,
			Gid:    OS_GID,
		},
	}
)

type lookupWritesContextKey struct{}

// ErrLookupNeedsWrite is what a lookup made with WithoutLookupWrites returns
// in place of a write it would make: deleting an expired S3 object, or
// importing an object from a remote mount.
var ErrLookupNeedsWrite = errors.New("lookup needs a write")

// WithoutLookupWrites makes FindEntry report a write it would make instead of
// making it, so a caller can redo the lookup under a lock that covers writes.
func WithoutLookupWrites(ctx context.Context) context.Context {
	return context.WithValue(ctx, lookupWritesContextKey{}, true)
}

// WithoutRemoteFetch makes FindEntry leave a missing entry absent instead of
// looking for it on a remote mount.
func WithoutRemoteFetch(ctx context.Context) context.Context {
	return context.WithValue(ctx, lazyFetchContextKey{}, true)
}

// FindEntry looks up the entry at p, serving a path the store does not hold
// from a remote mount when one covers it.
func (f *Filer) FindEntry(ctx context.Context, p util.FullPath) (entry *Entry, err error) {
	entry, _, err = f.findEntry(ctx, p)
	return
}

// findEntry also reports whether the entry it returns is what the store holds
// at p. A write needs that to know it may skip reading the path itself: an
// entry fetched from remote describes an object the store does not hold, and a
// lookup inside a transaction lets an expired entry live until the commit, so
// neither answer says what is stored there.
func (f *Filer) findEntry(ctx context.Context, p util.FullPath) (entry *Entry, fromStore bool, err error) {

	if string(p) == "/" {
		return Root, false, nil
	}
	entry, err = f.Store.FindEntry(ctx, p)
	fromStore = true
	// A directory is deleted here one row at a time, which would strand whatever is
	// under it, so a TTL an older build left on one is not acted on.
	if entry != nil && entry.TtlSec > 0 && !entry.IsDirectory() {
		if IsReplicaRead(ctx) && listingExpired(entry) {
			// A replica may lag: decide the delete on the primary's entry.
			return f.findEntry(WithPrimaryRead(ctx), p)
		}
		if entry.IsExpireS3Enabled() {
			if entry.GetS3ExpireTime().Before(time.Now()) && !entry.IsS3Versioning() {
				// Its remote delete and event would outlive a refused commit, so a
				// lookup outside a transaction removes it.
				gone := false
				if ctx.Value(storeTransactionKey{}) == nil {
					if ctx.Value(lookupWritesContextKey{}) != nil {
						return nil, false, ErrLookupNeedsWrite
					}
					var delErr error
					if gone, delErr = f.deleteIfS3Expired(ctx, entry); delErr != nil {
						glog.ErrorfCtx(ctx, "FindEntry deleteIfS3Expired %s failed: %v", entry.FullPath, delErr)
					}
				}
				// The row still stands where the transaction keeps it, the delete
				// failed or another filer wrote it again, and a write replacing it
				// owes that entry its hard link.
				return nil, gone, filer_pb.ErrNotFound
			}
		} else if entry.Crtime.Add(time.Duration(entry.TtlSec) * time.Second).Before(time.Now()) {
			_, gone, delErr := f.deleteIfExpired(ctx, entry)
			if delErr != nil {
				return nil, false, fmt.Errorf("delete expired %s: %w", p, delErr)
			}
			return nil, gone, filer_pb.ErrNotFound
		}
	}

	if entry == nil && (err == nil || errors.Is(err, filer_pb.ErrNotFound)) {
		if lazy, lazyErr := f.maybeLazyFetchFromRemote(ctx, p); errors.Is(lazyErr, errLazyImportLost) {
			return nil, false, filer_pb.ErrNotFound
		} else if lazyErr != nil {
			return nil, false, lazyErr // a failed read, not a miss
		} else if lazy != nil {
			return lazy, false, nil
		}
	}

	return entry, fromStore, err
}

// FindEntryWithoutRemoteFetch applies the usual expiry checks but leaves a
// missing filer entry absent, even when its remote object still exists.
func (f *Filer) FindEntryWithoutRemoteFetch(ctx context.Context, p util.FullPath) (*Entry, error) {
	return f.FindEntry(WithoutRemoteFetch(ctx), p)
}

// FindEntryForOverwrite also returns an expired S3 entry retained inside a
// transaction. A replacement must account for its chunks and hard links and
// publish its deletion after commit: once overwritten, no later lookup can
// discover it for expiry cleanup. Ordinary lookups still see it as absent.
// A miss the store itself answered is not read again.
func (f *Filer) FindEntryForOverwrite(ctx context.Context, p util.FullPath) (*Entry, error) {
	entry, fromStore, err := f.findEntry(ctx, p)
	if errors.Is(err, filer_pb.ErrNotFound) && !fromStore && ctx.Value(storeTransactionKey{}) != nil {
		return f.Store.FindEntry(ctx, p)
	}
	return entry, err
}

func (f *Filer) doListDirectoryEntries(ctx context.Context, p util.FullPath, startFileName string, inclusive bool, limit int64, prefix string, eachEntryFunc ListEachEntryFunc) (expiredCount int64, lastFileName string, err error) {
	f.maybeLazyListFromRemote(ctx, p)

	// Collect expired entries during iteration to avoid deadlock with DB connection pool
	var expiredEntries []*Entry
	var hasValidEntries bool

	lastFileName, err = f.Store.ListDirectoryPrefixedEntries(ctx, p, startFileName, inclusive, limit, prefix, func(entry *Entry) (bool, error) {
		select {
		case <-ctx.Done():
			glog.V(1).InfofCtx(ctx, "listing %q canceled: %v", p, ctx.Err())
			return false, fmt.Errorf("context canceled: %w", ctx.Err())
		default:
			if listingExpired(entry) {
				// Collect for deletion after iteration completes to avoid DB deadlock
				expiredEntries = append(expiredEntries, entry)
				expiredCount++
				return true, nil
			}
			// Track that we found at least one valid (non-expired) entry
			hasValidEntries = true
			more, eachErr := eachEntryFunc(entry)
			if !more {
				// Stop refilling the page, but still clean up expiredEntries below.
				expiredCount = 0
			}
			return more, eachErr
		}
	})
	if err != nil {
		return expiredCount, lastFileName, err
	}

	// Delete expired entries after iteration completes to avoid DB connection deadlock
	if len(expiredEntries) > 0 {
		// A replica may lag: each delete is decided on the primary's entry.
		primaryCtx := WithPrimaryRead(ctx)
		for _, entry := range expiredEntries {
			if delErr := f.deleteExpiredEntry(primaryCtx, entry.FullPath); delErr != nil {
				glog.ErrorfCtx(ctx, "doListDirectoryEntries delete expired %s failed: %v", entry.FullPath, delErr)
			}
		}

		// After expiring entries, the directory might be empty.
		// Attempt to clean it up and any empty parent directories.
		// A replica page says nothing about the directory being empty.
		if !hasValidEntries && p != "/" && startFileName == "" && !f.ReadsReplicas(ctx, p+"/") {
			stopAtPath := util.FullPath(f.DirBucketsPath)
			f.DeleteEmptyParentDirectories(primaryCtx, p, stopAtPath)
		}
	}

	return
}

// listingExpired reports whether a listing leaves the entry out and deletes it.
func listingExpired(entry *Entry) bool {
	expiresAt, ok := entry.ExpiresAt()
	return ok && expiresAt.Before(time.Now())
}

// DeleteEmptyParentDirectories recursively checks and deletes parent directories if they become empty.
// It stops at root "/" or at stopAtPath (if provided).
// This is useful for cleaning up directories after deleting files or expired entries.
//
// IMPORTANT: For safety, dirPath must be under stopAtPath (when stopAtPath is provided).
// This prevents accidental deletion of directories outside the intended scope (e.g., outside bucket paths).
//
// Example usage:
//
//	// After deleting /bucket/dir/subdir/file.txt, clean up empty parent directories
//	// but stop at the bucket path
//	parentPath := util.FullPath("/bucket/dir/subdir")
//	filer.DeleteEmptyParentDirectories(ctx, parentPath, util.FullPath("/bucket"))
//
// Example with gRPC client:
//
//	if err := pb_filer_client.WithFilerClient(ctx, func(client filer_pb.SeaweedFilerClient) error {
//	    return filer_pb.Traverse(ctx, filer, parentPath, "", func(entry *filer_pb.Entry) error {
//	        // Process entries...
//	    })
//	}); err == nil {
//	    filer.DeleteEmptyParentDirectories(ctx, parentPath, stopPath)
//	}
func (f *Filer) DeleteEmptyParentDirectories(ctx context.Context, dirPath util.FullPath, stopAtPath util.FullPath) {
	if dirPath == "/" || dirPath == stopAtPath {
		return
	}

	// Safety check: if stopAtPath is provided, dirPath must be under it (root "/" allows everything)
	stopStr := string(stopAtPath)
	if stopAtPath != "" && stopStr != "/" && !strings.HasPrefix(string(dirPath)+"/", stopStr+"/") {
		glog.V(1).InfofCtx(ctx, "DeleteEmptyParentDirectories: %s is not under %s, skipping", dirPath, stopAtPath)
		return
	}

	// Additional safety: prevent deletion of bucket-level directories
	// This protects /buckets/mybucket from being deleted even if empty
	baseDepth := strings.Count(f.DirBucketsPath, "/")
	dirDepth := strings.Count(string(dirPath), "/")
	if dirDepth <= baseDepth+1 {
		glog.V(2).InfofCtx(ctx, "DeleteEmptyParentDirectories: skipping deletion of bucket-level directory %s", dirPath)
		return
	}

	// The caller can hold entry locks itself, so a path in use is left alone.
	unlock, acquired := f.TryLockEntryPath("DeleteEmptyParentDirectories", dirPath)
	if !acquired {
		return
	}
	defer unlock()

	// Check if directory is empty
	isEmpty, err := f.IsDirectoryEmpty(ctx, dirPath)
	if err != nil {
		glog.V(3).InfofCtx(ctx, "DeleteEmptyParentDirectories: error checking %s: %v", dirPath, err)
		return
	}

	if !isEmpty {
		// Directory is not empty, stop checking upward
		glog.V(3).InfofCtx(ctx, "DeleteEmptyParentDirectories: directory %s is not empty, stopping cleanup", dirPath)
		return
	}

	// Directory is empty, try to delete it
	glog.V(2).InfofCtx(ctx, "DeleteEmptyParentDirectories: deleting empty directory %s", dirPath)
	parentDir, _ := dirPath.DirAndName()
	if dirEntry, findErr := f.FindEntry(ctx, dirPath); findErr == nil {
		if !dirEntry.IsDirectory() || dirEntry.IsKeptWhenEmpty() {
			return
		}
		delErr := f.doDeleteEntryMetaAndData(f.emptyFolderDeleteContext(ctx, dirPath), dirEntry, false, false, nil)
		if delErr == nil {
			delErr = f.keepFolderWrittenTo(ctx, dirEntry, false)
		}
		if delErr == nil {
			// Successfully deleted, continue checking upwards
			unlock()
			f.DeleteEmptyParentDirectories(ctx, util.FullPath(parentDir), stopAtPath)
		} else {
			// Failed to delete, stop cleanup
			glog.V(3).InfofCtx(ctx, "DeleteEmptyParentDirectories: failed to delete %s: %v", dirPath, delErr)
		}
	}
}

// IsDirectoryEmpty checks if a directory contains any entries
func (f *Filer) IsDirectoryEmpty(ctx context.Context, dirPath util.FullPath) (bool, error) {
	isEmpty := true
	_, err := f.Store.ListDirectoryPrefixedEntries(ctx, dirPath, "", true, 1, "", func(entry *Entry) (bool, error) {
		isEmpty = false
		return false, nil // Stop after first entry
	})
	return isEmpty, err
}

func (f *Filer) Shutdown() {
	close(f.deletionQuit)
	if f.EmptyFolderCleaner != nil {
		f.EmptyFolderCleaner.Stop()
	}
	// Bound the remaining flush retries: with the cluster already gone each
	// append keeps failing, and an unbounded retry would hold the shutdown
	// drain open indefinitely. One shared deadline covers every in-flight and
	// queued window; the flush loop drops what it cannot write.
	if f.flushCancel != nil {
		time.AfterFunc(shutdownMetadataLogFlushBudget, f.flushCancel)
	}
	f.LocalMetaLogBuffer.ShutdownLogBuffer()
	// The final metadata-log flush still needs the store to append its entry.
	f.LocalMetaLogBuffer.WaitForShutdown()
	// Stop peer subscriptions and let each persist its last applied offset;
	// the replay on the next start otherwise resumes from a stale offset and
	// applies those old events over newer local state.
	if f.MetaAggregator != nil {
		f.MetaAggregator.Shutdown()
		f.keepMetaLogClock(0)
	}
	// Persist the deletion ledger one last time before the store closes, so a
	// clean shutdown leaves the recovery set exactly consistent with reality.
	f.snapshotDeletionLedger()
	f.Store.Shutdown()
}

func (f *Filer) GetEntryAttributes(ctx context.Context, p util.FullPath) (map[string][]byte, error) {
	entry, err := f.FindEntry(ctx, p)
	if err != nil {
		return nil, err
	}
	if entry == nil {
		return nil, nil
	}
	return entry.Extended, nil
}

// IsKeptWhenEmpty reports whether the directory at p stays when it is empty.
func (f *Filer) IsKeptWhenEmpty(ctx context.Context, p util.FullPath) (bool, error) {
	entry, err := f.FindEntry(ctx, p)
	if err != nil {
		if errors.Is(err, filer_pb.ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	if entry == nil {
		return false, nil
	}
	return entry.IsKeptWhenEmpty(), nil
}
