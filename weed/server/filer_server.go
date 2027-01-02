package weed_server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"golang.org/x/sync/singleflight"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/util/grace"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	_ "github.com/seaweedfs/seaweedfs/weed/filer/arangodb"
	_ "github.com/seaweedfs/seaweedfs/weed/filer/cassandra"
	_ "github.com/seaweedfs/seaweedfs/weed/filer/cassandra2"
	_ "github.com/seaweedfs/seaweedfs/weed/filer/elastic/v7"
	_ "github.com/seaweedfs/seaweedfs/weed/filer/etcd"
	_ "github.com/seaweedfs/seaweedfs/weed/filer/foundationdb"
	_ "github.com/seaweedfs/seaweedfs/weed/filer/hbase"
	_ "github.com/seaweedfs/seaweedfs/weed/filer/leveldb"
	_ "github.com/seaweedfs/seaweedfs/weed/filer/leveldb2"
	_ "github.com/seaweedfs/seaweedfs/weed/filer/leveldb3"
	_ "github.com/seaweedfs/seaweedfs/weed/filer/mongodb"
	_ "github.com/seaweedfs/seaweedfs/weed/filer/mysql"
	_ "github.com/seaweedfs/seaweedfs/weed/filer/mysql2"
	"github.com/seaweedfs/seaweedfs/weed/filer/posixlock"
	_ "github.com/seaweedfs/seaweedfs/weed/filer/postgres"
	_ "github.com/seaweedfs/seaweedfs/weed/filer/postgres2"
	_ "github.com/seaweedfs/seaweedfs/weed/filer/postgres_flat"
	_ "github.com/seaweedfs/seaweedfs/weed/filer/redis"
	_ "github.com/seaweedfs/seaweedfs/weed/filer/redis2"
	_ "github.com/seaweedfs/seaweedfs/weed/filer/redis3"
	_ "github.com/seaweedfs/seaweedfs/weed/filer/sqlite"
	_ "github.com/seaweedfs/seaweedfs/weed/filer/tarantool"
	_ "github.com/seaweedfs/seaweedfs/weed/filer/ydb"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/notification"
	_ "github.com/seaweedfs/seaweedfs/weed/notification/aws_sqs"
	_ "github.com/seaweedfs/seaweedfs/weed/notification/gocdk_pub_sub"
	_ "github.com/seaweedfs/seaweedfs/weed/notification/google_pub_sub"
	_ "github.com/seaweedfs/seaweedfs/weed/notification/kafka"
	_ "github.com/seaweedfs/seaweedfs/weed/notification/log"
	_ "github.com/seaweedfs/seaweedfs/weed/notification/webhook"
	"github.com/seaweedfs/seaweedfs/weed/security"
)

type FilerOption struct {
	Masters                   *pb.ServerDiscovery
	FilerGroup                string
	Collection                string
	DefaultReplication        string
	DisableDirListing         bool
	MaxMB                     int
	DirListingLimit           int
	DataCenter                string
	Rack                      string
	DataNode                  string
	DefaultLevelDbDir         string
	DisableHttp               bool
	Host                      pb.ServerAddress
	recursiveDelete           bool
	Cipher                    bool
	SaveToFilerLimit          int64
	ConcurrentUploadLimit     int64
	ConcurrentFileUploadLimit int64
	InflightUploadDataTimeout time.Duration
	ShowUIDirectoryDelete     bool
	DownloadMaxBytesPs        int64
	DiskType                  string
	AllowedOrigins            []string
	ExposeDirectoryData       bool
	TusBasePath               string
	TusMaxSize                int64
	TusSessionExpiry          time.Duration
	S3ConfigFile              string // optional path to static S3 identity config file
	CredentialManager         *credential.CredentialManager
	// AnnounceCh, when set, must be closed before the filer registers on the
	// master; it joins the filer list only once the gRPC port is serving and
	// the metadata replay has caught up with the peers found at startup.
	AnnounceCh chan struct{}
	// SkipEmptyMembershipConfirm announces after the startup peer scan
	// without re-polling to disprove an empty result: the embedded filer of
	// a single-master weed mini is the only member its dev cluster can have
	// yet, so the confirm window is dead time while routed traffic waits on
	// the filer's master listing. A late external filer still joins and
	// replays through the normal path.
	SkipEmptyMembershipConfirm bool
	// ClusterFreshHint, when non-nil, reports that the co-located master
	// minted its TopologyId this boot — its persisted state was empty, so the
	// empty-scan confirm only needs to cover a reconnecting peer's keepalive
	// retries rather than the full settling window. Restarted masters
	// recovering a prior id keep the full window.
	ClusterFreshHint func() bool
	// AllowUntrustedRemoteEndpoints lets a read of a remote-only entry dial a
	// mounted endpoint that resolves to a loopback / private / metadata host.
	AllowUntrustedRemoteEndpoints bool
	// DisableRemoteLazyFetch stops a lookup that misses under a remote mount
	// from asking the remote for the object, and a mount's lazy directory
	// listing (-remoteLazyFetch=false).
	DisableRemoteLazyFetch bool
	// RemoteCacheEvictThreshold is the disk usage fraction at which the filer
	// evicts remote-mounted cached chunks; 0 disables eviction.
	RemoteCacheEvictThreshold float64
	AssignBatch               bool
}

type FilerServer struct {
	inFlightDataSize int64
	inFlightUploads  int64
	// unix nanos when this filer was first seen missing from its own lock ring;
	// <= 0 while it is in the ring, with a new value on every reset
	lockRingUnhealthySince atomic.Int64
	lockRingResets         atomic.Int64

	bucketShards bucketShardTable
	bucketCopies bucketCopies
	isLeaving    atomic.Bool // hands its buckets over and takes none

	claimedBucketNames sync.Map // claimedBucketName of buckets that may not have been made

	dlmHandoffMu      sync.Mutex
	dlmHandoffRetries map[string]bool
	dlmHandoffCtx     context.Context
	dlmHandoffCancel  context.CancelFunc

	inFlightDataLimitCond *sync.Cond

	filer_pb.UnimplementedSeaweedFilerServer
	option               *FilerOption
	filer                *filer.Filer
	filerGuard           *security.Guard
	basicAuth            atomic.Pointer[security.BasicAuth]
	basicAuthFile        string
	volumeGuard          *security.Guard
	grpcDialOption       grpc.DialOption
	grpcDialOptionMaster grpc.DialOption
	grpcDialOptionVolume grpc.DialOption
	grpcDialOptionS3     grpc.DialOption

	grpcScope         *filerGrpcScope
	grpcScopeSettings atomic.Pointer[grpcScopeSettings]

	// metrics read from the master
	metricsAddress     string
	metricsIntervalSec int

	// track known metadata listeners
	knownListenersLock sync.Mutex
	knownListeners     map[int32]int64
	// live metadata subscribers (FUSE mounts, S3, peer filers, ...) keyed by
	// clientId, guarded by knownListenersLock. Exposed via ListMetadataSubscribers.
	subscribers map[int32]*metadataSubscriber

	// deduplicates concurrent remote object caching operations
	remoteCacheGroup singleflight.Group

	// serializes remote-cache eviction passes; lastVacuum rate-limits the
	// compaction trigger that reclaims evicted chunks.
	remoteCacheEvictMu       sync.Mutex
	remoteCacheLastVacuum    atomic.Pointer[time.Time]
	remoteCacheEvictCtx      context.Context
	remoteCacheEvictCancel   context.CancelFunc
	remoteCachePendingVidsMu sync.Mutex
	remoteCachePendingVids   map[uint32]int

	recentCopyRequestsMu sync.Mutex
	recentCopyRequests   map[string]recentCopyRequest

	// outcomes of recently applied object transactions keyed by request_id, so
	// a failover replay of the same transaction replays its outcome instead of
	// re-applying its mutations over a newer entry
	recentObjectTxnsMu      sync.Mutex
	recentObjectTxns        map[string]recentObjectTxn
	recentObjectTxnsSweepAt time.Time

	// credential manager for IAM operations
	CredentialManager *credential.CredentialManager

	// mountPeerRegistry backs the MountRegister / MountList RPCs for peer
	// chunk sharing (tier 1). Always populated.
	mountPeerRegistry *filer.MountPeerRegistry

	// tusActiveUploads marks TUS sessions with a mutating request in flight, so
	// a concurrent PATCH or DELETE is refused instead of recording duplicate
	// chunks behind the first request's back.
	tusActiveUploads sync.Map

	// ringPeerIPs caches resolved ring member addresses per ring version so
	// verifying a forwarded request's peer does not pay a DNS lookup per hop.
	ringPeerIPs      atomic.Pointer[ringPeerIPs]
	ringResolveGroup singleflight.Group

	// masterCtx drives KeepConnectedToMaster; cancelling it ends the stream
	// so the master drops this filer from its list before gRPC stops.
	masterCtx    context.Context
	masterCancel context.CancelFunc

	// startupPeers are the filers discovered during NewFilerServer, before
	// this filer announced itself; AnnounceOnceCaughtUp waits for their
	// replayed backlogs before the filer joins the master's list.
	startupPeers []pb.ServerAddress

	// peerBootstrapPending marks a fresh store whose startup peer scan came
	// back empty: an empty answer during a master restart can just mean the
	// existing filers have not reconnected yet, so AnnounceOnceCaughtUp
	// re-checks membership before registering.
	peerBootstrapPending bool

	// storeCopyPending is for a filer that refused all others when it started
	// before, and now finds none (filer.FilerStoreCopyPending).
	storeCopyPending bool

	// entryLockTable serializes mutations to the same entry path on this filer.
	// CreateEntry takes it today; UpdateEntry and DeleteEntry are intended to take
	// it too as their callers route a key's writes to this node, making it the
	// local serialization point for read-modify-write operations that replaces
	// the distributed lock for that key. Idle keys are evicted automatically, so
	// the table stays bounded.
	entryLockTable *util.LockTable[util.FullPath]
	sentWrites     sentWrites

	// linkLockTable serializes the writes that go through the names of one
	// hard-linked file, by its link id. See lockLinkWrite.
	linkLockTable *util.LockTable[string]
	linkLockOnce  sync.Once
	// linkQueues has the links that are being made of one file wait for each
	// other, by the path that they name it by. See LinkEntry.
	linkQueues *util.LockTable[util.FullPath]

	// posixLocks is the in-memory authority for cross-mount POSIX advisory locks
	// on inodes this filer owns (per the route-by-key ring). Lock state is kept
	// here rather than in replicated metadata: it is transient coordination, so
	// keeping it off the meta-log avoids churn.
	posixLocks *posixlock.Manager
	// posixLockSweeperStop stops the lease-reaping sweeper goroutine on Shutdown.
	posixLockSweeperStop chan struct{}

	// subscriptionsStopped is cancelled by StopSubscriptions when the filer
	// starts shutting down; every metadata subscription derives its context
	// from it as well as from its stream, and mounts' write streams end with it.
	subscriptionsStopped context.Context
	stopSubscriptions    context.CancelFunc
	// posixLockReadyAt is the unix-nanos when this filer began serving POSIX
	// locks. For posixLockWarmup after it, the owner defers would-be grants while
	// mounts re-assert, so a (re)started owner does not double-grant from empty
	// state. Atomic so the handler reads it without locking; 0 means "not warming
	// up" (e.g. in tests).
	posixLockReadyAt atomic.Int64
}

func NewFilerServer(defaultMux, readonlyMux *http.ServeMux, option *FilerOption) (fs *FilerServer, err error) {

	v := util.GetViper()
	signingKey := v.GetString("jwt.filer_signing.key")
	v.SetDefault("jwt.filer_signing.expires_after_seconds", 10)
	expiresAfterSec := v.GetInt("jwt.filer_signing.expires_after_seconds")

	readSigningKey := v.GetString("jwt.filer_signing.read.key")
	v.SetDefault("jwt.filer_signing.read.expires_after_seconds", 60)
	readExpiresAfterSec := v.GetInt("jwt.filer_signing.read.expires_after_seconds")

	volumeSigningKey := v.GetString("jwt.signing.key")
	v.SetDefault("jwt.signing.expires_after_seconds", 10)
	volumeExpiresAfterSec := v.GetInt("jwt.signing.expires_after_seconds")

	volumeReadSigningKey := v.GetString("jwt.signing.read.key")
	v.SetDefault("jwt.signing.read.expires_after_seconds", 60)
	volumeReadExpiresAfterSec := v.GetInt("jwt.signing.read.expires_after_seconds")

	v.SetDefault("cors.allowed_origins.values", "*")

	allowedOrigins := v.GetString("cors.allowed_origins.values")
	domains := strings.Split(allowedOrigins, ",")
	option.AllowedOrigins = domains

	// -exposeDirectoryData and filer.expose_directory_metadata both default to
	// on, and either one turning it off has to hold: this is what keeps the
	// directory listing off a filer whose reads are otherwise unauthenticated.
	v.SetDefault("filer.expose_directory_metadata.enabled", true)
	option.ExposeDirectoryData = option.ExposeDirectoryData && v.GetBool("filer.expose_directory_metadata.enabled")

	security.ServePeerAddress(option.Host.ToGrpcAddress())
	fs = &FilerServer{
		option:                option,
		grpcDialOption:        security.LoadClientTLS(util.GetViper(), "grpc.filer"),
		grpcDialOptionMaster:  security.LoadClientTLSForTarget(util.GetViper(), "grpc.filer", "grpc.master"),
		grpcDialOptionVolume:  security.LoadClientTLSForTarget(util.GetViper(), "grpc.filer", "grpc.volume"),
		grpcDialOptionS3:      security.LoadClientTLSForTarget(util.GetViper(), "grpc.filer", "grpc.s3"),
		knownListeners:        make(map[int32]int64),
		subscribers:           make(map[int32]*metadataSubscriber),
		inFlightDataLimitCond: sync.NewCond(new(sync.Mutex)),
		recentCopyRequests:    make(map[string]recentCopyRequest),
		recentObjectTxns:      make(map[string]recentObjectTxn),
		CredentialManager:     option.CredentialManager,
		entryLockTable:        util.NewLockTable[util.FullPath](),
		posixLocks:            posixlock.NewManager(),
	}
	fs.subscriptionsStopped, fs.stopSubscriptions = context.WithCancel(context.Background())
	fs.startPosixLockSweeper()
	fs.mountPeerRegistry = filer.NewMountPeerRegistry()
	go fs.runMountPeerRegistrySweeper()
	fs.remoteCacheEvictCtx, fs.remoteCacheEvictCancel = context.WithCancel(context.Background())

	option.Masters.RefreshBySrvIfAvailable()
	if len(option.Masters.GetInstances()) == 0 {
		glog.Fatal("master list is required!")
	}

	loaded, err := util.LoadConfigurationOrError("filer")
	if err != nil {
		glog.Fatalf("%v; fix it, since starting without it would serve from a new local store instead of the configured one", err)
	}
	if !loaded {
		v.SetDefault("leveldb2.enabled", true)
		v.SetDefault("leveldb2.dir", option.DefaultLevelDbDir)
		_, err := os.Stat(option.DefaultLevelDbDir)
		if os.IsNotExist(err) {
			os.MkdirAll(option.DefaultLevelDbDir, 0755)
		}
		glog.V(0).Infof("default to create filer store dir in %s", option.DefaultLevelDbDir)
	} else {
		glog.Warningf("skipping default store dir in %s", option.DefaultLevelDbDir)
	}
	util.LoadConfiguration("notification", false)

	v.SetDefault("filer.options.max_file_name_length", 255)
	maxFilenameLength := v.GetUint32("filer.options.max_file_name_length")
	glog.V(0).Infof("max_file_name_length %d", maxFilenameLength)
	fs.filer = filer.NewFiler(*option.Masters, &filer.DialOptions{
		Filer:  fs.grpcDialOption,
		Master: fs.masterGrpcDialOption(),
		Volume: fs.volumeGrpcDialOption(),
	}, option.Host, option.FilerGroup, option.Collection, option.DefaultReplication, option.DataCenter, maxFilenameLength, nil)
	fs.filer.MasterClient.SetRack(option.Rack)
	// Peer metadata replay takes the same per-path locks, so a replayed change
	// cannot split a local mutation's read-modify-write.
	fs.entryLockTable = fs.filer.EntryLockTable
	if option.AssignBatch {
		fs.filer.InitAssignPool()
	}
	fs.filer.Cipher = option.Cipher
	fs.filer.DefaultDiskType = option.DiskType
	fs.filer.BuildGuardedRemoteClient = BuildGuardedRemoteStorageClient
	fs.filer.AllowUntrustedRemoteEndpoints = option.AllowUntrustedRemoteEndpoints
	fs.filer.DisableRemoteLazyFetch = option.DisableRemoteLazyFetch
	fs.filer.SkipEmptyMembershipConfirm = option.SkipEmptyMembershipConfirm
	fs.filer.RemoteStorage.SetConfValidator(func(ctx context.Context, conf *remote_pb.RemoteConf) error {
		return ValidateRemoteConfForLoad(ctx, conf, option.AllowUntrustedRemoteEndpoints)
	})
	go fs.runRemoteCacheEviction()
	// we do not support IP whitelist right now https://github.com/seaweedfs/seaweedfs/issues/7094
	if v.GetString("guard.white_list") != "" {
		glog.Warningf("filer: guard.white_list is configured but the IP whitelist feature is currently disabled. See https://github.com/seaweedfs/seaweedfs/issues/7094")
	}
	fs.filerGuard = security.NewGuard([]string{}, signingKey, expiresAfterSec, readSigningKey, readExpiresAfterSec, v.GetString("jwt.filer_signing.previous_key"), v.GetString("jwt.filer_signing.read.previous_key"))
	fs.filer.PeerContext = fs.peerContext
	fs.filer.PeerPingContext = fs.peerPingContext
	fs.filer.PeerSubscriptionContext = fs.peerSubscriptionContext
	fs.filer.PeerProofKeys = fs.peerProofKeys
	basicAuth, basicAuthFile := loadBasicAuth(nil, "")
	fs.basicAuth.Store(basicAuth)
	fs.basicAuthFile = basicAuthFile
	fs.volumeGuard = security.NewGuard([]string{}, volumeSigningKey, volumeExpiresAfterSec, volumeReadSigningKey, volumeReadExpiresAfterSec, "", "")
	fs.filer.SetVolumeGuard(fs.volumeGuard)

	fs.loadGrpcScopeConfig(v)
	fs.grpcScope = newFilerGrpcScope(scopeConfig{
		adminKeys:         func() (security.SigningKey, security.SigningKey) { return fs.filerGuard.VerificationKeys(true) },
		verificationKeys:  fs.grpcScopeVerificationKeys,
		subscriptionScope: fs.metadataSubscriptionScope,
		requireToken:      func() bool { return fs.grpcScopeSettings.Load().requireToken },
		leeway:            func() time.Duration { return fs.grpcScopeSettings.Load().leeway },
		assignLifetime:    func() time.Duration { return fs.grpcScopeSettings.Load().assignLifetime },
	}, fs)

	fs.checkWithMaster()

	go stats.LoopPushingMetric("filer", string(fs.option.Host), fs.metricsAddress, fs.metricsIntervalSec)
	if option.AnnounceCh != nil {
		fs.filer.MasterClient.SetAnnounceCh(option.AnnounceCh)
	}
	fs.masterCtx, fs.masterCancel = context.WithCancel(context.Background())
	go fs.filer.MasterClient.KeepConnectedToMaster(fs.masterCtx)

	fs.option.recursiveDelete = v.GetBool("filer.options.recursive_delete")
	v.SetDefault("filer.options.buckets_folder", "/buckets")
	fs.filer.DirBucketsPath = v.GetString("filer.options.buckets_folder")
	// TODO deprecated, will be removed after 2020-12-31
	// replaced by https://github.com/seaweedfs/seaweedfs/wiki/Path-Specific-Configuration
	// fs.filer.FsyncBuckets = v.GetStringSlice("filer.options.buckets_fsync")
	isFresh := fs.filer.LoadConfiguration(v)
	fs.filer.SetLinkLock(fs.lockLinkOnRing)
	fs.filer.SetStoreShared(fs.ringPeerSharesStore)

	notification.LoadConfiguration(v, "notification.")

	handleStaticResources(defaultMux)
	if !option.DisableHttp {
		defaultMux.HandleFunc("/healthz", requestIDMiddleware(fs.filerHealthzHandler))
		defaultMux.HandleFunc("/readyz", requestIDMiddleware(fs.filerHealthzHandler))
		// TUS resumable upload protocol handler
		if option.TusBasePath != "" {
			// Normalize TusPath to always have a leading slash and no trailing slash
			if !strings.HasPrefix(option.TusBasePath, "/") {
				option.TusBasePath = "/" + option.TusBasePath
			}
			option.TusBasePath = strings.TrimRight(option.TusBasePath, "/")

			// Disallow using "/" as TUS base to avoid hijacking all filer routes
			if option.TusBasePath == "" {
				glog.Warningf("Invalid TUS base path; TUS disabled (must not be root '/')")
			} else {
				if option.TusMaxSize <= 0 {
					option.TusMaxSize = TusDefaultMaxSize
				}
				if option.TusSessionExpiry <= 0 {
					option.TusSessionExpiry = TusDefaultSessionExpiry
				}
				handlePath := option.TusBasePath + "/"
				defaultMux.HandleFunc(handlePath, fs.filerGuard.WhiteList(requestIDMiddleware(fs.tusHandler)))
				// Start background cleanup of expired TUS sessions (every hour)
				fs.StartTusSessionCleanup(1 * time.Hour)
			}
		}
		defaultMux.HandleFunc("/", fs.filerGuard.WhiteList(requestIDMiddleware(fs.filerHandler)))
	}
	if defaultMux != readonlyMux {
		handleStaticResources(readonlyMux)
		readonlyMux.HandleFunc("/healthz", requestIDMiddleware(fs.filerHealthzHandler))
		readonlyMux.HandleFunc("/readyz", requestIDMiddleware(fs.filerHealthzHandler))
		readonlyMux.HandleFunc("/", fs.filerGuard.WhiteList(requestIDMiddleware(fs.readonlyFilerHandler)))
	}

	// A failed peer scan is not an empty cluster: a fresh filer that skipped
	// bootstrap here would serve without the existing files, so retry until a
	// master answers. This runs before the announce gate opens, so the filer
	// is not yet advertised.
	var existingNodes []*master_pb.ClusterNodeUpdate
	for {
		var listErr error
		existingNodes, listErr = fs.filer.ListExistingPeerUpdates(context.Background())
		if listErr == nil {
			break
		}
		glog.Warningf("%s cannot list existing peers: %v; retrying", option.Host, listErr)
		time.Sleep(2 * time.Second)
	}
	if err := fs.filer.CheckPeerDigests(context.Background(), option.Host, existingNodes); err != nil {
		glog.Fatalf("%s: %v", option.Host, err)
	}
	fs.filer.StartClock(option.Host, existingNodes)
	startFromTime := fs.filer.Now().Add(-filer.LogFlushInterval)
	isNew, err := fs.filer.BootstrapNewStore(context.Background(), isFresh, option.Host, existingNodes, startFromTime)
	if err != nil {
		glog.Fatalf("%s bootstrap from %+v: %v", option.Host, existingNodes, err)
	}
	if isNew {
		glog.V(0).Infof("%s bootstrapped from peers %+v", option.Host, existingNodes)
		// An empty scan can be a settling master rather than an empty cluster;
		// the announce gate then re-checks membership before registering.
		if fs.storeCopyPending, err = fs.filer.IsStoreCopyPending(context.Background()); err != nil {
			glog.Fatalf("%s: %v", option.Host, err)
		}
		fs.peerBootstrapPending = len(existingNodes) == 0 || fs.storeCopyPending
	}
	v.SetDefault("filer.options.s3.empty_folder_cleanup_delay", "2m")
	if d, err := time.ParseDuration(v.GetString("filer.options.s3.empty_folder_cleanup_delay")); err == nil {
		fs.filer.EmptyFolderCleanupDelay = d
	}
	fs.filer.ClaimBucketName, fs.filer.HoldBucketName = fs.claimBucketName, fs.holdBucketName
	fs.filer.FindBucketOwner = func(path util.FullPath) (pb.ServerAddress, bool) {
		shard, leased, _ := fs.bucketShards.get(fs.filer.DetectBucket(path))
		return pb.ServerAddress(shard.GetOwner()), leased
	}
	fs.filer.HoldDeletions = fs.holdDeletions
	fs.filer.EndMountsUnder = fs.endMountsUnder
	fs.startBucketLease(fs.masterCtx)
	go fs.followBucketOwners(fs.masterCtx)
	go fs.keepBucketCopies(fs.masterCtx)
	go fs.keepBucketDeletions(fs.masterCtx)
	go fs.returnBuckets(fs.masterCtx)
	go fs.takeOverBuckets(fs.masterCtx)
	go fs.startBuckets(fs.masterCtx)
	go fs.repeatBucketEvents(fs.masterCtx)
	go fs.keepBucketLoads(fs.masterCtx)
	go fs.watchStore(fs.masterCtx)
	go fs.keepBucketNames(fs.masterCtx)
	fs.filer.AggregateFromPeers(option.Host, existingNodes, startFromTime)
	go fs.filer.LoopCheckClock(fs.masterCtx)

	// A peer replaying its backlog applies the old owner's events over this
	// filer's fresh writes if it takes lock-ring ownership before the replay
	// finishes, so the announce gate waits for these peers to catch up.
	for _, node := range existingNodes {
		if addr := pb.ServerAddress(node.Address); !addr.Equals(option.Host) {
			fs.startupPeers = append(fs.startupPeers, addr)
		}
	}

	fs.filer.LoadFilerConf()
	fs.filer.LoadNotificationWebhooks()

	fs.filer.LoadRemoteStorageConfAndMapping()

	fs.filer.RebuildRemoteDeletionTombstones(context.Background())

	grace.OnReload(fs.Reload)

	fs.SetupDlmReplication()
	fs.filer.Dlm.LockRing.SetTakeSnapshotCallback(fs.OnDlmChangeSnapshot)

	if fs.CredentialManager != nil {
		fs.CredentialManager.SetFilerAddressFunc(func() pb.ServerAddress {
			return fs.option.Host
		}, fs.grpcDialOption)
		fs.CredentialManager.SetMasterClient(fs.filer.MasterClient, fs.s3GrpcDialOption())
	}

	return fs, nil
}

// Target-specific dial options fall back to the shared filer option, which is
// what FilerServer literals in tests set up.
func (fs *FilerServer) masterGrpcDialOption() grpc.DialOption {
	if fs.grpcDialOptionMaster != nil {
		return fs.grpcDialOptionMaster
	}
	return fs.grpcDialOption
}

func (fs *FilerServer) volumeGrpcDialOption() grpc.DialOption {
	if fs.grpcDialOptionVolume != nil {
		return fs.grpcDialOptionVolume
	}
	return fs.grpcDialOption
}

func (fs *FilerServer) s3GrpcDialOption() grpc.DialOption {
	if fs.grpcDialOptionS3 != nil {
		return fs.grpcDialOptionS3
	}
	return fs.grpcDialOption
}

// checkWithMaster reads the masters' configuration from the first master that
// answers. A master that is down or still starting must not hold up startup.
func (fs *FilerServer) checkWithMaster() {
	for {
		fs.option.Masters.RefreshBySrvIfAvailable()
		for _, master := range fs.option.Masters.GetInstances() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			readErr := operation.WithMasterServerClient(ctx, false, master, fs.masterGrpcDialOption(), func(masterClient master_pb.SeaweedClient) error {
				resp, err := masterClient.GetMasterConfiguration(ctx, &master_pb.GetMasterConfigurationRequest{})
				if err != nil {
					return fmt.Errorf("get master %s configuration: %w", master, err)
				}
				fs.metricsAddress, fs.metricsIntervalSec = resp.MetricsAddress, int(resp.MetricsIntervalSeconds)
				fs.filer.SetVolumeSizeLimit(uint64(resp.VolumeSizeLimitMB) << 20)
				return nil
			})
			cancel()
			if readErr == nil {
				return
			}
			glog.V(0).Infof("checkWithMaster %s: %v", master, readErr)
		}
		time.Sleep(7 * time.Second)
	}
}

// FlushMetadataLog persists the metadata events logged so far.
func (fs *FilerServer) FlushMetadataLog() {
	fs.filer.LocalMetaLogBuffer.ForceFlush()
}

// Shutdown gracefully shuts down the filer server by waiting for in-flight uploads to complete.
// This prevents data corruption when the process receives SIGTERM during active uploads.
func (fs *FilerServer) Shutdown() {
	if fs.dlmHandoffCancel != nil {
		fs.dlmHandoffCancel()
	}
	glog.V(0).Infof("Shutting down filer")
	if fs.posixLockSweeperStop != nil {
		close(fs.posixLockSweeperStop)
	}
	if fs.remoteCacheEvictCancel != nil {
		fs.remoteCacheEvictCancel()
	}
	fs.filer.Shutdown()
	// LeaveLockRing already ended the master stream in the normal path; this
	// covers callers that skip it, and runs after the filer's own shutdown so
	// the final metadata-log flush can still reach the master.
	if fs.masterCancel != nil {
		fs.masterCancel()
	}
}

// priorOwnerWindowSkew covers peers and gateways that start their prior-owner
// window after this filer, since each times it from its own ring update.
const priorOwnerWindowSkew = time.Second

// leaveLockRingBudget bounds the leave: it waits for the lock transfers that
// the ring update starts, which can outlast the removal timeout.
const leaveLockRingBudget = 10 * time.Second

// LeaveLockRing hands this filer's lock-ring keys to its peers while its own
// servers still accept the lock transfers and prior-owner writes that follow.
func (fs *FilerServer) LeaveLockRing() {
	fs.leaveLockRingWithin(3*cluster.LockRingStabilizationInterval, leaveLockRingBudget)
}

func (fs *FilerServer) leaveLockRingWithin(removalTimeout, budget time.Duration) {
	left := make(chan struct{})
	go func() {
		defer close(left)
		fs.leaveLockRing(removalTimeout)
	}()
	select {
	case <-left:
	case <-time.After(budget):
		glog.Warningf("LockRing: %s did not finish leaving within %v, shutting down anyway", fs.option.Host, budget)
	}
	// End the master stream so the master drops this filer from the cluster
	// list before gRPC stops accepting connections.
	if fs.masterCancel != nil {
		fs.masterCancel()
	}
	fs.waitForClusterRemoval()
}

// announceCatchUpCap bounds how long startup holds the master registration
// while the metadata replay catches up with the peers found at startup. Past
// it the filer announces anyway, as it did when the gate opened on serve.
const announceCatchUpCap = time.Minute

// AnnounceOnceCaughtUp closes announce once every peer found at startup has
// replayed its backlog. Each peer's stream advances a watermark per event or
// idle heartbeat, so a watermark past waitStart means nothing older can still
// land on top of this filer's fresh writes. Called once gRPC is serving, so
// routed traffic is answerable the moment the filer is listed.
func (fs *FilerServer) AnnounceOnceCaughtUp(announce chan struct{}) {
	defer close(announce)
	ma := fs.filer.MetaAggregator
	if ma == nil {
		return
	}
	waitStart := fs.filer.Now()
	// The bootstrap re-check and the catch-up wait share one deadline so a
	// late peer cannot stretch the registration hold past the cap.
	deadline := time.Now().Add(announceCatchUpCap)
	peers := fs.startupPeers
	if fs.peerBootstrapPending && (!fs.option.SkipEmptyMembershipConfirm || fs.storeCopyPending) {
		latePeers, err := fs.awaitPeerBootstrap(deadline)
		if err != nil {
			glog.Fatalf("%s bootstrap: %v", fs.option.Host, err)
		}
		peers = append(peers, latePeers...)
	}
	if len(peers) == 0 {
		return
	}
	for {
		// Take the channel before reading the watermarks so a rise in
		// between still wakes this wait (see DeliveryWatermarkAdvancedChan).
		advanced := ma.DeliveryWatermarkAdvancedChan()
		if ma.PeersCaughtUpTo(peers, waitStart.UnixNano()) {
			glog.V(0).Infof("%s caught up with %d startup peers, announcing to masters", fs.option.Host, len(peers))
			return
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			glog.Warningf("%s metadata replay not caught up after %v, announcing anyway", fs.option.Host, announceCatchUpCap)
			return
		}
		select {
		case <-advanced:
		case <-time.After(min(remaining, time.Second)):
		}
	}
}

// emptyMembershipConfirmTimeout bounds the announce hold for a peer to
// disprove an empty startup scan on a fresh store. This runs after the ports
// already serve, so a genuinely empty cluster pays a delayed master listing,
// not a stalled startup. A variable so tests can shorten it.
var emptyMembershipConfirmTimeout = 10 * time.Second

// freshMembershipConfirmTimeout bounds the same hold when the co-located
// master minted its TopologyId this boot: a fresh mint proves the master kept
// no cluster state, but not that no external filer survived its loss — one
// may still be mid-reconnect. A few keepalive cycles of empty scans cover the
// reconnect while keeping a genuinely fresh cluster's announce prompt.
const freshMembershipConfirmTimeout = 3 * time.Second

// awaitPeerBootstrap re-polls membership while a fresh store's empty startup
// scan can still be disproved: masters restarted or re-elected report no
// filers until the existing ones reconnect. Peers found late are backfilled
// from before their streams start, then reported so the caller waits for
// their catch-up like startup peers. The whole wait — including each peer
// metadata copy — is bounded by the shared announce deadline. It returns an error
// if it refused peers (filer.ErrPeerUnproven) and could copy from no other, as at
// startup, also once they are gone: they may be restarting for their upgrade. The
// next start then goes on alone only if no other filer is listed until deadline.
func (fs *FilerServer) awaitPeerBootstrap(deadline time.Time) (peers []pb.ServerAddress, refused error) {
	confirmBy := time.Now().Add(emptyMembershipConfirmTimeout)
	var freshSince time.Time
	peerSeen, answered := false, false
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithDeadline(context.Background(), deadline)
		nodes, listErr := fs.filer.ListExistingPeerUpdates(ctx)
		cancel()
		if listErr != nil && fs.storeCopyPending {
			// the deadline often cuts the last scan short, which says nothing after an answered one
			if !answered || time.Now().Before(deadline) {
				refused = fmt.Errorf("re-check existing peers: %w", listErr)
			}
			if time.Now().Before(deadline) {
				time.Sleep(time.Second)
			}
			continue
		}
		if listErr != nil {
			glog.Warningf("%s cannot re-check existing peers: %v; announcing anyway", fs.option.Host, listErr)
			return nil, refused
		}
		answered = true
		var remotes []*master_pb.ClusterNodeUpdate
		for _, node := range nodes {
			if !pb.ServerAddress(node.Address).Equals(fs.option.Host) {
				remotes = append(remotes, node)
			}
		}
		if len(remotes) == 0 {
			exitBy := confirmBy
			// The mint lands after raft election, which can postdate this
			// wait's start, so the hint is re-evaluated each pass rather than
			// once up front. An observed peer — even one that later
			// disconnects — disables the shortened deadline: an empty scan
			// afterward no longer proves a fresh cluster.
			if !peerSeen && fs.option.ClusterFreshHint != nil && fs.option.ClusterFreshHint() {
				if freshSince.IsZero() {
					freshSince = time.Now()
					glog.V(0).Infof("%s embedded master minted a fresh topology id; shortening the empty-scan confirm", fs.option.Host)
				}
				if freshBy := freshSince.Add(freshMembershipConfirmTimeout); freshBy.Before(exitBy) {
					exitBy = freshBy
				}
			}
			if !time.Now().Before(exitBy) && refused == nil && !fs.storeCopyPending {
				return nil, nil
			}
			time.Sleep(time.Second)
			continue
		}
		peerSeen = true
		bootstrapFrom := fs.filer.Now().Add(-filer.LogFlushInterval)
		ctx, cancel = context.WithDeadline(context.Background(), deadline)
		_, err := fs.filer.BootstrapNewStore(ctx, true, fs.option.Host, remotes, bootstrapFrom)
		cancel()
		if errors.Is(err, filer.ErrPeerUnproven) || err != nil && fs.storeCopyPending {
			refused = err
		}
		if err != nil {
			glog.Warningf("%s bootstrap from late peers %+v: %v; retrying", fs.option.Host, remotes, err)
			time.Sleep(2 * time.Second)
			continue
		}
		glog.V(0).Infof("%s bootstrap from late-arriving peers %+v", fs.option.Host, remotes)
		for _, node := range remotes {
			peers = append(peers, pb.ServerAddress(node.Address))
			fs.filer.MetaAggregator.OnPeerUpdate(node, bootstrapFrom)
		}
		return peers, nil
	}
	if refused == nil && fs.storeCopyPending {
		glog.Warningf("%s found no other filer, starting without a copy of the metadata", fs.option.Host)
		refused = fs.filer.EndStoreCopyPending(context.Background())
	}
	return nil, refused
}

// masterRemovalWaitBudget bounds how long shutdown waits for masters to
// drop this filer before gRPC drains anyway.
const masterRemovalWaitBudget = 5 * time.Second

// waitForClusterRemoval polls the configured masters until none still lists
// this filer. The master removes membership when the KeepConnected handler
// unwinds, which is asynchronous to cancel, so new requests could otherwise
// route to this filer after its gRPC listener has already closed.
func (fs *FilerServer) waitForClusterRemoval() {
	ctx, cancel := context.WithTimeout(context.Background(), masterRemovalWaitBudget)
	defer cancel()
	confirmedAbsent := make(map[pb.ServerAddress]struct{})
	for ctx.Err() == nil {
		pending := false
		// The cached list keeps a slow SRV lookup from stretching the
		// removal-wait budget.
		for _, master := range fs.filer.MasterClient.ListCachedMasters() {
			if _, ok := confirmedAbsent[master]; ok {
				continue
			}
			if ctx.Err() != nil {
				return
			}
			// The per-query timeout shares the overall deadline, so a stalled
			// master cannot stretch the wait past the budget.
			queryCtx, queryCancel := context.WithTimeout(ctx, 2*time.Second)
			nodes, err := cluster.ListExistingPeerUpdates(queryCtx, master, fs.masterGrpcDialOption(), fs.filer.MasterClient.FilerGroup, cluster.FilerType)
			queryCancel()
			if err != nil {
				// A failed query is not confirmed removal; retry until the
				// master answers or the overall deadline expires.
				pending = true
				continue
			}
			listed := false
			for _, node := range nodes {
				if node.Address == string(fs.option.Host) {
					listed = true
					break
				}
			}
			if listed {
				pending = true
			} else {
				confirmedAbsent[master] = struct{}{}
			}
		}
		if !pending {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func (fs *FilerServer) leaveLockRing(removalTimeout time.Duration) {
	if fs.filer.Dlm == nil {
		return
	}
	ring := fs.filer.Dlm.LockRing
	// The update that drops this filer is applied only after a ring change in
	// progress, whose lock transfers must not use up the removal timeout.
	ring.WaitForCallback()
	// However the leave ends, a ring change in progress first hands over its locks.
	defer ring.WaitForCallback()
	self := fs.option.Host
	members := ring.GetSnapshot()
	// A lone filer has no peer to take its keys: leaving would strand lock
	// requests arriving during the drain without an owner.
	if len(members) < 2 || !slices.Contains(members, self) {
		return
	}
	// A failed send still leaves: the broken stream's close drops this filer
	// from the ring and the reconnect registers without it.
	if err := fs.filer.MasterClient.LeaveLockRing(); err != nil {
		glog.Warningf("LockRing: %s leave request failed, waiting for reconnect: %v", self, err)
	}
	deadline := time.Now().Add(removalTimeout)
	for slices.Contains(ring.GetSnapshot(), self) {
		if time.Now().After(deadline) {
			glog.Warningf("LockRing: %s still in the ring after %v, shutting down anyway", self, removalTimeout)
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	until := ring.PriorOwnerWindowEnd().Add(priorOwnerWindowSkew)
	glog.V(0).Infof("LockRing: %s left, serving prior-owner requests until %v", self, until)
	time.Sleep(time.Until(until))
}

// loadBasicAuth reads [filer.basic_auth] from security.toml and the WEED_
// environment alone: the shared viper merges every reload into what it held,
// so it would keep a password the file no longer sets. Once a file is read,
// later reads stay on it rather than search again, so a directory that turns
// unsearchable cannot hand over a lower-priority security.toml. A non-nil
// current is kept when the file cannot be read.
func loadBasicAuth(current *security.BasicAuth, file string) (*security.BasicAuth, string) {
	v, used, _ := util.ReadConfiguration("security", file)
	if used == "" {
		if current != nil {
			return current, file
		}
		used = file
	}
	return security.NewBasicAuth(v.GetString("filer.basic_auth.user"), v.GetString("filer.basic_auth.password")), used
}

// FilerGuard holds the filer's reloadable jwt.filer_signing keys.
func (fs *FilerServer) FilerGuard() *security.Guard {
	return fs.filerGuard
}

func (fs *FilerServer) Reload() {
	glog.V(0).Infoln("Reload filer server...")
	previousScopeKey, _ := fs.grpcScopeVerificationKeys()

	util.LoadConfiguration("security", false)
	v := util.GetViper()
	// Turn the new credential on before the old one goes off, so a switch
	// between Basic Auth and JWT never leaves a window with neither. Basic Auth
	// stays on when the new JWT keys were not applied.
	basicAuth, basicAuthFile := loadBasicAuth(fs.basicAuth.Load(), fs.basicAuthFile)
	fs.basicAuthFile = basicAuthFile
	if basicAuth != nil {
		fs.basicAuth.Store(basicAuth)
	}
	if fs.filerGuard.ReloadSigningKeys("jwt.filer_signing") {
		fs.basicAuth.Store(basicAuth)
	}
	fs.volumeGuard.UpdateSigningKeys(
		v.GetString("jwt.signing.key"),
		v.GetInt("jwt.signing.expires_after_seconds"),
		v.GetString("jwt.signing.read.key"),
		v.GetInt("jwt.signing.read.expires_after_seconds"),
		"",
		"",
	)
	if fresh, used, _ := util.ReadConfiguration("security", ""); used != "" {
		fs.loadGrpcScopeConfig(fresh)
	}
	if key, _ := fs.grpcScopeVerificationKeys(); len(previousScopeKey) > 0 && len(key) == 0 {
		glog.Warningf("filer gRPC reload: no verification key is configured; scope enforcement is now off")
	}
	util_http.ReloadJwtSigningReadConfig()
}

// grpcScopeSettings is replaced as one snapshot on configuration reload.
type grpcScopeSettings struct {
	key            security.SigningKey
	previousKey    security.SigningKey
	requireToken   bool
	leeway         time.Duration
	assignLifetime time.Duration
}

func (fs *FilerServer) loadGrpcScopeConfig(v *util.ViperProxy) {
	v.SetDefault("jwt.filer_signing.assign_expires_after_seconds", int(security.DefaultAssignTokenLifetime/time.Second))
	v.SetDefault("jwt.filer_signing.clock_leeway_seconds", 30)
	v.SetDefault("jwt.filer_signing.grpc_require_token", false)
	key := security.SigningKey(v.GetString("jwt.filer_signing.grpc_key"))
	previousKey := security.SigningKey(v.GetString("jwt.filer_signing.grpc_previous_key"))
	lifetime := time.Duration(v.GetInt("jwt.filer_signing.assign_expires_after_seconds")) * time.Second
	if lifetime <= 0 {
		lifetime = security.DefaultAssignTokenLifetime
	}
	leeway := time.Duration(v.GetInt("jwt.filer_signing.clock_leeway_seconds")) * time.Second
	if leeway < 0 {
		leeway = 0
	}
	// An explicit gRPC key is a separate trust domain. The shared HTTP
	// previous_key must not authenticate scoped gRPC calls under that key.
	// When no gRPC key is configured, grpcScopeVerificationKeys falls back to
	// filerGuard, which retains the shared current/previous rotation pair.
	fs.grpcScopeSettings.Store(&grpcScopeSettings{
		key:            key,
		previousKey:    previousKey,
		requireToken:   v.GetBool("jwt.filer_signing.grpc_require_token"),
		leeway:         leeway,
		assignLifetime: lifetime,
	})
}

func (fs *FilerServer) grpcScopeVerificationKeys() (security.SigningKey, security.SigningKey) {
	if settings := fs.grpcScopeSettings.Load(); settings != nil && len(settings.key) > 0 {
		return settings.key, settings.previousKey
	}
	return fs.filerGuard.VerificationKeys(true)
}
