package s3api

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/mux"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_lifecycle_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	. "github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3notification"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/chunk_cache"
	"github.com/seaweedfs/seaweedfs/weed/util/grace"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	util_http_client "github.com/seaweedfs/seaweedfs/weed/util/http/client"
	"github.com/seaweedfs/seaweedfs/weed/util/request_id"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

type S3ApiServerOption struct {
	Filers                    []pb.ServerAddress
	HomeFiler                 pb.ServerAddress   // filer of the embedding process, preferred whenever healthy
	Masters                   []pb.ServerAddress // For filer discovery
	Port                      int
	Config                    string
	DomainName                string
	AllowedOrigins            []string
	BucketsPath               string
	GrpcDialOption            grpc.DialOption
	AllowDeleteBucketNotEmpty bool
	AutoCreateBucket          bool // create the bucket on upload if it does not exist
	LocalFilerSocket          string
	DataCenter                string
	FilerGroup                string
	IamConfig                 string // Advanced IAM configuration file path
	ConcurrentUploadLimit     int64
	ConcurrentFileUploadLimit int64
	InflightUploadDataTimeout time.Duration
	EnableIam                 bool   // Enable embedded IAM API on the same port
	IamReadOnly               bool   // Disable IAM write operations on this server
	Cipher                    bool   // encrypt data on volume servers
	Ip                        string // address advertised to the cluster; empty falls back to BindIp
	BindIp                    string
	GrpcPort                  int
	ExternalUrl               string // external URL clients use, tried first during signature verification behind a reverse proxy
	Region                    string // region s3 signatures must be scoped to; empty accepts any
	DefaultFileMode           uint32 // default file permission mode for S3 uploads (e.g. 0660, 0644)
	CacheSizeMB               int64  // in-memory chunk cache capacity in MB for the shared ReaderCache; 0 disables
	ReaderCacheSizeMB         int64  // memory budget in MiB for downloaded and in-flight reader buffers across all S3 GETs; 0 means unlimited
	MaxMB                     int32  // filer's -maxMB, read from the filer configuration at startup
	// AllowUntrustedRemoteEndpoints lets a read of a remote-only object dial a
	// mounted endpoint that resolves to a loopback / private / metadata host.
	AllowUntrustedRemoteEndpoints bool
	// AllowBackslashInKey keeps '\' a literal object-key character instead of
	// normalizing it to '/', matching AWS S3 where the two are distinct keys.
	AllowBackslashInKey bool
	// LancePort is advertised to the master so admin can point workers at the
	// Lance Namespace; 0 when this gateway serves none.
	LancePort uint32
	LanceTLS  bool
	// S3Endpoint is advertised to the master so mounts can read SSE-S3 objects
	// through this gateway.
	S3Endpoint string
	// S3Port is the port of this gateway itself, where others forward requests.
	S3Port uint32
	S3TLS  bool
	// IamSelfServiceRequiresGrant makes managing one's own access keys
	// (CreateAccessKey, DeleteAccessKey, UpdateAccessKey, ListAccessKeys,
	// GetUser) need an explicit iam: grant instead of being allowed to every
	// authenticated identity.
	IamSelfServiceRequiresGrant bool
	// RoutedLookupTimeout bounds a route-by-key entry lookup at a key owner
	// that is not the current filer; past it the read fails over to the next
	// filer. 0 leaves the lookup unbounded.
	RoutedLookupTimeout time.Duration
	// UnreachableOwnerTTL is how long a key owner whose read just failed is
	// skipped by route-by-key reads. 0 uses defaultUnreachableOwnerTTL.
	UnreachableOwnerTTL time.Duration
	// VolumeLookupTimeout bounds each filer's answer to a volume location
	// lookup before the next filer is asked. 0 uses the FilerClient default.
	VolumeLookupTimeout time.Duration
	// MqBroker is the message queue broker running beside this gateway, the
	// first one bucket events are published through; empty when none runs.
	MqBroker pb.ServerAddress
}

// s3ChunkCacheChunkSizeMB is the default chunk size (in MiB), matching the
// default -filer.maxMB; the chunk cache never goes below 8 of them.
const s3ChunkCacheChunkSizeMB = 4

type S3ApiServer struct {
	s3_pb.UnimplementedSeaweedS3IamCacheServer
	s3_lifecycle_pb.UnimplementedSeaweedS3LifecycleInternalServer
	option                *S3ApiServerOption
	recursiveListDeclined sync.Map           // bucket -> time.Time until which its filer is not asked again
	recursiveListNotUntil atomic.Int64       // unix nanos until which no filer is asked, for any bucket: one answered that its store lists nothing recursively
	orphanCleanups        operation.Cleanups // deletes of failed writes' chunks still running after the answer
	iam                   *IdentityAccessManagement
	iamIntegration        *S3IAMIntegration // Advanced IAM integration for JWT authentication
	cb                    *CircuitBreaker
	randomClientId        int32
	filerGuard            *security.Guard
	filerClient           *wdclient.FilerClient
	masterClient          *wdclient.MasterClient
	forwarder             *requestForwarder // nil without masters
	client                util_http_client.HTTPClientInterface
	bucketRegistry        *BucketRegistry
	credentialManager     *credential.CredentialManager
	bucketConfigCache     *BucketConfigCache
	bucketCopies          bucketCopies
	policyEngine          *BucketPolicyEngine // Engine for evaluating bucket policies
	inFlightDataSize      atomic.Int64
	inFlightUploads       atomic.Int64
	inFlightDataLimitCond *sync.Cond
	draining              atomic.Bool
	embeddedIam           *EmbeddedIamApi // Embedded IAM API server (when enabled)
	stsHandlers           *STSHandlers    // STS HTTP handlers for AssumeRoleWithWebIdentity
	// icebergCredentialRole is the role the Iceberg catalog assumes to vend
	// table-scoped credentials; empty leaves vending off.
	icebergCredentialRole     string
	icebergCredentialDuration int64
	// icebergCredentialMinDuration is the floor a vend that asks for a shorter
	// session is raised to; 0 means STS's default floor (900 s).
	icebergCredentialMinDuration int64
	cipher                       bool // encrypt data on volume servers
	newObjectWriteLock           func(bucket, object string) (objectWriteLock, error)
	// objectWriteLockClient resolves a key's owner filer for route-by-key.
	objectWriteLockClient *cluster.LockClient
	// unreachableOwners holds owners (pb.ServerAddress -> expiry time.Time) whose
	// last owner-first read hit a transport error, so route-by-key reads briefly
	// skip them instead of re-dialing a dead owner every request until the ring
	// drops it. Bypasses the gateway's filer health tracking, which no-ops for an
	// owner outside the static -filer list.
	unreachableOwners sync.Map
	silentFilers      silentFilers
	// Shared ReaderCache used by the S3 GET streaming path. It lives for the
	// lifetime of the server so that concurrent and repeat reads share a
	// single in-flight download per chunk, and so that no per-request
	// teardown waits on context.Background() fetches. The chunkCache field
	// is nil in this commit; a follow-up wires in an in-memory chunk cache.
	readerCache *filer.ReaderCache
	// archives has the indexes of the archives read into.
	archives *archiveCache

	// ownerIndexReady caches the presence of the owner index backfill marker.
	ownerIndexReady atomic.Bool

	versionsHealQueue      *versionsHealQueue
	versionsReconcilerStop func()

	notificationTargets   atomic.Pointer[s3notification.Registry]
	notificationPublisher notificationPublisher
	notificationForwarder notificationForwarder
}

type objectWriteLock interface {
	StopShortLivedLock() error
}

const (
	objectWriteLockTTL = 15 * time.Second
	// Writes to one object hold its lock for milliseconds, so a waiter is
	// granted the lock at its release instead of polling once a second.
	objectWriteLockContendedPause = 20 * time.Millisecond
	objectWriteLockReleaseWait    = time.Second
)

func newObjectWriteLockClient(option *S3ApiServerOption) *cluster.LockClient {
	lc := cluster.NewLockClient(option.GrpcDialOption, option.Filers[0])
	lc.TokenSource = security.FilerAdminToken
	lc.ContendedPause = objectWriteLockContendedPause
	lc.ReleaseWait = objectWriteLockReleaseWait
	return lc
}

func NewS3ApiServer(router *mux.Router, option *S3ApiServerOption) (s3ApiServer *S3ApiServer, err error) {
	return NewS3ApiServerWithStore(router, option, "")
}

// AdvertisedHost is the address this server registers with the master, which is
// how peers reach it — IAM changes are pushed to it over gRPC. It must be the
// advertised -ip, not the bind address: binding 0.0.0.0 and registering the
// auto-detected interface makes those pushes dial a host that may not route
// back here at all (a VPN address, a container-internal IP), and the push then
// fails silently after a 10s deadline.
func (option *S3ApiServerOption) AdvertisedHost() string {
	if option.Ip != "" && !isWildcardHost(option.Ip) {
		return option.Ip
	}
	if option.BindIp != "" && !isWildcardHost(option.BindIp) {
		return option.BindIp
	}
	return util.DetectedHostAddress()
}

// isWildcardHost reports whether host is an unspecified address (0.0.0.0, ::,
// [::]) — one that accepts connections but tells a peer nothing about where to
// reach us. Host names parse as nil and are addresses in their own right.
func isWildcardHost(host string) bool {
	ip := net.ParseIP(strings.TrimSuffix(strings.TrimPrefix(host, "["), "]"))
	return ip != nil && ip.IsUnspecified()
}

// metadataFollowStart is where the subscription to the metadata log starts: how
// far the reads of the filer go now.
func metadataFollowStart(option *S3ApiServerOption) int64 {
	startTsNs := time.Now().UnixNano()
	if err := pb.WithOneOfGrpcFilerClients(false, option.Filers, option.GrpcDialOption, security.FilerAdminToken, func(client filer_pb.SeaweedFilerClient) error {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		tsNs, err := filer_pb.LogPosition(ctx, client, "/")
		if tsNs > 0 {
			startTsNs = tsNs
		}
		return err
	}); err != nil {
		glog.Warningf("the filer does not say where to follow its changes from, starting at the time here: %v", err)
	}
	return startTsNs
}

func NewS3ApiServerWithStore(router *mux.Router, option *S3ApiServerOption, explicitStore string) (s3ApiServer *S3ApiServer, err error) {
	if len(option.Filers) == 0 {
		return nil, fmt.Errorf("at least one filer address is required")
	}

	// Before the first read that the subscription keeps current.
	startTsNs := metadataFollowStart(option)

	v := util.GetViper()
	signingKey := v.GetString("jwt.filer_signing.key")
	v.SetDefault("jwt.filer_signing.expires_after_seconds", 10)
	expiresAfterSec := v.GetInt("jwt.filer_signing.expires_after_seconds")

	readSigningKey := v.GetString("jwt.filer_signing.read.key")
	v.SetDefault("jwt.filer_signing.read.expires_after_seconds", 60)
	readExpiresAfterSec := v.GetInt("jwt.filer_signing.read.expires_after_seconds")

	v.SetDefault("cors.allowed_origins.values", "*")

	if len(option.AllowedOrigins) == 0 {
		allowedOrigins := v.GetString("cors.allowed_origins.values")
		domains := strings.Split(allowedOrigins, ",")
		option.AllowedOrigins = domains
	}

	s3err.SetRegion(option.Region)

	// Initialize basic/legacy IAM - filerClient not available yet, passed as nil
	iam := NewIdentityAccessManagementWithStore(option, nil, explicitStore)

	// Initialize bucket policy engine first
	policyEngine := NewBucketPolicyEngine()

	// Initialize FilerClient for volume location caching
	// Uses the battle-tested vidMap with filer-based lookups
	// Supports multiple filer addresses with automatic failover for high availability
	var filerClient *wdclient.FilerClient
	var masterClient *wdclient.MasterClient
	var objectWriteLockClient *cluster.LockClient
	if len(option.Masters) > 0 {
		// Enable filer discovery via master
		masterMap := make(map[string]pb.ServerAddress)
		for i, addr := range option.Masters {
			masterMap[fmt.Sprintf("master%d", i)] = addr
		}
		registeredAddress := util.JoinHostPort(option.AdvertisedHost(), option.GrpcPort)
		security.ServePeerAddress(registeredAddress)
		masterClient = wdclient.NewMasterClient(option.GrpcDialOption, option.FilerGroup, cluster.S3Type, pb.ServerAddress(registeredAddress), option.DataCenter, "", *pb.NewServiceDiscoveryFromMap(masterMap))
		// Build the object-write lock client and subscribe to the master's
		// lock-ring updates BEFORE starting the master loop, so the initial
		// LockRingUpdate sent on connect isn't dropped (the master only delivers
		// it once per connect). The masterClient already filters updates to this
		// server's filer group.
		if len(option.Filers) > 0 {
			objectWriteLockClient = newObjectWriteLockClient(option)
			masterClient.SetOnLockRingUpdateFn(func(update *master_pb.LockRingUpdate) {
				servers := make([]pb.ServerAddress, 0, len(update.Servers))
				for _, s := range update.Servers {
					servers = append(servers, pb.ServerAddress(s))
				}
				objectWriteLockClient.SetRing(servers, update.Version)
			})
			masterClient.SetOnMasterChangeFn(func(previous, current pb.ServerAddress) {
				objectWriteLockClient.ResetRing()
			})
		}
		filerClient = wdclient.NewFilerClient(option.Filers, option.GrpcDialOption, option.DataCenter, &wdclient.FilerClientOption{
			MasterClient:      masterClient,
			FilerGroup:        option.FilerGroup,
			DiscoveryInterval: 5 * time.Minute,
			HomeFiler:         option.HomeFiler,
			GrpcTimeout:       option.VolumeLookupTimeout,
			FilerTokenSource:  security.FilerAdminToken,
		})
		masterClient.SetOnPeerUpdateFn(filerClient.OnPeerUpdate)
		masterClient.SetOnVolumeLocationChangeFn(filerClient.OnVolumeLocationChange)
		masterClient.SetOnVidMapResetFn(filerClient.OnVidMapReset)
		masterClient.SetLancePort(option.LancePort, option.LanceTLS)
		masterClient.SetS3Endpoint(option.S3Endpoint)
		masterClient.SetS3Port(option.S3Port, option.S3TLS)

		// Start the master client connection loop - required for GetMaster() to work
		go masterClient.KeepConnectedToMaster(context.Background())

		glog.V(1).Infof("S3 API initialized FilerClient with %d filer(s) and discovery enabled (group: %s, masters: %v)",
			len(option.Filers), option.FilerGroup, option.Masters)
	} else {
		filerClient = wdclient.NewFilerClient(option.Filers, option.GrpcDialOption, option.DataCenter, &wdclient.FilerClientOption{
			HomeFiler:        option.HomeFiler,
			GrpcTimeout:      option.VolumeLookupTimeout,
			FilerTokenSource: security.FilerAdminToken,
		})
		glog.V(1).Infof("S3 API initialized FilerClient with %d filer(s) (no discovery)", len(option.Filers))
	}

	// Initialize Global SSE-S3 Key Manager early so it's available for IAM fallback
	// This ensures we can access the KEK for STS signing key if needed
	if err := InitializeGlobalSSES3KeyManager(filerClient, option.GrpcDialOption); err != nil {
		glog.Errorf("Failed to initialize SSE-S3 Key Manager: %v", err)
		// We continue, as this might be a transient failure or non-critical for some setups,
		// but IAM fallback to KEK will fail if this didn't succeed.
	}

	// Update credential store to use FilerClient's current filer for HA
	iam.SetFilerClient(filerClient)

	// Fan IAM mutations out to peer S3 servers, mirroring the filer-embedded path.
	iamPropagationEnabled := masterClient != nil && iam.credentialManager != nil
	if iamPropagationEnabled {
		iam.credentialManager.SetMasterClient(masterClient, option.GrpcDialOption)
	}

	// Load again now that we have a client, until it succeeds: the initial load in
	// NewIdentityAccessManagementWithStore asks the first filer only.
	iam.scheduleReload("startup")

	// Shared ReaderCache for the S3 GET streaming path. Keeping this shared
	// (rather than per-request) avoids the per-request Close(), which would
	// otherwise wait for background chunk downloads that run on
	// context.Background() even after the client disconnects.
	//
	// The underlying ChunkCache is controlled by option.CacheSizeMB below:
	//   - CacheSizeMB == 0: a nil *chunk_cache.TieredChunkCache is used (its
	//     receiver methods are nil-safe). Completed chunks are not deposited
	//     into a cross-request cache — concurrent readers still share in-flight
	//     downloads through the ReaderCache's downloaders map, but repeat reads
	//     refetch from volume servers.
	//   - CacheSizeMB > 0: a chunk_cache.ChunkCacheInMemory is created and
	//     wrapped in the ReaderCache, so repeat and concurrent reads hit
	//     memory, within CacheSizeMB and no less than 8 default-sized chunks.
	//
	// Downloader slots: each slot holds one in-flight or not-yet-consumed
	// chunk buffer (~4 MiB by default), so this caps both peak memory for
	// in-flight chunks (s3ReaderCacheDownloaderLimit × chunkSize) and the
	// whole-chunk fetch concurrency across all S3 GET requests. A GET that
	// finds every slot in use fetches only the slice it is about to send.
	// WebDAV uses 32 because it typically has a handful of clients; S3 serves
	// many concurrent readers, so we pick a more generous default here.
	const s3ReaderCacheDownloaderLimit = 256

	// A negative or overflowing CacheSizeMB is a misconfiguration; fail fast
	// rather than silently behaving like 0 or caching nothing.
	if option.CacheSizeMB < 0 || option.CacheSizeMB > math.MaxInt64>>20 {
		return nil, fmt.Errorf("invalid -s3.cacheCapacityMB %d: must be non-negative and fit in an int64 byte budget", option.CacheSizeMB)
	}
	var chunkCache chunk_cache.ChunkCache
	if option.CacheSizeMB > 0 {
		cacheMB := max(option.CacheSizeMB, 8*s3ChunkCacheChunkSizeMB)
		chunkCache = chunk_cache.NewChunkCacheInMemory(cacheMB << 20)
		glog.V(0).Infof("s3 chunk cache enabled: in-memory, %dMB", cacheMB)
	} else {
		chunkCache = (*chunk_cache.TieredChunkCache)(nil)
	}
	if option.ReaderCacheSizeMB < 0 || option.ReaderCacheSizeMB > math.MaxInt64>>20 {
		return nil, fmt.Errorf("invalid readerCacheSizeMB %d: must be non-negative and fit in an int64 byte budget", option.ReaderCacheSizeMB)
	}
	var readerCacheBudget *filer.ReaderCacheBudget
	if option.ReaderCacheSizeMB > 0 {
		readerCacheBudget = filer.NewReaderCacheBudget(option.ReaderCacheSizeMB << 20)
	}
	readerCache := filer.NewReaderCache(s3ReaderCacheDownloaderLimit, chunkCache, filerClient.GetLookupFileIdFunction(), filerClient, readerCacheBudget)

	s3ApiServer = &S3ApiServer{
		option:                option,
		iam:                   iam,
		randomClientId:        util.RandomInt32(),
		filerGuard:            security.NewGuard([]string{}, signingKey, expiresAfterSec, readSigningKey, readExpiresAfterSec, v.GetString("jwt.filer_signing.previous_key"), v.GetString("jwt.filer_signing.read.previous_key")),
		filerClient:           filerClient,
		masterClient:          masterClient,
		cb:                    NewCircuitBreaker(option),
		credentialManager:     iam.credentialManager,
		bucketConfigCache:     NewBucketConfigCache(60 * time.Minute), // Increased TTL since cache is now event-driven
		policyEngine:          policyEngine,                           // Initialize bucket policy engine
		inFlightDataLimitCond: sync.NewCond(new(sync.Mutex)),
		cipher:                option.Cipher,
		readerCache:           readerCache,
		archives:              newArchiveCache(archiveCacheBytes),
	}

	if len(option.Filers) > 0 {
		// Reuse the lock client built in the masters block (already subscribed to
		// ring updates); create a plain one when no masters are configured.
		if objectWriteLockClient == nil {
			objectWriteLockClient = newObjectWriteLockClient(option)
		}
		s3ApiServer.objectWriteLockClient = objectWriteLockClient
		s3ApiServer.newObjectWriteLock = func(bucket, object string) (objectWriteLock, error) {
			lockKey := s3ApiServer.objectRouteKey(bucket, object)
			owner := fmt.Sprintf("s3api-%d", s3ApiServer.randomClientId)
			lock := objectWriteLockClient.NewShortLivedLock(lockKey, owner, objectWriteLockTTL)
			if lock == nil {
				return nil, fmt.Errorf("objectWriteLock: failed to acquire lock for %s", lockKey)
			}
			return lock, nil
		}
	}

	if masterClient != nil {
		s3ApiServer.forwarder = newRequestForwarder(s3ApiServer)
	}

	// Set s3a reference in circuit breaker for upload limiting
	s3ApiServer.cb.s3a = s3ApiServer

	// Pass policy engine to IAM for bucket policy evaluation
	// This avoids circular dependency by not passing the entire S3ApiServer
	iam.policyEngine = policyEngine

	policyEngine.UploadConditions = s3ApiServer.uploadConditions
	policyEngine.RestrictsPublicBuckets = s3ApiServer.restrictsPublicBuckets
	policyEngine.AccountID = func() string {
		if s3ApiServer.stsHandlers != nil {
			return s3ApiServer.stsHandlers.getAccountID()
		}
		return defaultAccountID
	}

	// Advanced-IAM authorization evaluates the bucket-policy:<bucket> mirror
	// before any handler runs, so the auth path has to be what triggers the
	// lazy bucket load (and with it the mirror backfill): a grant carried
	// only by a not-yet-mirrored policy would otherwise deny forever, and
	// the denied request never reaches the handlers that load the bucket.
	iam.primeBucketForIAM = func(bucket string) s3err.ErrorCode {
		_, code := s3ApiServer.getBucketConfig(bucket)
		return code
	}
	iam.objectEntryForPolicy = s3ApiServer.objectEntryForPolicy
	// Through the bucket config cache (positive and negative entries), which
	// the IAM path above has often just filled: a denied request costs no
	// extra filer lookup when the answer is cached.
	iam.bucketMissing = func(bucket string) bool {
		_, errCode := s3ApiServer.getBucketConfig(bucket)
		return errCode == s3err.ErrNoSuchBucket
	}
	iam.vendedRecordLive = newVendedRecordCheck(s3ApiServer.withFilerClient)

	// Initialize advanced IAM system if config is provided or explicitly enabled
	if option.IamConfig != "" || option.EnableIam {
		configSource := "defaults"
		if option.IamConfig != "" {
			configSource = option.IamConfig
		}
		glog.V(1).Infof("Loading advanced IAM configuration from: %s", configSource)

		// Use FilerClient's GetCurrentFiler for HA-aware filer selection
		iamManager, err := loadIAMManagerFromConfig(option.IamConfig, func() string {
			return string(filerClient.GetCurrentFiler())
		}, func() string {
			return signingKey
		})
		if err != nil {
			glog.Errorf("Failed to load IAM configuration: %v", err)
		} else {
			if s3ApiServer.iam.credentialManager != nil {
				iamManager.SetUserStore(s3ApiServer.iam.credentialManager)
			}
			iamManager.SetFilerClient(s3ApiServer.withFilerClient)
			glog.V(1).Infof("IAM Manager loaded, creating integration")
			// Create S3 IAM integration with the loaded IAM manager
			// filerAddress not actually used, just for backward compatibility
			s3iam := NewS3IAMIntegration(iamManager, "")
			s3iam.uploadConditions = s3ApiServer.uploadConditions

			// Set IAM integration in server
			s3ApiServer.iamIntegration = s3iam

			// Set the integration in the traditional IAM for compatibility.
			// SetIAMIntegration no longer auto-enables auth — see the function comment.
			// Only force isAuthEnabled when the operator actually pointed us at an
			// IAM config file. Without one, EnableIam is the implicit mini default
			// and we must keep the "no credentials = allow all" startup behavior so
			// `docker run seaweedfs` works out of the box (fixes #9557).
			//
			// SetIAMIntegration also flushes the policies already loaded from the
			// credential store into this manager's engine. The earlier config
			// loads (the synchronous one in NewIdentityAccessManagementWithStore
			// and the async goroutine) may have run before iamIntegration was set,
			// in which case their syncRuntimePoliciesToIAMManager call was a no-op
			// and identities relying on policy_names would get AccessDenied.
			iam.SetIAMIntegration(s3iam)
			if option.IamConfig != "" {
				iam.EnableAuthEnforcement()
			}

			// Initialize STS HTTP handlers for AssumeRoleWithWebIdentity endpoint
			if stsService := iamManager.GetSTSService(); stsService != nil {
				s3ApiServer.stsHandlers = NewSTSHandlers(stsService, iam)
				s3ApiServer.applySTSSigningKeys()
				glog.V(1).Infof("STS HTTP handlers initialized for AssumeRoleWithWebIdentity")
			}

			glog.V(1).Infof("Advanced IAM system initialized successfully with HA filer support")
		}
	}

	s3ApiServer.applyTrustedProxies(util.GetViper())

	// Initialize embedded IAM API if enabled
	if option.EnableIam {
		s3ApiServer.embeddedIam = NewEmbeddedIamApi(s3ApiServer.credentialManager, iam, option.IamReadOnly)
		if option.IamReadOnly {
			glog.V(1).Infof("Embedded IAM API initialized in read-only mode (use -s3.iam.readOnly=false to enable write operations)")
		} else if iamPropagationEnabled {
			glog.V(1).Infof("Embedded IAM API initialized in writable mode (updates propagate to other S3 servers)")
		} else {
			glog.Warningf("Embedded IAM API initialized in writable mode but no master is configured; updates will not be propagated to other S3 servers")
		}
	}

	if option.Config != "" {
		grace.OnReload(func() {
			if err := s3ApiServer.iam.reloadS3ApiConfigurationFromFile(option.Config); err != nil {
				glog.Errorf("fail to load config file %s: %v", option.Config, err)
			} else {
				glog.V(1).Infof("Loaded %d identities from config file %s", len(s3ApiServer.iam.identities), option.Config)
			}
		})
	}

	// Refresh the JWT signing keys on SIGHUP so an operator can rotate them
	// without restarting; otherwise filer/volume auth stays stuck on the stale
	// key after a rotation.
	grace.OnReload(func() {
		util.LoadConfiguration("security", false)
		v := util.GetViper()
		s3ApiServer.filerGuard.ReloadSigningKeys("jwt.filer_signing")
		s3ApiServer.applySTSSigningKeys()
		s3ApiServer.applyTrustedProxies(v)
		util_http.ReloadJwtSigningReadConfig()
	})
	s3ApiServer.bucketRegistry = NewBucketRegistry(s3ApiServer)

	// Update IAM with the final filer client (already handled by SetFilerClient above,
	// but this reinforces it if we ever change the flow)
	s3ApiServer.iam.SetFilerClient(s3ApiServer.filerClient)
	if option.LocalFilerSocket == "" {
		if s3ApiServer.client, err = util_http.NewGlobalHttpClient(); err != nil {
			return nil, err
		}
	} else {
		s3ApiServer.client = &http.Client{
			Transport: &http.Transport{
				DialContext: func(ctx context.Context, _, addr string) (net.Conn, error) {
					conn, err := (&net.Dialer{}).DialContext(ctx, "unix", option.LocalFilerSocket)
					if err != nil {
						return util.OutboundDialContext(ctx, "tcp", addr)
					}
					return conn, nil
				},
			},
		}
	}

	s3ApiServer.registerRouter(router)

	s3ApiServer.notificationPublisher = s3ApiServer.newNotificationPublisher()
	s3ApiServer.notificationForwarder = s3ApiServer.newNotificationForwarder()
	s3ApiServer.loadNotificationTargets()
	go s3ApiServer.subscribeMetaEvents("s3", startTsNs, filer.DirectoryEtcRoot, s3ApiServer.watchedDirectories())

	// Start bucket size metrics collection in background
	go s3ApiServer.startBucketSizeMetricsLoop(context.Background())

	// Bring the bucket owner index up to date with pre-existing buckets
	go s3ApiServer.startBucketOwnerIndexBackfill()

	// Start the versioning reconciler that drains stranded .versions/
	// pointer-to-missing-file states without waiting for a client GET.
	s3ApiServer.versionsReconcilerStop = s3ApiServer.startVersioningReconciler()

	// Publish the key mode only once the server is fully constructed so a
	// failed construction cannot flip the mode of a running server.
	SetAllowBackslashInObjectKey(option.AllowBackslashInKey)

	return s3ApiServer, nil
}

// applyTrustedProxies reads [s3.trusted_proxies] from the security config and
// propagates the allowlist to the bucket policy engine, the IAM policy
// engine, and the IAM integration so aws:SourceIp honors forwarded headers
// only from configured trusted proxies.
func (s3a *S3ApiServer) applyTrustedProxies(v util.Configuration) {
	tp := s3a.iam.LoadTrustedProxies(v)
	if s3a.policyEngine != nil {
		s3a.policyEngine.engine.SetTrustedProxies(tp)
	}
	if s3a.iamIntegration != nil {
		s3a.iamIntegration.SetTrustedProxies(tp)
	}
}

// shutdownCleanupWait bounds how long Shutdown waits for failed writes' chunks
// to be deleted.
const shutdownCleanupWait = 10 * time.Second

func (s3a *S3ApiServer) Shutdown() {
	deadline := time.Now().Add(shutdownCleanupWait)
	if !s3a.orphanCleanups.Wait(shutdownCleanupWait) || !operation.WaitForChunkCleanups(time.Until(deadline)) {
		glog.Warningf("S3 shutdown: chunks of failed writes are still being deleted after %v", shutdownCleanupWait)
	}
	if s3a.versionsReconcilerStop != nil {
		s3a.versionsReconcilerStop()
	}
	if s3a.iam != nil {
		s3a.iam.Shutdown()
	}
	if s3a.notificationPublisher != nil {
		s3a.notificationPublisher.Close()
	}
	if s3a.notificationForwarder != nil {
		s3a.notificationForwarder.Close()
	}
}

// getFilerAddress returns the current active filer address
// Uses FilerClient's tracked current filer which is updated on successful operations
// This provides better availability than always using the first filer
func (s3a *S3ApiServer) getFilerAddress() pb.ServerAddress {
	if s3a.filerClient != nil {
		return s3a.filerClient.GetCurrentFiler()
	}
	// Fallback to first filer if filerClient not initialized
	if len(s3a.option.Filers) > 0 {
		return s3a.option.Filers[0]
	}
	glog.Warningf("getFilerAddress: no filer addresses available")
	return ""
}

// syncBucketPolicyToEngine syncs a bucket policy to the policy engine
// This helper method centralizes the logic for loading bucket policies into the engine
// to avoid duplication and ensure consistent error handling
func (s3a *S3ApiServer) syncBucketPolicyToEngine(bucket string, policyDoc *policy_engine.PolicyDocument) {
	if s3a.policyEngine == nil {
		return
	}

	if policyDoc != nil {
		if err := s3a.policyEngine.LoadBucketPolicyFromCache(bucket, policyDoc); err != nil {
			glog.Errorf("Failed to sync bucket policy for %s to policy engine: %v", bucket, err)
		}
	} else {
		// No policy - ensure it's removed from engine if it was there
		s3a.policyEngine.DeleteBucketPolicy(bucket)
	}
}

// checkPolicyWithEntry re-evaluates bucket policy with the object entry metadata.
// This is used by handlers after fetching the entry to enforce tag-based conditions
// like s3:ExistingObjectTag/<key>.
//
// Returns:
//   - s3err.ErrCode: ErrNone if allowed, ErrAccessDenied if denied
//   - bool: true if policy was evaluated (has policy for bucket), false if no policy
func (s3a *S3ApiServer) checkPolicyWithEntry(r *http.Request, bucket, object, action, principal string, objectEntry map[string][]byte) (s3err.ErrorCode, bool) {
	if s3a.policyEngine == nil {
		return s3err.ErrNone, false
	}

	// Skip if no policy for this bucket
	hasPolicy := s3a.policyEngine.HasPolicyForBucket(bucket)
	// glog.V(4).Infof("checkPolicyWithEntry: bucket=%s hasPolicy=%v", bucket, hasPolicy)
	if !hasPolicy {
		return s3err.ErrNone, false
	}

	// Upload handler rechecks use the same effective ACL conditions as authentication without changing the signed request.
	policyRequest, policyCode := putObjectACLPolicyRequest(r, Action(action), bucket, object)
	if policyCode != s3err.ErrNone {
		return policyCode, true
	}
	r = policyRequest

	identityRaw := GetIdentityFromContext(r)
	var identity *Identity
	if identityRaw != nil {
		if id, ok := identityRaw.(*Identity); ok {
			identity = id
		}
	}

	var claims map[string]interface{}
	if identity != nil {
		claims = identity.Claims
	}

	if principal == "" {
		principal = buildPrincipalARN(identity, r)
	}

	allowed, evaluated, err := s3a.policyEngine.EvaluatePolicy(bucket, object, action, principal, r, claims, objectEntry)
	if err != nil {
		glog.Errorf("checkPolicyWithEntry: error evaluating policy for %s/%s: %v", bucket, object, err)
		return s3err.ErrInternalError, true
	}

	if !evaluated {
		return s3err.ErrNone, false
	}

	if !allowed {
		glog.V(3).Infof("checkPolicyWithEntry: policy denied access to %s/%s for principal %s", bucket, object, principal)
		return s3err.ErrAccessDenied, true
	}

	return s3err.ErrNone, true
}

// readObjectEntry hands the policy engines the extended attributes of an
// object that was read. They take nil for tags not read yet, so an object
// without attributes is passed as one without tags.
func readObjectEntry(extended map[string][]byte) map[string][]byte {
	if extended == nil {
		return map[string][]byte{}
	}
	return extended
}

// recheckPolicyWithObjectEntry performs the second phase of policy evaluation after
// an object's entry is fetched. It extracts identity from context and checks for
// tag-based conditions like s3:ExistingObjectTag/<key>.
//
// Returns s3err.ErrNone if allowed, or an error code if denied or on error.
func (s3a *S3ApiServer) recheckPolicyWithObjectEntry(r *http.Request, bucket, object, action string, objectEntry map[string][]byte, handlerName string) s3err.ErrorCode {
	if objectEntry == nil {
		objectEntry = map[string][]byte{} // read, and without tags
	}
	recordServedObjectEntry(r, bucket, object, routeAction(action), objectEntry)
	if isAnonymousObjectRead(r) {
		// Refined like writeAnonymousAwareNotFound's masked miss, so a denied
		// existing key and a missing key answer alike on a malformed name.
		identity, _ := GetIdentityFromContext(r).(*Identity)
		return s3a.iam.refineDenialForBucketName(r, identity, s3a.authorizeAnonymousObjectRead(r, bucket, object, objectEntry))
	}
	if s3a.isVersionFileKey(object, objectEntry) {
		return s3err.ErrAccessDenied
	}
	identityRaw := GetIdentityFromContext(r)
	var identity *Identity
	if identityRaw != nil {
		var ok bool
		identity, ok = identityRaw.(*Identity)
		if !ok {
			glog.Errorf("%s: unexpected identity type in context for %s/%s", handlerName, bucket, object)
			return s3err.ErrInternalError
		}
	}
	principal := buildPrincipalARN(identity, r)
	errCode, bucketPolicyAllows := s3a.checkPolicyWithEntry(r, bucket, object, action, principal, objectEntry)
	if errCode != s3err.ErrNone || identity == nil || s3a.iam == nil {
		return errCode
	}
	// An Allow on the tags may have let the request in, and the object changed
	// since: what is left is what the identity itself may do.
	tagAllowAdmitted := !bucketPolicyAllows && s3a.policyEngine != nil &&
		s3a.policyEngine.HasExistingObjectTagCondition(bucket, policy_engine.PolicyEffectAllow)
	if !tagAllowAdmitted && !policy_engine.ObjectTagUseNoted(r.Context()) {
		return errCode
	}
	// The caller's own policies were decided on the object's tags at the
	// door; decide them again on the tags of the entry being served.
	policyReq, errCode := putObjectACLPolicyRequest(r, Action(action), bucket, object)
	if errCode != s3err.ErrNone {
		return errCode
	}
	policyReq = policyReq.WithContext(policy_engine.WithExistingObjectTags(policyReq.Context(), objectEntry))
	if tagAllowAdmitted {
		return s3a.iam.VerifyActionPermission(policyReq, identity, routeAction(action), bucket, object)
	}
	return s3a.iam.decideIdentity(policyReq, identity, Action(action), bucket, object, bucketPolicyAllows)
}

// routeAction returns the action that let a request in at its route, which is
// all a legacy identity has, for the S3 action a metadata handler rechecks.
func routeAction(action string) Action {
	switch {
	case !strings.HasPrefix(action, "s3:"):
		return Action(action)
	case strings.HasSuffix(action, "Acl") && strings.HasPrefix(action, "s3:Put"):
		return ACTION_WRITE_ACP
	case strings.HasSuffix(action, "Acl"):
		return ACTION_READ_ACP
	case strings.HasPrefix(action, "s3:Get"):
		return ACTION_READ
	default:
		return ACTION_TAGGING
	}
}

// checkVersionReadGrant enforces the version read grant AWS requires alongside
// a version-scoped action such as s3:GetObjectVersionAttributes. The check runs
// on a request shaped like a plain versioned GET so the s3:GetObjectVersion
// action resolves from the request instead of the caller's subresource, and a
// legacy Read grant still applies.
func (s3a *S3ApiServer) checkVersionReadGrant(r *http.Request, bucket, object, versionId string, objectEntry map[string][]byte) s3err.ErrorCode {
	versionReadReq := objectKeyPolicyRequest(r, http.MethodGet, bucket, object, versionId)
	if errCode := s3a.checkFurtherGrant(versionReadReq, bucket, object, ACTION_READ, objectEntry); errCode != s3err.ErrNone {
		return errCode
	}
	return s3a.recheckPolicyWithObjectEntry(versionReadReq, bucket, object, ACTION_READ, objectEntry, "checkVersionReadGrant")
}

// checkFurtherGrant decides an action the request needs besides the one its route
// authorized. As there, the bucket policy or the identity's own policies can allow it.
func (s3a *S3ApiServer) checkFurtherGrant(r *http.Request, bucket, object string, action Action, objectEntry map[string][]byte) s3err.ErrorCode {
	identity, _ := GetIdentityFromContext(r).(*Identity)
	if identity == nil {
		return s3err.ErrNone
	}
	if !identity.allowsPermissionBoundary(r, action, bucket, object) {
		return s3err.ErrAccessDenied
	}
	objectEntry = readObjectEntry(objectEntry)
	errCode, bucketPolicyAllows := s3a.checkPolicyWithEntry(r, bucket, object, string(action), "", objectEntry)
	if errCode != s3err.ErrNone {
		return errCode
	}
	r = r.WithContext(policy_engine.WithExistingObjectTags(r.Context(), objectEntry))
	return s3a.iam.decideIdentity(r, identity, action, bucket, object, bucketPolicyAllows)
}

// recheckCopySourcePolicy repeats the source object's policy check once its
// entry is fetched, so conditions on the object's existing tags apply to a
// CopyObject / UploadPartCopy / RenameObject source the same way they do to a
// plain GET. The synthesized GET keeps the destination's request shape (PUT,
// partNumber, ...) from resolving a different action.
func (s3a *S3ApiServer) recheckCopySourcePolicy(r *http.Request, bucket, object, versionId string, objectEntry map[string][]byte, handlerName string) s3err.ErrorCode {
	keyReq := objectKeyPolicyRequest(r, http.MethodGet, bucket, object, versionId)
	return s3a.recheckPolicyWithObjectEntry(keyReq, bucket, object, string(ACTION_READ), objectEntry, handlerName)
}

// recheckTagConditionedPolicyWithLookup repeats policy evaluation with the
// object's entry in hand so s3:ExistingObjectTag conditions apply to
// operations that did not otherwise fetch the entry. It only does the extra
// lookup when the bucket has a policy or the key may name a version file;
// entry misses return ErrNone because the handler reports its own NoSuchKey.
func (s3a *S3ApiServer) recheckTagConditionedPolicyWithLookup(r *http.Request, bucket, object, versionId, action, handlerName string) s3err.ErrorCode {
	if (s3a.policyEngine == nil || !s3a.policyEngine.HasPolicyForBucket(bucket)) && !s3a.hasVersionFileShape(object) {
		return s3err.ErrNone
	}
	entry, err := s3a.resolveObjectEntry(bucket, object, versionId)
	if err != nil {
		// The tag conditions cannot be evaluated without the entry; failing
		// open would let a tag-gated Deny slip through a transient miss.
		if errors.Is(err, filer_pb.ErrNotFound) || status.Code(err) == codes.NotFound {
			return s3err.ErrNone
		}
		glog.Errorf("%s: recheck lookup for %s/%s failed: %v", handlerName, bucket, object, err)
		return s3err.ErrInternalError
	}
	if entry == nil {
		return s3err.ErrNone
	}
	return s3a.recheckPolicyWithObjectEntry(r, bucket, object, action, entry.Extended, handlerName)
}

// checkVersionFileWrite refuses a write whose key is too long, is a stored version's
// physical path, which would replace that version's content in place, or lies
// below one, which would turn the version into a directory. Nothing may lie below
// v_null either, where a delete of the null version stores its marker.
func (s3a *S3ApiServer) checkVersionFileWrite(bucket, object, handlerName string) s3err.ErrorCode {
	key := NormalizeObjectKey(object)
	if len(key) > MaxS3ObjectKeyLength {
		return s3err.ErrKeyTooLongError
	}
	if !strings.Contains(key, VersionsFolder+"/"+s3a.getVersionFileName("")) {
		return s3err.ErrNone
	}
	if strings.Contains(key, VersionsFolder+"/"+s3a.getVersionFileName("null")+"/") {
		return s3err.ErrAccessDenied
	}
	key = strings.TrimSuffix(key, "/")
	for end, c := range key + "/" {
		if c != '/' || !s3a.hasVersionFileShape(key[:end]) {
			continue
		}
		entry, err := s3a.lookupVersionFile(bucket, key[:end])
		if err != nil {
			if errors.Is(err, filer_pb.ErrNotFound) || status.Code(err) == codes.NotFound {
				continue
			}
			glog.Errorf("%s: version file lookup for %s/%s failed: %v", handlerName, bucket, object, err)
			return s3err.ErrInternalError
		}
		if s3a.isVersionFileKey(key[:end], entry.GetExtended()) || end < len(key) && versionIdFromEntry(entry) != "" {
			return s3err.ErrAccessDenied
		}
	}
	return s3err.ErrNone
}

// lookupVersionFile reads the entry at a key of the shape "<object>.versions/v_<id>"
// on the owner of <object>, where versions commit.
func (s3a *S3ApiServer) lookupVersionFile(bucket, key string) (*filer_pb.Entry, error) {
	dir, name := util.NewFullPath(s3a.bucketDir(bucket), key).DirAndName()
	logicalObject := strings.TrimSuffix(strings.TrimSuffix(key, "/"+name), VersionsFolder)
	entry, err := s3a.getObjectScopedEntryRoutedByKey(bucket, logicalObject, dir, name)
	if errors.Is(err, filer_pb.ErrNotFound) || status.Code(err) == codes.NotFound {
		// The routed lookup may have answered from a replica, whose miss proves nothing.
		if owner := s3a.routableWriteOwner(bucket, logicalObject); owner != "" {
			return s3a.lookupEntryOnFiler(context.Background(), owner, dir, name)
		}
	}
	return entry, err
}

// recheckPolicyForKeyWithLookup re-decides a first-phase deny on one key for a
// synthesized method, resolving the entry the way the read path does (versions
// included) so s3:ExistingObjectTag conditions see the object's real tags.
// Unlike the deny-side rechecks, an indeterminate result does not grant: the
// caller reports the original verdict (see recheckedErrorCode), so only a statement that
// matches with tags in hand can turn a deny into an allow, and a missed lookup
// never widens access or reveals whether the key exists.
func (s3a *S3ApiServer) recheckPolicyForKeyWithLookup(r *http.Request, method, bucket, object, versionId, action, handlerName string) s3err.ErrorCode {
	if s3a.policyEngine == nil || !s3a.policyEngine.HasPolicyForBucket(bucket) {
		return s3err.ErrAccessDenied
	}
	// The first phase applied the permission boundary before any bucket policy.
	identity, _ := GetIdentityFromContext(r).(*Identity)
	if identity != nil && !identity.allowsPermissionBoundary(nil, Action(action), bucket, object) {
		return s3err.ErrAccessDenied
	}
	versioningState, err := s3a.getVersioningState(bucket)
	if err != nil {
		glog.Errorf("%s: recheck versioning state for %s: %v", handlerName, bucket, err)
		return s3err.ErrAccessDenied
	}
	entry, err := s3a.resolveCopySourceEntry(bucket, object, versionId, versioningState)
	entry = prefixObjectSource(entry, object)
	if err != nil || entry == nil {
		return s3err.ErrAccessDenied
	}
	keyReq := objectKeyPolicyRequest(r, method, bucket, object, versionId)
	keyReq = keyReq.WithContext(policy_engine.WithExistingObjectTags(keyReq.Context(), readObjectEntry(entry.Extended)))
	errCode, checked := s3a.checkPolicyWithEntry(keyReq, bucket, object, action, "", readObjectEntry(entry.Extended))
	if errCode != s3err.ErrNone || !checked {
		return s3err.ErrAccessDenied
	}
	// A bucket-policy Allow never overrides an explicit Deny in the caller's
	// own attached or session policies — the first phase applied that veto,
	// so the tag-aware recheck must too.
	if s3a.iam != nil {
		return s3a.iam.explicitDenyByApplicablePolicies(keyReq, identity, Action(action), bucket, object)
	}
	return s3err.ErrNone
}

// recheckedErrorCode is the answer to a request that was refused with errCode before its
// recheck: the recheck can allow it or fail, and its refusal leaves errCode as it is.
func recheckedErrorCode(errCode, recheck s3err.ErrorCode) s3err.ErrorCode {
	if recheck == s3err.ErrNone || recheck == s3err.ErrInternalError {
		return recheck
	}
	return errCode
}

// classifyDomainNames classifies domains into path-style and virtual-host style domains.
// A domain is considered path-style if:
//  1. It contains a dot (has subdomains)
//  2. Its parent domain is also in the list of configured domains
//
// For example, if domains are ["s3.example.com", "develop.s3.example.com"],
// then "develop.s3.example.com" is path-style (parent "s3.example.com" is in the list),
// while "s3.example.com" is virtual-host style.
func classifyDomainNames(configured []string) (pathStyleDomains, virtualHostDomains []string) {
	var domainNames []string
	for _, domainName := range configured {
		if domainName = strings.TrimSpace(domainName); domainName != "" {
			domainNames = append(domainNames, domainName)
		}
	}
	for _, domainName := range domainNames {
		parts := strings.SplitN(domainName, ".", 2)
		if len(parts) == 2 && slices.Contains(domainNames, parts[1]) {
			// This is a subdomain and its parent is also in the list
			// Register as path-style: domain.com/bucket/object
			pathStyleDomains = append(pathStyleDomains, domainName)
		} else {
			// This is a top-level domain or its parent is not in the list
			// Register as virtual-host style: bucket.domain.com/object
			virtualHostDomains = append(virtualHostDomains, domainName)
		}
	}
	return pathStyleDomains, virtualHostDomains
}

// handleCORSOriginValidation handles the common CORS origin validation logic
func (s3a *S3ApiServer) handleCORSOriginValidation(w http.ResponseWriter, r *http.Request) bool {
	origin := r.Header.Get("Origin")
	if origin != "" {
		if len(s3a.option.AllowedOrigins) == 0 || s3a.option.AllowedOrigins[0] == "*" {
			origin = "*"
		} else {
			originFound := false
			for _, allowedOrigin := range s3a.option.AllowedOrigins {
				if origin == allowedOrigin {
					originFound = true
					break
				}
			}
			if !originFound {
				writeFailureResponse(w, r, http.StatusForbidden)
				return false
			}
		}
	}

	w.Header().Set("Access-Control-Allow-Origin", origin)
	w.Header().Set("Access-Control-Expose-Headers", "*")
	w.Header().Set("Access-Control-Allow-Methods", "*")
	w.Header().Set("Access-Control-Allow-Headers", "*")
	w.Header().Set("Access-Control-Allow-Credentials", "true")
	return true
}

// UnifiedPostHandler handles authenticated POST requests to the root path
// It inspects the Action parameter to dispatch to either STS or IAM handlers
func (s3a *S3ApiServer) UnifiedPostHandler(w http.ResponseWriter, r *http.Request) {
	// Failures on this route answer in the IAM/STS query-protocol envelope
	// unless the request was actually signed for s3.
	r, reqID := request_id.Ensure(r)
	writeQueryError := func(iamCode string, s3Code s3err.ErrorCode) {
		if _, service := RequestSigningScope(r); service == "s3" {
			s3err.WriteErrorResponse(w, r, s3Code)
			return
		}
		writeIamErrorResponse(w, r, reqID, &iamError{Code: iamCode, Error: errors.New(s3err.GetAPIError(s3Code).Description)})
	}

	// 1. Authenticate (preserves body)
	r = EnsureIdentityHolder(r) // for the access key
	since := s3a.iam.inFlightGeneration()
	identity, errCode := s3a.iam.AuthSignatureOnly(r)
	if errCode != s3err.ErrNone {
		writeQueryError(iamAuthErrorCode(errCode), errCode)
		return
	}
	// Always set identity in context when non-nil to ensure downstream handlers have access
	s3a.iam.abortWhenIdentityGone(func(w http.ResponseWriter, r *http.Request) {
		s3a.serveAuthenticatedPost(w, r, writeQueryError)
	}, identity, since)(w, r.WithContext(recordIdentityInContext(r, identity)))
}

// serveAuthenticatedPost is UnifiedPostHandler for a request that has its caller in the context.
func (s3a *S3ApiServer) serveAuthenticatedPost(w http.ResponseWriter, r *http.Request, writeQueryError func(iamCode string, s3Code s3err.ErrorCode)) {
	// 2. Parse Form to get Action
	// Save the body first so we can restore it for STS handler signature verification
	var bodyBytes []byte
	if r.Body != nil {
		var err error
		bodyBytes, err = readRequestBody(r, iamRequestBodyLimit)
		if err != nil {
			glog.Errorf("failed to read request body: %v", err)
			writeQueryError("InvalidInput", s3err.ErrInvalidRequest)
			return
		}
		r.Body.Close()
		// Restore body for ParseForm
		r.Body = io.NopCloser(bytes.NewBuffer(bodyBytes))
	}

	if err := r.ParseForm(); err != nil {
		writeQueryError("InvalidInput", s3err.ErrInvalidRequest)
		return
	}

	// Restore body again for downstream handlers (STS needs it for signature verification)
	if bodyBytes != nil {
		r.Body = io.NopCloser(bytes.NewBuffer(bodyBytes))
	}

	// 3. Dispatch
	action := r.Form.Get("Action")
	if strings.HasPrefix(action, "AssumeRole") || action == "GetCallerIdentity" || action == "GetFederationToken" {
		// STS
		if s3a.stsHandlers == nil {
			s3err.WriteErrorResponse(w, r, s3err.ErrServiceUnavailable)
			return
		}
		// AssumeRoleWithWebIdentity/WithLDAPIdentity carry no SigV4 caller, so
		// there may be none here; the STS handlers record their own caller.
		s3a.stsHandlers.HandleSTSRequest(w, r)
	} else {
		// IAM
		// IAM API requests must be authenticated - reject nil identity
		if GetIdentityFromContext(r) == nil {
			writeQueryError("AccessDenied", s3err.ErrAccessDenied)
			return
		}

		r, errCode := s3a.iam.authorizeIamRequest(r)
		if errCode != s3err.ErrNone {
			writeQueryError(iamAuthErrorCode(errCode), errCode)
			return
		}

		// Call Limit middleware + DoActions
		handler, _ := s3a.cb.Limit(s3a.embeddedIam.DoActions, ACTION_WRITE)
		handler.ServeHTTP(w, r)
	}
}

// continueEmptyUpload sends the 100 Continue that an upload with an empty body
// asked for. net/http sends it when the body is read, so not for an empty one.
// botocore before 1.43.77 then reads the status of the next upload on the
// connection wrong, waits for its response until it times out, and uploads
// again.
func continueEmptyUpload(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ContentLength == 0 && r.Proto == "HTTP/1.1" && strings.EqualFold(r.Header.Get("Expect"), "100-continue") {
			w.WriteHeader(http.StatusContinue)
		}
		next.ServeHTTP(w, r)
	})
}

// registerRouter also returns the routers it mounts behind a matcher function,
// which router.Walk does not see.
func (s3a *S3ApiServer) registerRouter(router *mux.Router) (mounted []*mux.Router) {
	// before anything that looks at the address of the client
	router.Use(s3a.acceptForwarded)
	// before anything that may answer the request
	router.Use(continueEmptyUpload)
	router.Use(util_http.EscapeSemicolonsInQuery)
	// a request naming two subresources routes one way and authorizes another;
	// reject it rather than guess
	router.Use(rejectAmbiguousSubresource)
	router.Use(OneValuePerHeader)
	// API Router
	apiRouter := router.PathPrefix("/").Subrouter()
	apiRouter.Use(request_id.Middleware)

	// S3 Tables API endpoint
	// POST / with X-Amz-Target: S3Tables.<OperationName>
	// plus REST-style endpoints for AWS CLI
	mounted = append(mounted, s3a.registerS3TablesRoutes(apiRouter))

	// Health probes
	apiRouter.Methods(http.MethodGet, http.MethodHead).Path("/status").HandlerFunc(s3a.StatusHandler)
	apiRouter.Methods(http.MethodGet, http.MethodHead).Path("/healthz").HandlerFunc(s3a.StatusHandler)
	apiRouter.Methods(http.MethodGet, http.MethodHead).Path("/readyz").HandlerFunc(s3a.StatusHandler)

	// Object path pattern with (?s) flag to match newlines in object keys
	const objectPath = "/{object:(?s).+}"

	// CORS preflight for service-level requests, answered from the global
	// AllowedOrigins rather than a bucket's CORS configuration
	serviceOptionsHandler := func(w http.ResponseWriter, r *http.Request) {
		if s3a.handleCORSOriginValidation(w, r) {
			writeSuccessResponseEmpty(w, r)
		}
	}
	// A path-style bucket router would take the health probe paths as bucket
	// names, so their preflight is registered ahead of each one
	const healthProbePath = "/{probe:status|healthz|readyz}"

	forwardedHost := apiRouter.MatcherFunc(matchForwardedHost).Subrouter()
	forwardedHost.Use(markVirtualHostRoute)
	routers := []*mux.Router{forwardedHost}
	if s3a.option.DomainName != "" {
		domainNames := strings.Split(s3a.option.DomainName, ",")
		pathStyleDomains, virtualHostDomains := classifyDomainNames(domainNames)

		// Register path-style domains
		for _, domain := range pathStyleDomains {
			apiRouter.Host(domain).Methods(http.MethodOptions).Path(healthProbePath).HandlerFunc(serviceOptionsHandler)
			routers = append(routers, apiRouter.Host(domain).PathPrefix("/{bucket}").Subrouter())
			apiRouter.Host(domain).
				Methods(http.MethodGet).
				Path("/").
				HandlerFunc(track(s3a.iam.Auth(s3a.ListBucketsHandler, ACTION_LIST), "LIST"))
		}

		// Register virtual-host style domains
		for _, virtualHost := range virtualHostDomains {
			bucket := apiRouter.Host(fmt.Sprintf("%s.%s", "{bucket:.+}", virtualHost)).MatcherFunc(isNotForwarded).Subrouter()
			bucket.Use(markVirtualHostRoute)
			routers = append(routers, bucket)
		}
	}
	// Always register a Host-less path-style catch-all last so requests that
	// arrive via an IP, an unlisted hostname, or a reverse proxy that rewrites
	// the Host header still match bucket routes. Host-specific routers above
	// take precedence because they were registered first.
	apiRouter.Methods(http.MethodOptions).Path(healthProbePath).HandlerFunc(serviceOptionsHandler)
	routers = append(routers, apiRouter.PathPrefix("/{bucket}").Subrouter())

	// Get CORS middleware instance with caching
	corsMiddleware := s3a.getCORSMiddleware()

	for _, bucket := range routers {
		// Reject `..`/`.`/NUL in {bucket} or {object} vars before any handler
		// runs. SkipClean(true) keeps `..` in the matched path; the filer would
		// otherwise collapse it via filepath.Join and cross bucket boundaries.
		bucket.Use(validateRequestPath)
		bucket.Use(s3a.forwardToFilerGroup)

		// Apply CORS middleware to bucket routers for automatic CORS header handling
		bucket.Use(corsMiddleware.Handler)
		bucket.Use(s3a.noteBucket)

		// Bucket-specific OPTIONS handler for CORS preflight requests
		// No path matcher, so it also catches the path-style bucket root (/bucket),
		// which PathPrefix("/") would miss, as well as /bucket/ and /bucket/object
		bucket.Methods(http.MethodOptions).HandlerFunc(corsMiddleware.HandleOptionsRequest)

		// each case should follow the next rule:
		// - requesting object with query must precede any other methods
		// - requesting object must precede any methods with buckets
		// - requesting bucket with query must precede raw methods with buckets
		// - requesting bucket must be processed in the end

		// The routes of an object have a router of their own, so the path is matched
		// once for all of them. A subrouter would match it again in every route,
		// including those of other methods.
		objectRouter := func() *mux.Router {
			object := mux.NewRouter()
			bucket.Path(objectPath).MatcherFunc(object.Match)
			mounted = append(mounted, object)
			return object
		}

		// objects with query

		object := objectRouter()
		// CopyObjectPart
		object.Methods(http.MethodPut).HeadersRegexp("X-Amz-Copy-Source", `(?i).*?(\/|%2F).*?`).HandlerFunc(track(s3a.iam.Auth(s3a.cb.LimitObjectData(s3a.CopyObjectPartHandler, ACTION_WRITE, memoryPressureWrite)), "PUT")).Queries("partNumber", "{partNumber:[0-9]+}", "uploadId", "{uploadId:.*}")
		// PutObjectPart
		object.Methods(http.MethodPut).HandlerFunc(track(s3a.iam.Auth(s3a.cb.LimitObjectData(s3a.PutObjectPartHandler, ACTION_WRITE, memoryPressureWrite)), "PUT")).Queries("partNumber", "{partNumber:[0-9]+}", "uploadId", "{uploadId:.*}")
		// A distinct operation makes an old gateway reject the request rather
		// than silently writing it to the bucket's default collection.
		object.Methods(http.MethodPost).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.putMountSSES3Object, ACTION_WRITE)), "POST")).Queries(MountSSES3CollectionQuery, "{expectedCollection:.*}")
		// CompleteMultipartUpload
		object.Methods(http.MethodPost).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.CompleteMultipartUploadHandler, ACTION_WRITE)), "POST")).Queries("uploadId", "{uploadId:.*}")
		// NewMultipartUpload
		object.Methods(http.MethodPost).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.NewMultipartUploadHandler, ACTION_WRITE)), "POST")).Queries("uploads", "")
		// AbortMultipartUpload
		object.Methods(http.MethodDelete).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.AbortMultipartUploadHandler, ACTION_WRITE)), "DELETE")).Queries("uploadId", "{uploadId:.*}")
		// GetPart; partNumber is checked by the handler so a ?part request never falls through to ListParts
		object.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.LimitObjectData(s3a.GetPartHandler, ACTION_READ, memoryPressureRead)), "GET")).Queries("part", "", "uploadId", "{uploadId:.*}")
		// ListObjectParts
		object.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.ListObjectPartsHandler, ACTION_READ)), "GET")).Queries("uploadId", "{uploadId:.*}")
		// ListMultipartUploads
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.ListMultipartUploadsHandler, ACTION_READ)), "GET")).Queries("uploads", "")

		// The other object routes follow ListMultipartUploads, so they need a second
		// router.
		object = objectRouter()

		// GetObjectAttributes
		object.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.GetObjectAttributesHandler, ACTION_READ)), "GET")).Queries("attributes", "")
		// GetObjectTagging
		object.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.GetObjectTaggingHandler, ACTION_READ)), "GET")).Queries("tagging", "")
		// PutObjectTagging
		object.Methods(http.MethodPut).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.PutObjectTaggingHandler, ACTION_TAGGING)), "PUT")).Queries("tagging", "")
		// DeleteObjectTagging
		object.Methods(http.MethodDelete).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.DeleteObjectTaggingHandler, ACTION_TAGGING)), "DELETE")).Queries("tagging", "")

		// RenameObject
		object.Methods(http.MethodPut).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.RenameObjectHandler, ACTION_WRITE)), "PUT")).Queries("renameObject", "")

		// PutObjectACL
		object.Methods(http.MethodPut).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.PutObjectAclHandler, ACTION_WRITE_ACP)), "PUT")).Queries("acl", "")
		// PutObjectRetention
		object.Methods(http.MethodPut).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.PutObjectRetentionHandler, ACTION_PUT_OBJECT_RETENTION)), "PUT")).Queries("retention", "")
		// PutObjectLegalHold
		object.Methods(http.MethodPut).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.PutObjectLegalHoldHandler, ACTION_PUT_OBJECT_LEGAL_HOLD)), "PUT")).Queries("legal-hold", "")

		// GetObjectACL
		object.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.GetObjectAclHandler, ACTION_READ_ACP)), "GET")).Queries("acl", "")
		// GetObjectRetention
		object.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.GetObjectRetentionHandler, ACTION_GET_OBJECT_RETENTION)), "GET")).Queries("retention", "")
		// GetObjectLegalHold
		object.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.GetObjectLegalHoldHandler, ACTION_GET_OBJECT_LEGAL_HOLD)), "GET")).Queries("legal-hold", "")

		// objects with query

		// raw objects

		// HeadObject
		object.Methods(http.MethodHead).HandlerFunc(track(s3a.AuthWithPublicRead(func(w http.ResponseWriter, r *http.Request) {
			limitedHandler, _ := s3a.cb.Limit(s3a.HeadObjectHandler, ACTION_READ)
			limitedHandler(w, r)
		}, ACTION_READ), "GET"))

		// GetObject, but directory listing is not supported
		object.Methods(http.MethodGet).HandlerFunc(track(s3a.AuthWithPublicRead(refuseObjectSubresource(func(w http.ResponseWriter, r *http.Request) {
			limitedHandler, _ := s3a.cb.LimitObjectData(s3a.GetObjectHandler, ACTION_READ, memoryPressureRead)
			limitedHandler(w, r)
		}), ACTION_READ), "GET"))

		// CopyObject
		object.Methods(http.MethodPut).HeadersRegexp("X-Amz-Copy-Source", `(?i).*?(\/|%2F).*?`).HandlerFunc(track(s3a.iam.Auth(s3a.cb.LimitObjectData(refuseObjectSubresource(s3a.CopyObjectHandler), ACTION_WRITE, memoryPressureWrite)), "COPY"))
		// PutObject
		object.Methods(http.MethodPut).HandlerFunc(track(s3a.iam.Auth(s3a.cb.LimitObjectData(refuseObjectSubresource(s3a.PutObjectHandler), ACTION_WRITE, memoryPressureWrite)), "PUT"))
		// DeleteObject
		object.Methods(http.MethodDelete).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(refuseObjectSubresource(s3a.DeleteObjectHandler), ACTION_WRITE)), "DELETE"))

		// raw objects

		// buckets with query

		// DeleteMultipleObjects
		bucket.Methods(http.MethodPost).HandlerFunc(track(s3a.iam.Auth(s3a.cb.LimitBeforeAuth(s3a.DeleteMultipleObjectsHandler, ACTION_WRITE)), "DELETE")).Queries("delete", "")

		// GetBucketACL
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.GetBucketAclHandler, ACTION_READ_ACP)), "GET")).Queries("acl", "")
		// PutBucketACL
		bucket.Methods(http.MethodPut).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.PutBucketAclHandler, ACTION_WRITE_ACP)), "PUT")).Queries("acl", "")

		// GetBucketPolicy
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.GetBucketPolicyHandler, ACTION_READ)), "GET")).Queries("policy", "")
		// PutBucketPolicy
		bucket.Methods(http.MethodPut).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.PutBucketPolicyHandler, ACTION_PUT_BUCKET_POLICY)), "PUT")).Queries("policy", "")
		// DeleteBucketPolicy
		bucket.Methods(http.MethodDelete).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.DeleteBucketPolicyHandler, ACTION_DELETE_BUCKET_POLICY)), "DELETE")).Queries("policy", "")

		// GetBucketCors
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.GetBucketCorsHandler, ACTION_READ)), "GET")).Queries("cors", "")
		// PutBucketCors
		bucket.Methods(http.MethodPut).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.PutBucketCorsHandler, ACTION_PUT_BUCKET_CORS)), "PUT")).Queries("cors", "")
		// DeleteBucketCors
		bucket.Methods(http.MethodDelete).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.DeleteBucketCorsHandler, ACTION_DELETE_BUCKET_CORS)), "DELETE")).Queries("cors", "")

		// GetBucketLifecycleConfiguration
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.GetBucketLifecycleConfigurationHandler, ACTION_READ)), "GET")).Queries("lifecycle", "")
		// PutBucketLifecycleConfiguration
		bucket.Methods(http.MethodPut).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.PutBucketLifecycleConfigurationHandler, ACTION_ADMIN)), "PUT")).Queries("lifecycle", "")
		// DeleteBucketLifecycleConfiguration
		bucket.Methods(http.MethodDelete).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.DeleteBucketLifecycleHandler, ACTION_ADMIN)), "DELETE")).Queries("lifecycle", "")

		// GetBucketLocation
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.GetBucketLocationHandler, ACTION_READ)), "GET")).Queries("location", "")

		// GetBucketRequestPayment
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.GetBucketRequestPaymentHandler, ACTION_READ)), "GET")).Queries("requestPayment", "")
		// PutBucketRequestPayment
		bucket.Methods(http.MethodPut).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.PutBucketRequestPaymentHandler, ACTION_ADMIN)), "PUT")).Queries("requestPayment", "")

		// Static bucket configuration endpoints for AWS-SDK compatibility
		// GetBucketPolicyStatus
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.GetBucketPolicyStatusHandler, ACTION_READ)), "GET")).Queries("policyStatus", "")
		// GetBucketAccelerateConfiguration
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.GetBucketAccelerateConfigurationHandler, ACTION_READ)), "GET")).Queries("accelerate", "")
		// PutBucketAccelerateConfiguration
		bucket.Methods(http.MethodPut).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.PutBucketAccelerateConfigurationHandler, ACTION_ADMIN)), "PUT")).Queries("accelerate", "")
		// GetBucketLogging
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.GetBucketLoggingHandler, ACTION_READ)), "GET")).Queries("logging", "")
		// GetBucketNotificationConfiguration
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.GetBucketNotificationConfigurationHandler, ACTION_READ)), "GET")).Queries("notification", "")
		// PutBucketNotificationConfiguration
		bucket.Methods(http.MethodPut).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.PutBucketNotificationConfigurationHandler, ACTION_ADMIN)), "PUT")).Queries("notification", "")
		// GetBucketReplication
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.GetBucketReplicationHandler, ACTION_READ)), "GET")).Queries("replication", "")
		// GetBucketWebsite
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.GetBucketWebsiteHandler, ACTION_READ)), "GET")).Queries("website", "")

		// GetBucketVersioning
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.GetBucketVersioningHandler, ACTION_READ)), "GET")).Queries("versioning", "")
		bucket.Methods(http.MethodPut).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.PutBucketVersioningHandler, ACTION_PUT_BUCKET_VERSIONING)), "PUT")).Queries("versioning", "")

		// GetObjectLockConfiguration / PutObjectLockConfiguration (bucket-level operations)
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.GetObjectLockConfigurationHandler, ACTION_GET_BUCKET_OBJECT_LOCK_CONFIG)), "GET")).Queries("object-lock", "")
		bucket.Methods(http.MethodPut).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.PutObjectLockConfigurationHandler, ACTION_PUT_BUCKET_OBJECT_LOCK_CONFIG)), "PUT")).Queries("object-lock", "")

		// GetBucketTagging
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.GetBucketTaggingHandler, ACTION_TAGGING)), "GET")).Queries("tagging", "")
		bucket.Methods(http.MethodPut).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.PutBucketTaggingHandler, ACTION_TAGGING)), "PUT")).Queries("tagging", "")
		bucket.Methods(http.MethodDelete).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.DeleteBucketTaggingHandler, ACTION_TAGGING)), "DELETE")).Queries("tagging", "")

		// GetBucketEncryption
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.GetBucketEncryptionHandler, ACTION_ADMIN)), "GET")).Queries("encryption", "")
		bucket.Methods(http.MethodPut).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.PutBucketEncryptionHandler, ACTION_ADMIN)), "PUT")).Queries("encryption", "")
		bucket.Methods(http.MethodDelete).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.DeleteBucketEncryptionHandler, ACTION_ADMIN)), "DELETE")).Queries("encryption", "")

		// GetPublicAccessBlockHandler
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.GetPublicAccessBlockHandler, ACTION_ADMIN)), "GET")).Queries("publicAccessBlock", "")
		bucket.Methods(http.MethodPut).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.PutPublicAccessBlockHandler, ACTION_ADMIN)), "PUT")).Queries("publicAccessBlock", "")
		bucket.Methods(http.MethodDelete).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.DeletePublicAccessBlockHandler, ACTION_ADMIN)), "DELETE")).Queries("publicAccessBlock", "")

		// Empty bucket configuration stubs for AWS-SDK compatibility (analytics, inventory, intelligent-tiering, metrics)
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.GetAnalyticsConfiguration, ACTION_READ)), "GET")).Queries("analytics", "", "id", "{id:.*}")
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.ListBucketAnalyticsConfigurations, ACTION_READ)), "GET")).Queries("analytics", "")
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.GetInventoryConfiguration, ACTION_READ)), "GET")).Queries("inventory", "", "id", "{id:.*}")
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.ListBucketInventoryConfigurations, ACTION_READ)), "GET")).Queries("inventory", "")
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.GetIntelligentTieringConfiguration, ACTION_READ)), "GET")).Queries("intelligent-tiering", "", "id", "{id:.*}")
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.ListBucketIntelligentTieringConfigurations, ACTION_READ)), "GET")).Queries("intelligent-tiering", "")
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.GetMetricsConfiguration, ACTION_READ)), "GET")).Queries("metrics", "", "id", "{id:.*}")
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.ListBucketMetricsConfigurations, ACTION_READ)), "GET")).Queries("metrics", "")

		// ListObjectsV2
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.AuthWithPublicRead(func(w http.ResponseWriter, r *http.Request) {
			limitedHandler, _ := s3a.cb.Limit(s3a.ListObjectsV2Handler, ACTION_LIST)
			limitedHandler(w, r)
		}, ACTION_LIST), "LIST")).Queries("list-type", "2")

		// ListObjectVersions
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.ListObjectVersionsHandler, ACTION_LIST)), "LIST")).Queries("versions", "")

		// buckets with query
		// PutBucketOwnershipControls
		bucket.Methods(http.MethodPut).HandlerFunc(track(s3a.iam.Auth(s3a.PutBucketOwnershipControls, ACTION_ADMIN), "PUT")).Queries("ownershipControls", "")

		//GetBucketOwnershipControls
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.GetBucketOwnershipControls, ACTION_READ), "GET")).Queries("ownershipControls", "")

		//DeleteBucketOwnershipControls
		bucket.Methods(http.MethodDelete).HandlerFunc(track(s3a.iam.Auth(s3a.DeleteBucketOwnershipControls, ACTION_ADMIN), "DELETE")).Queries("ownershipControls", "")

		// PutBucketDefaultStorageClass
		bucket.Methods(http.MethodPut).HandlerFunc(track(s3a.iam.Auth(s3a.PutBucketDefaultStorageClassHandler, ACTION_ADMIN), "PUT")).Queries("default-storage-class", "")

		// GetBucketDefaultStorageClass
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.GetBucketDefaultStorageClassHandler, ACTION_READ), "GET")).Queries("default-storage-class", "")

		// SeaweedFS extension: bucket quota subresource
		// PUT /{bucket}?seaweedfs-quota — set bucket quota (s3:PutBucketQuota)
		// GET /{bucket}?seaweedfs-quota — get bucket quota (s3:GetBucketQuota)
		// Authenticated via SigV4, authorized via dedicated IAM permissions.
		bucket.Methods(http.MethodPut).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.PutBucketQuotaHandler, ACTION_PUT_BUCKET_QUOTA)), "PUT")).Queries("seaweedfs-quota", "")
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.GetBucketQuotaHandler, ACTION_GET_BUCKET_QUOTA)), "GET")).Queries("seaweedfs-quota", "")

		// raw buckets

		// PostPolicy
		bucket.Methods(http.MethodPost).HeadersRegexp("Content-Type", "multipart/form-data*").HandlerFunc(track(s3a.iam.AuthPostPolicy(s3a.PostPolicyBucketHandler, ACTION_WRITE), "POST"))

		// HeadBucket
		bucket.Methods(http.MethodHead).HandlerFunc(track(s3a.AuthWithPublicRead(func(w http.ResponseWriter, r *http.Request) {
			limitedHandler, _ := s3a.cb.Limit(s3a.HeadBucketHandler, ACTION_READ)
			limitedHandler(w, r)
		}, ACTION_READ), "GET"))

		// PutBucket
		bucket.Methods(http.MethodPut).Name(createBucketRoute).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.PutBucketHandler, ACTION_ADMIN)), "PUT"))

		// DeleteBucket
		bucket.Methods(http.MethodDelete).HandlerFunc(track(s3a.iam.Auth(s3a.cb.Limit(s3a.DeleteBucketHandler, ACTION_DELETE_BUCKET)), "DELETE"))

		// ListObjectsV1 (Legacy). This is the catch-all GET on a bucket, so a
		// subresource with no route of its own would be answered with a listing.
		bucket.Methods(http.MethodGet).HandlerFunc(track(s3a.AuthWithPublicRead(func(w http.ResponseWriter, r *http.Request) {
			if subresource, found := unroutedBucketSubresource(r); found {
				glog.V(1).Infof("unimplemented bucket subresource ?%s", subresource)
				s3err.WriteErrorResponse(w, r, s3err.ErrNotImplemented)
				return
			}
			limitedHandler, _ := s3a.cb.Limit(s3a.ListObjectsV1Handler, ACTION_LIST)
			limitedHandler(w, r)
		}, ACTION_LIST), "LIST"))

		// raw buckets

	}

	// Global OPTIONS handler for service-level requests (non-bucket requests)
	// This handles requests like OPTIONS /, OPTIONS /status, OPTIONS /healthz
	// Place this after bucket handlers to avoid interfering with bucket CORS middleware
	apiRouter.Methods(http.MethodOptions).PathPrefix("/").HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			// Only handle if this is not a bucket-specific request
			vars := mux.Vars(r)
			bucket := vars["bucket"]
			if bucket != "" {
				// This is a bucket-specific request, let bucket CORS middleware handle it
				http.NotFound(w, r)
				return
			}

			serviceOptionsHandler(w, r)
		})

	// STS API endpoint for AssumeRoleWithWebIdentity
	// POST /?Action=AssumeRoleWithWebIdentity&WebIdentityToken=...
	if s3a.stsHandlers != nil {
		// 1. Explicit query param match (highest priority)
		apiRouter.Methods(http.MethodPost).Path("/").Queries("Action", "AssumeRoleWithWebIdentity").
			HandlerFunc(track(s3a.stsHandlers.HandleSTSRequest, "STS"))

		// AssumeRole - requires SigV4 authentication
		apiRouter.Methods(http.MethodPost).Path("/").Queries("Action", "AssumeRole").
			HandlerFunc(track(s3a.stsHandlers.HandleSTSRequest, "STS-AssumeRole"))

		// AssumeRoleWithLDAPIdentity - uses LDAP credentials
		apiRouter.Methods(http.MethodPost).Path("/").Queries("Action", "AssumeRoleWithLDAPIdentity").
			HandlerFunc(track(s3a.stsHandlers.HandleSTSRequest, "STS-LDAP"))

		// GetCallerIdentity - returns caller identity based on SigV4 authentication
		apiRouter.Methods(http.MethodPost).Path("/").Queries("Action", "GetCallerIdentity").
			HandlerFunc(track(s3a.stsHandlers.HandleSTSRequest, "STS-GetCallerIdentity"))

		// GetFederationToken - requires SigV4 authentication (long-term IAM user credentials)
		apiRouter.Methods(http.MethodPost).Path("/").Queries("Action", "GetFederationToken").
			HandlerFunc(track(s3a.stsHandlers.HandleSTSRequest, "STS-GetFederationToken"))

		glog.V(1).Infof("STS API enabled on S3 port (AssumeRole, AssumeRoleWithWebIdentity, AssumeRoleWithLDAPIdentity, GetCallerIdentity, GetFederationToken)")
	}

	// Embedded IAM API endpoint
	// POST / (without specific query parameters)
	// Uses AuthIam for granular permission checking
	if s3a.embeddedIam != nil {

		// 2. Authenticated IAM/STS Post requests
		// Only match if the request appears to be authenticated (AWS Signature)
		// We use a UnifiedPostHandler to dispatch based on Action (STS vs IAM)
		iamMatcher := func(r *http.Request, rm *mux.RouteMatch) bool {
			if getRequestAuthType(r) == authTypeAnonymous {
				return false
			}

			// IMPORTANT: We do NOT parse the body here.
			// UnifiedPostHandler will handle authentication and body parsing.
			// We only filter out requests that are explicitly targeted at STS via Query params
			// to avoid double-handling, although UnifiedPostHandler would handle them correctly anyway.

			// Action in Query String is handled by explicit STS routes above
			action := r.URL.Query().Get("Action")
			if action == "AssumeRole" || action == "AssumeRoleWithWebIdentity" || action == "AssumeRoleWithLDAPIdentity" || action == "GetCallerIdentity" || action == "GetFederationToken" {
				return false
			}

			return true
		}

		apiRouter.Methods(http.MethodPost).Path("/").MatcherFunc(iamMatcher).
			HandlerFunc(track(s3a.UnifiedPostHandler, "IAM-Unified"))

		glog.V(1).Infof("Embedded IAM API enabled on S3 port")
	}

	// 3. Fallback STS handler (lowest priority)
	// Catches unauthenticated POST / requests that didn't match specific query params.
	// This primarily handles AssumeRoleWithWebIdentity where parameters are in the POST body.
	if s3a.stsHandlers != nil {
		glog.V(1).Infof("Registering fallback STS handler for unauthenticated POST requests")
		apiRouter.Methods(http.MethodPost).Path("/").
			HandlerFunc(track(s3a.stsHandlers.HandleSTSRequest, "STS-Fallback"))
	}

	// ListBuckets
	apiRouter.Methods(http.MethodGet).Path("/").HandlerFunc(track(s3a.iam.Auth(s3a.ListBucketsHandler, ACTION_LIST), "LIST"))

	// NotFound
	apiRouter.NotFoundHandler = http.HandlerFunc(s3err.NotFoundHandler)

	return mounted
}

// applySTSSigningKeys gives the sessions the keys of jwt.filer_signing, unless the
// IAM config file has one for them.
func (s3a *S3ApiServer) applySTSSigningKeys() {
	s := s3a.stsService()
	if s == nil || s.Config == nil || !s.Config.SigningKeyIsDefault {
		return
	}
	filerKey, previousKey := s3a.filerGuard.VerificationKeys(true)
	signingKey, source, err := defaultSTSSigningKey(filerKey, func() string { return string(s3a.filerClient.GetCurrentFiler()) }, s3a.option.IamConfig == "")
	if err == nil {
		err = s.SetSigningKeys(signingKey, previousKey)
	}
	if err != nil {
		glog.Errorf("STS sessions keep the signing key in effect: %v", err)
		return
	}
	if len(filerKey) > 0 && len(filerKey) < sts.MinSigningKeyLength {
		glog.Warningf("jwt.filer_signing.key has %d characters and STS sessions need a key of at least %d, so they are signed with %s", len(filerKey), sts.MinSigningKeyLength, source)
	}
}

// loadIAMManagerFromConfig loads the advanced IAM manager from configuration file
func loadIAMManagerFromConfig(configPath string, filerAddressProvider func() string, getFilerSigningKey func() string) (*integration.IAMManager, error) {
	var configRoot struct {
		STS       *sts.STSConfig                `json:"sts"`
		Policy    *policy.PolicyEngineConfig    `json:"policy"`
		Providers []map[string]interface{}      `json:"providers"`
		Roles     []*integration.RoleDefinition `json:"roles"`
		// OIDCProviderStore selects where IAM-managed OIDC providers persist.
		// Absent, they live in memory and are lost on restart.
		OIDCProviderStore *integration.OIDCProviderStoreConfig `json:"oidcProviderStore"`
		// RoleStore selects where roles persist. Absent, they live in memory and
		// only the roles in this file exist.
		RoleStore *integration.RoleStoreConfig `json:"roleStore"`
		Policies  []struct {
			Name     string                 `json:"name"`
			Document *policy.PolicyDocument `json:"document"`
		} `json:"policies"`
	}

	if configPath != "" {
		// Read configuration file
		configData, err := os.ReadFile(configPath)
		if err != nil {
			return nil, fmt.Errorf("failed to read config file: %w", err)
		}

		if err := json.Unmarshal(configData, &configRoot); err != nil {
			return nil, fmt.Errorf("failed to parse config: %w", err)
		}
	} else {
		glog.V(1).Infof("No IAM config file provided; using defaults")
		// Initialize with empty config which will trigger defaults below
	}

	// Ensure STS config exists so we can apply defaults later
	if configRoot.STS == nil {
		configRoot.STS = &sts.STSConfig{}
	}

	// Ensure a valid policy engine config exists
	if configRoot.Policy == nil {
		configRoot.Policy = &policy.PolicyEngineConfig{}
	}
	if configRoot.Policy.StoreType == "" {
		configRoot.Policy.StoreType = sts.StoreTypeMemory
	}
	if configRoot.Policy.DefaultEffect == "" {
		// Secure default when an explicit IAM config file is provided:
		// omitted defaultEffect should be Deny to avoid unintentional privilege escalation.
		// Keep zero-config startup behavior (no config file path) open for memory store.
		if configPath == "" && configRoot.Policy.StoreType == sts.StoreTypeMemory {
			configRoot.Policy.DefaultEffect = sts.EffectAllow
		} else {
			configRoot.Policy.DefaultEffect = sts.EffectDeny
		}
		glog.V(1).Infof("Using policy defaults: DefaultEffect=%s, StoreType=%s", configRoot.Policy.DefaultEffect, configRoot.Policy.StoreType)
	}

	// With no IAM config file there is nothing static for a persisted
	// provider or role to shadow or outlive, so those created at runtime
	// default to the filer, where restarts and peer S3 servers see them. A
	// config file keeps the in-memory defaults unless it sets
	// oidcProviderStore / roleStore.
	persistByDefault := configPath == "" && filerAddressProvider != nil
	oidcProviderStore := configRoot.OIDCProviderStore
	if oidcProviderStore == nil && persistByDefault {
		oidcProviderStore = &integration.OIDCProviderStoreConfig{StoreType: "filer"}
	}
	roleStore := configRoot.RoleStore
	if roleStore == nil {
		roleStore = &integration.RoleStoreConfig{StoreType: sts.StoreTypeMemory}
		if persistByDefault {
			roleStore = &integration.RoleStoreConfig{StoreType: "filer"}
		}
	}

	// Create IAM configuration
	iamConfig := &integration.IAMConfig{
		STS:           configRoot.STS,
		Policy:        configRoot.Policy,
		Roles:         roleStore,
		OIDCProviders: oidcProviderStore,
	}

	// Apply default signing key if not present in config
	if iamConfig.STS != nil && len(iamConfig.STS.SigningKey) == 0 {
		iamConfig.STS.SigningKeyIsDefault = true
		key, source, err := defaultSTSSigningKey([]byte(getFilerSigningKey()), filerAddressProvider, persistByDefault)
		if err != nil {
			return nil, err
		}
		iamConfig.STS.SigningKey = key
		glog.V(1).Infof("STS sessions are signed with %s", source)
	}

	// Initialize IAM manager
	iamManager := integration.NewIAMManager()
	iamManager.SetGrpcDialOption(security.LoadClientTLS(util.GetViper(), "grpc.client"))
	if err := iamManager.Initialize(iamConfig, filerAddressProvider); err != nil {
		return nil, fmt.Errorf("failed to initialize IAM manager: %w", err)
	}

	// Load identity providers
	providerFactory := sts.NewProviderFactory()
	for _, providerConfig := range configRoot.Providers {
		// Check for required fields with explicit type assertion
		name, ok := providerConfig["name"].(string)
		if !ok || name == "" {
			glog.Warningf("Skipping provider with invalid or missing name: %+v", providerConfig)
			continue
		}
		// As in the sts section, in any case and for true only. Here it can be left out.
		enabled := true
		for key, value := range providerConfig {
			if strings.EqualFold(key, "enabled") {
				enabled = enabled && value == true
			}
		}
		providerType, ok := providerConfig["type"].(string)
		if !ok || providerType == "" {
			glog.Warningf("Skipping provider %s with invalid or missing type", name)
			continue
		}

		// Fix: providerConfig["roleMapping"] might be missing from "config" map if configured externally
		// We inject it into the config map so the factory can find it
		configMap, ok := providerConfig["config"].(map[string]interface{})
		if !ok {
			glog.Warningf("Validation failed for provider %s: config must be a map", name)
			continue
		}

		if roleMapping, ok := providerConfig["roleMapping"]; ok {
			configMap["roleMapping"] = roleMapping
		}

		provider, err := providerFactory.CreateProvider(&sts.ProviderConfig{
			Name:    name,
			Type:    providerType,
			Enabled: enabled,
			Config:  configMap,
		})
		if err != nil {
			glog.Warningf("Failed to create provider %s: %v", providerConfig["name"], err)
			continue
		}
		if provider != nil {
			if err := iamManager.RegisterIdentityProvider(provider); err != nil {
				glog.Warningf("Failed to register provider %s: %v", providerConfig["name"], err)
			} else {
				glog.V(1).Infof("Registered identity provider: %s", providerConfig["name"])
			}
		}
	}

	// Load policies
	staticPolicies := make(map[string]*policy.PolicyDocument, len(configRoot.Policies))
	for _, policyDef := range configRoot.Policies {
		staticPolicies[policyDef.Name] = policyDef.Document
	}
	iamManager.LoadStaticPolicies(context.Background(), staticPolicies)

	// Load roles
	iamManager.LoadStaticRoles(context.Background(), configRoot.Roles)

	glog.V(1).Infof("Loaded %d providers, %d policies and %d roles from config", len(configRoot.Providers), len(configRoot.Policies), len(configRoot.Roles))

	return iamManager, nil
}

// AuthenticateRequest authenticates a request to the catalog and vector servers and
// returns the identity name and object
func (s3a *S3ApiServer) AuthenticateRequest(r *http.Request) (string, interface{}, s3err.ErrorCode) {
	if s3a.iam == nil {
		return "", nil, s3err.ErrAccessDenied
	}
	// Signature V2 names no service, so one made for an S3 object would pass here.
	if authType := getRequestAuthType(r); s3a.iam.isEnabled() && (authType == authTypeSignedV2 || authType == authTypePresignedV2) {
		return "", nil, s3err.ErrSignatureVersionNotSupported
	}
	identity, err := s3a.iam.AuthenticateRequest(r)
	if identity != nil {
		return identity.Name, identity, err
	}
	return "", nil, err
}

// ClientAddress is the address that a limit for each client counts r for: its
// IP address, as trusted proxies forward it, or the /64 network of an IPv6 one.
func (s3a *S3ApiServer) ClientAddress(r *http.Request) string {
	var proxies *policy_engine.TrustedProxies
	if s3a.iam != nil {
		s3a.iam.m.RLock()
		proxies = s3a.iam.trustedProxies
		s3a.iam.m.RUnlock()
	}
	address := proxies.ExtractSourceIP(r)
	if ip := net.ParseIP(address); ip != nil && ip.To4() == nil {
		return ip.Mask(net.CIDRMask(64, 128)).String()
	}
	return address
}

// FilerSigningKey is the current jwt.filer_signing.key, which follows a
// security.toml reload.
func (s3a *S3ApiServer) FilerSigningKey() security.SigningKey {
	if s3a.filerGuard == nil {
		return nil
	}
	return s3a.filerGuard.SigningKey()
}

// AuthEnabled reports whether requests must carry valid credentials. With no
// identities configured, every request is allowed as the admin.
func (s3a *S3ApiServer) AuthEnabled() bool {
	return s3a.iam == nil || s3a.iam.isEnabled()
}

// DefaultAllow returns whether access is allowed by default when no policy is found
func (s3a *S3ApiServer) DefaultAllow() bool {
	if s3a.iam == nil || s3a.iam.iamIntegration == nil {
		return false
	}
	return s3a.iam.iamIntegration.DefaultAllow()
}

// IsConfiguredAccountID reports whether id is the account of a configured identity.
func (s3a *S3ApiServer) IsConfiguredAccountID(id string) bool {
	return s3a.iam != nil && s3a.iam.IsConfiguredAccountID(id)
}

var _ s3tables.SharedPrincipalChecker = (*S3ApiServer)(nil)
var _ s3tables.ObjectReader = (*S3ApiServer)(nil)

// MayReadObject reports whether the caller a table catalog authenticated on r
// may get the object over S3, with the tags that it has.
func (s3a *S3ApiServer) MayReadObject(r *http.Request, bucket, object string) bool {
	r = catalogCallerRequest(r)
	if s3a.authorizeCopySource(r, bucket, object, "") != s3err.ErrNone {
		return false
	}
	r = objectKeyPolicyRequest(r, http.MethodGet, bucket, object, "")
	return s3a.recheckTagConditionedPolicyWithLookup(r, bucket, object, "", string(ACTION_READ), "MayReadObject") == s3err.ErrNone
}

// catalogCallerRequest is r for a decision on the caller's own permissions.
func catalogCallerRequest(r *http.Request) *http.Request {
	// A catalog checks its bearer tokens itself, so nobody has dropped the
	// internal headers of that request. A stored key has no session.
	if StoredAccessKeyIdFromContext(r.Context()) != "" {
		r = r.Clone(IgnoreSessionTokenInContext(r.Context()))
		scrubInternalHeaders(r)
	}
	return r
}

// MayReadEntry is MayReadObject for an object whose attributes a table catalog
// has read.
func (s3a *S3ApiServer) MayReadEntry(r *http.Request, bucket, object string, extended map[string][]byte) bool {
	r = catalogCallerRequest(r)
	// What the first decision notes tells the second whether the tags matter.
	ctx, _ := policy_engine.WithObjectTagUse(r.Context())
	r = r.WithContext(ctx)
	return s3a.authorizeCopySource(r, bucket, object, "") == s3err.ErrNone &&
		s3a.recheckCopySourcePolicy(r, bucket, object, "", extended, "MayReadEntry") == s3err.ErrNone
}

// MayReadEntryAs is MayReadEntry for the caller of r with credentials that a
// table catalog hands out to it. A Deny for the caller itself counts as well.
func (s3a *S3ApiServer) MayReadEntryAs(r *http.Request, accessKey, sessionToken, bucket, object string, extended map[string][]byte) bool {
	if s3a.iam == nil || s3a.iam.deniesObjectRead(catalogCallerRequest(r), bucket, object, extended) {
		return false
	}
	// A context of its own, as that of r tells about the credential of r.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	defer context.AfterFunc(r.Context(), cancel)()
	session := EnsureIdentityHolder(r.Clone(ctx))
	scrubInternalHeaders(session)
	session.Header.Set("X-Amz-Security-Token", sessionToken)
	identity, _, errCode := s3a.iam.validateSTSSessionToken(session, sessionToken, accessKey)
	if errCode != s3err.ErrNone {
		return false
	}
	return s3a.MayReadEntry(session.WithContext(SetIdentityInContext(session.Context(), identity)), bucket, object, extended)
}

// SharesCatalogPrincipal implements s3tables.SharedPrincipalChecker.
func (s3a *S3ApiServer) SharesCatalogPrincipal(principal, name string) bool {
	return s3a.iam != nil && s3a.iam.sharesCatalogPrincipal(principal, name)
}

// TrustedOIDCIssuers returns the configured OIDC issuer set.
func (s3a *S3ApiServer) TrustedOIDCIssuers(ctx context.Context) []string {
	if s3a.iam == nil {
		return nil
	}
	if s3iam, ok := s3a.iam.iamIntegration.(*S3IAMIntegration); ok {
		return s3iam.trustedOIDCIssuers(ctx)
	}
	return nil
}

// ValidateS3Credential validates an S3 access key / secret key pair.
// Returns the identity name and identity object on success.
func (s3a *S3ApiServer) ValidateS3Credential(accessKey, secretKey string) (string, interface{}, error) {
	if s3a.iam == nil {
		return "", nil, fmt.Errorf("IAM not configured")
	}
	identity, cred, found := s3a.iam.LookupByAccessKey(accessKey)
	if !found {
		return "", nil, fmt.Errorf("access key not found")
	}
	if subtle.ConstantTimeCompare([]byte(cred.SecretKey), []byte(secretKey)) != 1 {
		return "", nil, fmt.Errorf("invalid secret key")
	}
	if identity.Disabled {
		return "", nil, fmt.Errorf("identity is disabled")
	}
	if cred.isCredentialExpired() {
		return "", nil, fmt.Errorf("credential expired")
	}
	if cred.Status == "Inactive" {
		return "", nil, fmt.Errorf("credential is inactive")
	}
	return identity.Name, identity, nil
}

// GetCredentialByAccessKey looks up a credential by access key.
// Returns the identity name, identity object, and secret key.
// Used for verifying Iceberg OAuth Bearer tokens with the exact credential
// that was used to sign the token.
func (s3a *S3ApiServer) GetCredentialByAccessKey(accessKey string) (string, interface{}, string, error) {
	if s3a.iam == nil {
		return "", nil, "", fmt.Errorf("IAM not configured")
	}
	identity, cred, found := s3a.iam.LookupByAccessKey(accessKey)
	if !found {
		return "", nil, "", fmt.Errorf("access key not found")
	}
	if identity.Disabled {
		return "", nil, "", fmt.Errorf("identity is disabled")
	}
	if cred.isCredentialExpired() {
		return "", nil, "", fmt.Errorf("credential expired")
	}
	if cred.Status == "Inactive" {
		return "", nil, "", fmt.Errorf("credential is inactive")
	}
	return identity.Name, identity, cred.SecretKey, nil
}
