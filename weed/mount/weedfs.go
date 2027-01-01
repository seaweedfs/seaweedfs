package mount

import (
	"bytes"
	"container/list"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"golang.org/x/sync/semaphore"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/posixlock"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/mount/page_writer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mount_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/chunk_cache"
	"github.com/seaweedfs/seaweedfs/weed/util/grace"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/seaweedfs/seaweedfs/weed/util/version"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

type Option struct {
	filerIndex int32 // align memory for atomic read/write
	// Takeover is set for a process that takes a live mount over from another
	// one: it gets cache directories of its own.
	Takeover         bool
	FilerAddresses   []pb.ServerAddress
	MountDirectory   string
	FilerBucketsPath string
	GrpcDialOption   grpc.DialOption
	// FilerTokenSource, when set, authorizes every filer gRPC call, stream
	// opening and subscription of this mount; nil keeps the connection's own
	// credentials. It is never sent to master, volume or peer mount services.
	FilerTokenSource   security.FilerTokenSource
	FilerMountRootPath string
	// VolumeReadAuth reads chunks with the exact-fid read tokens the filer
	// returns from LookupDirectoryEntries instead of signing them locally.
	VolumeReadAuth     bool
	Collection         string
	Replication        string
	TtlSec             int32
	DiskType           types.DiskType
	ChunkSizeLimit     int64
	ConcurrentWriters  int
	ConcurrentReaders  int
	ReaderCacheSizeMB  int64
	CacheDirForRead    string
	CacheSizeMBForRead int64
	// CacheMinFreeSpace is the free space the chunk cache leaves on the disk
	// holding CacheDirForRead; nil leaves the cache its full size.
	CacheMinFreeSpace  *util.MinFreeSpace
	CacheDirForWrite   string
	WriteBufferSizeMB  int64
	CacheMetaTTlSec    int
	CacheDirMaxEntries int
	DataCenter         string
	Umask              os.FileMode
	Quota              int64
	DisableXAttr       bool
	IsMacOs            bool

	// LogicalDiskUsage reports data sizes rather than the space they occupy,
	// for both df and the quota. See WFS.diskSizes.
	LogicalDiskUsage bool

	MountUid         uint32
	MountGid         uint32
	MountMode        os.FileMode
	MountCtime       time.Time
	MountMtime       time.Time
	MountParentInode uint64

	VolumeServerAccess   string // how to access volume servers
	SSES3Reader          *SSES3Reader
	SSES3CSIWrite        bool
	SSES3Incremental     bool
	Cipher               bool // whether encrypt data on volume server
	UidGidMapper         *meta_cache.UidGidMapper
	IncludeSystemEntries bool

	// DefaultPermissions mirrors the FUSE default_permissions mount option.
	// When set, the kernel enforces unix permission bits from the getattr/
	// lookup attributes before it ever calls Open/Create/Mknod, so the mount
	// skips its own redundant permission checks (and the group lookups behind
	// them) on those hot paths.
	DefaultPermissions bool
	// KernelMountFlags (the generic flags: ro, nosuid, nodev, noexec, ...,
	// sorted), KernelAllowOther and KernelDefaultPermissions are the kernel's
	// mount options as the command line sets them, by flag or by -o. The
	// mount does not act on them; a handover compares them, as a successor
	// cannot change them.
	KernelMountFlags         []string
	KernelAllowOther         bool
	KernelDefaultPermissions bool

	// Periodic metadata flush interval in seconds (0 to disable)
	// This protects chunks from being purged by volume.fsck for long-running writes
	MetadataFlushSeconds int

	// Peer chunk sharing options (design-weed-mount-peer-chunk-sharing.md).
	// When PeerEnabled is false (default), the mount runs exactly as today.
	// One gRPC port carries everything: directory RPCs (ChunkAnnounce /
	// ChunkLookup) and streaming FetchChunk byte transfers.
	PeerEnabled    bool
	PeerListen     string // host:port to bind the peer gRPC server
	PeerAdvertise  string // externally reachable host:port (optional; defaults to auto-detected host + PeerListen port)
	PeerDataCenter string // optional data-center label advertised to peers
	PeerRack       string // optional rack label advertised to peers (finer than DC)

	// Directory cache refresh/eviction controls
	DirIdleEvictSec int

	// EnableDistributedLock enables DLM-based write coordination across mounts.
	// When true, opening a file for write acquires a distributed lock that is
	// held (with auto-renewal) until the file is closed, so only one mount can
	// have a file open for writing at a time; POSIX advisory locks (flock/fcntl)
	// are also routed to the inode's owner filer so they are honored across
	// mounts. Disabled under writeback cache, which implies single-writer.
	EnableDistributedLock bool

	// SharedFileLocks routes POSIX advisory locks (flock/fcntl) to the inode's
	// owner filer as EnableDistributedLock does, but coordinates no writes: several
	// mounts may have a file open for writing. What was written under a lock is there
	// for its next holder. Also disabled under writeback cache.
	SharedFileLocks bool

	// ConcurrentWriteMerge merges a handle's writes with chunks another mount
	// committed since the handle's base; otherwise its flush fails with EIO.
	ConcurrentWriteMerge bool

	// WritebackCache enables async flush on close for improved small file write performance.
	// When true, Flush() returns immediately and data upload + metadata flush happen in background.
	WritebackCache bool

	// AppendDirectIO opens files for appending with FOPEN_DIRECT_IO, so that
	// each record reaches the mount whole. See append_direct_io.go.
	AppendDirectIO bool

	// NfsExport keeps the paths of recently forgotten inodes so the kernel
	// can decode file handles after evicting them.
	NfsExport bool

	// EagerFilerCreate persists a created file's entry at create time instead
	// of deferring it to flush. Deferring is only safe when the flush runs
	// before the application's close returns; a platform that cannot
	// guarantee that sets this so listings and reopens through the filer
	// cannot race an unflushed close.
	EagerFilerCreate bool

	// PosixDirNlink enables POSIX-compliant directory nlink counting
	// (nlink = 2 + number_of_subdirectories). This requires listing
	// cached directory entries on every stat, which has a performance cost.
	// When false (default), directories report nlink=2.
	PosixDirNlink bool

	// AccessReport reports opens of a file for reading to the filer with
	// TouchAccessTime, at most once per AccessReportInterval for each path
	// (0 reports every open), so a filer that tracks access also sees the
	// reads answered from the metadata cache. It has no effect unless the
	// filer implements TouchAccessTime: while the filer answers
	// Unimplemented, reporting pauses.
	AccessReport         bool
	AccessReportInterval time.Duration

	uniqueCacheDirForRead  string
	uniqueCacheDirForWrite string
}

type WFS struct {
	readAuth *ReadAuth
	// chunkProofs keeps the assignment proofs of uploaded chunks until their
	// entries are stored; nil without a filer token, which gets none.
	chunkProofs *chunkProofs
	// parents are the directories made up above what the filer token grants,
	// nil without any. Each subscription attempt works them out again.
	parents atomic.Pointer[grantedParents]
	// Metadata-only refusal token, detached at final Forget; no live resources retained.
	writebackContentErrors sync.Map
	// https://dl.acm.org/doi/fullHtml/10.1145/3310148
	// follow https://github.com/hanwen/go-fuse/blob/master/fuse/api.go
	fuse.RawFileSystem
	mount_pb.UnimplementedSeaweedMountServer
	// filerCaps is what the filer's GetFilerConfiguration advertised; nil
	// until a read succeeds (see filerHasCapability). everyFilerCaps is the
	// same for what all filers must do (see everyFilerChecksNoReplace), and
	// filerCapsNow for what no reply confirms (see filerNowHas).
	filerCaps      atomic.Pointer[filerCapabilities]
	everyFilerCaps atomic.Pointer[filerCapabilities]
	filerCapsNow   atomic.Pointer[filerCapabilities]
	// answersTell is set once an answer to a change carried its event, as it does
	// from any filer but one before 4.16.
	answersTell           atomic.Bool
	filerStores           sync.Map // filer address -> *knownFilerStore (see filerStore)
	option                *Option
	metaCache             *meta_cache.MetaCache
	stats                 statsCache
	chunkCache            *chunk_cache.TieredChunkCache
	readerCacheBudget     *filer.ReaderCacheBudget
	manifestCache         *filer.ChunkManifestCache
	writeBufferAccountant *page_writer.WriteBufferAccountant
	signature             int32
	filerCallTimeout      time.Duration // bounds one filer call; tests only, 0 = filerRPCTimeout
	lookupRebuildWait     time.Duration // bounds a lookup's wait on a directory rebuild; tests only, 0 = lookupRebuildTimeout
	concurrentWriters     *util.LimitedConcurrentExecutor
	copyBufferPool        sync.Pool
	concurrentCopiersSem  chan struct{}
	inodeToPath           *InodeToPath
	exportedHandles       *exportedHandles
	inodeIndexer          *inodeIndexer
	fhMap                 *FileHandleToInode
	dhMap                 *DirectoryHandleToInode
	listedNames           listedNames
	fuseServer            *fuse.Server
	quotaMu               sync.Mutex
	ssePendingQuota       int64 // growth reserved by dirty handles
	ssePublishedQuota     int64 // growth published but not yet in the statistics
	ssePublished          []ssePublication
	IsOverQuota           bool
	accessReporter        *accessReporter // nil unless -accessReport
	// Handle lock nesting order is defined at FileHandle.entryLock.
	fhLockTable       *util.LockTable[FileHandleId]
	hardLinkLockTable *util.LockTable[string]
	posixLocks        *PosixLockTable
	posixSid          uint64                      // this mount's session id, for routed-lock owner identity
	posixKeys         heldLockKeys                // the keys that the filers have each holder's routed locks under
	posixOwn          *posixlock.Manager          // mirror of locks this mount holds, re-asserted via keepalive
	posixHolderTurns  *util.LockTable[lockHolder] // see holderTurn
	posixKeyTurns     *util.LockTable[string]     // see keyTurn
	posixUnsettled    sync.Map                    // keyOfHolder of each unlock that a filer did not hear of
	posixRound        atomic.Int64                // names the latest round of renewals
	posixLostKeys     sync.Map                    // keys whose lock loss was already reported, see notePosixLockLoss
	posixLocksHere    atomic.Bool                 // the filers keep no locks for this mount: posixOwn alone decides
	posixUntold       sync.Map                    // keys whose filer did not hear of a change, see callPosixLock
	ownChangeTsNs     atomic.Int64                // log position of this mount's last change, see noteOwnChange
	// routedLockWaiters counts SetLkw calls polling the filer for a routed lock.
	routedLockWaiters atomic.Int64
	// asyncCreates counts file creates being sent to the filer in the background,
	// and asyncCreating has the inode numbers of their files.
	asyncCreates  atomic.Int64
	asyncCreating sync.Map
	// handoverMetaIsStreamPosition: the predecessor says that its stream would
	// resume there, so nothing after it may be left out. Also set once this
	// mount's own subscription starts, which makes the position its own.
	handoverMetaIsStreamPosition bool
	// handoverMetaTsNs, set by ImportHandoverState, is the log position the
	// metadata subscription resumes from instead of the start time.
	handoverMetaTsNs  int64
	fhLocks           fhLockOwners // non-flock lock owners per open fh, drained at release
	peerRegistrar     *PeerRegistrar
	peerDirectory     *PeerDirectory
	peerGrpcServer    *PeerGrpcServer
	peerAnnouncer     *PeerAnnouncer
	peerConnPool      *PeerConnPool
	peerDirectoryStop chan struct{} // closed on unmount to stop the sweeper goroutine
	FilerConf         *filer.FilerConf
	filerClient       *wdclient.FilerClient // Cached volume location client
	refreshMu         sync.Mutex
	refreshingDirs    map[util.FullPath]struct{}
	atimeMu           sync.Mutex
	atimeMap          map[uint64]time.Time // inode -> atime, in-memory only, bounded
	dirMtimeMu        sync.Mutex
	dirMtimeMap       map[uint64]time.Time // inode -> mtime/ctime, in-memory overlay for dirs
	removedDirMu      sync.Mutex
	removedDirs       map[uint64]*filer_pb.Entry // inode -> last-known entry of a directory removed while still referenced
	entryValidSec     uint64                     // kernel FUSE entry cache TTL in seconds
	attrValidSec      uint64                     // kernel FUSE attr cache TTL in seconds
	dirIdleEvict      time.Duration

	// peerDirTimes is dirMtimeMap by path, for directories that others changed
	// while the kernel did not hold them (touchDirForPeer). Under dirMtimeMu.
	peerDirTimes map[util.FullPath]time.Time
	// movedDirs are the latest renames of directories applied here ahead of
	// the log, oldest first (noteDirRename). Under dirMtimeMu.
	movedDirs []dirRename
	// dirTimesFrom is the earliest time a directory shows with -nfsExport, when
	// this mount began to follow changes; zero without. NFS clients can have a
	// listing from before a change that no mount was there to note. Later when
	// times were dropped (makeRoomForDirTime). Under dirMtimeMu.
	dirTimesFrom time.Time

	// dirTimes saves the new times of changed directories to the filer in the
	// background; nil for a WFS not made by NewSeaweedFileSystem.
	dirTimes *dirTimes

	metadataPublicationOnce  sync.Once
	metadataPublicationLocks *util.LockTable[util.FullPath]

	dirRenameOnce  sync.Once
	dirRenameLocks *util.LockTable[util.FullPath]
	dirRenames     atomic.Int32 // renames holding names in dirRenameLocks

	// openMtimeCache maps inode -> [mtime_ns, contentHash] from the last Open.
	// Used to decide whether to set FOPEN_KEEP_CACHE on subsequent opens.
	// An entry goes when the kernel forgets the inode, and its pages with it.
	// Bounded to openMtimeCacheMaxSize entries; when full a random entry is
	// evicted. This trades a small amount of cache-miss overhead for
	// predictable memory usage on mounts that touch many files.
	openMtimeMu    sync.Mutex
	openMtimeCache map[uint64][2]int64
	lookupAnswers  lookupAnswers
	fileEvents     fileEvents
	// kernelAttrs maps the inode of a regular file -> what the attribute
	// replies the kernel may still trust carried, under openMtimeMu. An open
	// compares it with the entry it serves. At most kernelAttrsMaxSize records.
	kernelAttrs map[uint64]*list.Element
	// kernelAttrOrder holds the records, each a *kernelAttrRecord, in the order
	// of their last reply: the first to expire, and to be evicted, is in front.
	kernelAttrOrder list.List
	// kernelAttrReplies counts the replies recorded, under openMtimeMu: each
	// record carries the number of its last one.
	kernelAttrReplies uint64
	// kernelAttrsEvictedAt is when a full kernelAttrs last gave up a record the
	// kernel may still trust.
	kernelAttrsEvictedAt time.Time
	// kernelAttrNow replaces time.Now for the records, in tests.
	kernelAttrNow func() time.Time
	// lateAttrReplies: the kernel is one of kernelTakesLateAttrReply.
	lateAttrReplies bool
	// noACLs: the kernel is one of serverIgnoresACLs.
	noACLs bool
	// rootACL is the access ACL set for the mount's root, see keepRootACL.
	rootACL atomic.Pointer[[]byte]

	// asyncFlushWg tracks pending background flush work items for writebackCache mode.
	// Must be waited on before unmount cleanup to prevent data loss.
	asyncFlushWg sync.WaitGroup
	// shuttingDown refuses changes an open handle would hold in memory once
	// the shutdown flush has begun.
	shuttingDown atomic.Bool

	// metaFollowCancel ends the metadata subscription goroutine and
	// metaFollowDone is closed once it has returned. Unmount closes the meta
	// cache the follow writes into, so it has to be joined first: an event that
	// lands after the cache is closed is the mount aborting on its own way out.
	// Each subscription has a done channel of its own, so the next one, started
	// after a rolled back handover, never shares a join with a stop that gave
	// up waiting on the last one.
	metaFollowMu     sync.Mutex
	metaFollowCancel context.CancelFunc
	metaFollowDone   chan struct{}
	// metaFollowClosed is set by the unmount's stopMetadataFollow: no
	// subscription starts after it, a rolled back handover's included.
	metaFollowClosed bool
	// metaFollowers counts the running subscription goroutines, for a caller
	// that must not wait: a handover exports only at zero.
	metaFollowers atomic.Int32
	// metaFollowResuming is set while a rolled back handover waits to start
	// the subscription again (see resumeMetadataFollowLater).
	metaFollowResuming atomic.Bool
	// metaFollower is the filer.conf follower the subscription was started
	// with, kept so ResumeMetadataFollow can start it again.
	metaFollower *meta_cache.MetadataFollower
	// resumeFollowHook replaces the subscription start in tests.
	resumeFollowHook func(start time.Time, follower *meta_cache.MetadataFollower)
	// subscribeHook replaces the subscription's body in tests, run by the
	// same start and stop as the filer subscription.
	subscribeHook func(ctx context.Context)
	// background is the gate of the writers that start flushes on their own,
	// see handover_quiesce.go.
	background backgroundGate

	// kernelNotifies is the gate of what has the kernel drop a lookup or pages,
	// which a handover closes while no request is served. See
	// handover_quiesce.go.
	kernelNotifies kernelNotifyGate

	// entryChanged is notified of every applied metadata event, for a front
	// end that has to push invalidations to its own client.
	entryChangeMu   sync.RWMutex
	entryChanged    func(meta_cache.EntryInvalidation)
	asyncFlushClose sync.Once

	// asyncFlushCh is a bounded work queue for background flush operations.
	// A fixed pool of worker goroutines processes items from this channel,
	// preventing resource exhaustion from unbounded goroutine creation.
	asyncFlushCh chan *asyncFlushItem

	// pendingAsyncFlush tracks in-flight async flush goroutines by inode.
	// AcquireHandle checks this to wait for a pending flush before reopening
	// the same inode, preventing stale metadata from overwriting the async flush.
	pendingAsyncFlushMu sync.Mutex
	sseRollbackClosed   bool // guarded by pendingAsyncFlushMu
	pendingAsyncFlush   map[uint64]chan struct{}

	// streamMutate is the multiplexed streaming gRPC connection for all filer
	// mutations (create, update, delete, rename). All mutations go through one
	// ordered stream to prevent cross-operation reordering.
	streamMutate *streamMutateMux

	// lockClient is the DLM client for cross-mount write coordination.
	// Non-nil only when EnableDistributedLock is true.
	lockClient *cluster.LockClient

	// storeRefusedListings bounds the listings read through while the local
	// store refuses writes; see readDirectoryDirectStoreRefused.
	storeRefusedListings     *semaphore.Weighted
	storeRefusedListingsOnce sync.Once
}

const defaultDirIdleEvict = 10 * time.Minute

func NewSeaweedFileSystem(option *Option) *WFS {
	// Only create FilerClient for direct volume access modes
	// When VolumeServerAccess == "filerProxy", all reads go through filer, so no volume lookup needed
	var filerClient *wdclient.FilerClient
	if option.VolumeServerAccess != "filerProxy" {
		// Create FilerClient for efficient volume location caching
		// Pass all filer addresses for high availability with automatic failover
		// Configure URL preference based on VolumeServerAccess option
		opts := &wdclient.FilerClientOption{FilerTokenSource: option.FilerTokenSource}
		if option.VolumeServerAccess == "publicUrl" {
			opts.UrlPreference = wdclient.PreferPublicUrl
		}

		filerClient = wdclient.NewFilerClient(
			option.FilerAddresses, // Pass all filer addresses for HA
			option.GrpcDialOption,
			option.DataCenter,
			opts,
		)
	}

	dirIdleEvict := defaultDirIdleEvict
	if option.DirIdleEvictSec != 0 {
		dirIdleEvict = time.Duration(option.DirIdleEvictSec) * time.Second
	} else {
		dirIdleEvict = 0
	}

	wfs := &WFS{
		RawFileSystem:     fuse.NewDefaultRawFileSystem(),
		option:            option,
		readerCacheBudget: filer.NewReaderCacheBudget(option.ReaderCacheSizeMB << 20),
		manifestCache:     filer.NewChunkManifestCache(filer.MaxMountChunkManifestCacheEntries, filer.MaxMountChunkManifestCacheBytes),
		signature:         util.RandomInt32(),
		inodeToPath:       NewInodeToPath(util.FullPath(option.FilerMountRootPath), option.CacheMetaTTlSec),
		fhMap:             NewFileHandleToInode(),
		dhMap:             NewDirectoryHandleToInode(),
		filerClient:       filerClient, // nil for proxy mode, initialized for direct access
		pendingAsyncFlush: make(map[uint64]chan struct{}),
		fhLockTable:       util.NewLockTable[FileHandleId](),
		hardLinkLockTable: util.NewLockTable[string](),
		posixLocks:        NewPosixLockTable(),
		posixSid:          randomPosixSid(),
		posixOwn:          posixlock.NewManager(),
		posixHolderTurns:  util.NewLockTable[lockHolder](),
		posixKeyTurns:     util.NewLockTable[string](),
		refreshingDirs:    make(map[util.FullPath]struct{}),
		atimeMap:          make(map[uint64]time.Time, 8192),
		openMtimeCache:    make(map[uint64][2]int64, 8192),
		dirMtimeMap:       make(map[uint64]time.Time, 1024),
		entryValidSec:     1,
		attrValidSec:      1,
		dirIdleEvict:      dirIdleEvict,
	}

	if option.FilerTokenSource != nil {
		wfs.chunkProofs = newChunkProofs(chunkProofLimit)
		if token, err := option.FilerTokenSource(context.Background()); err == nil {
			wfs.parents.Store(newGrantedParents(option.FilerMountRootPath, token))
		}
	}
	wfs.dirTimes = newDirTimes(wfs.saveDirTimesHeld, dirTimesDelay)

	// With writeback caching, this mount is the single writer. Increase kernel
	// FUSE cache TTLs so the kernel doesn't re-issue Lookup/GetAttr for every
	// path component and stat — the local meta cache is authoritative.
	if option.WritebackCache {
		wfs.entryValidSec = 10
		wfs.attrValidSec = 10
	}

	if option.EnableDistributedLock && !option.WritebackCache && len(option.FilerAddresses) > 0 {
		wfs.lockClient = cluster.NewLockClient(option.GrpcDialOption, option.FilerAddresses[0])
		wfs.lockClient.TokenSource = option.FilerTokenSource
		glog.V(0).Infof("distributed lock manager enabled for mount")
	} else if option.EnableDistributedLock && option.WritebackCache {
		glog.V(0).Infof("distributed lock manager disabled: writeback cache implies single-writer mode")
	}
	if option.SharedFileLocks && option.WritebackCache {
		glog.V(0).Infof("file locks hold on this mount only: writeback cache implies single-writer mode")
	}

	if option.NfsExport {
		wfs.inodeToPath.RetainForgotten(nfsExportForgottenInodes)
		wfs.exportedHandles = wfs.newExportedHandles()
		wfs.inodeIndexer = &inodeIndexer{send: wfs.sendInodesToIndex}
	}

	if option.AccessReport {
		wfs.accessReporter = newAccessReporter(wfs.touchAccessTime, option.AccessReportInterval)
		wfs.accessReporter.start()
	}

	wfs.option.filerIndex = int32(rand.IntN(len(option.FilerAddresses)))
	wfs.option.setupUniqueCacheDirectory()
	if option.CacheSizeMBForRead > 0 {
		wfs.chunkCache = chunk_cache.NewTieredChunkCache(memoryChunkCacheSize, option.getUniqueCacheDirForRead(), option.CacheSizeMBForRead, 1024*1024, option.CacheMinFreeSpace)
	}
	if option.WriteBufferSizeMB > 0 {
		wfs.writeBufferAccountant = page_writer.NewWriteBufferAccountant(option.WriteBufferSizeMB * 1024 * 1024)
		wfs.writeBufferAccountant.SetEvictor(wfs.evictOneWritableChunk)
	}

	wfs.metaCache = meta_cache.NewMetaCache(path.Join(option.getUniqueCacheDirForRead(), "meta"), option.UidGidMapper,
		util.FullPath(option.FilerMountRootPath),
		option.IncludeSystemEntries,
		func(path util.FullPath) {
			wfs.inodeToPath.MarkChildrenCached(path)
		}, func(path util.FullPath) bool {
			return wfs.inodeToPath.IsChildrenCached(path)
		}, wfs.onEntryInvalidation, nil)
	wfs.metaCache.SetPinnedChildFn(wfs.isLocalOnlyEntry)
	wfs.metaCache.SetDropListingFn(wfs.inodeToPath.InvalidateChildrenCache)
	wfs.metaCache.SetUncacheFn(wfs.inodeToPath.UncacheChildren)
	wfs.metaCache.SetRemovedDirFn(wfs.noteRemovedDir)
	wfs.metaCache.SetDirLeftFn(wfs.leftPath)
	wfs.inodeToPath.onDirectoryFound = wfs.foundDirAgain
	grace.OnInterrupt(func() {
		// grace calls os.Exit(0) after all hooks, so WaitForAsyncFlush
		// after server.Serve() would never execute.  Drain here first.
		//
		// Use a timeout to avoid hanging on Ctrl-C if the filer is
		// unreachable: writeback flushes retry until it answers.
		// If the timeout expires, keep the cache dirs, which by default
		// hold the write cache, so that still-running goroutines can finish
		// reading swap files, and leave the meta cache open: its
		// invalidations wait for the handle locks those flushes hold.
		// Open files are flushed first: their buffered writes would otherwise
		// die with the process.
		asyncDrained := true
		if wfs.dirTimes != nil {
			// Requests are still served: changes from now on save their own.
			wfs.dirTimes.stop()
		}
		done := make(chan struct{})
		go func() {
			if !wfs.flushOpenFiles() {
				glog.Warningf("some open files failed to flush before shutdown")
			}
			wfs.drainAsyncFlushes()
			if wfs.dirTimes != nil {
				// bounded by the wait below
				wfs.dirTimes.saveNow(context.Background())
			}
			close(done)
		}()
		select {
		case <-done:
			glog.V(0).Infof("all flushes completed before shutdown")
		case <-time.After(30 * time.Second):
			glog.Warningf("timed out waiting for flushes — swap files preserved for in-flight uploads")
			asyncDrained = false
		}
		// End the metadata follow before closing the cache it writes into.
		wfs.stopMetadataFollow()
		if asyncDrained {
			wfs.metaCache.Shutdown()
			wfs.chunkCache.Shutdown() // before its directory goes, as in ClearCacheDir
			os.RemoveAll(option.getUniqueCacheDirForWrite())
			os.RemoveAll(option.getUniqueCacheDirForRead())
		}
		if wfs.accessReporter != nil {
			wfs.accessReporter.stop()
		}
		if wfs.peerAnnouncer != nil {
			wfs.peerAnnouncer.Stop()
		}
		if wfs.peerConnPool != nil {
			wfs.peerConnPool.Close()
		}
		if wfs.peerGrpcServer != nil {
			wfs.peerGrpcServer.Stop()
		}
		if wfs.peerDirectoryStop != nil {
			select {
			case <-wfs.peerDirectoryStop:
				// already closed
			default:
				close(wfs.peerDirectoryStop)
			}
		}
		if wfs.peerRegistrar != nil {
			wfs.peerRegistrar.Stop()
		}
	})

	// Peer chunk sharing: register with every configured filer's mount
	// registry + start the single gRPC server that handles ChunkAnnounce /
	// ChunkLookup / FetchChunk. Broadcasting registration to the full
	// filer set is what lets mounts pointing at different filers see
	// each other — each filer's registry is in-memory with no
	// filer-to-filer sync, so the registrar reconstructs the union
	// client-side. One port, one identity — the advertise address
	// resolved in PR #3 is used for everything.
	if option.PeerEnabled {
		selfAddr, err := ResolvePeerAdvertiseAddr(option.PeerListen, option.PeerAdvertise)
		if err != nil {
			// Downstream code treats PeerEnabled as "peer infrastructure
			// is ready": later PRs wire the gRPC server, fetcher hook,
			// and announcer from this flag. If we can't resolve a
			// reachable self-address those components would nil-deref
			// or advertise garbage, so disable the feature instead of
			// limping along half-initialized.
			glog.Warningf("peer: cannot resolve advertise addr, disabling peer sharing: %v", err)
			option.PeerEnabled = false
		} else {
			dial := func(ctx context.Context, addr pb.ServerAddress, fn func(client filer_pb.SeaweedFilerClient) error) error {
				return pb.WithGrpcFilerClient(false, 0, addr, option.GrpcDialOption, option.FilerTokenSource, fn)
			}
			wfs.peerRegistrar = NewPeerRegistrar(option.FilerAddresses, dial, selfAddr, option.PeerDataCenter, option.PeerRack)
			if err := wfs.peerRegistrar.Start(context.Background()); err != nil {
				glog.Warningf("peer registrar start: %v", err)
			}

			wfs.peerDirectory = NewPeerDirectory()
			// Wire TLS/mTLS from security.toml's grpc.mount section so
			// cross-host peer RPCs are authenticated + encrypted. When
			// the section is empty both options come back nil and the
			// server runs plaintext — intentional for dev/test.
			peerTLSCreds, peerTLSVerify := security.LoadServerTLS(util.GetViper(), "grpc.mount")
			var peerServerOpts []grpc.ServerOption
			if peerTLSCreds != nil {
				peerServerOpts = append(peerServerOpts, peerTLSCreds)
			}
			if peerTLSVerify != nil {
				peerServerOpts = append(peerServerOpts, peerTLSVerify)
			}
			wfs.peerGrpcServer = NewPeerGrpcServer(
				wfs.chunkCache,
				wfs.peerDirectory,
				wfs.peerRegistrar.OwnerFor,
				selfAddr,
				peerServerOpts...,
			)
			if err := wfs.peerGrpcServer.Start(option.PeerListen); err != nil {
				glog.Warningf("peer grpc start: %v", err)
				wfs.peerGrpcServer = nil
			} else {
				wfs.peerDirectoryStop = make(chan struct{})
				go wfs.runPeerDirectorySweeper(wfs.peerDirectoryStop)

				// Shared connection pool + announcer. Pool reuses one
				// grpc.ClientConn per owner mount across both the
				// announcer flush and the fetcher's ChunkLookup +
				// FetchChunk calls. Transport credentials come from
				// option.GrpcDialOption (security.LoadClientTLS), so
				// peer dials match the TLS posture the server wants.
				wfs.peerConnPool = NewPeerConnPool(option.GrpcDialOption)
				wfs.peerAnnouncer = NewPeerAnnouncer(
					selfAddr,
					option.PeerDataCenter,
					option.PeerRack,
					wfs.peerRegistrar.OwnerFor,
					wfs.peerConnPool.Dialer(),
					wfs.peerDirectory,
				)
				// Close the write→announce race: between SetChunk and
				// the flush tick (up to 15 s) the cache can LRU-evict
				// the chunk. Skip announcing fids we no longer hold.
				if wfs.chunkCache != nil {
					cache := wfs.chunkCache
					wfs.peerAnnouncer.SetCachePresence(func(fid string) bool {
						return cache.IsInCache(fid, true)
					})
				}
				wfs.peerAnnouncer.Start()
			}
		}
	}

	if wfs.option.ConcurrentWriters > 0 {
		wfs.concurrentWriters = util.NewLimitedConcurrentExecutor(wfs.option.ConcurrentWriters)
		wfs.concurrentCopiersSem = make(chan struct{}, wfs.option.ConcurrentWriters)
	}
	if wfs.option.WritebackCache {
		numWorkers := wfs.option.ConcurrentWriters
		if numWorkers <= 0 {
			numWorkers = 128
		}
		wfs.startAsyncFlushWorkers(numWorkers)
	}
	wfs.streamMutate = newStreamMutateMux(wfs)
	wfs.installReadAuth()
	wfs.copyBufferPool.New = func() any {
		return make([]byte, option.ChunkSizeLimit)
	}
	return wfs
}

func (wfs *WFS) StartBackgroundTasks() error {
	if wfs.option.WritebackCache {
		glog.V(0).Infof("writebackCache enabled: async flush on close() for improved small file performance")
	}

	if wfs.lockClient != nil {
		wfs.followLockRing()
	}
	// First: a successor holds routed locks the predecessor took, whose
	// filer leases end unless they are renewed, and what follows may wait
	// on the filer.
	if wfs.crossMountLocks() {
		go wfs.loopRenewPosixLeases()
	}

	wfs.startDirTimes()
	// Before the first read that the subscription keeps current.
	followStart, skipped := wfs.metadataFollowStart()
	if err := wfs.PrepareBackgroundTasks(); err != nil {
		return err
	}
	if wfs.option.Takeover {
		// The configuration was read before the predecessor paused. A change
		// that it applied since does not come again with the subscription,
		// which starts where the predecessor stopped: read it once more,
		// before the subscription starts, so that this read cannot land on
		// top of a newer event. On failure the one read before stays.
		var err error
		for attempt := 1; attempt <= 3; attempt++ {
			if err = wfs.loadFilerConf(); err == nil {
				break
			}
			if attempt < 3 {
				time.Sleep(time.Duration(attempt) * time.Second)
			}
		}
		if err != nil {
			glog.Warningf("read the filer configuration again after the takeover, keeping the one read before it until its next change: %v", err)
		}
	}
	wfs.metaFollowMu.Lock()
	follower := wfs.metaFollower
	wfs.metaFollowMu.Unlock()
	wfs.startMetadataFollow(followStart, skipped, follower)
	go wfs.loopCheckQuota()
	go wfs.loopFlushDirtyMetadata()
	go wfs.loopEvictIdleDirCache()
	go wfs.loopProactiveFlush()

	return nil
}

// PrepareBackgroundTasks does what can fail in StartBackgroundTasks: it reads
// the filer configuration and builds the follower of its changes. A process
// that takes a mount over calls it before the running mount pauses, since
// once that mount has handed over there is nothing to give back; afterwards
// StartBackgroundTasks finds it done.
func (wfs *WFS) PrepareBackgroundTasks() error {
	wfs.metaFollowMu.Lock()
	prepared := wfs.metaFollower != nil
	wfs.metaFollowMu.Unlock()
	if prepared {
		return nil
	}
	follower, err := wfs.subscribeFilerConfEvents()
	if err != nil {
		return err
	}
	wfs.metaFollowMu.Lock()
	wfs.metaFollower = follower
	wfs.metaFollowMu.Unlock()
	return nil
}

// maxHandoverReplay is how far back a successor of an older build follows the
// metadata log at most. Some of those hand over the last event under their
// mount root. A mount gets no event of its own changes, so where nobody else
// writes, that is its start, days or weeks back with nothing missed since, and
// the filer reads the log of the whole cluster from there on. A predecessor
// that really is behind waits at its filer for log files to be complete, a few
// minutes.
const maxHandoverReplay = 5 * time.Minute

// metadataFollowStart is where the metadata subscription starts: how far the
// reads of the filer go now, or the position a predecessor process handed over,
// or maxHandoverReplay back if an older build handed over one before that, which
// skipped tells. It is also recorded as the subscription's position, so a mount
// that hands over before its first event passes on where it started rather than
// nothing: its successor would otherwise start where it starts itself and miss
// the events in between.
func (wfs *WFS) metadataFollowStart() (startTime time.Time, skipped bool) {
	startTime = time.Now()
	if wfs.handoverMetaTsNs > 0 {
		handedOver, earliest := time.Unix(0, wfs.handoverMetaTsNs), startTime.Add(-maxHandoverReplay)
		if skipped = !wfs.handoverMetaIsStreamPosition && handedOver.Before(earliest); skipped {
			glog.V(0).Infof("handover: following metadata changes from %v on, not from the position handed over, %v", earliest, handedOver)
			startTime = earliest
		} else {
			startTime = handedOver
		}
		// The client id is the predecessor's too (the signature crossed): its
		// subscription may not be gone from the filer yet, and the filer
		// replaces a subscription only for a higher epoch. Seconds since the
		// epoch grow with every generation and every reconnect adds only one.
		wfs.metaCache.SetSubscriptionEpoch(time.Now().Unix())
	} else if tsNs, err := wfs.filerLogPosition(); err != nil {
		glog.Warningf("the filer does not say where to follow its changes from, starting at the time here: %v", err)
	} else if tsNs > 0 {
		startTime = time.Unix(0, tsNs)
	}
	wfs.handoverMetaIsStreamPosition = true
	wfs.metaCache.NoteSubscribedTsNs(startTime.UnixNano())
	return startTime, skipped
}

// startMetadataFollow starts the subscription of a mount that begins to serve,
// with what metadataFollowStart returned. Should a successor that leaves out
// part of the log miss a change in it after all, only the listings the kernel
// keeps would go on without it: lookups and attributes expire within seconds,
// and its own cache starts empty. So the kernel drops them, before this mount
// can be handed over in turn.
func (wfs *WFS) startMetadataFollow(startTime time.Time, skipped bool, follower *meta_cache.MetadataFollower) {
	wfs.followMetadataUpdates(startTime, follower)
	if skipped {
		wfs.invalidateKernelListings()
	}
}

// filerLogPosition is filer_pb.LogPosition of the mount's filer. With a made-up
// root it comes with the listing of a granted prefix.
func (wfs *WFS) filerLogPosition() (tsNs int64, err error) {
	err = wfs.withFilerClient(context.Background(), false, wfs.filerRPCWait(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) (callErr error) {
		if parents := wfs.parents.Load(); parents != nil {
			tsNs, callErr = filer_pb.DoSeaweedListWithSnapshot(ctx, client, util.FullPath(parents.prefixes[0]), "", func(*filer_pb.Entry, bool) error { return nil }, "", false, 1, 0)
			return callErr
		}
		tsNs, callErr = filer_pb.LogPosition(ctx, client, util.FullPath(wfs.option.FilerMountRootPath))
		return callErr
	})
	return tsNs, err
}

// followMetadataUpdates starts the subscription that keeps the meta cache
// current, tracked so unmount can end it. See stopMetadataFollow.
func (wfs *WFS) followMetadataUpdates(startTime time.Time, follower *meta_cache.MetadataFollower) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	// Publish the handle with its done channel and bump the counter under one
	// lock, so stopMetadataFollow waits for the subscription it cancels. One
	// subscription starts at a time: the mount's, and ResumeMetadataFollow's
	// once the one it waited on has ended. None starts after the unmount
	// stopped the follow.
	wfs.metaFollowMu.Lock()
	if wfs.metaFollowClosed {
		wfs.metaFollowMu.Unlock()
		cancel()
		return
	}
	wfs.metaFollowCancel = cancel
	wfs.metaFollowDone = done
	wfs.metaFollowers.Add(1)
	wfs.metaFollowMu.Unlock()

	go func() {
		defer close(done)
		defer wfs.metaFollowers.Add(-1)
		if wfs.subscribeHook != nil {
			wfs.subscribeHook(ctx)
			return
		}
		meta_cache.SubscribeMetaEvents(ctx, wfs.metaCache, wfs.signature, wfs, wfs.metadataLogLookupFn(), wfs.option.FilerMountRootPath, startTime.UnixNano(), wfs.option.WritebackCache, wfs.subscriptionCredentials(), func(lastTsNs int64, err error) {
			glog.Warningf("meta events follow retry from %v: %v", time.Unix(0, lastTsNs), err)
			// A subscription gap may have dropped events.
			wfs.distrustCachedListings()
		}, follower)
	}()
}

// distrustCachedListings makes every cached listing be read again from the
// filer. It resets the flags first (safe — it never deletes entries). Through
// the apply loop it then discards the directory builds in flight and resets the
// flags again, so no listing read before the distrust is published after it,
// and wipes the root's stale children so the delete cannot strand a concurrent
// rebuild cached-but-empty. Last, the kernel drops its copies too: the events
// that would have dropped them one directory at a time may be missing.
func (wfs *WFS) distrustCachedListings() {
	wfs.inodeToPath.InvalidateAllChildrenCache()
	wfs.metaCache.DiscardDirectoryBuilds(wfs.inodeToPath.InvalidateAllChildrenCache)
	wfs.purgeDirectoryCache(util.FullPath(wfs.option.FilerMountRootPath))
	wfs.invalidateKernelListings()
}

// metadataFollowStopWait bounds the unmount wait for the metadata follow to
// unwind. A subscriber stuck in a read against an unreachable filer must not
// hold up an unmount; the closed-cache path covers the event it misses. A test
// may shorten it.
var metadataFollowStopWait = 5 * time.Second

// stopMetadataFollow ends the metadata subscription for good and waits for
// its goroutine, so nothing is left writing into the meta cache when it
// closes. Safe to call more than once and before the follow ever started.
func (wfs *WFS) stopMetadataFollow() {
	wfs.metaFollowMu.Lock()
	wfs.metaFollowClosed = true
	wfs.metaFollowMu.Unlock()
	wfs.stopMetadataFollowWait()
}

// stopMetadataFollowWait cancels the metadata subscription and tells whether
// its goroutine ended within metadataFollowStopWait. It waits for the last
// subscription started even when an earlier stop already cancelled it, as a
// handover that gave up on it did: that one may still be running.
func (wfs *WFS) stopMetadataFollowWait() bool {
	wfs.metaFollowMu.Lock()
	cancel, done := wfs.metaFollowCancel, wfs.metaFollowDone
	wfs.metaFollowCancel = nil
	wfs.metaFollowMu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done == nil {
		// Never started, or a cancel installed without its goroutine.
		return true
	}

	// Wait here, not in a goroutine of its own: one that gave up would still
	// be waiting when the next subscription starts.
	select {
	case <-done:
		return true
	case <-time.After(metadataFollowStopWait):
		glog.Warningf("metadata subscriber did not stop within %v", metadataFollowStopWait)
		return false
	}
}

func (wfs *WFS) String() string {
	return "seaweedfs"
}

func (wfs *WFS) Init(server *fuse.Server) {
	wfs.fuseServer = server
	wfs.lateAttrReplies = serverTakesLateAttrReply(server)
	wfs.noACLs = serverIgnoresACLs(server)
}

// interruptGrace is how long an interrupted request may go on, see ctxFromCancel.
var interruptGrace = 5 * time.Second

// ctxFromCancel bridges a FUSE request's interrupt channel into a context, so
// that a request stuck in a stalled filer call ends once its program has been
// interrupted. That can be any signal, also one that the program handles and
// goes on after: a child has exited, a timer has run out, the terminal has a new
// size. Most file operations are not documented to fail with EINTR, and few
// programs try them again. So the request has interruptGrace to finish first.
func ctxFromCancel(cancel <-chan struct{}) (context.Context, context.CancelFunc) {
	ctx, cancelFunc := context.WithCancel(context.Background())
	if cancel == nil {
		return ctx, cancelFunc
	}
	grace := interruptGrace
	go func() {
		select {
		case <-cancel:
		case <-ctx.Done():
			return
		}
		timer := time.NewTimer(grace)
		defer timer.Stop()
		select {
		case <-timer.C:
			cancelFunc()
		case <-ctx.Done():
		}
	}()
	return ctx, cancelFunc
}

// maybeReadEntry resolves an inode to the entry metadata operations act on. An
// open handle answers ahead of the path: unlink drops the name while the
// descriptor stays valid, so an unlinked-but-open file returns its handle's
// entry with an empty path instead of ENOENT. A removed directory has no
// handle; its remembered entry answers the same way.
func (wfs *WFS) maybeReadEntry(ctx context.Context, inode uint64) (path util.FullPath, fh *FileHandle, entry *filer_pb.Entry, status fuse.Status) {
	var found bool
	if fh, found = wfs.fhMap.FindFileHandle(inode); found {
		path, _ = wfs.inodeToPath.GetPath(inode)
		entry = fh.UpdateEntry(func(entry *filer_pb.Entry) {
			if entry != nil && fh.entry.Attributes == nil {
				entry.Attributes = &filer_pb.FuseAttributes{}
			}
		})
		return path, fh, entry, fuse.OK
	}
	path, status = wfs.inodeToPath.GetPath(inode)
	if status != fuse.OK {
		if entry = wfs.removedDirEntry(inode); entry != nil {
			return "", nil, entry, fuse.OK
		}
		status = wfs.pathlessInodeStatus(inode, status)
		var found fuse.Status
		if path, found = wfs.findOtherName(ctx, inode); found == fuse.Status(syscall.ETIMEDOUT) {
			status = found
		}
		if found != fuse.OK {
			return "", nil, nil, status
		}
	}
	entry, _, status = wfs.maybeLoadEntry(ctx, path)
	if status == fuse.ENOENT {
		if removed := wfs.openRemovedDir(ctx, inode, path); removed != nil {
			return "", nil, removed, fuse.OK
		}
		// The filer no longer has the inode's name: the kernel looks the name
		// up again on ESTALE.
		status = wfs.pathlessInodeStatus(inode, status)
	}
	return
}

// pathlessInodeStatus answers an operation on an inode that has no path here.
// While the kernel still holds the inode (no Forget yet), its name was
// replaced or removed under it, as by a rename over it after the kernel
// resolved the old name: ESTALE makes open, stat, access and xattr calls redo
// the path walk and reach the current entry (as on NFS), where ENOENT would
// fail them although the name exists. A forgotten inode keeps status. Only
// Linux redoes the walk: FUSE on macOS and FreeBSD purges the name cache on
// ENOENT instead, and WinFsp has neither, so they keep ENOENT.
func (wfs *WFS) pathlessInodeStatus(inode uint64, status fuse.Status) fuse.Status {
	if runtime.GOOS == "linux" && wfs.inodeToPath.HasInode(inode) {
		return fuse.Status(syscall.ESTALE)
	}
	return status
}

// pathlessDirStatus is pathlessInodeStatus for a request about a name in a
// directory, or about its listing. Another client's rename can leave the kernel
// with an inode of the directory that has no path: a lookup found the new name
// before the event of the rename arrived here, and gave it an inode of its own,
// as the old name still had the directory's. A directory that this mount removed
// keeps status: a program still in it finds nothing there.
func (wfs *WFS) pathlessDirStatus(inode uint64, status fuse.Status) fuse.Status {
	if wfs.removedDirEntry(inode) != nil {
		return status
	}
	return wfs.pathlessInodeStatus(inode, status)
}

// isLocalOnlyEntry reports whether entry holds local-only state not yet on the
// filer — an open handle with dirty metadata, or a pending async flush. A
// directory rebuild refills from a filer listing that omits such an entry, so it
// must be preserved across the wipe; this is the same signal lookupEntry trusts
// over a filer ErrNotFound for deferred creates.
//
// Keyed off the inode the entry carries, not inodeToPath: a kernel Forget can
// drop the path→inode mapping while an async writeback flush is still in flight,
// and the entry must stay pinned until that flush reaches the filer.
func (wfs *WFS) isLocalOnlyEntry(entry *filer.Entry) bool {
	if entry == nil || entry.Attr.Inode == 0 {
		return false
	}
	inode := entry.Attr.Inode
	if fh, fhFound := wfs.fhMap.FindFileHandle(inode); fhFound && fh.dirtyMetadata.Load() {
		return true
	}
	wfs.pendingAsyncFlushMu.Lock()
	_, pending := wfs.pendingAsyncFlush[inode]
	wfs.pendingAsyncFlushMu.Unlock()
	return pending
}

// maybeLoadEntry returns the entry and the log position it reflects, or a zero
// position when unknown.
func (wfs *WFS) maybeLoadEntry(ctx context.Context, fullpath util.FullPath) (*filer_pb.Entry, entryVersion, fuse.Status) {
	// glog.V(3).Infof("read entry cache miss %s", fullpath)
	_, name := fullpath.DirAndName()

	// return a valid entry for the mount root
	if string(fullpath) == wfs.option.FilerMountRootPath {
		root := &filer_pb.Entry{
			Name:        name,
			IsDirectory: true,
			Attributes: &filer_pb.FuseAttributes{
				Mtime:    wfs.option.MountMtime.Unix(),
				FileMode: uint32(wfs.option.MountMode),
				Uid:      wfs.option.MountUid,
				Gid:      wfs.option.MountGid,
				Crtime:   wfs.option.MountCtime.Unix(),
			},
		}
		if acl := wfs.rootACL.Load(); acl != nil {
			root.Extended = map[string][]byte{accessACLKey: *acl}
			chmodACL(root) // there may have been one since
		}
		return root, entryVersion{}, fuse.OK
	}

	entry, version, status := wfs.lookupEntry(ctx, fullpath)
	if status != fuse.OK {
		return nil, entryVersion{}, status
	}
	return entry.ToProtoEntry(), version, fuse.OK
}

// expiredDirRebuildCooldown limits how often a lookup re-attempts a failed
// rebuild of an expired directory, so a transient listing failure does not
// trigger a full rebuild (with backoff retries) on every later lookup while
// still allowing recovery once the filer is healthy again.
const expiredDirRebuildCooldown = 30 * time.Second

// lookupRebuildTimeout bounds how long a lookup waits on the rebuild it starts.
// The rebuild lists the parent and every expired ancestor up to the mount root,
// and every lookup beneath them joins the same builds, so a slow listing would
// hold a plain stat for as long as it takes. The shared build does not run on
// the requester's context and keeps going after a waiter gives up: this lookup
// falls back to one LookupEntry RPC and later ones find the directory cached.
const lookupRebuildTimeout = 2 * time.Second

// lookupRebuildWaitTime is lookupRebuildTimeout unless a test set
// lookupRebuildWait on the WFS.
func (wfs *WFS) lookupRebuildWaitTime() time.Duration {
	if wfs.lookupRebuildWait > 0 {
		return wfs.lookupRebuildWait
	}
	return lookupRebuildTimeout
}

// lookupEntry looks up an entry by path, checking the local cache first.
// Cached metadata is only authoritative when the parent directory itself is cached.
// For uncached/read-through directories, always consult the filer directly so stale
// local entries do not leak back into lookup results.
// It also returns the log position the entry reflects: the entry's stored
// version, the lookup response's, or zero if unknown.
func (wfs *WFS) lookupEntry(ctx context.Context, fullpath util.FullPath) (*filer.Entry, entryVersion, fuse.Status) {
	dir, name := fullpath.DirAndName()
	dirPath := util.FullPath(dir)
	// Set when the cached directory has no entry at the name only because an
	// event removed one: the filer is asked, and a miss there is recorded.
	var removedTsNs int64
	removalToConfirm := false

	// The kernel can serve a directory listing from its page cache past
	// cacheMetaTtlSec, so ReadDir never runs and EnsureVisited is not called.
	// Invalidation, idle eviction, and a kernel Forget also drop a cached
	// listing without scheduling a rebuild. Rebuild here — once — so the
	// cache hit below serves metadata lookups instead of issuing one
	// LookupEntry RPC per entry.
	if !wfs.metaCache.IsDirectoryCached(dirPath) && wfs.inodeToPath.ShouldRebuildExpiredDir(dirPath, expiredDirRebuildCooldown) {
		// The rebuild lists the parent from the filer; let any pending async
		// flush of the target entry land first so the rebuilt cache does not
		// capture pre-flush metadata and bypass the wait below.
		if inode, found := wfs.inodeToPath.GetInode(fullpath); found {
			if !wfs.waitForPendingAsyncFlush(ctx, inode) {
				return nil, entryVersion{}, fuse.EINTR
			}
		}
		waitCtx, cancelWait := context.WithTimeout(ctx, wfs.lookupRebuildWaitTime())
		err := wfs.ensureDirectoryVisited(waitCtx, dirPath)
		cancelWait()
		if err != nil {
			// Record the attempt so the cooldown suppresses repeated rebuilds
			// while the listing keeps failing, and repeated waits while a slow
			// one is still running; once it elapses a later lookup retries.
			// Oversized dirs are already marked read-through.
			var tooLarge *meta_cache.DirectoryTooLargeError
			if !errors.As(err, &tooLarge) {
				wfs.inodeToPath.MarkRebuildAttempt(dirPath, time.Now())
			}
		}
	}

	changedLately := wfs.inodeToPath.ChangedLately(fullpath)
	if wfs.metaCache.IsDirectoryCached(dirPath) {
		if !wfs.metaCache.IsNameFresh(fullpath) {
			// A burst of remote changes invalidated this name's section, and a
			// workload that never reads the directory would read through per
			// entry until one did. Re-validate just that section here so the
			// lookups after this one are served from the cache again. As with
			// the rebuild above, let a pending flush land first so the section
			// refresh cannot capture pre-flush metadata. A failing refresh
			// backs off under the same cooldown the rebuild gate uses rather
			// than re-listing the range on every lookup.
			if sectionLo, stale := meta_cache.StaleRangeOf(wfs.metaCache, dirPath, name); stale && wfs.inodeToPath.ShouldRefreshStaleSection(dirPath, sectionLo, expiredDirRebuildCooldown) {
				if inode, found := wfs.inodeToPath.GetInode(fullpath); found {
					if !wfs.waitForPendingAsyncFlush(ctx, inode) {
						return nil, entryVersion{}, fuse.EINTR
					}
				}
				if err := meta_cache.EnsureNameFresh(ctx, wfs.metaCache, wfs, dirPath, name); err != nil {
					if errors.Is(err, meta_cache.ErrRefreshRangeTooLarge) {
						// The section outgrew one refresh: drop the cached
						// listing so a later lookup rebuilds it re-tiled, the
						// same way ReadDir falls back to read-through.
						wfs.purgeDirectoryCache(dirPath)
					} else {
						wfs.inodeToPath.MarkSectionRefreshAttempt(dirPath, sectionLo, time.Now())
						glog.V(2).Infof("lookupEntry: refresh stale section of %s: %v", dirPath, err)
					}
				}
			}
		}
		if wfs.metaCache.IsNameFresh(fullpath) {
			// One read answers both what is cached at the name and, if nothing
			// is, whether only an event says so: an event applied after it
			// cannot turn a miss into an ENOENT below.
			cachedEntry, cachedVersionTsNs, tombstoneTsNs, tombstoneToConfirm, cacheErr := wfs.metaCache.FindEntryOrRemoval(ctx, fullpath)
			if cacheErr != nil && cacheErr != filer_pb.ErrNotFound {
				glog.Errorf("lookupEntry: cache lookup for %s failed: %v", fullpath, cacheErr)
				return nil, entryVersion{}, fuse.EIO
			}
			if cachedEntry != nil && (!changedLately || wfs.sendingCreate(cachedEntry.Attr.Inode)) {
				glog.V(4).Infof("lookupEntry cache hit %s", fullpath)
				// Store versions come from applied events, not an RPC fence.
				return cachedEntry, entryVersion{tsNs: cachedVersionTsNs}, fuse.OK
			}
			// Re-check: the directory may have been evicted from cache between
			// our IsDirectoryCached check and FindEntry.
			// If it's no longer cached, fall through to the filer lookup below.
			if cachedEntry == nil && wfs.metaCache.IsDirectoryCached(dirPath) && wfs.metaCache.IsNameFresh(fullpath) {
				// Authoritative ENOENT only if inodeToPath also has no record.
				// If the kernel still tracks this inode, the three layers
				// disagree; trust the filer over the local cache (the
				// filer-ErrNotFound branch below logs the confirmed drift).
				if _, inodeFound := wfs.inodeToPath.GetInode(fullpath); !inodeFound {
					// Nor when an event took the entry away and nothing has
					// shown the name gone since: the removal may be the first
					// of the two events of a rename over this name, which the
					// filer holds throughout (see FindEntryOrRemoval).
					if !tombstoneToConfirm {
						glog.V(4).Infof("lookupEntry cache miss (dir cached) %s", fullpath)
						return nil, entryVersion{}, fuse.ENOENT
					}
					removedTsNs, removalToConfirm = tombstoneTsNs, true
					glog.V(4).Infof("lookupEntry: %s removed by an event, consulting filer", fullpath)
				} else {
					glog.V(2).Infof("lookupEntry: %s missing from cache while parent %s is cached; inode tracked, consulting filer", fullpath, dirPath)
				}
			}
		}
	}

	// About to trust the filer, so first let any async flush of a just-closed
	// handle land: it would otherwise answer with pre-close metadata, a
	// truncate's old size or a write's old chunks. The cache paths above are
	// already consistent and must not pay this wait.
	if inode, found := wfs.inodeToPath.GetInode(fullpath); found {
		if !wfs.waitForPendingAsyncFlush(ctx, inode) {
			return nil, entryVersion{}, fuse.EINTR
		}
	}

	// A deferred create stays a local placeholder, a handle with no filer
	// base, until a flush publishes it, and that flush can land while this
	// lookup is in flight. Note the path's handle if it is one, resolved
	// after the wait above.
	var placeholder *FileHandle
	if inode, found := wfs.inodeToPath.GetInode(fullpath); found {
		if fh, fhFound := wfs.fhMap.FindFileHandle(inode); fhFound && fh.baseEntry.Load() == nil {
			placeholder = fh
		}
	}

	// Directory not cached - fetch directly from filer without caching the entire directory.
	glog.V(4).Infof("lookupEntry fetching from filer %s", fullpath)
	entry, lookupVersion, err := wfs.lookupEntryOnFiler(ctx, fullpath)
	// For a placeholder the filer may answer not-found from a read taken
	// before the publish committed, and the flush may clear the dirty flag
	// before the answer arrives. One look at the handle's base decides.
	if err == filer_pb.ErrNotFound && placeholder != nil && ctx.Err() == nil {
		if inode, found := wfs.inodeToPath.GetInode(fullpath); found && inode == placeholder.inode {
			if placeholder.baseEntry.Load() == nil {
				// Still unpublished: the filer cannot have the file yet. The
				// copy the create cached answers while it is still this
				// file's; otherwise a snapshot of the handle does.
				if cached, cachedTsNs, cacheErr := wfs.metaCache.FindEntry(ctx, fullpath); cacheErr == nil && cached != nil && cached.Attr.Inode == placeholder.inode {
					return cached, entryVersion{tsNs: cachedTsNs}, fuse.OK
				}
				if localEntry := placeholder.entrySnapshot(dir); localEntry != nil {
					return localEntry, entryVersion{}, fuse.OK
				}
			} else {
				// A base comes only from the filer, here once it acknowledged
				// the publish. This request leaves after that, so its answer
				// is current: a miss means the file was removed since.
				glog.V(1).Infof("lookupEntry %s: published while the lookup was in flight, asking the filer again", fullpath)
				entry, lookupVersion, err = wfs.lookupEntryOnFiler(ctx, fullpath)
				if err == filer_pb.ErrNotFound && ctx.Err() == nil {
					return nil, entryVersion{}, fuse.ENOENT
				}
			}
		}
	}
	if err != nil {
		if ctx.Err() != nil {
			return nil, entryVersion{}, fuse.EINTR
		}
		if err == filer_pb.ErrNotFound {
			// The entry may exist in the local store from a deferred create
			// (deferFilerCreate=true) that hasn't been flushed yet. Only trust
			// the local store when an open file handle or pending async flush
			// confirms the entry is genuinely local-only; otherwise a stale
			// cache hit could resurrect a deleted/renamed entry.
			inode, inodeFound := wfs.inodeToPath.GetInode(fullpath)
			hasDirtyHandle := false
			hasPendingFlush := false
			if inodeFound {
				if fh, fhFound := wfs.fhMap.FindFileHandle(inode); fhFound && fh.dirtyMetadata.Load() {
					// Not one of a file that the filer had: another client has
					// taken the name.
					hasDirtyHandle = !changedLately || fh.baseEntry.Load() == nil
				}
				wfs.pendingAsyncFlushMu.Lock()
				_, hasPendingFlush = wfs.pendingAsyncFlush[inode]
				wfs.pendingAsyncFlushMu.Unlock()

				if hasDirtyHandle || hasPendingFlush {
					if localEntry, localVersionTsNs, localErr := wfs.metaCache.FindEntry(ctx, fullpath); localErr == nil && localEntry != nil {
						glog.V(4).Infof("lookupEntry found deferred entry in local cache %s", fullpath)
						return localEntry, entryVersion{tsNs: localVersionTsNs}, fuse.OK
					}
					// Cache eviction (idle, kernel Forget) can drop the local
					// placeholder a deferred create left behind. The handle
					// still holding the unflushed entry is authoritative for
					// it, so read it from there rather than reporting a file
					// that plainly exists as missing.
					if fh, fhFound := wfs.fhMap.FindFileHandle(inode); fhFound {
						fh.entryLock.RLock()
						localEntry := fh.GetEntry().filerEntry(dir)
						fh.entryLock.RUnlock()
						if localEntry != nil {
							glog.V(4).Infof("lookupEntry found deferred entry on its open handle %s", fullpath)
							return localEntry, entryVersion{}, fuse.OK
						}
					}
				}
			}
			if inodeFound && !changedLately {
				// Filer reports ErrNotFound for a path the kernel/local map
				// still tracks, with no in-flight create or flush to excuse
				// it. Log loudly (Warningf, not V(4)) so flake captures show
				// up without -v=4 — and include layer-by-layer state so the
				// next failed run pinpoints which layer dropped the entry.
				localPresent := false
				if localEntry, _, localErr := wfs.metaCache.FindEntry(ctx, fullpath); localErr == nil && localEntry != nil {
					localPresent = true
				}
				glog.Warningf("lookupEntry: filer ErrNotFound for tracked path %s (inode=%d dirtyHandle=%v pendingFlush=%v localCache=%v dirCached=%v) — possible coherence bug",
					fullpath, inode, hasDirtyHandle, hasPendingFlush, localPresent, wfs.metaCache.IsDirectoryCached(dirPath))
			} else {
				glog.V(4).Infof("lookupEntry not found %s", fullpath)
			}
			if removalToConfirm {
				// The name is gone, not being replaced: the cache answers for
				// it until an event changes it again.
				wfs.metaCache.ConfirmRemoval(ctx, fullpath, removedTsNs)
			}
			return nil, entryVersion{}, fuse.ENOENT
		}
		glog.Warningf("lookupEntry GetEntry %s: %v", fullpath, err)
		return nil, entryVersion{}, fuse.EIO
	}
	noteFound(ctx, entry)
	// The filer reads its store, which is ahead of the events applied here, so
	// the cache must not answer the next lookup with an older entry than this
	// one. It takes the answer with the filer's ids, as it holds every entry,
	// and hands back what it has when that is at least as new.
	if current, currentVersionTsNs := wfs.metaCache.CacheLookupAnswer(ctx, dirPath, entry); current != nil {
		glog.V(4).Infof("lookupEntry %s: the cache is at least as new as the filer's answer", fullpath)
		return current, entryVersion{tsNs: currentVersionTsNs}, fuse.OK
	}
	if entry != nil && entry.Attributes != nil && wfs.option.UidGidMapper != nil {
		entry.Attributes.Uid, entry.Attributes.Gid = wfs.option.UidGidMapper.FilerToLocal(entry.Attributes.Uid, entry.Attributes.Gid)
	}
	return filer.FromPbEntry(dir, entry), lookupVersion, fuse.OK
}

// lookupEntryOnFiler asks the filer for fullpath, bypassing the local cache.
func (wfs *WFS) lookupEntryOnFiler(ctx context.Context, fullpath util.FullPath) (*filer_pb.Entry, entryVersion, error) {
	dir, name := fullpath.DirAndName()
	var entry *filer_pb.Entry
	var version entryVersion
	err := wfs.withFilerClient(ctx, false, wfs.filerRPCWait(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		resp, lookupErr := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{
			Directory: dir,
			Name:      name,
		})
		if lookupErr != nil {
			return lookupErr
		}
		entry = resp.Entry
		version = entryVersion{tsNs: resp.LogTsNs, signature: resp.LogSignature}
		return nil
	})
	return entry, version, err
}

// entryVersion is a filer log position together with the clock domain it
// belongs to: the signature of the filer that stamped it, or zero when the
// position came from an event rather than an RPC fence.
type entryVersion struct {
	tsNs      int64
	signature int32
}

// sameClockDomain reports whether an event's timestamp is comparable with a
// fence stamped by the filer identified by fenceSignature. The filer that logs
// an event appends its own signature, so its presence means one clock produced
// both positions. A zero fence signature means the handle's position came from
// an event, whose ordering the subscription already provides.
func sameClockDomain(fenceSignature int32, eventSignatures []int32) bool {
	if fenceSignature == 0 {
		return true
	}
	for _, sig := range eventSignatures {
		if sig == fenceSignature {
			return true
		}
	}
	return false
}

// sameEntryContent reports whether two entries carry the same file content:
// size, inline bytes, and chunk list. Attributes are deliberately excluded —
// its caller decides whether the dirty-page overlay is still valid, and a
// metadata change (chmod, chown, touch, xattr) does not invalidate it.
func sameEntryContent(a, b *filer_pb.Entry) bool {
	if a == nil || b == nil {
		return a == b
	}
	if filer.FileSize(a) != filer.FileSize(b) || !bytes.Equal(a.Content, b.Content) {
		return false
	}
	if len(a.Chunks) != len(b.Chunks) {
		return false
	}
	for i := range a.Chunks {
		if a.Chunks[i].GetFileIdString() != b.Chunks[i].GetFileIdString() ||
			a.Chunks[i].Offset != b.Chunks[i].Offset || a.Chunks[i].Size != b.Chunks[i].Size {
			return false
		}
	}
	return true
}

// invalidateOpenFileHandle refreshes an open file handle from a metadata
// subscription event. No filer lookup here: it can fail transiently, and with
// the subscription cursor already past the event, nothing would retry.

// IsFileOpen reports whether any open file handle refers to the inode, which
// tells a caching front end that the handle's view of the file, not its own
// cached copy, is current.
func (wfs *WFS) IsFileOpen(inode uint64) bool {
	_, found := wfs.fhMap.FindFileHandle(inode)
	return found
}

// PathForInode reports the path the mount currently tracks for the inode, so
// a caching front end can tell whether a path it resolved earlier still names
// the same file. An unlinked file has no path while its handles drain.
func (wfs *WFS) PathForInode(inode uint64) (util.FullPath, bool) {
	path, status := wfs.inodeToPath.GetPath(inode)
	return path, status == fuse.OK
}

// SetEntryChangeListener registers a callback for every metadata event this
// mount applies. A front end whose client caches entries on its own side, and
// which the mount cannot invalidate directly, uses it to push the change out.
func (wfs *WFS) SetEntryChangeListener(fn func(meta_cache.EntryInvalidation)) {
	wfs.entryChangeMu.Lock()
	wfs.entryChanged = fn
	wfs.entryChangeMu.Unlock()
}

// onEntryInvalidation runs for every applied event, whether or not the path is
// open here, so a listener sees changes made anywhere in the cluster.
func (wfs *WFS) onEntryInvalidation(invalidation meta_cache.EntryInvalidation) {
	wfs.lookupAnswers.changed(invalidation.Path)
	defer wfs.fileEvents.note(invalidation)()
	wfs.entryChangeMu.RLock()
	listener := wfs.entryChanged
	wfs.entryChangeMu.RUnlock()
	if listener != nil {
		listener(invalidation)
	}
	if invalidation.Deleted && invalidation.WasDirectory {
		wfs.inodeToPath.ForgetFileInode(invalidation.Path, invalidation.Inode)
	}
	// Noted before the names move, so that no request finds them moved and
	// nothing noted. An inode that gets the old name after had is not noted: it
	// is a later file's, and stays.
	had, _ := wfs.inodeToPath.GetInode(invalidation.Path)
	losing := wfs.losingName(invalidation, had)
	wfs.inodeToPath.LoseName(losing...)
	if !wfs.ownEvent(invalidation) {
		switch {
		case invalidation.RenamedTo != "":
			wfs.inodeToPath.NoteChanged(invalidation.Path)
			if n := len(losing); n > 0 && losing[n-1] != had {
				wfs.inodeToPath.NoteNameTaken(invalidation.RenamedTo)
			}
		case invalidation.Deleted && !invalidation.WasDirectory, replacedByAnotherFile(invalidation.Entry, invalidation.Replaced):
			wfs.inodeToPath.NoteNameTaken(invalidation.Path)
		}
	}
	parent, _ := invalidation.Path.DirAndName()
	if wfs.option.NfsExport && !wfs.ownEvent(invalidation) && changesListing(invalidation) {
		// Before the notify, so the kernel finds the new times when it asks again.
		wfs.touchDirForPeer(util.FullPath(parent), invalidation.TsNs)
	}
	if invalidation.RenamedTo != "" {
		wfs.movePeerDirTime(invalidation.Path, invalidation.RenamedTo)
	}
	wfs.invalidateKernelDirListing(util.FullPath(parent))
	if invalidation.WasDirectory && invalidation.Entry == nil {
		// A directory made at the name since can list a row the event took out.
		wfs.invalidateKernelDirListing(invalidation.Path)
	}
	if !wfs.ownEvent(invalidation) {
		wfs.nameOpenHardLink(invalidation)
	}
	// An inode with an open handle has its rename applied above, together with
	// the handle's own path bookkeeping. This is for the rest: the kernel goes
	// on addressing a moved inode by nodeid whether or not anything holds it
	// open.
	handled, replacedInode, detached := wfs.invalidateOpenFileHandle(invalidation)
	wfs.followFromTakenName(invalidation)
	if len(invalidation.LiveHardLinkId) > 0 && !wfs.ownEvent(invalidation) {
		wfs.hardLinkLostName(invalidation)
	}
	// A peer changed a file: the kernel asks for its attributes again, where a
	// stat, or a read of the file held open, went by the previous ones for
	// attrValidSec.
	if entry := invalidation.Entry; entry != nil && !entry.IsDirectory && !wfs.ownEvent(invalidation) {
		if inode, found := wfs.inodeToPath.GetInode(invalidation.Path); found {
			if fh, open := wfs.fhMap.FindFileHandle(inode); open {
				if !fh.formerEnd.holdsBack() { // else it asks once the page is gone
					wfs.refreshKernelAttr(inode, wfs.handleKernelAttr(fh))
				}
			} else if !handled {
				wfs.refreshKernelAttr(inode, kernelAttrOf(entry))
			}
			if wfs.option.WritebackCache {
				wfs.renewKernelInode(inode, invalidation.Path)
			}
		}
	}
	laterDirectory := false
	for !handled && invalidation.RenamedTo != "" {
		renameUnhandled()
		// Only the file this mount's own rename moved: a later file at the old
		// name stays. A peer's rename names a file by a number another file
		// here may hold, so it moves the source as before.
		fileInode := uint64(0)
		if wfs.ownEvent(invalidation) {
			fileInode = invalidation.FileInode()
		}
		done := true
		if fileInode == 0 && invalidation.WasDirectory {
			// A later directory at the old name stays as well: a program working
			// in it goes by its inode alone. So does what is open there: a file.
			moved := false
			if !wfs.laterFileAt(invalidation, had) {
				wfs.moveUnopened(had, invalidation.Path, func() {
					replacedInode, moved = wfs.inodeToPath.MoveDirectory(had, invalidation.Path, invalidation.RenamedTo, invalidation.Inode, invalidation.TsNs, invalidation.RenamedNs)
				})
			}
			laterDirectory = !moved
		} else if wfs.holdsFileAt(invalidation.RenamedTo, invalidation) {
			// The new name was opened here since the rename, once the filer or
			// the cache had the file there, under the inode the name had. It
			// keeps it, and the vacated name no longer leads to the inode it had.
			detached = !wfs.laterFileAt(invalidation, had) && wfs.dropVacatedName(invalidation, fileInode)
		} else if wfs.holdsLaterFileAt(invalidation.RenamedTo, invalidation) {
			// What the rename moved has left the new name again, and a file
			// made since has it. The old name goes too, if it is still that of
			// the renamed file: a hard link cannot tell.
			if renamed := invalidation.FileInode(); renamed != 0 {
				detached = wfs.dropVacatedName(invalidation, renamed)
			}
		} else if !wfs.holdsHardLinkAt(invalidation.RenamedTo, invalidation.HardLinkId) && !wfs.laterFileAt(invalidation, had) {
			// A handle at the target already holds the hard-linked file the
			// rename moved: a flush or an open here moved it off the source name
			// before this event, and a lookup may have put another file there.
			mover := had
			if fileInode != 0 {
				mover = fileInode
			}
			done = wfs.moveUnopened(mover, invalidation.Path, func() {
				replacedInode = wfs.inodeToPath.MoveSeenPath(mover, invalidation.Path, invalidation.RenamedTo)
			})
		}
		if done {
			break
		}
		// A create or an open put a handle on the inode since: whether the
		// event is about its file is for the handle to tell.
		handled, replacedInode, detached = wfs.invalidateOpenFileHandle(invalidation)
	}
	if invalidation.RenamedTo != "" && invalidation.WasDirectory {
		wfs.followDirectories()
	}
	if !handled && invalidation.RenamedTo == "" && len(invalidation.LiveHardLinkId) > 0 {
		// Otherwise the next open by nodeid resolves to the deleted name. It
		// stays if a newer stored entry shows the file has it again.
		// Another hard link there may have the name under an inode of its own.
		cached, _, newer := wfs.cachedEntrySince(invalidation.Path, invalidation.TsNs)
		if !newer {
			// A lookup may have put the hard link the event wrote there at the
			// name already, under its own inode.
			taker := invalidation.Entry
			if inode, found := wfs.inodeToPath.GetInode(invalidation.Path); found &&
				(len(taker.GetHardLinkId()) == 0 || taker.GetAttributes().GetInode() != inode) {
				wfs.inodeToPath.RemoveAliasOf(inode, invalidation.Path)
			}
		} else if !bytes.Equal(cached.HardLinkId, invalidation.LiveHardLinkId) {
			wfs.removeAliasOfHardLink(invalidation.Path, invalidation.LiveHardLinkId, len(cached.HardLinkId) > 0)
		}
	}
	// And again: a lookup in between still found the file by its old name, and
	// took the note away.
	wfs.inodeToPath.LoseName(losing...)
	if invalidation.RenamedTo != "" {
		// What still has the old name took it after the rename.
		wfs.inodeToPath.KeepName(invalidation.Path)
		if wfs.holdsLaterDirectoryAt(invalidation.RenamedTo, invalidation) {
			wfs.inodeToPath.KeepName(invalidation.RenamedTo)
		}
	}
	// The kernel holds a lookup of an inode without a handle as well.
	detached = detached || len(losing) > 0 && invalidation.RenamedTo != "" && !laterDirectory
	// A rename over an existing file destroys it, so its handle must not flush
	// the old content back over what took the name. Marked from here, holding
	// no other handle's lock.
	if replacedInode != 0 {
		wfs.markHandleReplaced(replacedInode, invalidation)
		if invalidation.WasDirectory && !wfs.madeAfterRename(invalidation, replacedInode) {
			// The kernel has the new name with the inode that just lost it, from
			// a lookup that found the name before this event. It does not redo a
			// mkdir or a symlink on ESTALE, so it looks the name up again.
			wfs.invalidateKernelEntry(invalidation.RenamedTo)
		}
	}
	if laterDirectory {
		// The new name is the renamed directory's all the same.
		if inode, found := wfs.inodeToPath.GetInode(invalidation.RenamedTo); found {
			wfs.markNameTaken(inode, invalidation)
		}
	}
	// The kernel still resolves the name to the inode whose handle just lost
	// it, for as long as it trusts its lookup. With that lookup dropped, a
	// call by path reaches the file that has the name now, or none. A removed
	// name of a hard-linked file goes too: a flush or an open here may have
	// moved the inode off it before this event, which then detaches nothing.
	// So does a removed directory, which a mkdir would find there.
	removedDir := invalidation.Deleted && invalidation.WasDirectory && invalidation.RenamedTo == "" && !wfs.ownEvent(invalidation)
	if (detached || removedDir || len(invalidation.LiveHardLinkId) > 0 ||
		(invalidation.RenamedTo != "" && len(invalidation.HardLinkId) > 0)) && !wfs.laterDirectoryTook(invalidation) {
		wfs.invalidateKernelEntry(invalidation.Path)
	}
	if invalidation.RenamedTo == "" && !invalidation.Deleted {
		return
	}
	// A directory rename replayed here left what the event is about at another
	// name.
	if path, found := wfs.inodeToPath.TakeElsewhere(invalidation.Path, invalidation.Inode); found && path != invalidation.RenamedTo {
		if !wfs.laterDirectoryTook(invalidation) {
			wfs.invalidateKernelEntry(invalidation.Path)
		}
		invalidation.Path = path
		wfs.onEntryInvalidation(invalidation)
	}
}

// laterDirectoryTook reports whether another directory has the name that the event
// vacated: one that was made, found or moved there since, or is just being made. The
// kernel goes by the name alone and would drop that one, and a program that works in it
// would lose its working directory. A mkdir enters what it made before it counts as
// done, so whether there is one is asked first.
func (wfs *WFS) laterDirectoryTook(vacated meta_cache.EntryInvalidation) bool {
	if made, making := wfs.metaCache.MakingDirectory(vacated.Path); making {
		return made != vacated.Inode // else another client had it before the mkdir has its answer
	}
	inode, found := wfs.inodeToPath.GetInode(vacated.Path)
	return found && wfs.inodeToPath.IsOtherDirectory(inode, vacated.Inode)
}

// madeAfterRename reports whether the kernel has, or is about to get, another directory
// at the new name than the renamed one or replaced, the inode the rename took it from.
// As for laterDirectoryTook, a mkdir that is still running counts.
func (wfs *WFS) madeAfterRename(rename meta_cache.EntryInvalidation, replaced uint64) bool {
	if made, making := wfs.metaCache.MakingDirectory(rename.RenamedTo); making {
		return made != rename.Inode && made != wfs.inodeToPath.DirectoryNumber(replaced)
	}
	return wfs.holdsLaterDirectoryAt(rename.RenamedTo, rename)
}

// renameUnhandled runs when the event of a rename has found nothing open at the
// old name, before the name moves. A hook for tests.
var renameUnhandled = func() {}

// changesListing reports an event that gives a name in a directory to a file or
// takes it from one, as opposed to a change of the file that has the name.
func changesListing(invalidation meta_cache.EntryInvalidation) bool {
	return invalidation.Entry == nil || invalidation.Replaced == nil || replacedByAnotherFile(invalidation.Entry, invalidation.Replaced)
}

// invalidateKernelEntry drops the kernel's cached lookup of path, so its next
// use of the name asks again. Called from the invalidation worker with no
// handle lock held, for the reasons invalidateKernelDirListing gives: the
// kernel takes the parent directory's lock for it, and waits there for any
// request on that directory this mount is still serving.
func (wfs *WFS) invalidateKernelEntry(path util.FullPath) {
	server := wfs.fuseServer
	if server == nil {
		return
	}
	dir, name := path.DirAndName()
	for _, dirInode := range wfs.inodeToPath.InodesOf(util.FullPath(dir)) {
		wfs.sendKernelNotify(func() {
			if status := kernelEntryNotify(server, dirInode, name); status != fuse.OK && status != fuse.ENOENT && status != fuse.ENOSYS {
				glog.V(4).Infof("invalidate kernel lookup of %s: %v", path, status)
			}
		})
	}
}

// invalidateKernelEntrySoon is invalidateKernelEntry for a name taken off its
// inode while a request is served. An open by that name would still reach the
// inode, and nothing here would tell any more. It does not wait: the kernel may
// be holding the directory for that very request.
func (wfs *WFS) invalidateKernelEntrySoon(path util.FullPath) {
	if wfs.fuseServer != nil {
		go wfs.invalidateKernelEntry(path)
	}
}

// renewKernelInode has the kernel look a file up again that a peer changed. With
// writeback caching it goes on with the size and the times that it has for an
// inode, whatever it is told: of a file that is longer by now it reads the first
// part only, and it appends over what the peer wrote. It lets go of the inode with
// the names of the file, but not while the file is open, when a lookup would only
// give a name back to the same inode: they go once it is closed and stored. path is
// the one that the file has here if the kernel has forgotten the inode since.
func (wfs *WFS) renewKernelInode(inode uint64, path util.FullPath) {
	for {
		fh, open := wfs.fhMap.FindFileHandle(inode)
		if !open {
			break
		}
		fh.kernelInodeOld.Store(true)
		if still, _ := wfs.fhMap.FindFileHandle(inode); still == fh {
			return // the end of the handle finds the mark
		}
	}
	names := wfs.inodeToPath.GetAllPaths(inode)
	if path != "" && !slices.Contains(names, path) {
		names = append(names, path)
	}
	for _, name := range names {
		wfs.invalidateKernelEntry(name)
	}
}

// kernelEntryNotify drops the kernel's cached lookup of name in the directory
// parent. Tests replace it.
var kernelEntryNotify = func(server *fuse.Server, parent uint64, name string) fuse.Status {
	return server.EntryNotify(parent, name)
}

// invalidateKernelDirListing drops the kernel's cached listing of the directory
// dir. Safe here because invalidations run on their own worker, never
// on a thread serving a kernel request; notifying from a handler can deadlock
// against the page it holds, which is why a handler drops attributes at most.
// A directory the kernel has not looked up has no inode here and nothing
// cached, so it is skipped.
func (wfs *WFS) invalidateKernelDirListing(dir util.FullPath) {
	wfs.invalidateKernelListingsOf(wfs.inodeToPath.InodesOf(dir))
}

// kernelInodeNotify drops the kernel's cached attributes of an inode, and its
// cached data in the range unless off is negative. Tests replace it.
var kernelInodeNotify = func(server *fuse.Server, inode uint64, off, length int64) fuse.Status {
	return server.InodeNotify(inode, off, length)
}

// invalidateKernelListings drops the listing the kernel keeps for every
// directory it holds: OpenDir lets it keep listings in the page cache across
// opens, so without a notify it serves them again without asking the mount.
// Must not run on a thread serving a kernel request, for the reasons
// invalidateKernelDirListing gives.
func (wfs *WFS) invalidateKernelListings() {
	wfs.invalidateKernelListingsOf(wfs.inodeToPath.DirectoryInodes())
}

func (wfs *WFS) invalidateKernelListingsOf(dirInodes []uint64) {
	server := wfs.fuseServer
	if server == nil {
		return
	}
	for _, inode := range dirInodes {
		// ENOENT is the kernel not holding the inode, ENOSYS a kernel without the
		// notify; neither is worth a line.
		if status := kernelInodeNotify(server, inode, 0, -1); status != fuse.OK && status != fuse.ENOENT && status != fuse.ENOSYS {
			glog.V(4).Infof("invalidate kernel listing of inode %d: %v", inode, status)
		}
	}
}

// MountRoot is the filer path this mount is rooted at. Event paths are absolute
// on the filer; a front end that addresses files relative to the mount needs it
// to translate them.
func (wfs *WFS) MountRoot() util.FullPath {
	return util.FullPath(wfs.option.FilerMountRootPath)
}

// ownEvent reports an event this mount caused, which reaches it after the
// local apply. Creation times compare only within this mount's clock: a
// peer's file, or one moved in from another name, may be older and still
// take the name.
func (wfs *WFS) ownEvent(invalidation meta_cache.EntryInvalidation) bool {
	return slices.Contains(invalidation.Signatures, wfs.signature)
}

// followRename moves an open handle to the name its file was renamed to.
// Called with the handle's lock and entryLock held.
func (wfs *WFS) followRename(fh *FileHandle, to util.FullPath, tsNs int64) {
	fh.followedRename = followedRename{to: to, tsNs: tsNs}
	fh.takenName.Store(util.FullPath(""))
	fh.RememberPath(to)
	// The inode moved with the same contents. Keep If-Match pinned
	// to the original revision while following its new name.
	if stage := fh.sseStage; stage != nil && stage.partial != nil {
		stage.partial.path = string(to)
	}
	if _, newName := to.DirAndName(); newName != "" {
		fh.UpdateEntry(func(entry *filer_pb.Entry) {
			if entry != nil {
				entry.Name = newName
			}
		})
	}
	// A read-only handle never reaches SetEntry, AddChunks, or truncate
	// again, so its token refreshes must look up the new name.
	wfs.readAuth.TrackHandle(to, fh)
}

// invalidateOpenFileHandle applies one event to the handle that has the entry
// open, reporting whether it found one: a handle owns its inode's rename
// bookkeeping, and the caller moves the table only for inodes without one. Any
// inode a rename destroyed comes back for the caller to mark, since marking it
// here would hold two handle locks at once. detached reports that the handle's
// inode gave the event's path up, to another file or to a delete, for the
// caller to tell the kernel once the handle's locks are released.
func (wfs *WFS) invalidateOpenFileHandle(invalidation meta_cache.EntryInvalidation) (handled bool, replacedInode uint64, detached bool) {
	filePath, eventEntry, eventTsNs := invalidation.Path, invalidation.Entry, invalidation.TsNs
	inode, inodeFound := wfs.inodeToPath.GetInode(filePath)
	if !inodeFound {
		return
	}
	fh, fhFound := wfs.fhMap.FindFileHandle(inode)
	if !fhFound {
		return
	}
	laterAtTarget := false
	if invalidation.RenamedTo != "" {
		target, found := wfs.inodeToPath.GetInode(invalidation.RenamedTo)
		laterAtTarget = found && target != inode && wfs.holdsLaterFileAt(invalidation.RenamedTo, invalidation)
	}
	handled = true
	fhActiveLock := wfs.fhLockTable.AcquireLock("invalidateFunc", fh.fh, util.ExclusiveLock)
	defer wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)
	fh.entryLock.Lock()
	defer fh.entryLock.Unlock()

	// Another mount created, renamed or deleted a file at the name of one this
	// mount created and has not published. That is not this handle's file:
	// installing the peer's entry would discard the unflushed writes, and a
	// rename or delete would move or unlink a file the filer never had. The
	// handle keeps its writes and its name. Its flush creates the entry only
	// if the name is free, so a taken name is reported as a conflict there.
	if fh.unpublishedCreate() {
		return
	}

	// Nor is what had the name before the filer stored the handle's file. An
	// event about that can come late, for a file created, opened or renamed here
	// since. Taken for one of another file that has the name now, it would have
	// the handle marked deleted, and what is written from then on would be
	// dropped without an error. If the handle's file has no inode number, the
	// event may be about that very file.
	if held, _, _ := fh.fileIdentity(); held != 0 && held != invalidation.Inode && fh.storedAfter(invalidation) {
		return
	}
	// The same where nothing orders the two, unless the event says that it is
	// the handle's file that another one was written over.
	if entry, base := invalidation.Entry, fh.baseEntry.Load(); entry != nil && len(base.GetHardLinkId()) == 0 && replacedByAnotherFile(entry, base) &&
		(invalidation.Replaced == nil || replacedByAnotherFile(invalidation.Replaced, base)) && fh.unordered(invalidation) {
		return
	}

	// An event about another file that had this name is not about the one the
	// handle holds. A writer that renames tmp files into place recreates the
	// name every few seconds, and a delayed event about the earlier file, this
	// mount's own included, finds the next one here: moving it to the earlier
	// file's new name, or giving the name up to the earlier file, left its
	// flush publishing under the wrong name or not at all. A rename or a
	// delete names the file it moved or removed; any other event is skipped
	// only when it is this mount's own and about an earlier file (another
	// inode number, created no later than the one held), so a file a peer put
	// at the name still reaches the handle.
	if invalidation.RenamedTo != "" || invalidation.Deleted {
		if fh.holdsAnotherFileThan(invalidation) {
			return
		}
		// The hard-linked file the rename moved is open at the target, so
		// what this handle holds at the source is another file.
		if invalidation.RenamedTo != "" && !bytes.Equal(fh.baseEntry.Load().GetHardLinkId(), invalidation.HardLinkId) &&
			wfs.holdsHardLinkAt(invalidation.RenamedTo, invalidation.HardLinkId) {
			return
		}
		// What the rename moved has left the target, and a file made since has
		// it: the caller keeps that name and drops the vacated one.
		if laterAtTarget {
			handled = false
			return
		}
	} else if wfs.ownEvent(invalidation) && fh.holdsLaterFileThan(invalidation) {
		return
	}

	// A rename changes which name the inode answers to, not which version of
	// its content the handle holds, so it is applied ahead of the version fence
	// below - a fence that skipped it would strand the inode and the handle on
	// a name the filer has vacated. MovePath reports whether the source was
	// still ours to move, which is what makes a replayed rename a no-op here.
	moved := false
	if invalidation.RenamedTo != "" {
		if sourceInode, replaced := wfs.inodeToPath.MovePath(filePath, invalidation.RenamedTo, inode); sourceInode != 0 {
			moved = true
			if replaced != inode {
				replacedInode = replaced
			}
			wfs.followRename(fh, invalidation.RenamedTo, eventTsNs)
			if wfs.fhMap.IsRenamedTo(fh) {
				wfs.noteRenamedTo(fh, invalidation)
			}
		}
	}

	// Invalidations apply asynchronously: the handle may already reflect this
	// event or newer state, and rolling it back would never be corrected.
	// Only skip within one clock domain — the handle's position may have been
	// stamped by a different filer, whose clock says nothing about this
	// event's. Applying across domains costs a re-apply the base-equality
	// check absorbs; skipping across them leaves the handle stale for good.
	if eventTsNs != 0 && eventTsNs <= fh.entryVersionTsNs.Load() &&
		sameClockDomain(fh.entryVersionSignature.Load(), invalidation.Signatures) {
		// The newer content went through the handle's name. Another name of
		// the file that a peer removed is gone all the same, unless the cache
		// has it back.
		if link := invalidation.LiveHardLinkId; sameHardLink(fh.baseEntry.Load().GetHardLinkId(), link) && filePath != fh.FullPath() && !wfs.ownEvent(invalidation) {
			if cached, _, newer := wfs.cachedEntrySince(filePath, eventTsNs); !newer || !bytes.Equal(cached.HardLinkId, link) {
				_, detached = wfs.inodeToPath.RemoveAliasOf(inode, filePath)
			}
		}
		return
	}
	// A rename changes no content, nor does the link that gave the handle this
	// name, and the handle of the same hard-linked file may have stored newer
	// content since. Another filer's clock cannot tell, the time of the last
	// write does.
	if (invalidation.RenamedFrom != "" || fh.followedRename.isFor(invalidation)) && sameHardLink(fh.baseEntry.Load().GetHardLinkId(), invalidation.HardLinkId) &&
		!sameClockDomain(fh.entryVersionSignature.Load(), invalidation.Signatures) && !writtenAfter(eventEntry, fh.baseEntry.Load()) {
		return
	}

	// A cached parent's store entry is the ordered merge of this event and
	// anything applied since. An uncached parent takes no store writes, so a
	// hit there is a stale leftover — use the event entry instead.
	//
	// A handle that just followed its file to another name has nothing to
	// learn at the path it left: whatever the cache holds there by now is
	// another file's. The rename's event for the new path brings the entry.
	var candidate *filer_pb.Entry
	candidateTsNs := eventTsNs
	if !moved {
		if storeEntry, storeVersionTsNs, found := wfs.cachedEntrySince(filePath, eventTsNs); found {
			candidate = storeEntry.ToProtoEntry()
			candidateTsNs = storeVersionTsNs
		}
	}
	// The cache may be events ahead and hold another file at the name by now.
	// What a peer did to the handle's hard-linked file is then in the event
	// alone, and the name is given up once the inode has another.
	if candidate != nil && !bytes.Equal(candidate.HardLinkId, eventEntry.GetHardLinkId()) && isLinkOf(eventEntry, fh.baseEntry.Load()) {
		candidate, candidateTsNs = nil, eventTsNs
		if wfs.followSurvivingLink(fh, inode, filePath) {
			detached = true
			fh.linkRefresh = eventEntry.HardLinkId
		}
	}
	if candidate == nil && eventEntry != nil {
		candidate = proto.Clone(eventEntry).(*filer_pb.Entry)
		if candidate.Attributes == nil {
			candidate.Attributes = &filer_pb.FuseAttributes{}
		}
		if wfs.option.UidGidMapper != nil {
			candidate.Attributes.Uid, candidate.Attributes.Gid = wfs.option.UidGidMapper.FilerToLocal(candidate.Attributes.Uid, candidate.Attributes.Gid)
		}
	}
	// The event took the name from the hard-linked file, and nothing has given
	// it back: the handle goes on under another name this mount knows. The next
	// flush reads that name's stored entry before publishing, so the version
	// stays where it was.
	// A handle on another file the cache shows at the name stays.
	if id := invalidation.LiveHardLinkId; len(id) > 0 && !bytes.Equal(candidate.GetHardLinkId(), id) &&
		(candidate == nil || bytes.Equal(fh.baseEntry.Load().GetHardLinkId(), id)) &&
		wfs.followSurvivingLink(fh, inode, filePath) {
		detached = true
		fh.linkRefresh = id
		return
	}
	if candidate == nil {
		// Path vacated. A rename left the file alive at its new name, so the
		// handle follows it — an open fd tracks the inode, and leaving it on
		// the old path would make its next flush recreate that name instead of
		// updating the renamed file. An actual delete instead marks the handle
		// so no flush recreates the unlinked name. Either way the entry and
		// dirty pages stay, so the open fd still reads its buffered writes.
		if invalidation.Deleted {
			// No name left here: the inode gives this one up, as after a
			// local unlink. A file created at the name later is another
			// file, and gets an inode and a handle of its own.
			//
			// The inode was resolved from the name before the wait for the
			// handle's lock. A flush that held the lock meanwhile may have
			// found the name gone from the filer and moved the handle to
			// another name of the file (followRemovedLink), as a rename on
			// this mount moves it: the delete is then of a name the handle
			// has left, and the file it publishes is not the one removed.
			// Marked deleted, its flushes would be skipped and acknowledged.
			if detached = wfs.inodeToPath.RemovePathOf(inode, filePath); !detached || wfs.leaveLastName(fh, invalidation.LiveHardLinkId) {
				return
			}
			wfs.endHandle(fh, filePath, invalidation)
		}
		if !fh.dirtyMetadata.Load() {
			fh.dirtyPages.Destroy()
			fh.dirtyPages = newPageWriter(fh, wfs.option.ChunkSizeLimit)
		}
		fh.advanceEntryVersion(eventTsNs, 0)
		return
	}
	if candidate.Attributes != nil {
		candidate.Attributes.FileSize = filer.FileSize(candidate)
	}
	// An event's chunks come without id strings, which the base holds.
	filer_pb.AfterEntryDeserialization(candidate.Chunks)
	// Already reflected — an under-fenced re-delivery (a fence is a lower
	// bound). Judged against the base, not the live entry: local writes move
	// the live entry, and a re-delivered base must not discard them.
	base := fh.baseEntry.Load()
	if base != nil && proto.Equal(candidate, base) {
		fh.advanceEntryVersion(candidateTsNs, 0)
		return
	}
	// Late, and from a filer whose positions do not compare with the handle's.
	// No other event would bring the handle forward again.
	if wfs.holdsLaterVersionThan(fh, candidate, invalidation) {
		return
	}
	// The event says that the handle's file is gone, and the cache is ahead of it:
	// it has the next file at the name. What was written ends with the file, as when
	// the event comes first.
	gone := invalidation.Deleted && replacedByAnotherFile(candidate, base) && invalidation.FileInode() == base.GetAttributes().GetInode()
	// A dirty handle replays its own changes onto the peer's entry, keeping
	// its pages. An unmergeable change or a replaced file keeps the writes;
	// the flush reports the conflict.
	if stage := fh.sseStage; stage != nil && !replacedByAnotherFile(candidate, stage.base) {
		// A metadata-only event must not erase local bytes or change their size.
		if sameContentFile(candidate, stage.base) && sameEntryContent(candidate, stage.base) && candidate.CommitTsNs > stage.base.CommitTsNs {
			oldBase := stage.base.GetAttributes()
			mtimeChanged := candidate.Attributes.Mtime != oldBase.GetMtime() || candidate.Attributes.MtimeNs != oldBase.GetMtimeNs()
			stage.base = proto.Clone(candidate).(*filer_pb.Entry)
			fh.baseEntry.Store(stage.base)
			fh.entry.Lock()
			old := fh.entry.Entry.Attributes
			if stage.dirty {
				candidate.Attributes.FileSize = uint64(stage.data.size)
			}
			if !mtimeChanged {
				candidate.Attributes.Mtime, candidate.Attributes.MtimeNs = old.Mtime, old.MtimeNs
			} else {
				stage.mtime = ""
			}
			clearSSEPublishedPrivileges(candidate)
			fh.entry.Entry = candidate
			fh.entry.Unlock()
			fh.advanceEntryVersion(candidateTsNs, 0)
		}
		return
	}
	if fh.dirtyMetadata.Load() && base != nil && !gone {
		if sameContentFile(candidate, base) && fh.mergePeerContent(candidate, base) {
			fh.adoptPeerBase(proto.Clone(candidate).(*filer_pb.Entry))
			fh.advanceEntryVersion(candidateTsNs, 0)
		}
		if replacedByAnotherFile(candidate, base) {
			fh.takenName.Store(filePath)
		} else {
			fh.takenName.Store(util.FullPath(""))
		}
		return
	}
	// Another file has the name: a peer renamed it over the one this handle
	// has open, from a source this mount never looked up, so no MovePath
	// reported the handle's inode as replaced. Installing the newcomer would
	// send every later write, truncate and chmod through this descriptor to
	// it. The inode gives the name up instead, as a replaced rename target
	// does: the kernel walks the path again and reaches the newcomer under an
	// inode of its own.
	if replacedByAnotherFile(candidate, base) || (!fh.followedRename.broughtHere(invalidation) && tookTheNameWithTheSameInode(invalidation, candidate, base)) {
		// A hard-linked file lives on under its other names, and the handle
		// with it under one this mount knows, as after a peer's unlink of
		// one name. The next flush reads the survivor's stored entry before
		// publishing, so the version stays where it was.
		if len(base.HardLinkId) > 0 && wfs.followSurvivingLink(fh, inode, filePath) {
			detached = true
			fh.linkRefresh = base.HardLinkId
			return
		}
		// A local rename may have moved the inode off the name since it was
		// looked up; the file then lives on under its new one.
		if !wfs.inodeToPath.RemovePathOf(inode, filePath) {
			return
		}
		detached = true
		if wfs.leaveLastName(fh, base.HardLinkId) {
			return
		}
		// No name left here: the handle's file is gone, as after a delete.
		wfs.endHandle(fh, filePath, invalidation)
		fh.advanceEntryVersion(candidateTsNs, 0)
		return
	}
	// Dirty pages overlay content, so only a content change invalidates them:
	// a metadata-only event (chmod, touch, or a committed copy's own event
	// against an approximate base) leaves them valid.
	if base == nil || !sameEntryContent(candidate, base) {
		fh.dirtyPages.Destroy()
		fh.dirtyPages = newPageWriter(fh, wfs.option.ChunkSizeLimit)
	}
	fh.takePeerEntry(candidate)
	fh.baseEntry.Store(proto.Clone(candidate).(*filer_pb.Entry))
	fh.advanceEntryVersion(candidateTsNs, 0)
	return
}

// holdsLaterVersionThan reports whether entry, which the event brings, is from
// before what the handle holds. The commit stamps tell, and for what this mount
// changed itself its own clock where the filers set no stamps. A hard-linked file
// can have been stored by another of its names, which tells nothing.
func (wfs *WFS) holdsLaterVersionThan(fh *FileHandle, entry *filer_pb.Entry, event meta_cache.EntryInvalidation) bool {
	base := fh.baseEntry.Load()
	if len(base.GetHardLinkId()) > 0 || len(entry.HardLinkId) > 0 {
		return false
	}
	if entry.CommitTsNs != 0 && entry.CommitTsNs < max(base.GetCommitTsNs(), fh.renamedTsNs.Load()) {
		return true
	}
	return wfs.ownEvent(event) && fh.unordered(event) && changedAfter(base, entry)
}

// changedAfter reports whether a was changed later than b, by the clock of the
// client that changed both. Not by the time of the last write, which a program
// can set back.
func changedAfter(a, b *filer_pb.Entry) bool {
	at, atNs := filer.CtimeOf(a.GetAttributes())
	bt, btNs := filer.CtimeOf(b.GetAttributes())
	return at > bt || at == bt && atNs > btNs
}

// followFromTakenName applies a rename or a delete to the handle of a file that
// a late rename brought to the event's path while a file made since had it here
// (see dropVacatedName): the name does not lead to it. A rename onto such a
// name destroys the file there, as MovePath reports for one the name leads to.
func (wfs *WFS) followFromTakenName(invalidation meta_cache.EntryInvalidation) {
	if invalidation.RenamedTo == "" && !invalidation.Deleted {
		return
	}
	if over := wfs.fhMap.FindRenamedTo(invalidation.RenamedTo); over != nil && invalidation.RenamedTo != "" {
		lock := wfs.fhLockTable.AcquireLock("followFromTakenName", over.fh, util.SharedLock)
		destroyed := wfs.followedOnlyTo(over, invalidation.RenamedTo, invalidation.TsNs)
		wfs.fhLockTable.ReleaseLock(over.fh, lock)
		if destroyed {
			wfs.markHandleReplaced(over.inode, invalidation)
		}
	}
	for _, fh := range wfs.fhMap.NotedAt(invalidation.Path) {
		if fh.holdsFileOf(invalidation) && wfs.followFromNote(fh, invalidation) {
			return
		}
	}
}

// followFromNote applies the rename or the delete to one handle noted by the
// event's path, and reports whether that handle's file is the one it is about.
func (wfs *WFS) followFromNote(fh *FileHandle, invalidation meta_cache.EntryInvalidation) bool {
	later := wfs.holdsLaterFileAt(invalidation.RenamedTo, invalidation)
	lock := wfs.fhLockTable.AcquireLock("followFromNote", fh.fh, util.ExclusiveLock)
	defer wfs.fhLockTable.ReleaseLock(fh.fh, lock)
	fh.entryLock.Lock()
	defer fh.entryLock.Unlock()
	if !wfs.followedOnlyTo(fh, invalidation.Path, invalidation.TsNs) || !fh.holdsFileOf(invalidation) {
		return false
	}
	if invalidation.Deleted {
		wfs.endHandle(fh, invalidation.Path, invalidation)
		return true
	}
	wfs.followRename(fh, invalidation.RenamedTo, invalidation.TsNs)
	// A file that came there since keeps the name. This one has left it again, as
	// an event that is still to come tells of the one noted there.
	if !wfs.noteRenamedTo(fh, invalidation) || later {
		return true
	}
	// The rename destroyed a file looked up at the new name, as MovePath has
	// it. One open there has a handle that tells.
	if holder, taken := wfs.inodeToPath.GetInode(invalidation.RenamedTo); taken && holder != fh.inode {
		if _, open := wfs.fhMap.FindFileHandle(holder); !open {
			wfs.inodeToPath.RemovePathOf(holder, invalidation.RenamedTo)
		}
	}
	wfs.inodeToPath.AddAlias(fh.inode, invalidation.RenamedTo)
	return true
}

// noteRenamedTo notes the handle by the name the rename brought its file to. A later
// rename that brought another file there destroyed this one: it ends the handle,
// reporting false. Caller holds fh's lock.
func (wfs *WFS) noteRenamedTo(fh *FileHandle, rename meta_cache.EntryInvalidation) bool {
	if wfs.fhMap.SetRenamedTo(rename.RenamedTo, fh, rename.TsNs, nil) {
		return true
	}
	wfs.endHandle(fh, rename.RenamedTo, rename)
	return false
}

// followedOnlyTo reports whether the handle, not deleted, has no name here and
// the last rename it followed, one before tsNs, brought it to name. Caller holds
// fh's lock.
func (wfs *WFS) followedOnlyTo(fh *FileHandle, name util.FullPath, tsNs int64) bool {
	if _, status := wfs.inodeToPath.GetPath(fh.inode); status == fuse.OK || fh.isDeleted {
		return false
	}
	return fh.followedRename.to == name && fh.followedRename.tsNs < tsNs
}

// replacedByAnotherFile reports whether stored is provably not the file base
// was: both carry an inode and the two differ. An update in place keeps the
// inode, so does a hard link made of the file; an entry without one cannot
// tell, and is not taken for another file.
func replacedByAnotherFile(stored, base *filer_pb.Entry) bool {
	storedInode, baseInode := stored.GetAttributes().GetInode(), base.GetAttributes().GetInode()
	return storedInode != 0 && baseInode != 0 && storedInode != baseInode
}

// tookTheNameWithTheSameInode reports another file at the name that
// replacedByAnotherFile cannot tell from base, because it stores the same inode
// number. Earlier mounts numbered a new file by its path and the second it was
// created in, and moved on only past numbers they held, so a writer that renames
// tmp files into place several times a second gave every other one the same
// number, and the same creation time. The entries then differ in nothing an
// update in place could not have changed, so the event has to say that the
// name changed hands: it removed the file at the name, or renamed one onto
// it. candidate is what the name holds afterwards, from the event or from a
// cache that may be several such events ahead. It is another file when it
// shares no chunk with base. One that shares a chunk is the file base was: an
// event about an earlier file of the same number that arrives late, or the
// rename that brought the handle's own file. Without chunks on both sides
// nothing tells, and the entry is taken for an update as before. Two names of
// one link id hold the same file, whatever was written to it in between.
func tookTheNameWithTheSameInode(invalidation meta_cache.EntryInvalidation, candidate, base *filer_pb.Entry) bool {
	if !invalidation.Deleted && invalidation.RenamedFrom == "" || sameHardLink(candidate.GetHardLinkId(), base.GetHardLinkId()) {
		return false
	}
	if len(candidate.GetChunks()) == 0 || len(base.GetChunks()) == 0 {
		return false
	}
	held := make(map[string]struct{}, len(base.Chunks))
	for _, c := range base.Chunks {
		held[contentFileIdKey(c)] = struct{}{}
	}
	for _, c := range candidate.Chunks {
		if _, shared := held[contentFileIdKey(c)]; shared {
			return false
		}
	}
	return true
}

// followedRename is a rename event a handle followed from the name it vacated,
// or a peer's rename or link that gave the handle one more name.
type followedRename struct {
	to   util.FullPath
	tsNs int64
}

// broughtHere reports whether invalidation is the other half of that event:
// the handle came to the name with the file the rename moved, and is not what
// the rename replaced there.
func (r followedRename) broughtHere(invalidation meta_cache.EntryInvalidation) bool {
	return invalidation.RenamedFrom != "" && r.isFor(invalidation)
}

// isFor reports whether invalidation is about that name and from that event.
func (r followedRename) isFor(invalidation meta_cache.EntryInvalidation) bool {
	return r.to == invalidation.Path && r.tsNs == invalidation.TsNs
}

// cachedEntrySince returns the meta cache's entry at path when its directory is
// cached and the entry is no older than tsNs.
func (wfs *WFS) cachedEntrySince(path util.FullPath, tsNs int64) (*filer.Entry, int64, bool) {
	dir, _ := path.DirAndName()
	if !wfs.metaCache.IsDirectoryCached(util.FullPath(dir)) {
		return nil, 0, false
	}
	entry, versionTsNs, err := wfs.metaCache.FindEntry(context.Background(), path)
	if err != nil || entry == nil || versionTsNs < tsNs {
		return nil, 0, false
	}
	return entry, versionTsNs, true
}

// followSurvivingLink drops a hard link name that has been deleted and
// keeps the handle on a name of the inode this mount still knows, reporting
// false when it knows none or the removed name no longer belongs to owner.
func (wfs *WFS) followSurvivingLink(fh *FileHandle, owner uint64, removed util.FullPath) bool {
	survivor, ok := wfs.inodeToPath.RemoveAliasOf(owner, removed)
	if ok {
		fh.RememberPath(survivor)
		wfs.readAuth.TrackHandle(survivor, fh)
	}
	return ok
}

// hardLinkLostName tells the open handles of the hard-linked file an event took
// a name from, but not one the name still leads to: a lookup or a create here
// can have given the name to the file that holds it now, ahead of the event.
func (wfs *WFS) hardLinkLostName(invalidation meta_cache.EntryInvalidation) {
	inode, _ := wfs.inodeToPath.GetInode(invalidation.Path)
	for _, fh := range wfs.fhMap.FindHardLink(invalidation.LiveHardLinkId, inode) {
		if fh.inode != inode {
			wfs.refreshLinkedHandle(fh, invalidation.LiveHardLinkId)
		}
	}
}

// refreshLinkedHandle makes fh remember a name its inode still has, and its
// next flush read what the filer stores of the file under hardLinkId. It
// reports whether there is such a name.
func (wfs *WFS) refreshLinkedHandle(fh *FileHandle, hardLinkId []byte) bool {
	lock := wfs.fhLockTable.AcquireLock("hardLinkLostName", fh.fh, util.ExclusiveLock)
	defer wfs.fhLockTable.ReleaseLock(fh.fh, lock)
	survivor, status := wfs.inodeToPath.GetPath(fh.inode)
	if len(hardLinkId) == 0 || status != fuse.OK || fh.isDeleted {
		return false
	}
	fh.RememberPath(survivor)
	wfs.readAuth.TrackHandle(survivor, fh)
	fh.linkRefresh = hardLinkId
	return true
}

// removeAliasOfHardLink drops path from its inode when the inode is the file
// hardLinkId names: always when what holds the name now is no hard link, else
// only if the cache shows another name of the inode with that id.
func (wfs *WFS) removeAliasOfHardLink(path util.FullPath, hardLinkId []byte, check bool) {
	inode, found := wfs.inodeToPath.GetInode(path)
	if !found {
		return
	}
	for _, other := range wfs.inodeToPath.GetAllPaths(inode) {
		if !check {
			break
		}
		if entry, _, err := wfs.metaCache.FindEntry(context.Background(), other); other != path && err == nil && entry != nil {
			check = !bytes.Equal(entry.HardLinkId, hardLinkId)
		}
	}
	if !check {
		wfs.inodeToPath.RemoveAliasOf(inode, path)
	}
}

// holdsHardLinkAt reports whether the inode at path has an open handle on the
// hard-linked file hardLinkId names.
func (wfs *WFS) holdsHardLinkAt(path util.FullPath, hardLinkId []byte) bool {
	inode, found := wfs.inodeToPath.GetInode(path)
	if !found {
		return false
	}
	fh, open := wfs.fhMap.FindFileHandle(inode)
	return open && fh.holdsHardLink(hardLinkId)
}

// laterFileAt reports whether the inode at the event's path is that of a file
// which took the name after the event: another one than had, which had the name
// as the event got here, or by the number a cached listing has for it. A file
// that got the number of the one before cannot be told from it. A directory is not
// the file that the event is about either.
func (wfs *WFS) laterFileAt(event meta_cache.EntryInvalidation, had uint64) bool {
	inode, found := wfs.inodeToPath.GetInode(event.Path)
	if !found || inode != had {
		return found
	}
	if !event.WasDirectory && wfs.inodeToPath.IsDirectory(inode) {
		return true
	}
	entry, _, newer := wfs.cachedEntrySince(event.Path, event.TsNs)
	return newer && entry.Inode != event.Inode && inode == entry.Inode
}

// moveUnopened runs move, which takes path off inode, and reports false if it
// cannot because the file is open: the event is for the handle then. No handle
// is added while move runs. With path gone from an open file already, by a
// request here, nothing is left to move. The lock of the name table nests in the
// handle map's, never the other way round.
func (wfs *WFS) moveUnopened(inode uint64, path util.FullPath, move func()) bool {
	wfs.fhMap.RLock()
	defer wfs.fhMap.RUnlock()
	if _, open := wfs.fhMap.inode2fh[inode]; open {
		current, found := wfs.inodeToPath.GetInode(path)
		return !found || current != inode
	}
	move()
	return true
}

// nameOpenHardLink gives a hard-linked file that is open here the name a peer's
// link or rename put it at, unless something else has that name by now. The old
// name of a rename may be none of the handle's: a flush or an open found the
// file gone from it ahead of the event, or this mount never saw it. Without the
// new one the handle counts as deleted once the file's other names are removed.
func (wfs *WFS) nameOpenHardLink(event meta_cache.EntryInvalidation) {
	name := event.RenamedTo
	if event.Entry != nil {
		name = event.Path
	}
	if name == "" || len(event.HardLinkId) == 0 {
		return
	}
	holder, taken := wfs.inodeToPath.GetInode(name)
	if _, open := wfs.fhMap.FindFileHandle(holder); taken && open {
		return
	}
	source, _ := wfs.inodeToPath.GetInode(event.Path)
	handles := wfs.fhMap.FindHardLink(event.HardLinkId, source)
	if len(handles) == 0 {
		return
	}
	if dir, _ := name.DirAndName(); wfs.metaCache.IsDirectoryCached(util.FullPath(dir)) {
		// The cache may be several events ahead of this one.
		entry, _, err := wfs.metaCache.FindEntry(context.Background(), name)
		if err != nil || !bytes.Equal(entry.HardLinkId, event.HardLinkId) {
			return
		}
		// What the kernel still knows by the name is a file removed before.
		if taken && wfs.inodeToPath.RemovePathOf(holder, name) {
			wfs.invalidateKernelEntry(name)
		}
	}
	for _, fh := range handles {
		if wfs.nameOpenHandle(fh, name, event.TsNs) {
			return
		}
	}
}

// nameOpenHandle adds name to the inode of fh unless the handle is released or
// marked deleted.
func (wfs *WFS) nameOpenHandle(fh *FileHandle, name util.FullPath, tsNs int64) bool {
	lock := wfs.fhLockTable.AcquireLock("nameOpenHardLink", fh.fh, util.ExclusiveLock)
	defer wfs.fhLockTable.ReleaseLock(fh.fh, lock)
	// A released handle's inode number may belong to another file by now.
	if live, open := wfs.fhMap.FindFileHandle(fh.inode); !open || live != fh || fh.isDeleted {
		return false
	}
	if !wfs.inodeToPath.AddAlias(fh.inode, name) {
		// A file seen here before the event has the name, or one seen since.
		// Only the filer knows, and no event waits for it: a flush asks.
		fh.linkedAt = name
		if fh.nameless() {
			fh.RememberPath(name)
			wfs.readAuth.TrackHandle(name, fh)
		}
		return false
	}
	fh.followedRename = followedRename{to: name, tsNs: tsNs}
	return true
}

// writtenAfter reports whether a was written later than b, by the clocks of
// their writers.
func writtenAfter(a, b *filer_pb.Entry) bool {
	at, bt := a.GetAttributes(), b.GetAttributes()
	return at.GetMtime() > bt.GetMtime() || at.GetMtime() == bt.GetMtime() && at.GetMtimeNs() > bt.GetMtimeNs()
}

// sameHardLink reports whether both ids are set and name the same file.
func sameHardLink(a, b []byte) bool {
	return len(a) > 0 && bytes.Equal(a, b)
}

// isLinkOf reports whether linked is a hard link of the file base was: by the
// link id, or where base is from before the file's first link, by the inode
// number and the creation time, which a link leaves alone.
func isLinkOf(linked, base *filer_pb.Entry) bool {
	if base == nil || len(base.HardLinkId) > 0 {
		return sameHardLink(base.GetHardLinkId(), linked.GetHardLinkId())
	}
	a, b := linked.GetAttributes(), base.GetAttributes()
	return len(linked.GetHardLinkId()) > 0 && a.GetInode() == b.GetInode() && a.GetCrtime() == b.GetCrtime()
}

// releaseDeletedName takes path, where a create found nothing, off an inode
// that must not share it with the new file: one whose file was removed, here or
// by a peer, one a peer renamed away, or one with another name, which lives on
// there. The event of a peer may not have arrived. The create then gets an inode
// and a handle of its own. A file made here and not on the filer yet keeps the
// name. One that no event finds by a note (see noteFindable) is marked deleted.
func (wfs *WFS) releaseDeletedName(path util.FullPath) {
	inode, found := wfs.inodeToPath.GetInode(path)
	if !found {
		return
	}
	if _, survives := wfs.inodeToPath.RemoveAliasOf(inode, path); survives {
		return
	}
	fh, open := wfs.fhMap.FindFileHandle(inode)
	if !open {
		return
	}
	lock := wfs.fhLockTable.AcquireLock("releaseDeletedName", fh.fh, util.ExclusiveLock)
	defer wfs.fhLockTable.ReleaseLock(fh.fh, lock)
	if !fh.isDeleted {
		base := fh.baseEntry.Load()
		if base == nil {
			return
		}
		switch {
		case wfs.leaveLastName(fh, base.HardLinkId):
		case !noteFindable(base):
			fh.isDeleted = true
			fh.deleteEpoch++
			wfs.dropNameLease(fh)
		default:
			wfs.noteTakenName(fh, path)
		}
	}
	wfs.inodeToPath.RemovePathOf(inode, path)
}

func (wfs *WFS) LookupFn() wdclient.LookupFileIdFunctionType {
	if wfs.option.VolumeServerAccess == "filerProxy" {
		return func(ctx context.Context, fileId string) (targetUrls []string, err error) {
			return []string{util_http.ProxyChunkUrl(string(wfs.getCurrentFiler().ToHttpAddress()), fileId)}, nil
		}
	}
	// Use the cached FilerClient for efficient lookups with singleflight and cache history
	return wfs.filerClient.GetLookupFileIdFunction()
}

// CacheInvalidator lets a chunk read that failed against every cached location
// drop that entry and look the volume up again, so a mount does not keep
// hammering a volume server that has since moved or died. Nil under filerProxy,
// where there is no filerClient and LookupFn never consults a location cache.
func (wfs *WFS) CacheInvalidator() filer.CacheInvalidator {
	if wfs.filerClient == nil {
		return nil
	}
	return wfs.filerClient
}

func (wfs *WFS) getCurrentFiler() pb.ServerAddress {
	i := atomic.LoadInt32(&wfs.option.filerIndex)
	return wfs.option.FilerAddresses[i]
}

func (wfs *WFS) ClearCacheDir() {
	// End the metadata follow before closing the cache it writes into, so an
	// event still in flight cannot land on a closed store.
	wfs.stopMetadataFollow()
	wfs.metaCache.Shutdown()
	// Stop the chunk cache before its directory goes: giving disk space back
	// resets and reopens files in it.
	wfs.chunkCache.Shutdown()
	os.RemoveAll(wfs.option.getUniqueCacheDirForWrite())
	os.RemoveAll(wfs.option.getUniqueCacheDirForRead())
}

// purgeDirectoryCache drops a directory's cached listing from off the apply loop
// (idle eviction, kernel Forget, copy-range fallback), routing through it so a
// stale wipe can't strand a concurrently-rebuilt directory cached-but-empty.
func (wfs *WFS) purgeDirectoryCache(dirPath util.FullPath) {
	wfs.metaCache.PurgeDirectoryChildren(dirPath, func() {
		wfs.inodeToPath.InvalidateChildrenCache(dirPath)
	})
}

func (wfs *WFS) loopEvictIdleDirCache() {
	if wfs.dirIdleEvict <= 0 {
		return
	}
	ticker := time.NewTicker(wfs.dirIdleEvict / 2)
	defer ticker.Stop()
	for range ticker.C {
		if !wfs.beginBackgroundWork() {
			continue
		}
		dirs := wfs.inodeToPath.CollectEvictableDirs(time.Now(), wfs.dirIdleEvict)
		for _, dir := range dirs {
			wfs.purgeDirectoryCache(dir)
		}
		wfs.endBackgroundWork()
	}
}

func (option *Option) setupUniqueCacheDirectory() {
	cacheUniqueId := util.Md5String([]byte(option.MountDirectory + string(option.FilerAddresses[0]) + option.FilerMountRootPath + version.Version()))[0:8]
	if option.Takeover {
		// The process handing the mount over is still using the directory of
		// the same id, and a takeover within one version computes that very
		// id: this process gets its own. The pid alone does not tell two
		// processes apart that each run as pid 1 of a container sharing the
		// cache base. The chunk cache therefore starts cold after a handover;
		// reusing the predecessor's is a later change.
		cacheUniqueId = fmt.Sprintf("%s%s%d-%08x", cacheUniqueId, takeoverCacheSuffix, os.Getpid(), rand.Uint32())
	} else {
		// A normal start has unmounted whatever was there: the directories of
		// takeover generations that crashed are stale.
		option.removeStaleTakeoverCacheDirs(cacheUniqueId)
	}
	var err error
	if option.uniqueCacheDirForRead, err = privateCacheDir(option.CacheDirForRead, cacheUniqueId); err != nil {
		glog.Fatalf("cache directory: %v", err)
	}
	writeDir := option.uniqueCacheDirForRead
	if option.CacheDirForWrite != option.CacheDirForRead {
		if dir, err := privateCacheDir(option.CacheDirForWrite, cacheUniqueId); err != nil {
			glog.Errorf("write cache directory, using the one for reads instead: %v", err)
		} else {
			writeDir = dir
		}
	}
	option.uniqueCacheDirForWrite = filepath.Join(writeDir, "swap")
	os.MkdirAll(option.uniqueCacheDirForWrite, 0700)
}

// privateCacheDir returns base/id or, when that is not this user's alone, a new
// directory beside it. That one has the takeover suffix, so that the next normal
// start removes it if this process does not.
func privateCacheDir(base, id string) (string, error) {
	dir := filepath.Join(base, id)
	refused := util.EnsurePrivateDir(dir)
	if refused == nil {
		return dir, nil
	}
	other, err := os.MkdirTemp(filepath.Dir(dir), id+takeoverCacheSuffix+"*")
	if err != nil {
		return "", fmt.Errorf("%w; %w", refused, err)
	}
	glog.Warningf("cache directory: %v, using %s instead", refused, other)
	return other, nil
}

// takeoverCacheSuffix separates the instance of a process that took a mount
// over from the base cache directory id: <id>.t<pid>.
const takeoverCacheSuffix = ".t"

func (option *Option) removeStaleTakeoverCacheDirs(id string) {
	for _, base := range []string{option.CacheDirForRead, option.CacheDirForWrite} {
		if base == "" {
			continue
		}
		stale, _ := filepath.Glob(filepath.Join(base, id+takeoverCacheSuffix+"*"))
		for _, dir := range stale {
			glog.V(0).Infof("remove stale cache directory %s of a mount taken over earlier", dir)
			os.RemoveAll(dir)
		}
	}
}

func (option *Option) getUniqueCacheDirForWrite() string {
	return option.uniqueCacheDirForWrite
}

// memoryChunkCacheSize bounds the chunks a mount keeps in its heap; the kernel
// page cache and the disk tier already hold hot data.
const memoryChunkCacheSize = 32 << 20

func (option *Option) getUniqueCacheDirForRead() string {
	return option.uniqueCacheDirForRead
}
