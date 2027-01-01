package command

import (
	"os"
	"time"
)

type MountOptions struct {
	filer                *string
	filerMountRootPath   *string
	filerTokenFile       *string
	dir                  *string
	volumeName           *string
	dirAutoCreate        *bool
	collection           *string
	collectionQuota      *int
	logicalDiskUsage     *bool
	replication          *string
	diskType             *string
	ttlSec               *int
	chunkSizeLimitMB     *int
	concurrentWriters    *int
	concurrentReaders    *int
	volumeReadAuth       *bool
	readerCacheSizeMB    *int64
	memoryLimitMB        *int64
	cacheMetaTtlSec      *int
	cacheDirMaxEntries   *int
	cacheDirForRead      *string
	cacheDirForWrite     *string
	cacheSizeMBForRead   *int64
	cacheMinFreeSpace    *string
	writeBufferSizeMB    *int64
	dataCenter           *string
	allowOthers          *bool
	defaultPermissions   *bool
	idmap                *bool
	umaskString          *string
	nonempty             *bool
	volumeServerAccess   *string
	sseS3Read            *bool
	sseS3ReadEndpoint    *string
	sseS3Write           *bool
	sseS3Incremental     *bool
	sseS3WriteEndpoint   *string
	uidMap               *string
	gidMap               *string
	readOnly             *bool
	includeSystemEntries *bool
	debug                *bool
	debugPort            *int
	debugFuse            *bool
	localSocket          *string
	disableXAttr         *bool
	windowsUid           *int
	windowsGid           *int
	extraOptions         []string
	fuseCommandPid       int

	// Periodic metadata flush to protect against orphan chunk cleanup
	metadataFlushSeconds *int

	// Peer chunk sharing options (design-weed-mount-peer-chunk-sharing.md).
	peerEnabled    *bool
	peerListen     *string
	peerAdvertise  *string
	peerDataCenter *string
	peerRack       *string

	dirIdleEvictSec *int

	// Distributed locking for cross-mount write coordination and POSIX
	// advisory locks (flock/fcntl)
	distributedLock      *bool
	sharedFileLocks      *bool
	concurrentWriteMerge *bool

	// POSIX compliance options
	posixDirNlink *bool

	// report opens for reading to the filer
	accessReport         *bool
	accessReportInterval *time.Duration

	// FUSE performance options
	writebackCache          *bool
	appendDirectIO          *bool
	asyncDio                *bool
	nfsExport               *bool
	cacheSymlink            *bool
	fuseMaxBackground       *int
	fuseCongestionThreshold *int

	// macOS-specific FUSE options
	novncache *bool

	// if true, we assume autofs exists over current mount point. Autofs (the kernel one, used by systemd automount)
	// is expected to be mounted as a shim between auto-mounted fs and original mount point to provide auto mount.
	// with this option, we ignore autofs mounted on the same point.
	hasAutofs *bool
}

var (
	mountOptions        MountOptions
	mountCpuProfile     *string
	mountMemProfile     *string
	mountReadRetryTime  *time.Duration
	mountRetryTimeLimit *time.Duration
)

func init() {
	cmdMount.Run = runMount // break init cycle
	mountOptions.filer = cmdMount.Flag.String("filer", "localhost:8888", "comma-separated weed filer location")
	mountOptions.filerMountRootPath = cmdMount.Flag.String("filer.path", "/", "mount this remote path from filer server")
	mountOptions.filerTokenFile = cmdMount.Flag.String("filer.tokenFile", "", "file holding a pre-issued filer gRPC token, re-read for every filer call so a replaced file takes effect without a restart; a missing or empty file fails the call. With a -filer.path that is only a parent of paths the token grants, the mount shows those paths and follows the token as it grants more or fewer. Cannot be combined with -peer.enable or -dlm. copy_file_range's server-side copy signs its filer HTTP request with jwt.filer_signing.key, not this token, and is unsupported with it")
	mountOptions.dir = cmdMount.Flag.String("dir", ".", "mount weed filer to this directory")
	mountOptions.volumeName = cmdMount.Flag.String("volumeName", "", "name the mount shown by the platform (Finder/Explorer, or \"mount\"/\"df\" on Linux and FreeBSD), overriding the name taken from -filer.path or -dir")
	mountOptions.dirAutoCreate = cmdMount.Flag.Bool("dirAutoCreate", false, "auto create the directory to mount to")
	mountOptions.collection = cmdMount.Flag.String("collection", "", "collection to create the files")
	mountOptions.collectionQuota = cmdMount.Flag.Int("collectionQuotaMB", 0, "quota for the collection")
	mountOptions.logicalDiskUsage = cmdMount.Flag.Bool("df.logical", false, "report data sizes to df and the quota, instead of the space they occupy with replicas and ec parity")
	mountOptions.replication = cmdMount.Flag.String("replication", "", "replication(e.g. 000, 001) to create to files. If empty, let filer decide.")
	mountOptions.diskType = cmdMount.Flag.String("disk", "", "[hdd|ssd|<tag>] hard drive or solid state drive or any tag")
	mountOptions.ttlSec = cmdMount.Flag.Int("ttl", 0, "file ttl in seconds")
	mountOptions.chunkSizeLimitMB = cmdMount.Flag.Int("chunkSizeLimitMB", 2, "local write buffer size, also chunk large files")
	mountOptions.concurrentWriters = cmdMount.Flag.Int("concurrentWriters", 128, "limit concurrent goroutine writers; 0 for no limit")
	mountOptions.concurrentReaders = cmdMount.Flag.Int("concurrentReaders", 128, "limit concurrent chunk fetches for read operations")
	mountOptions.volumeReadAuth = cmdMount.Flag.Bool("volumeReadAuth", false, "read chunks with the exact-fid tokens the filer returns (LookupDirectoryEntries read_auth) instead of signing with jwt.signing.read.key")
	mountOptions.memoryLimitMB = cmdMount.Flag.Int64("memoryLimitMB", 0, "soft Go runtime memory limit in MiB; 0 keeps GOMEMLIMIT or 90% of the cgroup memory limit; leave headroom below the container limit")
	mountOptions.readerCacheSizeMB = cmdMount.Flag.Int64("readerCacheSizeMB", 256, "memory budget in MiB for downloaded and in-flight reader buffers across all files; must fit the largest pooled chunk buffer")
	mountOptions.cacheDirForRead = cmdMount.Flag.String("cacheDir", os.TempDir(), "local cache directory for file chunks and meta data")
	mountOptions.cacheSizeMBForRead = cmdMount.Flag.Int64("cacheCapacityMB", 128, "file chunk read cache capacity in MB")
	mountOptions.cacheMinFreeSpace = cmdMount.Flag.String("cacheMinFreeSpace", "1", "free space the chunk cache leaves on the disk holding -cacheDir, as a percentage like 1 or a size like 10GiB: the cache shrinks to fit above it, takes disk space only as it caches chunks, and while the disk is under it takes no new space and gives back its oldest chunks")
	mountOptions.cacheDirForWrite = cmdMount.Flag.String("cacheDirWrite", "", "buffer writes mostly for large files")
	mountOptions.writeBufferSizeMB = cmdMount.Flag.Int64("writeBufferSizeMB", 0, "global cap on the per-mount write buffer (memory + swap) in MB, 0 means unlimited. Bounds /tmp growth when volume uploads stall")
	mountOptions.cacheMetaTtlSec = cmdMount.Flag.Int("cacheMetaTtlSec", 60, "metadata cache validity seconds")
	mountOptions.cacheDirMaxEntries = cmdMount.Flag.Int("cacheDirMaxEntries", 100000, "a directory with more children than this is not cached locally but read directly from the filer; 0 caches everything")
	mountOptions.dataCenter = cmdMount.Flag.String("dataCenter", "", "prefer to write to the data center")
	mountOptions.allowOthers = cmdMount.Flag.Bool("allowOthers", true, "allows other users to access the file system; on Linux, when mounting as a non-root user, this requires 'user_allow_other' in /etc/fuse.conf, so set -allowOthers=false otherwise")
	mountOptions.defaultPermissions = cmdMount.Flag.Bool("defaultPermissions", true, "enforce permissions by the operating system")
	mountOptions.idmap = cmdMount.Flag.Bool("idmap", false, "allow ID-mapped bind mounts of this mount (mount --bind -o X-mount.idmap=...); needs Linux 6.12 or later and -defaultPermissions")
	mountOptions.umaskString = cmdMount.Flag.String("umask", "022", "octal umask, e.g., 022, 0111")
	mountOptions.nonempty = cmdMount.Flag.Bool("nonempty", false, "allows the mounting over a non-empty directory")
	mountOptions.volumeServerAccess = cmdMount.Flag.String("volumeServerAccess", "direct", "access volume servers by [direct|publicUrl|filerProxy]")
	mountOptions.sseS3Read = cmdMount.Flag.Bool("sseS3Read", false, "read SSE-S3 objects through the S3 gateway set by -sseS3Read.endpoint using the mount user's AWS credentials (single-user, read-only bucket mount)")
	mountOptions.sseS3ReadEndpoint = cmdMount.Flag.String("sseS3Read.endpoint", "", "URL of the S3 gateway -sseS3Read sends its signed requests to, e.g. https://s3.internal:8333; required with -sseS3Read")
	mountOptions.sseS3Write = cmdMount.Flag.Bool("sseS3Write", false, "read and write SSE-S3 files through -sseS3Write.endpoint (Linux only, experimental, up to 5 GiB)")
	mountOptions.sseS3Incremental = cmdMount.Flag.Bool("sseS3Write.incremental", false, "reuse unchanged SSE-S3 chunks on eligible -sseS3Write updates (requires a supporting gateway and GetObject)")
	mountOptions.sseS3WriteEndpoint = cmdMount.Flag.String("sseS3Write.endpoint", "", "HTTPS gateway for signed reads and writes with -sseS3Write")
	mountOptions.uidMap = cmdMount.Flag.String("map.uid", "", "map local uid to uid on filer, comma-separated <local_uid>:<filer_uid>")
	mountOptions.gidMap = cmdMount.Flag.String("map.gid", "", "map local gid to gid on filer, comma-separated <local_gid>:<filer_gid>")
	mountOptions.readOnly = cmdMount.Flag.Bool("readOnly", false, "read only")
	mountOptions.includeSystemEntries = cmdMount.Flag.Bool("includeSystemEntries", false, "show filer system entries (e.g. /topics, /etc) in directory listings")
	mountOptions.debug = cmdMount.Flag.Bool("debug", false, "serves runtime profiling data, e.g., http://localhost:<debug.port>/debug/pprof/goroutine?debug=2")
	mountOptions.debugPort = cmdMount.Flag.Int("debug.port", 6061, "http port for debugging")
	mountOptions.debugFuse = cmdMount.Flag.Bool("debug.fuse", false, "log raw FUSE protocol requests and responses")
	mountOptions.localSocket = cmdMount.Flag.String("localSocket", "", "default to /tmp/seaweedfs-mount-<mount_dir_hash>.sock. On Linux the mount also listens next to it, on <localSocket without .sock>.handover.sock, so that a new weed mount on the same directory takes the live mount over instead of replacing it")
	mountOptions.disableXAttr = cmdMount.Flag.Bool("disableXAttr", false, "disable xattr")
	mountOptions.windowsUid = cmdMount.Flag.Int("windows.uid", 0, "windows only: uid recorded on entries this mount creates, which other clients read")
	mountOptions.windowsGid = cmdMount.Flag.Int("windows.gid", 0, "windows only: gid recorded on entries this mount creates, which other clients read")
	mountOptions.hasAutofs = cmdMount.Flag.Bool("autofs", false, "ignore autofs mounted on the same mountpoint (useful when systemd.automount and autofs is used)")
	mountOptions.fuseCommandPid = 0

	// Periodic metadata flush to protect against orphan chunk cleanup
	mountOptions.metadataFlushSeconds = cmdMount.Flag.Int("metadataFlushSeconds", 120, "periodically flush file metadata to filer in seconds (0 to disable). This protects chunks from being purged by volume.fsck for long-running writes")

	// Peer chunk sharing flags.
	mountOptions.peerEnabled = cmdMount.Flag.Bool("peer.enable", false, "opt in to peer chunk sharing — mount serves its chunk cache to other mounts and fetches from peers instead of volume servers when available")
	mountOptions.peerListen = cmdMount.Flag.String("peer.listen", ":18080", "bind address for peer gRPC (directory RPCs + FetchChunk streaming)")
	mountOptions.peerAdvertise = cmdMount.Flag.String("peer.advertise", "", "externally-reachable host:port other mounts use to reach this one (defaults to autodetected host + -peer.listen port)")
	mountOptions.peerDataCenter = cmdMount.Flag.String("peer.dataCenter", "", "optional data-center label advertised to peers; used with -peer.rack for two-level locality ranking")
	mountOptions.peerRack = cmdMount.Flag.String("peer.rack", "", "optional rack label advertised to peers")

	mountOptions.dirIdleEvictSec = cmdMount.Flag.Int("dirIdleEvictSec", 600, "seconds to evict idle cached directories (0 to disable)")

	mountCpuProfile = cmdMount.Flag.String("cpuprofile", "", "cpu profile output file")
	mountMemProfile = cmdMount.Flag.String("memprofile", "", "memory profile output file")
	mountReadRetryTime = cmdMount.Flag.Duration("readRetryTime", 6*time.Second, "longest wait between two retries of a read or a write; under -retryTimeLimit a server's Retry-After can ask for longer")
	mountRetryTimeLimit = cmdMount.Flag.Duration("retryTimeLimit", 0, "keep retrying an operation the cluster asked to retry later, or that failed transiently, for up to this long before returning an I/O error; 0 keeps the default attempt count")

	// Distributed lock for cross-mount write coordination
	mountOptions.distributedLock = cmdMount.Flag.Bool("dlm", false, "coordinate writes across mounts (only one mount writes a file at a time) and honor POSIX advisory locks (flock/fcntl) across mounts by routing them to the owner filer")
	mountOptions.sharedFileLocks = cmdMount.Flag.Bool("dlm.locks", false, "honor POSIX advisory locks (flock/fcntl) across mounts as -dlm does, but let several mounts write a file at a time; what was written under a lock is there for the next holder")
	mountOptions.concurrentWriteMerge = cmdMount.Flag.Bool("concurrentWriteMerge", false, "when another mount wrote a file this mount has unflushed writes to, merge both mounts' writes instead of failing the later flush with EIO")

	// POSIX compliance options
	mountOptions.posixDirNlink = cmdMount.Flag.Bool("posix.dirNLink", false, "report POSIX-compliant directory nlink (2 + subdirectory count); costs one directory listing per stat")

	mountOptions.accessReport = cmdMount.Flag.Bool("accessReport", false, "report opens of a file for reading to the filer with TouchAccessTime, including opens answered from the metadata cache, at most once per -accessReport.interval for each file unless it was modified since its last report. Has no effect unless the filer implements TouchAccessTime")
	mountOptions.accessReportInterval = cmdMount.Flag.Duration("accessReport.interval", time.Hour, "with -accessReport, the least time between two reports of the same unmodified file; 0 reports every open")

	// FUSE performance options
	mountOptions.writebackCache = cmdMount.Flag.Bool("writebackCache", false, "enable FUSE writeback cache for improved write performance (at risk of data loss on crash)")
	mountOptions.appendDirectIO = cmdMount.Flag.Bool("appendDirectIO", false, "open files for appending (O_APPEND) with direct I/O, so that each write reaches the mount whole and records that several mounts append to one file stay intact. The cost: appends bypass the kernel page cache, and a file opened with O_APPEND cannot be mapped with MAP_SHARED. No effect with -writebackCache or on macOS")
	mountOptions.asyncDio = cmdMount.Flag.Bool("asyncDio", false, "enable async direct I/O for better concurrency")
	mountOptions.nfsExport = cmdMount.Flag.Bool("nfsExport", false, "support file handles that outlive the kernel's inode cache or, without -filer.tokenFile, a mount restart, for re-exporting the mount over NFS")
	mountOptions.cacheSymlink = cmdMount.Flag.Bool("cacheSymlink", false, "enable symlink caching to reduce metadata lookups")
	mountOptions.fuseMaxBackground = cmdMount.Flag.Int("fuse.maxBackground", 128, "FUSE max_background: maximum in-flight asynchronous requests the kernel will queue. Heavy upload workloads may benefit from higher values (e.g. 2048). Equivalent to writing /sys/fs/fuse/connections/<id>/max_background. If -fuse.congestionThreshold is 0, the kernel derives it as 3/4 of this value.")
	mountOptions.fuseCongestionThreshold = cmdMount.Flag.Int("fuse.congestionThreshold", 0, "FUSE congestion_threshold: in-flight async request count at which the kernel marks the FUSE bdi as congested and throttles new submissions. 0 means use the default (3/4 of -fuse.maxBackground). Equivalent to writing /sys/fs/fuse/connections/<id>/congestion_threshold. The kernel silently clamps this to -fuse.maxBackground when set higher.")

	// macOS-specific FUSE options
	mountOptions.novncache = cmdMount.Flag.Bool("sys.novncache", false, "(macOS only) disable vnode name caching to avoid stale data")
}

var cmdMount = &Command{
	UsageLine: "mount -filer=localhost:8888 -dir=/some/dir",
	Short:     "mount weed filer to a directory as file system in userspace(FUSE)",
	Long: `mount weed filer to userspace.

  Pre-requisites:
  1) have SeaweedFS master and volume servers running
  2) have a "weed filer" running
  These 2 requirements can be achieved with one command "weed server -filer=true"

  This uses github.com/seaweedfs/fuse, which enables writing FUSE file systems on
  Linux, and OS X.

  On OS X, it requires OSXFUSE (https://osxfuse.github.io/).

  On Windows, it requires WinFsp (https://winfsp.dev/). The mount point can be
  a drive letter (-dir=S:), a directory that does not exist yet, or a network
  path (-dir=\\seaweedfs\share). A drive letter belongs to the logon session
  that created it, so one mounted by a service is usually invisible to users
  at the desktop; the network path form is reachable from every session, and
  each user can map their own drive letter to it.

  Where the platform labels the disk, in Finder and in Explorer, the mounted
  path names it: -filer.path="/Image Disk" shows up as "Image Disk". Mounting
  the whole tree takes the name from the mount point instead, so
  -dir=\\seaweedfs\Images labels the disk "Images" while still mounting
  everything, and only a bare drive letter falls back to the filer address.
  -volumeName overrides whatever name either of those would otherwise give it,
  including what Linux and FreeBSD show for the mount in "mount" and "df".

  `,
}
