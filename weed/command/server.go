package command

import (
	"crypto/tls"
	"fmt"
	"math"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	weed_server "github.com/seaweedfs/seaweedfs/weed/server"
	stats_collect "github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/util"
	flag "github.com/seaweedfs/seaweedfs/weed/util/fla9"
	"github.com/seaweedfs/seaweedfs/weed/util/grace"
	"github.com/seaweedfs/seaweedfs/weed/util/mempressure"
)

type ServerOptions struct {
	cpuprofile          *string
	memprofile          *string
	debug               *bool
	debugPort           *int
	memoryRefusePercent *int
	v                   VolumeServerOptions
}

// memoryRefusePercentUsage describes the one -memoryRefusePercent of weed
// server and weed mini: the memory monitor is per process, so the flag covers
// every server the process runs.
const memoryRefusePercentUsage = "refuse new data requests with 503 in every server of this process (volume reads and uploads, filer uploads, S3 object reads and writes) while the container's memory in use (cgroup v2, clean file cache excluded) is at or above this percent of its limit, and admit them again 10 points lower; 0 disables"

var (
	serverOptions        ServerOptions
	masterOptions        MasterOptions
	filerOptions         FilerOptions
	s3Options            S3Options
	sftpOptions          SftpOptions
	iamOptions           IamOptions
	webdavOptions        WebDavOption
	mqBrokerOptions      MessageQueueBrokerOptions
	mqAgentServerOptions MessageQueueAgentOptions
)

func init() {
	cmdServer.Run = runServer // break init cycle
}

var cmdServer = &Command{
	UsageLine: "server -dir=/tmp -volume.max=5 -ip=server_name",
	Short:     "start a master server, a volume server, and optionally a filer and a S3 gateway",
	Long: `start both a volume server to provide storage spaces
  and a master server to provide volume=>location mapping service and sequence number of file ids

  This is provided as a convenient way to start both volume server and master server.
  The servers acts exactly the same as starting them separately.
  So other volume servers can connect to this master server also.

  Optionally, a filer server can be started.
  Also optionally, a S3 gateway can be started.
  When grpc.msg_broker has a cert and key in security.toml, a S3 gateway
  brings a message queue broker on -mq.broker.port; use -mq.broker=false
  to leave it out, or -mq.broker=true to run a broker without TLS.

  `,
}

var (
	serverIp                  = cmdServer.Flag.String("ip", util.DetectedHostAddress(), "ip or server name, also used as identifier")
	serverBindIp              = cmdServer.Flag.String("ip.bind", "", "ip address to bind to. If empty, default to same as -ip option.")
	serverTimeout             = cmdServer.Flag.Int("idleTimeout", 30, "connection idle seconds")
	serverDataCenter          = cmdServer.Flag.String("dataCenter", "", "current volume server's data center name")
	serverRack                = cmdServer.Flag.String("rack", "", "current volume server's rack name")
	serverWhiteListOption     = cmdServer.Flag.String("whiteList", "", "comma separated Ip addresses having write permission. No limit if empty.")
	serverDisableHttp         = cmdServer.Flag.Bool("disableHttp", false, "disable http requests, only gRPC operations are allowed.")
	serverIamConfig           = cmdServer.Flag.String("iam.config", "", "path to the advanced IAM config file for S3. An alias for -s3.iam.config, but with lower priority.")
	volumeDataFolders         = cmdServer.Flag.String("dir", os.TempDir(), "directories to store data files. dir[,dir]...")
	volumeMaxDataVolumeCounts = cmdServer.Flag.String("volume.max", "10", "maximum numbers of volumes, count[,count]... If set to zero, the limit will be auto configured as free disk space divided by volume size.")
	volumeMinFreeSpacePercent = cmdServer.Flag.String("volume.minFreeSpacePercent", "1", "minimum free disk space (default to 1%). Low disk space will mark all volumes as ReadOnly (deprecated, use minFreeSpace instead).")
	volumeMinFreeSpace        = cmdServer.Flag.String("volume.minFreeSpace", "", "min free disk space (value<=100 as percentage like 1, other as human readable bytes, like 10GiB), at most 1% on the disk of -volume.dir.idx. Low disk space will mark all volumes as ReadOnly, until free space is 1% of the disk above the limit.")
	serverMetricsHttpPort     = cmdServer.Flag.Int("metricsPort", 0, "Prometheus metrics listen port")
	serverMetricsHttpIp       = cmdServer.Flag.String("metricsIp", "", "metrics listen ip. If empty, default to same as -ip.bind option.")
	serverGrpcLocalSocketDir  = cmdServer.Flag.String("grpc.localSocketDir", "/tmp", "directory for the local gRPC Unix sockets; default to /tmp. Point it at a directory a temp cleaner does not sweep, such as /run/seaweedfs")

	// pulseSeconds              = cmdServer.Flag.Int("pulseSeconds", 5, "number of seconds between heartbeats")
	isStartingMasterServer = cmdServer.Flag.Bool("master", true, "whether to start master server")
	isStartingVolumeServer = cmdServer.Flag.Bool("volume", true, "whether to start volume server")
	isStartingFiler        = cmdServer.Flag.Bool("filer", false, "whether to start filer")
	isStartingS3           = cmdServer.Flag.Bool("s3", false, "whether to start S3 gateway")
	isStartingSftp         = cmdServer.Flag.Bool("sftp", false, "whether to start Sftp server")
	isStartingIam          = cmdServer.Flag.Bool("iam", false, "whether to start IAM service")
	isStartingWebDav       = cmdServer.Flag.Bool("webdav", false, "whether to start WebDAV gateway")
	isStartingMqBroker     = cmdServer.Flag.Bool("mq.broker", false, "whether to start message queue broker; when not set, -s3 starts one beside the gateway if grpc.msg_broker has a cert and key in security.toml")
	isStartingMqAgent      = cmdServer.Flag.Bool("mq.agent", false, "whether to start message queue agent")

	False = false
)

func init() {
	serverOptions.cpuprofile = cmdServer.Flag.String("cpuprofile", "", "cpu profile output file")
	serverOptions.memprofile = cmdServer.Flag.String("memprofile", "", "memory profile output file")
	serverOptions.debug = cmdServer.Flag.Bool("debug", false, "serves runtime profiling data, e.g., http://localhost:6060/debug/pprof/goroutine?debug=2")
	serverOptions.debugPort = cmdServer.Flag.Int("debug.port", 6060, "http port for debugging")
	serverOptions.memoryRefusePercent = cmdServer.Flag.Int("memoryRefusePercent", 0, memoryRefusePercentUsage)

	masterOptions.port = cmdServer.Flag.Int("master.port", 9333, "master server http listen port")
	masterOptions.portGrpc = cmdServer.Flag.Int("master.port.grpc", 0, "master server grpc listen port")
	masterOptions.metaFolder = cmdServer.Flag.String("master.dir", "", "data directory to store meta data, default to same as -dir specified")
	masterOptions.peers = cmdServer.Flag.String("master.peers", "", "all master nodes in comma separated ip:masterPort list")
	masterOptions.volumeSizeLimitMB = cmdServer.Flag.Uint("master.volumeSizeLimitMB", util.DefaultVolumeSizeLimitMB, "Master stops directing writes to oversized volumes.")
	masterOptions.volumePreallocate = cmdServer.Flag.Bool("master.volumePreallocate", false, "Preallocate disk space for volumes.")
	masterOptions.maxParallelVacuumPerServer = cmdServer.Flag.Int("master.maxParallelVacuumPerServer", 1, "maximum number of volumes to vacuum in parallel on one volume server; 0 for no limit (deprecated, use master.vacuum.max_parallel_per_server in master.toml)")
	masterOptions.vacuumIntervalSeconds = cmdServer.Flag.Int("master.vacuumIntervalSeconds", 840, "seconds between automatic vacuum sweeps")
	masterOptions.vacuumDeleteEmptyAfterSeconds = cmdServer.Flag.Int("master.vacuumDeleteEmptyAfterSeconds", 0, "automatic sweep deletes volume copies that stay empty this many seconds; 0 disables")
	masterOptions.defaultReplication = cmdServer.Flag.String("master.defaultReplication", "", "Default replication type if not specified.")
	masterOptions.garbageThreshold = cmdServer.Flag.Float64("master.garbageThreshold", 0.3, "threshold to vacuum and reclaim spaces")
	masterOptions.metricsAddress = cmdServer.Flag.String("master.metrics.address", "", "Prometheus gateway address")
	masterOptions.metricsIntervalSec = cmdServer.Flag.Int("master.metrics.intervalSeconds", 15, "Prometheus push interval in seconds")
	masterOptions.raftResumeState = cmdServer.Flag.Bool("master.resumeState", true, "resume previous state on start master server")
	masterOptions.raftHashicorp = cmdServer.Flag.Bool("master.raftHashicorp", false, "use hashicorp raft")
	masterOptions.raftBootstrap = cmdServer.Flag.Bool("master.raftBootstrap", false, "Whether to bootstrap the Raft cluster")
	masterOptions.heartbeatInterval = cmdServer.Flag.Duration("master.heartbeatInterval", 300*time.Millisecond, "heartbeat interval of master servers, and will be randomly multiplied by [1, 1.25)")
	masterOptions.electionTimeout = cmdServer.Flag.Duration("master.electionTimeout", 10*time.Second, "election timeout of master servers")
	masterOptions.telemetryUrl = cmdServer.Flag.String("master.telemetry.url", "https://telemetry.seaweedfs.com/api/collect", "telemetry server URL to send usage statistics")
	masterOptions.telemetryEnabled = cmdServer.Flag.Bool("master.telemetry", true, "report anonymous cluster statistics to master.telemetry.url, use -master.telemetry=false to opt out")

	filerOptions.filerGroup = cmdServer.Flag.String("filer.filerGroup", "", "share metadata with other filers in the same filerGroup")
	filerOptions.collection = cmdServer.Flag.String("filer.collection", "", "all data will be stored in this collection")
	filerOptions.port = cmdServer.Flag.Int("filer.port", 8888, "filer server http listen port")
	filerOptions.portGrpc = cmdServer.Flag.Int("filer.port.grpc", 0, "filer server grpc listen port")
	filerOptions.publicPort = cmdServer.Flag.Int("filer.port.public", 0, "filer server public http listen port")
	filerOptions.disableHttp = cmdServer.Flag.Bool("filer.disableHttp", false, "disable filer HTTP requests, only gRPC operations are allowed")
	filerOptions.allowedOrigins = cmdServer.Flag.String("filer.allowedOrigins", "*", "comma separated list of allowed origins")
	filerOptions.defaultReplicaPlacement = cmdServer.Flag.String("filer.defaultReplicaPlacement", "", "default replication type. If not specified, use master setting.")
	filerOptions.disableDirListing = cmdServer.Flag.Bool("filer.disableDirListing", false, "turn off directory listing")
	filerOptions.maxMB = cmdServer.Flag.Int("filer.maxMB", 4, "split files larger than the limit")
	filerOptions.dirListingLimit = cmdServer.Flag.Int("filer.dirListLimit", 1000, "limit sub dir listing size")
	filerOptions.cipher = cmdServer.Flag.Bool("filer.encryptVolumeData", false, "encrypt data on volume servers")
	filerOptions.saveToFilerLimit = cmdServer.Flag.Int("filer.saveToFilerLimit", 0, "Small files smaller than this limit can be cached in filer store.")
	filerOptions.concurrentUploadLimitMB = cmdServer.Flag.Int("filer.concurrentUploadLimitMB", 0, "limit total concurrent upload size, 0 means unlimited")
	filerOptions.concurrentFileUploadLimit = cmdServer.Flag.Int("filer.concurrentFileUploadLimit", 0, "limit number of concurrent file uploads, 0 means unlimited")
	filerOptions.inflightUploadDataTimeout = cmdServer.Flag.Duration("filer.inflightUploadDataTimeout", 60*time.Second, "how long an upload waits for a slot under the concurrent upload limits before it is rejected with 503 and Retry-After, 0 means no limit")
	filerOptions.localSocket = cmdServer.Flag.String("filer.localSocket", "", "default to /tmp/seaweedfs-filer-<port>.sock")
	filerOptions.showUIDirectoryDelete = cmdServer.Flag.Bool("filer.ui.deleteDir", true, "enable filer UI show delete directory button")
	filerOptions.downloadMaxMBps = cmdServer.Flag.Int("filer.downloadMaxMBps", 0, "download max speed for each download request, in MB per second")
	filerOptions.diskType = cmdServer.Flag.String("filer.disk", "", "[hdd|ssd|<tag>] hard drive or solid state drive or any tag")
	filerOptions.exposeDirectoryData = cmdServer.Flag.Bool("filer.exposeDirectoryData", true, "expose directory data via filer. If false, filer UI will be inaccessible.")
	filerOptions.tusBasePath = cmdServer.Flag.String("filer.tusBasePath", "/.tus", "TUS resumable upload endpoint base path (e.g., /.tus)")
	filerOptions.tusMaxSizeMB = cmdServer.Flag.Int("filer.tusMaxSizeMB", 5*1024, "maximum TUS upload size in MB")
	filerOptions.tusSessionExpiry = cmdServer.Flag.Duration("filer.tusSessionExpiry", 24*time.Hour, "incomplete TUS upload sessions are cleaned up after this duration, e.g. \"48h\", \"7h30m\"")
	filerOptions.allowUntrustedRemoteEndpoints = cmdServer.Flag.Bool("filer.allowUntrustedRemoteEndpoints", false, allowUntrustedRemoteEndpointsUsage)
	filerOptions.remoteLazyFetch = cmdServer.Flag.Bool("filer.remoteLazyFetch", true, remoteLazyFetchUsage)
	filerOptions.digest = cmdServer.Flag.String("filer.digest", "", filerDigestUsage)
	filerOptions.assignBatch = cmdServer.Flag.Bool("filer.assignBatch", true, assignBatchUsage)
	filerOptions.remoteCacheEvictThreshold = cmdServer.Flag.Float64("filer.remoteCacheEvictThreshold", 0.9, "evict remote-cached objects (oldest first) when any volume disk exceeds this usage fraction; 0 disables")
	filerOptions.idleTimeout = cmdServer.Flag.Int("filer.idleTimeout", 10, "connection idle seconds")

	serverOptions.v.port = cmdServer.Flag.Int("volume.port", 8080, "volume server http listen port")
	serverOptions.v.portGrpc = cmdServer.Flag.Int("volume.port.grpc", 0, "volume server grpc listen port")
	serverOptions.v.publicPort = cmdServer.Flag.Int("volume.port.public", 0, "volume server public port")
	serverOptions.v.id = cmdServer.Flag.String("volume.id", "", "volume server id. If empty, default to ip:port")
	serverOptions.v.indexType = cmdServer.Flag.String("volume.index", "memory", "Choose [memory|leveldb|leveldbMedium|leveldbLarge] mode for memory~performance balance.")
	serverOptions.v.diskType = cmdServer.Flag.String("volume.disk", "", "[hdd|ssd|<tag>] hard drive or solid state drive or any tag")
	serverOptions.v.tags = cmdServer.Flag.String("volume.tags", "", "comma-separated tag groups per data dir; each group uses ':' (e.g. fast:ssd,archive)")
	serverOptions.v.fixJpgOrientation = cmdServer.Flag.Bool("volume.images.fix.orientation", false, "Adjust jpg orientation when uploading.")
	serverOptions.v.readMode = cmdServer.Flag.String("volume.readMode", "proxy", "[local|proxy|redirect] how to deal with non-local volume: 'not found|read in remote node|redirect volume location'.")
	serverOptions.v.datReadMode = cmdServer.Flag.String("volume.dat.readMode", "buffered", "<experimental> how volume .dat files are read: [buffered|random|dontcache|direct]. random disables readahead, dontcache drops pages after each read (Linux 6.14+), direct uses O_DIRECT; all but buffered are Linux-only")
	serverOptions.v.compactionMBPerSecond = cmdServer.Flag.Int("volume.compactionMBps", 0, "limit compaction speed in mega bytes per second")
	serverOptions.v.maintenanceMBPerSecond = cmdServer.Flag.Int("volume.maintenanceMBps", 0, "limit maintenance (replication / balance) IO rate in MB/s. Unset is 0, no limitation.")
	serverOptions.v.replicaCatchUp = cmdServer.Flag.Bool("volume.replicaCatchUp", true, "after a start, fetch the writes that this server lost when it last stopped from the other replicas")
	serverOptions.v.maxParallelVacuumCommits = cmdServer.Flag.Int("volume.compactionMaxParallelCommits", 0, "limit how many vacuum commits run at once on this server; queued commits hold no volume lock. 0 means unlimited")
	serverOptions.v.fileSizeLimitMB = cmdServer.Flag.Int("volume.fileSizeLimitMB", 256, "limit file size to avoid out of memory")
	serverOptions.v.ldbTimeout = cmdServer.Flag.Int64("volume.index.leveldbTimeout", 0, "alive time for leveldb (default to 0). If leveldb of volume is not accessed in ldbTimeout hours, it will be off loaded to reduce opened files and memory consumption.")
	serverOptions.v.concurrentUploadLimitMB = cmdServer.Flag.Int("volume.concurrentUploadLimitMB", 0, "limit total concurrent upload size, 0 means unlimited; with a limit, client uploads are also refused while the uploads held would take longer than 10s to finish at the measured rate")
	serverOptions.v.concurrentDownloadLimitMB = cmdServer.Flag.Int("volume.concurrentDownloadLimitMB", 0, "limit total concurrent download size, 0 means unlimited; reads over the limit are sent to a replica unless volume.readMode is local")
	serverOptions.v.publicUrl = cmdServer.Flag.String("volume.publicUrl", "", "publicly accessible address")
	serverOptions.v.preStopSeconds = cmdServer.Flag.Int("volume.preStopSeconds", 10, "number of seconds between stop send heartbeats and stop volume server")
	serverOptions.v.pprof = cmdServer.Flag.Bool("volume.pprof", false, "enable pprof http handlers. precludes -memprofile and -cpuprofile")
	serverOptions.v.idxFolder = cmdServer.Flag.String("volume.dir.idx", "", "directory to store .idx files")
	serverOptions.v.inflightUploadDataTimeout = cmdServer.Flag.Duration("volume.inflightUploadDataTimeout", 60*time.Second, "how long a client upload waits for room under -volume.concurrentUploadLimitMB before it is rejected with 503 and Retry-After; client writes wait at most 5s, and 0 means that 5s cap; primary-to-replica forwards never wait and are refused only while uploads in flight are over the limit")
	serverOptions.v.inflightDownloadDataTimeout = cmdServer.Flag.Duration("volume.inflightDownloadDataTimeout", 60*time.Second, "inflight download data wait timeout of volume servers")

	serverOptions.v.hasSlowRead = cmdServer.Flag.Bool("volume.hasSlowRead", true, "<experimental> if true, this prevents slow reads from blocking other requests, but large file read P99 latency will increase.")
	serverOptions.v.readBufferSizeMB = cmdServer.Flag.Int("volume.readBufferSizeMB", 4, "<experimental> larger values can optimize query performance but will increase some memory usage,Use with hasSlowRead normally")
	serverOptions.v.allowUntrustedRemoteEndpoints = cmdServer.Flag.Bool("volume.allowUntrustedRemoteEndpoints", false, "if true, FetchAndWriteNeedle accepts arbitrary remote S3 endpoints including loopback / link-local hosts. Default rejects internal / metadata endpoints.")
	serverOptions.v.fsyncMinBatchBytes = cmdServer.Flag.Int64("volume.fsyncMinBatchBytes", 1*1024*1024, "minimum bytes an fsync batch gathers before a drained queue flushes without waiting")
	serverOptions.v.fsyncMinBatchRequests = cmdServer.Flag.Int("volume.fsyncMinBatchRequests", 128, "minimum requests an fsync batch gathers before a drained queue flushes without waiting")
	serverOptions.v.fsyncBatchWait = cmdServer.Flag.Duration("volume.fsyncBatchWait", 500*time.Microsecond, "how long a below-minimum fsync batch waits for more requests once the queue drains; 0 flushes immediately")
	serverOptions.v.setDiskIOProbeDefaults()

	s3Options.port = cmdServer.Flag.Int("s3.port", 8333, "s3 server http listen port")
	s3Options.portHttps = cmdServer.Flag.Int("s3.port.https", 0, "s3 server https listen port")
	s3Options.portGrpc = cmdServer.Flag.Int("s3.port.grpc", 0, "s3 server grpc listen port")
	s3Options.portIceberg = cmdServer.Flag.Int("s3.port.iceberg", 8181, "Iceberg REST Catalog server listen port (0 to disable)")
	s3Options.portLance = cmdServer.Flag.Int("s3.port.lance", 9101, "Lance Namespace server listen port (0 to disable)")
	s3Options.icebergCredentialRole = cmdServer.Flag.String("s3.iceberg.credentialRole", "", "IAM role ARN the Iceberg catalog assumes to vend table-scoped credentials (empty disables vending)")
	s3Options.icebergCredentialDuration = cmdServer.Flag.Int("s3.iceberg.credentialDurationSeconds", 3600, "lifetime of credentials vended by the Iceberg catalog")
	s3Options.icebergCredentialMinDuration = cmdServer.Flag.Int("s3.iceberg.credentialMinDurationSeconds", 900, "shortest session a client may ask the Iceberg catalog to vend (header X-SeaweedFS-Credential-Duration-Seconds); 1-900, other STS actions keep 900")
	s3Options.domainName = cmdServer.Flag.String("s3.domainName", "", "suffix of the host name in comma separated list, {bucket}.{domainName}")
	s3Options.allowedOrigins = cmdServer.Flag.String("s3.allowedOrigins", "*", "comma separated list of allowed origins")
	s3Options.dataCenter = cmdServer.Flag.String("s3.dataCenter", "", "prefer to read and write to volumes in this data center")
	s3Options.tlsPrivateKey = cmdServer.Flag.String("s3.key.file", "", "path to the TLS private key file")
	s3Options.tlsCertificate = cmdServer.Flag.String("s3.cert.file", "", "path to the TLS certificate file")
	s3Options.tlsCACertificate = cmdServer.Flag.String("s3.cacert.file", "", "path to the TLS CA certificate file")
	s3Options.tlsVerifyClientCert = cmdServer.Flag.Bool("s3.tlsVerifyClientCert", false, "whether to verify the client's certificate")
	s3Options.config = cmdServer.Flag.String("s3.config", "", "path to the config file")
	s3Options.iamConfig = cmdServer.Flag.String("s3.iam.config", "", "path to the advanced IAM config file for S3. Overrides -iam.config if both are provided.")
	s3Options.auditLogConfig = cmdServer.Flag.String("s3.auditLogConfig", "", "path to the audit log config file")
	cmdServer.Flag.Bool("s3.allowEmptyFolder", true, "deprecated, ignored. Empty folder cleanup is now automatic.")
	s3Options.allowDeleteBucketNotEmpty = cmdServer.Flag.Bool("s3.allowDeleteBucketNotEmpty", false, "allow recursive deleting all entries along with bucket")
	s3Options.autoCreateBucket = cmdServer.Flag.Bool("s3.autoCreateBucket", true, "create the bucket on upload if it does not exist, for admin identities only")
	s3Options.localSocket = cmdServer.Flag.String("s3.localSocket", "", "default to /tmp/seaweedfs-s3-<port>.sock")
	s3Options.bindIp = cmdServer.Flag.String("s3.ip.bind", "", "ip address to bind to. If empty, default to same as -ip.bind option.")
	s3Options.idleTimeout = cmdServer.Flag.Int("s3.idleTimeout", 120, "connection idle seconds")
	s3Options.concurrentUploadLimitMB = cmdServer.Flag.Int("s3.concurrentUploadLimitMB", 0, "limit total concurrent upload size for S3, 0 means unlimited")
	s3Options.concurrentFileUploadLimit = cmdServer.Flag.Int("s3.concurrentFileUploadLimit", 0, "limit number of concurrent file uploads for S3, 0 means unlimited")
	s3Options.inflightUploadDataTimeout = cmdServer.Flag.Duration("s3.inflightUploadDataTimeout", 60*time.Second, "how long an upload waits for a slot under the concurrent upload limits before it is rejected with SlowDown, 0 means no limit")
	s3Options.enableIam = cmdServer.Flag.Bool("s3.iam", true, "enable embedded IAM API on the same S3 port")
	s3Options.iamReadOnly = cmdServer.Flag.Bool("s3.iam.readOnly", true, "disable IAM write operations on this server")
	s3Options.cipher = cmdServer.Flag.Bool("s3.encryptVolumeData", false, "encrypt data on volume servers for S3 uploads; on whenever -filer.encryptVolumeData is")
	s3Options.region = cmdServer.Flag.String("s3.region", "", "the region clients must sign for, e.g. eu-west-1. Signatures scoped to another region are refused with the region named in the error, and it is the region GetBucketLocation and the Iceberg and Lance catalogs report. Empty accepts any region. Falls back to S3_REGION env var.")
	s3Options.externalUrl = cmdServer.Flag.String("s3.externalUrl", "", "the external URL clients use to connect (e.g. https://api.example.com:9000). Advertised to Iceberg and Lance clients, and tried first when verifying S3 signatures behind a reverse proxy. Falls back to S3_EXTERNAL_URL env var.")
	s3Options.allowBackslashInKey = cmdServer.Flag.Bool("s3.allowBackslashInKey", false, allowBackslashInKeyUsage)
	s3Options.defaultFileMode = cmdServer.Flag.String("s3.defaultFileMode", "", "default file mode for S3 uploaded objects, e.g. 0660, 0644, 0666")
	s3Options.cacheSizeMB = cmdServer.Flag.Int64("s3.cacheCapacityMB", 0, "in-memory chunk cache capacity in MB for S3 GETs shared across requests (0 disables)")
	s3Options.readerCacheSizeMB = cmdServer.Flag.Int64("s3.readerCacheSizeMB", 0, "memory budget in MiB for downloaded and in-flight reader buffers across all S3 GETs (0 means unlimited)")
	s3Options.allowUntrustedRemoteEndpoints = cmdServer.Flag.Bool("s3.allowUntrustedRemoteEndpoints", false, allowUntrustedRemoteEndpointsUsage)
	s3Options.iamSelfServiceRequiresGrant = cmdServer.Flag.Bool("s3.iam.selfServiceRequiresGrant", false, iamSelfServiceRequiresGrantUsage)
	s3Options.routedLookupTimeout = cmdServer.Flag.Duration("s3.routedLookupTimeout", defaultS3RoutedLookupTimeout, s3RoutedLookupTimeoutUsage)
	s3Options.unreachableOwnerTTL = cmdServer.Flag.Duration("s3.unreachableOwnerTTL", defaultS3UnreachableOwnerTTL, s3UnreachableOwnerTTLUsage)
	s3Options.volumeLookupTimeout = cmdServer.Flag.Duration("s3.volumeLookupTimeout", defaultS3VolumeLookupTimeout, s3VolumeLookupTimeoutUsage)
	s3Options.preStopSeconds = cmdServer.Flag.Int("s3.preStopSeconds", 0, s3PreStopSecondsUsage)

	sftpOptions.port = cmdServer.Flag.Int("sftp.port", 2022, "SFTP server listen port")
	sftpOptions.idleTimeout = cmdServer.Flag.Int("sftp.idleTimeout", 10, "connection idle seconds")
	sftpOptions.sshPrivateKey = cmdServer.Flag.String("sftp.sshPrivateKey", "", "path to the SSH private key file for host authentication")
	sftpOptions.hostKeysFolder = cmdServer.Flag.String("sftp.hostKeysFolder", "", "path to folder containing SSH private key files for host authentication")
	sftpOptions.authMethods = cmdServer.Flag.String("sftp.authMethods", "password,publickey", "comma-separated list of allowed auth methods: password, publickey, certificate")
	sftpOptions.maxAuthTries = cmdServer.Flag.Int("sftp.maxAuthTries", 6, "maximum number of authentication attempts per connection")
	sftpOptions.bannerMessage = cmdServer.Flag.String("sftp.bannerMessage", "SeaweedFS SFTP Server - Unauthorized access is prohibited", "message displayed before authentication")
	sftpOptions.loginGraceTime = cmdServer.Flag.Duration("sftp.loginGraceTime", 2*time.Minute, "timeout for authentication")
	sftpOptions.clientAliveInterval = cmdServer.Flag.Duration("sftp.clientAliveInterval", 5*time.Second, "interval for sending keep-alive messages")
	sftpOptions.clientAliveCountMax = cmdServer.Flag.Int("sftp.clientAliveCountMax", 3, "maximum number of missed keep-alive messages before disconnecting")
	sftpOptions.userStoreFile = cmdServer.Flag.String("sftp.userStoreFile", "", "path to JSON file containing user credentials and permissions")
	sftpOptions.trustedUserCAKeysFile = cmdServer.Flag.String("sftp.trustedUserCAKeysFile", "", "path to a file with trusted user CA public keys (OpenSSH authorized_keys format); required when 'certificate' is in -sftp.authMethods")
	sftpOptions.dataCenter = cmdServer.Flag.String("sftp.dataCenter", "", "prefer to read and write to volumes in this data center")
	sftpOptions.localSocket = cmdServer.Flag.String("sftp.localSocket", "", "default to /tmp/seaweedfs-sftp-<port>.sock")
	iamOptions.port = cmdServer.Flag.Int("iam.port", 8111, "iam server http listen port")
	iamOptions.idleTimeout = cmdServer.Flag.Int("iam.idleTimeout", 10, "connection idle seconds")
	iamOptions.selfServiceRequiresGrant = s3Options.iamSelfServiceRequiresGrant

	webdavOptions.port = cmdServer.Flag.Int("webdav.port", 7333, "webdav server http listen port")
	webdavOptions.collection = cmdServer.Flag.String("webdav.collection", "", "collection to create the files")
	webdavOptions.replication = cmdServer.Flag.String("webdav.replication", "", "replication to create the files")
	webdavOptions.disk = cmdServer.Flag.String("webdav.disk", "", "[hdd|ssd|<tag>] hard drive or solid state drive or any tag")
	webdavOptions.tlsPrivateKey = cmdServer.Flag.String("webdav.key.file", "", "path to the TLS private key file")
	webdavOptions.tlsCertificate = cmdServer.Flag.String("webdav.cert.file", "", "path to the TLS certificate file")
	webdavOptions.cacheDir = cmdServer.Flag.String("webdav.cacheDir", os.TempDir(), "local cache directory for file chunks")
	webdavOptions.cacheSizeMB = cmdServer.Flag.Int64("webdav.cacheCapacityMB", 0, "local cache capacity in MB")
	webdavOptions.maxMB = cmdServer.Flag.Int("webdav.maxMB", 4, "split files larger than the limit")
	webdavOptions.filerRootPath = cmdServer.Flag.String("webdav.filer.path", "/", "use this remote path from filer server")
	webdavOptions.idleTimeout = cmdServer.Flag.Int("webdav.idleTimeout", 10, "connection idle seconds")

	mqBrokerOptions.port = cmdServer.Flag.Int("mq.broker.port", defaultMqBrokerPort, "message queue broker gRPC listen port")
	mqBrokerOptions.logFlushInterval = cmdServer.Flag.Int("mq.broker.logFlushInterval", defaultMqBrokerLogFlushInterval, "log buffer flush interval in seconds")

	mqAgentServerOptions.brokersString = cmdServer.Flag.String("mq.agent.brokers", "localhost:17777", "comma-separated message queue brokers")
	mqAgentServerOptions.port = cmdServer.Flag.Int("mq.agent.port", 16777, "message queue agent gRPC listen port")

}

// serverRunsMqBrokerBesideS3 reports whether the S3 gateway starts the broker.
// -mq.broker (or -mq.agent) starts it on its own and a failure to start is
// fatal; -s3 with -mq.broker unset brings it along when grpc.msg_broker TLS
// is configured, and a failure is only logged, so a host that already runs a
// broker on the port keeps its gateway.
func serverRunsMqBrokerBesideS3(s3, broker, brokerFlagPassed bool) bool {
	return s3 && !broker && wantsMqBrokerBesideS3("mq.broker", broker, brokerFlagPassed)
}

// withGrpc is a server's port and its gRPC port, derived when unset.
func withGrpc(port, portGrpc *int) []int {
	if *portGrpc != 0 {
		return []int{*port, *portGrpc}
	}
	return []int{*port, 10000 + *port}
}

// serverPortsBesideS3 lists the ports of the other servers weed server
// starts, derived gRPC ports included.
func serverPortsBesideS3() []int {
	ports := []int{*serverMetricsHttpPort}
	if *serverOptions.debug {
		ports = append(ports, *serverOptions.debugPort)
	}
	if *isStartingMasterServer {
		ports = append(ports, withGrpc(masterOptions.port, masterOptions.portGrpc)...)
	}
	if *isStartingVolumeServer {
		ports = append(ports, withGrpc(serverOptions.v.port, serverOptions.v.portGrpc)...)
		if *serverOptions.v.publicPort != 0 {
			ports = append(ports, *serverOptions.v.publicPort)
		}
	}
	if *isStartingFiler {
		ports = append(ports, withGrpc(filerOptions.port, filerOptions.portGrpc)...)
		if *filerOptions.publicPort != 0 {
			ports = append(ports, *filerOptions.publicPort)
		}
	}
	if *isStartingWebDav {
		ports = append(ports, *webdavOptions.port)
	}
	if *isStartingSftp {
		ports = append(ports, *sftpOptions.port)
	}
	if *isStartingIam {
		ports = append(ports, *iamOptions.port)
	}
	return ports
}

// isServerFlagPassed checks if a specific flag was passed on the command line
func isServerFlagPassed(name string) bool {
	found := false
	cmdServer.Flag.Visit(func(f *flag.Flag) {
		if f.Name == name {
			found = true
		}
	})
	return found
}

func runServer(cmd *Command, args []string) bool {

	if *serverOptions.debug {
		go http.ListenAndServe(fmt.Sprintf(":%d", *serverOptions.debugPort), nil)
	}

	util.LoadSecurityConfiguration()
	util.LoadConfiguration("master", false)
	util.LoadConfiguration("volume", false)
	serverOptions.v.applyDiskIOProbeConfig()

	*serverOptions.cpuprofile = util.ResolvePath(*serverOptions.cpuprofile)
	*serverOptions.memprofile = util.ResolvePath(*serverOptions.memprofile)
	*serverIamConfig = util.ResolvePath(*serverIamConfig)
	*masterOptions.metaFolder = util.ResolvePath(*masterOptions.metaFolder)
	s3Options.resolvePaths()
	webdavOptions.resolvePaths()
	sftpOptions.resolvePaths()
	grace.SetupProfiling(*serverOptions.cpuprofile, *serverOptions.memprofile)

	if *isStartingS3 {
		*isStartingFiler = true
	}
	if *isStartingSftp {
		*isStartingFiler = true
	}
	if *isStartingIam {
		*isStartingFiler = true
	}
	if *isStartingWebDav {
		*isStartingFiler = true
	}
	if *isStartingMqBroker {
		*isStartingFiler = true
	}
	if *isStartingMqAgent {
		*isStartingMqBroker = true
		*isStartingFiler = true
	}
	if serverRunsMqBrokerBesideS3(*isStartingS3, *isStartingMqBroker, isServerFlagPassed("mq.broker")) {
		s3Options.mqBroker = &mqBrokerOptions
		if err := s3Options.checkMqBrokerPort("mq.broker.port", isServerFlagPassed("mq.broker.port"), serverPortsBesideS3()...); err != nil {
			glog.Fatalf("%v", err)
		}
	}

	var actualPeersForComponents string
	var embeddedMaster atomic.Pointer[weed_server.MasterServer]
	var peerList []pb.ServerAddress
	if *isStartingMasterServer {
		// If we are starting a master, validate and complete the peer list
		_, peerList = checkPeers(*serverIp, *masterOptions.port, *masterOptions.portGrpc, *masterOptions.peers)
		actualPeersForComponents = strings.Join(pb.ToAddressStrings(peerList), ",")
		if len(peerList) == 1 && *isStartingVolumeServer {
			// A single-master weed server has one guaranteed reporter: its
			// embedded volume server, whose first heartbeat already carries the
			// full inventory. Its clean report collapses the post-mint
			// allocation hold to a confirm pulse instead of running the whole
			// warmup window on every fresh start. Other volume servers stay
			// admitted, so a late veteran still lands its prior-state evidence
			// inside that pulse.
			masterOptions.expectedReporterAddr = util.JoinHostPort(*serverIp, *serverOptions.v.port)
		}
	} else if *masterOptions.peers != "" {
		if isSingleMasterMode(*masterOptions.peers) {
			glog.Fatalf("'-master.peers=none' is only valid when starting a master server, but master is not starting.")
		}
		// If not starting a master, just use the provided peers
		actualPeersForComponents = *masterOptions.peers
	}

	// The loopback companion listener is only kept while -ip.bind is unset and
	// the bind address falls back to -ip. Capture that here: serverBindIp is
	// repointed at serverIp below, after which the flag state is no longer
	// distinguishable.
	ipBindUnspecified := *serverBindIp == ""
	if *serverBindIp == "" {
		serverBindIp = serverIp
	}
	// Bind outbound connections to the same address up front so every
	// component started below inherits it, before any of them dials.
	util.SetOutboundLocalIP(*serverBindIp)

	if *serverMetricsHttpIp == "" {
		*serverMetricsHttpIp = *serverBindIp
	}

	// ip address
	masterOptions.ip = serverIp
	masterOptions.ipBind = serverBindIp
	masterOptions.listenOnLocalhost = &ipBindUnspecified
	// Use actualPeersForComponents for volume/filer, not masterOptions.peers which might be "none"
	filerOptions.masters = pb.ServerAddresses(actualPeersForComponents).ToServiceDiscovery()
	filerOptions.ip = serverIp
	filerOptions.bindIp = serverBindIp
	filerOptions.listenOnLocalhost = &ipBindUnspecified
	s3Options.ip = serverIp
	if *s3Options.bindIp == "" {
		s3Options.listenOnLocalhost = &ipBindUnspecified
		s3Options.bindIp = serverBindIp
	}
	if sftpOptions.bindIp == nil || *sftpOptions.bindIp == "" {
		sftpOptions.listenOnLocalhost = &ipBindUnspecified
		sftpOptions.bindIp = serverBindIp
	}
	iamOptions.ip = serverBindIp
	iamOptions.listenOnLocalhost = &ipBindUnspecified
	iamOptions.masters = &actualPeersForComponents
	webdavOptions.ipBind = serverBindIp
	serverOptions.v.ip = serverIp
	serverOptions.v.bindIp = serverBindIp
	serverOptions.v.listenOnLocalhost = &ipBindUnspecified
	serverOptions.v.masters = pb.ServerAddresses(actualPeersForComponents).ToAddresses()
	serverOptions.v.idleConnectionTimeout = serverTimeout
	serverOptions.v.dataCenter = serverDataCenter
	serverOptions.v.rack = serverRack
	mqBrokerOptions.ip = serverIp
	mqBrokerOptions.ipBind = serverBindIp
	mqBrokerOptions.listenOnLocalhost = &ipBindUnspecified
	mqBrokerOptions.masters = filerOptions.masters.GetInstancesAsMap()
	mqBrokerOptions.filerGroup = filerOptions.filerGroup
	mqAgentServerOptions.ip = serverIp
	mqAgentServerOptions.ipBind = serverBindIp
	mqAgentServerOptions.listenOnLocalhost = &ipBindUnspecified
	if isServerFlagPassed("mq.agent.brokers") {
		mqAgentServerOptions.brokers = pb.ServerAddresses(*mqAgentServerOptions.brokersString).ToAddresses()
	} else {
		// Default to the embedded broker's bind address: with an explicit
		// -ip.bind the broker does not listen on localhost.
		brokerHost := *serverBindIp
		if brokerHost == "0.0.0.0" || brokerHost == "::" || brokerHost == "[::]" {
			brokerHost = "localhost"
		}
		mqAgentServerOptions.brokers = []pb.ServerAddress{pb.NewServerAddress(brokerHost, *mqBrokerOptions.port, 0)}
	}

	// serverOptions.v.pulseSeconds = pulseSeconds
	// masterOptions.pulseSeconds = pulseSeconds

	masterOptions.whiteList = serverWhiteListOption
	// The master's /submit buffers the upload before handing it to the volume
	// server started here, so it must not reject what that volume server accepts.
	masterOptions.fileSizeLimitMB = serverOptions.v.fileSizeLimitMB

	filerOptions.dataCenter = serverDataCenter
	filerOptions.rack = serverRack
	mqBrokerOptions.dataCenter = serverDataCenter
	mqBrokerOptions.rack = serverRack
	*filerOptions.disableHttp = *filerOptions.disableHttp || *serverDisableHttp
	masterOptions.disableHttp = serverDisableHttp

	filerAddress := embeddedFilerAddress(*serverIp, *filerOptions.port, filerOptions.portGrpc)
	s3Options.filer = &filerAddress
	s3Options.homeFiler = filerAddress
	sftpOptions.filer = &filerAddress
	iamOptions.filer = &filerAddress
	webdavOptions.filer = &filerAddress
	mqBrokerOptions.filerGroup = filerOptions.filerGroup
	if s3Options.mqBroker != nil {
		// The broker beside the gateway binds where -s3.ip.bind puts it.
		s3Options.brokerBeside(s3Options.mqBroker)
		mqBrokerOptions.dataCenter = serverDataCenter
	}

	go stats_collect.StartMetricsServer(*serverMetricsHttpIp, *serverMetricsHttpPort)

	*volumeDataFolders = util.ResolveCommaSeparatedPaths(*volumeDataFolders)
	folders := strings.Split(*volumeDataFolders, ",")

	if *masterOptions.volumeSizeLimitMB > util.MaxVolumeSizeLimitMB {
		glog.Fatalf("master.volumeSizeLimitMB should not exceed %d", util.MaxVolumeSizeLimitMB)
	}

	if *masterOptions.metaFolder == "" {
		*masterOptions.metaFolder = folders[0]
	}
	if err := util.TestFolderWritable(*masterOptions.metaFolder); err != nil {
		glog.Fatalf("Check Meta Folder (-mdir=\"%s\") Writable: %s", *masterOptions.metaFolder, err)
	}
	filerOptions.defaultLevelDbDirectory = masterOptions.metaFolder

	// Register Unix socket paths for gRPC services running in this process
	// so local inter-service communication uses Unix sockets instead of TCP.
	// Resolve gRPC ports early (same calculation each service does internally).
	var localSockets []grpcLocalSocket
	for _, svc := range []struct {
		starting *bool
		portGrpc *int
		port     *int
		name     string
	}{
		{isStartingMasterServer, masterOptions.portGrpc, masterOptions.port, "master"},
		{isStartingVolumeServer, serverOptions.v.portGrpc, serverOptions.v.port, "volume"},
		{isStartingFiler, filerOptions.portGrpc, filerOptions.port, "filer"},
		{isStartingS3, s3Options.portGrpc, s3Options.port, "s3"},
	} {
		if *svc.starting {
			if *svc.portGrpc == 0 {
				*svc.portGrpc = 10000 + *svc.port
			}
			localSockets = append(localSockets, grpcLocalSocket{svc.name, *svc.portGrpc})
		}
	}
	if err := checkGrpcLocalSocketDir(*serverGrpcLocalSocketDir, localSockets); err != nil {
		glog.Fatalf("Check gRPC local socket folder (-grpc.localSocketDir=%q): %v", *serverGrpcLocalSocketDir, err)
	}
	for _, socket := range localSockets {
		pb.RegisterLocalGrpcSocket(*serverIp, socket.port, grpcLocalSocketPath(*serverGrpcLocalSocketDir, socket.name, socket.port))
	}

	serverWhiteList := util.StringSplit(*serverWhiteListOption, ",")

	// One monitor serves every server in this process, so it is started once
	// here, before any of them; their own -memoryRefusePercent options are
	// not registered by weed server and stay nil.
	mempressure.Start(*serverOptions.memoryRefusePercent)

	if *isStartingFiler {
		filerOptions.diskType = embeddedFilerDiskType(filerOptions.diskType, serverOptions.v.diskType)
		if len(peerList) == 1 && *isStartingMasterServer {
			// The embedded filer shares the master's process: when the master
			// mints a fresh TopologyId its persisted state was empty, so the
			// empty peer scan only has to survive a reconnecting peer's
			// keepalive retries, not the full membership confirm. Prior state
			// keeps the full window.
			filerOptions.clusterFreshHint = func() bool {
				ms := embeddedMaster.Load()
				return ms != nil && ms.Topo.FreshMinted()
			}
		}
		applyFilerDigest(*filerOptions.digest)
		go func() {
			time.Sleep(1 * time.Second)
			filerOptions.startFiler()
		}()
	}

	if *isStartingS3 {
		// Handle IAM config: -s3.iam.config takes precedence over -iam.config
		if *s3Options.iamConfig == "" {
			*s3Options.iamConfig = *serverIamConfig
		} else if *serverIamConfig != "" && *s3Options.iamConfig != *serverIamConfig {
			glog.V(0).Infof("both -s3.iam.config(%s) and -iam.config(%s) provided; using -s3.iam.config", *s3Options.iamConfig, *serverIamConfig)
		}
		// Share the S3 static identity config file with the filer
		filerOptions.s3ConfigFile = s3Options.config
		go func() {
			time.Sleep(2 * time.Second)
			s3Options.localFilerSocket = filerOptions.localSocket
			s3Options.startS3Server()
		}()
	}

	if *isStartingSftp {
		go func() {
			time.Sleep(2 * time.Second)
			sftpOptions.startSftpServer()
		}()
	}

	if *isStartingIam {
		iamOptions.s3ConfigFile = s3Options.config
		go func() {
			time.Sleep(2 * time.Second)
			iamOptions.startIamServer()
		}()
	}

	if *isStartingWebDav {
		go func() {
			time.Sleep(2 * time.Second)
			webdavOptions.startWebDav()

		}()
	}

	if *isStartingMqBroker {
		go func() {
			time.Sleep(2 * time.Second)
			if err := mqBrokerOptions.startQueueServer(); err != nil {
				glog.Fatalf("%v", err)
			}
		}()
	}

	if *isStartingMqAgent {
		go func() {
			time.Sleep(2 * time.Second)
			mqAgentServerOptions.startQueueAgent()
		}()
	}

	// start volume server
	if *isStartingVolumeServer {
		minFreeSpaces := util.MustParseMinFreeSpace(*volumeMinFreeSpace, *volumeMinFreeSpacePercent)
		go serverOptions.v.startVolumeServer(*volumeDataFolders, *volumeMaxDataVolumeCounts, *serverWhiteListOption, minFreeSpaces)
	}

	if *isStartingMasterServer {
		go startMaster(masterOptions, serverWhiteList, &embeddedMaster)
	}

	select {}
}

// embeddedFilerDiskType is the default disk type of a filer that starts with a
// volume server: its own, else that of the first data folder.
func embeddedFilerDiskType(filerDisk, volumeDisk *string) *string {
	if *filerDisk != "" {
		return filerDisk
	}
	first, _, _ := strings.Cut(*volumeDisk, ",")
	return &first
}

// idleTimeoutSeconds converts a seconds flag to the listener activity timeout,
// keeping the 10s default when the option was never set. The clamp keeps the
// multiplication from overflowing time.Duration; non-positive values disable
// the timeout, as before.
func idleTimeoutSeconds(seconds *int) time.Duration {
	if seconds == nil {
		return 10 * time.Second
	}
	if *seconds <= 0 {
		return 0
	}
	return time.Duration(min(int64(*seconds), math.MaxInt64/int64(time.Second))) * time.Second
}

// clientCertificateMargin is how long before its client certificate expires a
// connection is closed. By default, an idle one is closed sooner than that.
const clientCertificateMargin = 5 * time.Minute

// closeBeforeCertificateExpires has a client open a new connection, with the
// certificate it has by then, when that of the connection is about to expire.
func closeBeforeCertificateExpires(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if end := security.ClientCertificateEnd(r.TLS); !end.IsZero() && time.Until(end) < clientCertificateMargin {
			w.Header().Set("Connection", "close")
		}
		h.ServeHTTP(w, r)
	})
}

func newHttpServer(h http.Handler, tlsConfig *tls.Config) *http.Server {
	if tlsConfig != nil {
		h = closeBeforeCertificateExpires(h)
	}
	s := &http.Server{
		Handler:     util.PauseIdleTimeoutWhileHandling(h),
		ConnContext: util.ConnContext,
	}
	if tlsConfig != nil {
		s.TLSConfig = tlsConfig.Clone()
	}
	return s
}
