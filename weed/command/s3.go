package command

import (
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"net/http"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/mux"
	"google.golang.org/grpc/reflection"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_lifecycle_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api"
	"github.com/seaweedfs/seaweedfs/weed/s3api/iceberg"
	"github.com/seaweedfs/seaweedfs/weed/s3api/lance"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3vectors"
	"github.com/seaweedfs/seaweedfs/weed/security"
	stats_collect "github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/grace"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/seaweedfs/seaweedfs/weed/util/mempressure"
	"github.com/seaweedfs/seaweedfs/weed/util/version"
	"google.golang.org/grpc"
)

var (
	s3StandaloneOptions         S3Options
	s3StandaloneMqBrokerOptions MessageQueueBrokerOptions
	s3StandaloneStartMqBroker   *bool
)

// S3Options holds CLI flags for the S3 gateway.
// Flags are registered in multiple commands: s3.go (standalone), server.go, filer.go, and mini.go.
// When adding a new field, update all four flag registration sites.
type S3Options struct {
	filer                     *string
	homeFiler                 string // set by an embedding command to its own filer; not a flag
	ip                        *string
	bindIp                    *string
	listenOnLocalhost         *bool
	port                      *int
	portHttps                 *int
	portGrpc                  *int
	portIceberg               *int
	portLance                 *int
	icebergCredentialRole     *string
	icebergCredentialDuration *int

	// icebergCredentialMinDuration is the floor of a catalog-vended session
	// that asked for a shorter lifetime (-iceberg.credentialMinDurationSeconds).
	icebergCredentialMinDuration *int

	config                    *string
	iamConfig                 *string
	domainName                *string
	allowedOrigins            *string
	tlsPrivateKey             *string
	tlsCertificate            *string
	tlsCACertificate          *string
	tlsVerifyClientCert       *bool
	metricsHttpPort           *int
	metricsHttpIp             *string
	allowDeleteBucketNotEmpty *bool
	autoCreateBucket          *bool
	auditLogConfig            *string
	localFilerSocket          *string
	dataCenter                *string
	localSocket               *string
	idleTimeout               *int
	concurrentUploadLimitMB   *int
	concurrentFileUploadLimit *int
	inflightUploadDataTimeout *time.Duration
	memoryRefusePercent       *int
	enableIam                 *bool
	iamReadOnly               *bool
	debug                     *bool
	debugPort                 *int
	cipher                    *bool
	externalUrl               *string
	region                    *string
	defaultFileMode           *string
	cacheSizeMB               *int64
	readerCacheSizeMB         *int64

	allowUntrustedRemoteEndpoints *bool
	allowBackslashInKey           *bool
	iamSelfServiceRequiresGrant   *bool
	preStopSeconds                *int
	routedLookupTimeout           *time.Duration
	unreachableOwnerTTL           *time.Duration
	volumeLookupTimeout           *time.Duration
	// shutdownCtx, when non-nil, tells startS3Server to gracefully shut down
	// its HTTP/gRPC servers once the ctx is cancelled, in addition to on
	// interrupt. Used by weed mini to orchestrate an ordered shutdown.
	shutdownCtx context.Context
	// gracefulStopTimeout caps the gRPC and HTTP drains at shutdown. 0 keeps 15s.
	gracefulStopTimeout time.Duration

	// icebergBound/lanceBound record whether the auxiliary catalog listeners
	// bound their ports. The aux binds happen before the S3 listener serves,
	// so once the S3 port answers these are final; mini reads them to probe
	// and advertise only catalogs that are actually running instead of
	// whatever process may hold the configured port.
	icebergBound atomic.Bool
	lanceBound   atomic.Bool
	lanceServer  *lance.Server
	// lanceWorkerKey is set by mini for the weed-worker it starts when the
	// cluster has no jwt.filer_signing.key; not a flag.
	lanceWorkerKey security.SigningKey
	// mqBroker, when set by the command, is the message queue broker started
	// beside this gateway once the filer is reached; not a flag.
	mqBroker *MessageQueueBrokerOptions
}

func init() {
	cmdS3.Run = runS3 // break init cycle
	s3StandaloneOptions.filer = cmdS3.Flag.String("filer", "localhost:8888", "comma-separated filer server addresses for high availability")
	s3StandaloneOptions.ip = cmdS3.Flag.String("ip", "", "ip address advertised to the cluster. If empty, default to -ip.bind, or the auto-detected address.")
	s3StandaloneOptions.bindIp = cmdS3.Flag.String("ip.bind", "", "ip address to bind to. If empty, default to 0.0.0.0.")
	s3StandaloneOptions.port = cmdS3.Flag.Int("port", 8333, "s3 server http listen port")
	s3StandaloneOptions.portHttps = cmdS3.Flag.Int("port.https", 0, "s3 server https listen port")
	s3StandaloneOptions.portGrpc = cmdS3.Flag.Int("port.grpc", 0, "s3 server grpc listen port")
	s3StandaloneOptions.portIceberg = cmdS3.Flag.Int("port.iceberg", 8181, "Iceberg REST Catalog server listen port (0 to disable)")
	s3StandaloneOptions.portLance = cmdS3.Flag.Int("port.lance", 9101, "Lance Namespace server listen port (0 to disable); credential vending uses -iceberg.credentialRole")
	s3StandaloneOptions.icebergCredentialRole = cmdS3.Flag.String("iceberg.credentialRole", "", "IAM role ARN the Iceberg catalog assumes to vend table-scoped credentials (empty disables vending)")
	s3StandaloneOptions.icebergCredentialDuration = cmdS3.Flag.Int("iceberg.credentialDurationSeconds", 3600, "lifetime of credentials vended by the Iceberg catalog")
	s3StandaloneOptions.icebergCredentialMinDuration = cmdS3.Flag.Int("iceberg.credentialMinDurationSeconds", 900, "shortest session a client may ask the Iceberg catalog to vend (header X-SeaweedFS-Credential-Duration-Seconds); 1-900, other STS actions keep 900")
	s3StandaloneOptions.domainName = cmdS3.Flag.String("domainName", "", "suffix of the host name in comma separated list, {bucket}.{domainName}")
	s3StandaloneOptions.allowedOrigins = cmdS3.Flag.String("allowedOrigins", "*", "comma separated list of allowed origins")
	s3StandaloneOptions.dataCenter = cmdS3.Flag.String("dataCenter", "", "prefer to read and write to volumes in this data center")
	s3StandaloneOptions.config = cmdS3.Flag.String("config", "", "path to the config file")
	s3StandaloneOptions.iamConfig = cmdS3.Flag.String("iam.config", "", "path to the advanced IAM config file")
	s3StandaloneOptions.auditLogConfig = cmdS3.Flag.String("auditLogConfig", "", "path to the audit log config file")
	s3StandaloneOptions.tlsPrivateKey = cmdS3.Flag.String("key.file", "", "path to the TLS private key file")
	s3StandaloneOptions.tlsCertificate = cmdS3.Flag.String("cert.file", "", "path to the TLS certificate file")
	s3StandaloneOptions.tlsCACertificate = cmdS3.Flag.String("cacert.file", "", "path to the TLS CA certificate file")
	s3StandaloneOptions.tlsVerifyClientCert = cmdS3.Flag.Bool("tlsVerifyClientCert", false, "whether to verify the client's certificate")
	s3StandaloneOptions.metricsHttpPort = cmdS3.Flag.Int("metricsPort", 0, "Prometheus metrics listen port")
	s3StandaloneOptions.metricsHttpIp = cmdS3.Flag.String("metricsIp", "", "metrics listen ip. If empty, default to same as -ip.bind option.")
	cmdS3.Flag.Bool("allowEmptyFolder", true, "deprecated, ignored. Empty folder cleanup is now automatic.")
	s3StandaloneOptions.allowDeleteBucketNotEmpty = cmdS3.Flag.Bool("allowDeleteBucketNotEmpty", false, "allow recursive deleting all entries along with bucket")
	s3StandaloneOptions.autoCreateBucket = cmdS3.Flag.Bool("autoCreateBucket", true, "create the bucket on upload if it does not exist, for admin identities only")
	s3StandaloneOptions.localFilerSocket = cmdS3.Flag.String("localFilerSocket", "", "local filer socket path")
	s3StandaloneOptions.localSocket = cmdS3.Flag.String("localSocket", "", "default to /tmp/seaweedfs-s3-<port>.sock")
	s3StandaloneOptions.idleTimeout = cmdS3.Flag.Int("idleTimeout", 120, "connection idle seconds")
	s3StandaloneOptions.concurrentUploadLimitMB = cmdS3.Flag.Int("concurrentUploadLimitMB", 0, "limit total concurrent upload size, 0 means unlimited")
	s3StandaloneOptions.concurrentFileUploadLimit = cmdS3.Flag.Int("concurrentFileUploadLimit", 0, "limit number of concurrent file uploads, 0 means unlimited")
	s3StandaloneOptions.memoryRefusePercent = cmdS3.Flag.Int("memoryRefusePercent", 0, "refuse new object reads and writes with 503 while the container's memory in use (cgroup v2, clean file cache excluded) is at or above this percent of its limit, and admit them again 10 points lower; 0 disables")
	s3StandaloneOptions.inflightUploadDataTimeout = cmdS3.Flag.Duration("inflightUploadDataTimeout", 60*time.Second, "how long an upload waits for a slot under the concurrent upload limits before it is rejected with SlowDown, 0 means no limit")
	s3StandaloneOptions.enableIam = cmdS3.Flag.Bool("iam", true, "enable embedded IAM API on the same port")
	s3StandaloneOptions.iamReadOnly = cmdS3.Flag.Bool("iam.readOnly", true, "disable IAM write operations on this server")
	s3StandaloneOptions.debug = cmdS3.Flag.Bool("debug", false, "serves runtime profiling data via pprof on the port specified by -debug.port")
	s3StandaloneOptions.debugPort = cmdS3.Flag.Int("debug.port", 6060, "http port for debugging")
	s3StandaloneOptions.cipher = cmdS3.Flag.Bool("encryptVolumeData", false, "encrypt data on volume servers; on whenever the filer's -encryptVolumeData is")
	s3StandaloneOptions.region = cmdS3.Flag.String("region", "", "the region clients must sign for, e.g. eu-west-1. Signatures scoped to another region are refused with the region named in the error, and it is the region GetBucketLocation and the Iceberg and Lance catalogs report. Empty accepts any region. Falls back to S3_REGION env var.")
	s3StandaloneOptions.externalUrl = cmdS3.Flag.String("externalUrl", "", "the external URL clients use to connect (e.g. https://api.example.com:9000). Advertised to Iceberg and Lance clients, and tried first when verifying S3 signatures behind a reverse proxy. Falls back to S3_EXTERNAL_URL env var.")
	s3StandaloneOptions.defaultFileMode = cmdS3.Flag.String("defaultFileMode", "", "default file mode for S3 uploaded objects, e.g. 0660, 0644, 0666")
	s3StandaloneOptions.cacheSizeMB = cmdS3.Flag.Int64("cacheCapacityMB", 0, "in-memory chunk cache capacity in MB for S3 GETs shared across requests (0 disables)")
	s3StandaloneOptions.readerCacheSizeMB = cmdS3.Flag.Int64("readerCacheSizeMB", 0, "memory budget in MiB for downloaded and in-flight reader buffers across all S3 GETs (0 means unlimited)")
	s3StandaloneOptions.allowUntrustedRemoteEndpoints = cmdS3.Flag.Bool("allowUntrustedRemoteEndpoints", false, allowUntrustedRemoteEndpointsUsage)
	s3StandaloneOptions.allowBackslashInKey = cmdS3.Flag.Bool("allowBackslashInKey", false, allowBackslashInKeyUsage)
	s3StandaloneOptions.iamSelfServiceRequiresGrant = cmdS3.Flag.Bool("iam.selfServiceRequiresGrant", false, iamSelfServiceRequiresGrantUsage)
	s3StandaloneOptions.preStopSeconds = cmdS3.Flag.Int("preStopSeconds", 0, s3PreStopSecondsUsage)
	s3StandaloneOptions.routedLookupTimeout = cmdS3.Flag.Duration("routedLookupTimeout", defaultS3RoutedLookupTimeout, s3RoutedLookupTimeoutUsage)
	s3StandaloneOptions.unreachableOwnerTTL = cmdS3.Flag.Duration("unreachableOwnerTTL", defaultS3UnreachableOwnerTTL, s3UnreachableOwnerTTLUsage)
	s3StandaloneOptions.volumeLookupTimeout = cmdS3.Flag.Duration("volumeLookupTimeout", defaultS3VolumeLookupTimeout, s3VolumeLookupTimeoutUsage)
	s3StandaloneStartMqBroker = cmdS3.Flag.Bool("mq.broker", false, mqBrokerBesideS3Usage)
	s3StandaloneMqBrokerOptions.port = cmdS3.Flag.Int("mq.broker.port", defaultMqBrokerPort, "message queue broker gRPC listen port")
}

const mqBrokerBesideS3Usage = "start a message queue broker beside the S3 gateway, on its own gRPC port; it joins the cluster like any other broker. When not set, it starts only if grpc.msg_broker has a cert and key in security.toml"

// mqBrokerTLSConfigured reports whether security.toml gives the broker a
// server cert and key. Without them the broker serves any peer.
func mqBrokerTLSConfigured() bool {
	v := util.GetViper()
	return v.GetString("grpc.msg_broker.cert") != "" && v.GetString("grpc.msg_broker.key") != ""
}

// wantsMqBrokerBesideS3 decides the broker beside a gateway: a flag given on
// the command line wins, and an unset one starts it only with TLS.
func wantsMqBrokerBesideS3(flagName string, value, passed bool) bool {
	if passed {
		return value
	}
	if mqBrokerTLSConfigured() {
		return true
	}
	glog.V(0).Infof("message queue broker beside the S3 gateway is off: grpc.msg_broker TLS is not configured; -%s=true runs it without TLS", flagName)
	return false
}

var cmdS3 = &Command{
	UsageLine: "s3 [-port=8333] [-filer=<ip:port>[,<ip:port>]...] [-config=</path/to/config.json>]",
	Short:     "start a s3 API compatible server that is backed by filer(s)",
	Long: `start a s3 API compatible server that is backed by filer(s).

	Multiple filer addresses can be specified for high availability, separated by commas.
	The S3 server will automatically failover between filers if one becomes unavailable.

	By default, you can use any access key and secret key to access the S3 APIs.
	To enable credential based access, create a config.json file similar to this:

{
  "identities": [
    {
      "name": "anonymous",
      "actions": [
        "Read"
      ]
    },
    {
      "name": "some_admin_user",
      "credentials": [
        {
          "accessKey": "some_access_key1",
          "secretKey": "some_secret_key1"
        }
      ],
      "actions": [
        "Admin",
        "Read",
        "List",
        "Tagging",
        "Write"
      ]
    },
    {
      "name": "some_read_only_user",
      "credentials": [
        {
          "accessKey": "some_access_key2",
          "secretKey": "some_secret_key2"
        }
      ],
      "actions": [
        "Read"
      ]
    },
    {
      "name": "some_normal_user",
      "credentials": [
        {
          "accessKey": "some_access_key3",
          "secretKey": "some_secret_key3"
        }
      ],
      "actions": [
        "Read",
        "List",
        "Tagging",
        "Write"
      ]
    },
    {
      "name": "user_limited_to_bucket1",
      "credentials": [
        {
          "accessKey": "some_access_key4",
          "secretKey": "some_secret_key4"
        }
      ],
      "actions": [
        "Read:bucket1",
        "List:bucket1",
        "Tagging:bucket1",
        "Write:bucket1"
      ]
    }
  ]
}

	Alternatively, you can use environment variables as fallback admin credentials:

	AWS_ACCESS_KEY_ID=your_access_key AWS_SECRET_ACCESS_KEY=your_secret_key weed s3

	Environment variables are only used when no S3 configuration file is provided
	and no configuration is available from the filer. This provides a simple way
	to get started without requiring configuration files.

	When grpc.msg_broker has a cert and key in security.toml, the gateway
	also runs a message queue broker on -mq.broker.port (17777), a separate
	gRPC server that finds the masters through the filer and joins the
	cluster like any other broker. -mq.broker=true runs it without TLS too,
	and -mq.broker=false never runs it. If the broker cannot start, for
	example because the port is taken, the gateway logs it and keeps serving.

`,
}

func runS3(cmd *Command, args []string) bool {
	if *s3StandaloneOptions.debug {
		grace.StartDebugServer(*s3StandaloneOptions.debugPort)
	}

	s3StandaloneOptions.resolvePaths()
	util.LoadSecurityConfiguration()

	switch {
	case *s3StandaloneOptions.metricsHttpIp != "":
		// noting to do, use s3StandaloneOptions.metricsHttpIp
	case *s3StandaloneOptions.bindIp != "":
		*s3StandaloneOptions.metricsHttpIp = *s3StandaloneOptions.bindIp
	}
	go stats_collect.StartMetricsServer(*s3StandaloneOptions.metricsHttpIp, *s3StandaloneOptions.metricsHttpPort)

	if wantsMqBrokerBesideS3("mq.broker", *s3StandaloneStartMqBroker, isFlagExplicitlySet(cmdS3, "mq.broker")) {
		s3StandaloneOptions.mqBroker = s3StandaloneOptions.brokerBeside(&s3StandaloneMqBrokerOptions)
		if err := s3StandaloneOptions.checkMqBrokerPort("mq.broker.port", isFlagExplicitlySet(cmdS3, "mq.broker.port")); err != nil {
			glog.Fatalf("%v", err)
		}
	}

	return s3StandaloneOptions.startS3Server()

}

// resolveExternalUrl returns the external URL from the flag or falls back to the S3_EXTERNAL_URL env var.
func (s3opt *S3Options) resolveExternalUrl() string {
	if s3opt.externalUrl != nil && *s3opt.externalUrl != "" {
		return *s3opt.externalUrl
	}
	return os.Getenv("S3_EXTERNAL_URL")
}

// resolveRegion returns the region from the flag or falls back to the S3_REGION env var.
func (s3opt *S3Options) resolveRegion() string {
	if s3opt.region != nil && *s3opt.region != "" {
		return *s3opt.region
	}
	return os.Getenv("S3_REGION")
}

func (s3opt *S3Options) parseDefaultFileMode() (uint32, error) {
	if s3opt.defaultFileMode == nil || *s3opt.defaultFileMode == "" {
		return 0, nil
	}
	mode, err := strconv.ParseUint(*s3opt.defaultFileMode, 8, 32)
	if err != nil {
		return 0, fmt.Errorf("invalid defaultFileMode %q: %v", *s3opt.defaultFileMode, err)
	}
	return uint32(mode), nil
}

// resolvePaths expands "~" in every user-supplied path flag so callers
// that share these pointers (e.g. server.go propagating s3Options.config
// to filerOptions.s3ConfigFile before startS3Server runs) see resolved
// values. Idempotent — safe to call from any entry point.
func (s3opt *S3Options) resolvePaths() {
	*s3opt.config = util.ResolvePath(*s3opt.config)
	*s3opt.iamConfig = util.ResolvePath(*s3opt.iamConfig)
	*s3opt.tlsCertificate = util.ResolvePath(*s3opt.tlsCertificate)
	*s3opt.tlsPrivateKey = util.ResolvePath(*s3opt.tlsPrivateKey)
	*s3opt.tlsCACertificate = util.ResolvePath(*s3opt.tlsCACertificate)
	*s3opt.auditLogConfig = util.ResolvePath(*s3opt.auditLogConfig)
}

func (s3opt *S3Options) startS3Server() bool {
	if s3opt.memoryRefusePercent != nil {
		mempressure.Start(*s3opt.memoryRefusePercent)
	}

	// Before the first filer dial below; gRPC caches conns and binds at dial time.
	util.SetOutboundLocalIP(*s3opt.bindIp)

	filerAddresses := pb.ServerAddresses(*s3opt.filer).ToAddresses()

	filerBucketsPath := "/buckets"
	filerGroup := ""
	var masterAddresses []pb.ServerAddress

	grpcDialOption := security.LoadClientTLS(util.GetViper(), "grpc.client")

	// metrics read from the filer
	var metricsAddress string
	var metricsIntervalSec int

	// chunk size for S3 uploads, read from the filer's -maxMB
	var filerMaxMB int32
	// the filer's -encryptVolumeData, which turns on chunk encryption here too
	var filerCipher bool
	var filerDigest string

	for {
		err := pb.WithOneOfGrpcFilerClients(false, filerAddresses, grpcDialOption, security.FilerAdminToken, func(client filer_pb.SeaweedFilerClient) error {
			resp, err := client.GetFilerConfiguration(context.Background(), &filer_pb.GetFilerConfigurationRequest{})
			if err != nil {
				return fmt.Errorf("get filer configuration: %v", err)
			}
			filerBucketsPath = resp.DirBuckets
			filerGroup = resp.FilerGroup
			// Get master addresses for filer discovery
			masterAddresses = pb.ServerAddresses(strings.Join(resp.Masters, ",")).ToAddresses()
			metricsAddress, metricsIntervalSec = resp.MetricsAddress, int(resp.MetricsIntervalSec)
			filerMaxMB = int32(resp.MaxMb)
			filerCipher = resp.Cipher
			filerDigest = resp.Digest
			glog.V(0).Infof("S3 read filer buckets dir: %s", filerBucketsPath)
			glog.V(0).Infof("S3 read filer maxMB: %d", filerMaxMB)
			if len(masterAddresses) > 0 {
				glog.V(0).Infof("S3 read master addresses for discovery: %v", masterAddresses)
			}
			return nil
		})
		if err != nil {
			glog.V(2).Infof("wait to connect to filers %v grpc address", filerAddresses)
			time.Sleep(time.Second)
		} else {
			glog.V(0).Infof("connected to filers %v", filerAddresses)
			break
		}
	}
	adoptFilerDigest(*s3opt.filer, filerDigest)
	s3opt.startMqBroker(masterAddresses, filerGroup)

	go stats_collect.LoopPushingMetric("s3", stats_collect.SourceName(uint32(*s3opt.port)), metricsAddress, metricsIntervalSec)

	router := mux.NewRouter().SkipClean(true)
	var localFilerSocket string
	// The filer only listens on its local socket outside Windows.
	if s3opt.localFilerSocket != nil && runtime.GOOS != "windows" {
		localFilerSocket = *s3opt.localFilerSocket
	}
	var s3ApiServer *s3api.S3ApiServer
	var s3ApiServer_err error

	// Create S3 server with optional advanced IAM integration
	var iamConfigPath string
	if s3opt.iamConfig != nil && *s3opt.iamConfig != "" {
		iamConfigPath = *s3opt.iamConfig
		glog.V(0).Infof("Starting S3 API Server with advanced IAM integration")
	} else {
		glog.V(0).Infof("Starting S3 API Server with standard IAM")
	}

	if *s3opt.portGrpc == 0 {
		*s3opt.portGrpc = 10000 + *s3opt.port
	}
	// The loopback companion listener is only kept while -ip.bind is unset.
	// An explicit -ip.bind pins each port to exactly that address.
	listenOnLocalhost := *s3opt.bindIp == ""
	if s3opt.listenOnLocalhost != nil {
		listenOnLocalhost = *s3opt.listenOnLocalhost
	}
	if *s3opt.bindIp == "" {
		*s3opt.bindIp = "0.0.0.0"
	}

	defaultFileMode, fileModeErr := s3opt.parseDefaultFileMode()
	if fileModeErr != nil {
		glog.Fatalf("S3 API Server startup error: %v", fileModeErr)
	}

	var readerCacheSizeMB int64
	if s3opt.readerCacheSizeMB != nil {
		readerCacheSizeMB = *s3opt.readerCacheSizeMB
	}

	lanceListener, lanceLocalListener := s3opt.listenLance(listenOnLocalhost)

	s3Port, s3TLS := s3opt.servedPort()
	s3ApiServer, s3ApiServer_err = s3api.NewS3ApiServer(router, &s3api.S3ApiServerOption{
		Filers:                    filerAddresses,
		HomeFiler:                 pb.ServerAddress(s3opt.homeFiler),
		Masters:                   masterAddresses,
		Port:                      *s3opt.port,
		Config:                    *s3opt.config,
		DomainName:                *s3opt.domainName,
		AllowedOrigins:            strings.Split(*s3opt.allowedOrigins, ","),
		BucketsPath:               filerBucketsPath,
		GrpcDialOption:            grpcDialOption,
		AllowDeleteBucketNotEmpty: *s3opt.allowDeleteBucketNotEmpty,
		AutoCreateBucket:          *s3opt.autoCreateBucket,
		LocalFilerSocket:          localFilerSocket,
		DataCenter:                *s3opt.dataCenter,
		FilerGroup:                filerGroup,
		IamConfig:                 iamConfigPath, // Advanced IAM config (optional)
		ConcurrentUploadLimit:     int64(*s3opt.concurrentUploadLimitMB) * 1024 * 1024,
		ConcurrentFileUploadLimit: int64(*s3opt.concurrentFileUploadLimit),
		InflightUploadDataTimeout: *s3opt.inflightUploadDataTimeout,
		EnableIam:                 *s3opt.enableIam, // Embedded IAM API (enabled by default)
		IamReadOnly:               *s3opt.iamReadOnly,
		Cipher:                    *s3opt.cipher || filerCipher, // encrypt data on volume servers
		Ip:                        *s3opt.ip,
		BindIp:                    *s3opt.bindIp,
		GrpcPort:                  *s3opt.portGrpc,
		ExternalUrl:               s3opt.resolveExternalUrl(),
		Region:                    s3opt.resolveRegion(),
		DefaultFileMode:           defaultFileMode,
		CacheSizeMB:               *s3opt.cacheSizeMB,
		ReaderCacheSizeMB:         readerCacheSizeMB,
		MaxMB:                     filerMaxMB,

		AllowUntrustedRemoteEndpoints: *s3opt.allowUntrustedRemoteEndpoints,
		AllowBackslashInKey:           *s3opt.allowBackslashInKey,
		LancePort:                     s3opt.lancePort(),
		LanceTLS:                      s3opt.catalogTLS(),
		S3Endpoint:                    s3opt.s3Endpoint(),
		S3Port:                        uint32(s3Port),
		S3TLS:                         s3TLS,
		MqBroker:                      s3opt.mqBroker.boundAddress(),
		IamSelfServiceRequiresGrant:   *s3opt.iamSelfServiceRequiresGrant,
		RoutedLookupTimeout:           *s3opt.routedLookupTimeout,
		UnreachableOwnerTTL:           *s3opt.unreachableOwnerTTL,
		VolumeLookupTimeout:           *s3opt.volumeLookupTimeout,
	})
	if s3ApiServer_err != nil {
		glog.Fatalf("S3 API Server startup error: %v", s3ApiServer_err)
	}

	var httpServers []*http.Server
	tlsConfig := s3opt.serverTLSConfig()
	s3ApiServer.SetServerTLSConfig(tlsConfig)
	catalogTLSConfig := s3opt.catalogTLSConfig(tlsConfig)

	// Once, before either catalog serves a request that reads it.
	s3opt.setCredentialRole(s3ApiServer)

	// Start Iceberg REST Catalog server if enabled
	if *s3opt.portIceberg > 0 {
		if httpS := s3opt.startIcebergServer(s3ApiServer, listenOnLocalhost, catalogTLSConfig); httpS != nil {
			httpServers = append(httpServers, httpS)
		}
	}

	// The S3 Vectors API resolves its tables through the catalog in process,
	// whether or not the catalog's own port is served.
	s3opt.lanceServer = s3opt.newLanceServer(s3ApiServer)
	if lanceListener != nil {
		httpServers = append(httpServers, s3opt.startLanceServer(s3ApiServer, lanceListener, lanceLocalListener, catalogTLSConfig))
	}

	// The Vectors API rides the main -port listener whenever a weed-vector
	// backend is reachable — /s3vectors/ in the SigV4 credential scope picks
	// the vectors router.
	vectorsHandler := s3Handler(router, s3opt.vectorsRouter(s3ApiServer, grpcDialOption, masterAddresses, filerGroup))

	if runtime.GOOS != "windows" {
		localSocket := *s3opt.localSocket
		explicit := localSocket != ""
		if !explicit {
			localSocket = fmt.Sprintf("/tmp/seaweedfs-s3-%d.sock", *s3opt.port)
		}
		if s3SocketListener := pb.ListenOnLocalSocket(localSocket); s3SocketListener != nil {
			s3SocketListener = &util.Listener{Listener: s3SocketListener, Timeout: idleTimeoutSeconds(s3opt.idleTimeout)}
			socketServer := newHttpServer(vectorsHandler, nil)
			httpServers = append(httpServers, socketServer)
			go func() {
				if err := socketServer.Serve(s3SocketListener); err != nil && err != http.ErrServerClosed {
					glog.Fatalf("Failed to start S3 http server: %v", err)
				}
			}()
		}
	}

	listenAddress := fmt.Sprintf("%s:%d", *s3opt.bindIp, *s3opt.port)
	s3ApiListener, s3ApiLocalListener, err := util.NewIpAndLocalListeners(
		*s3opt.bindIp, *s3opt.port, idleTimeoutSeconds(s3opt.idleTimeout), listenOnLocalhost)
	if err != nil {
		glog.Fatalf("S3 API Server listener on %s error: %v", listenAddress, err)
	}

	if len(*s3opt.auditLogConfig) > 0 {
		s3err.InitAuditLog(*s3opt.auditLogConfig)
		if s3err.Logger != nil {
			defer s3err.Logger.Close()
		}
	}

	// starting grpc server
	grpcPort := *s3opt.portGrpc
	grpcL, grpcLocalL, err := pb.NewGrpcListeners(*s3opt.bindIp, grpcPort, listenOnLocalhost)
	if err != nil {
		glog.Fatalf("s3 failed to listen on grpc port %d: %v", grpcPort, err)
	}
	grpcS := pb.NewGrpcServer(security.LoadServerTLS(util.GetViper(), "grpc.s3"))
	s3_pb.RegisterSeaweedS3IamCacheServer(grpcS, s3ApiServer)
	s3_lifecycle_pb.RegisterSeaweedS3LifecycleInternalServer(grpcS, s3ApiServer)
	reflection.Register(grpcS)
	if grpcLocalL != nil {
		go grpcS.Serve(grpcLocalL)
	}
	go grpcS.Serve(grpcL)
	pb.ServeGrpcOnLocalSocket(grpcS, grpcPort)
	stopGrpcServer := func() { gracefulStopGrpc(grpcS, s3opt.stopTimeout()) }

	if *s3opt.tlsPrivateKey != "" {
		// Check for port conflict when both HTTP and HTTPS are enabled on the same port
		if *s3opt.portHttps > 0 && *s3opt.portHttps == *s3opt.port {
			glog.Fatalf("S3 API Server error: -s3.port.https (%d) cannot be the same as -s3.port (%d)", *s3opt.portHttps, *s3opt.port)
		}

		if *s3opt.portHttps == 0 {
			glog.V(0).Infof("Start Seaweed S3 API Server %s at https port %d", version.Version(), *s3opt.port)
			if s3ApiLocalListener != nil {
				localServer := newHttpServer(vectorsHandler, tlsConfig)
				httpServers = append(httpServers, localServer)
				go func() {
					if err := localServer.ServeTLS(s3ApiLocalListener, "", ""); err != nil && err != http.ErrServerClosed {
						glog.Fatalf("S3 API Server Fail to serve: %v", err)
					}
				}()
			}
			httpS := newHttpServer(vectorsHandler, tlsConfig)
			httpServers = append(httpServers, httpS)
			shutdown := s3opt.newShutdown(stopGrpcServer, s3ApiServer, httpServers)
			if err = httpS.ServeTLS(s3ApiListener, "", ""); err != nil && err != http.ErrServerClosed {
				glog.Fatalf("S3 API Server Fail to serve: %v", err)
			}
			// Serve returns when listeners close, before active requests finish.
			shutdown()
		} else {
			glog.V(0).Infof("Start Seaweed S3 API Server %s at https port %d", version.Version(), *s3opt.portHttps)
			s3ApiListenerHttps, s3ApiLocalListenerHttps, err := util.NewIpAndLocalListeners(
				*s3opt.bindIp, *s3opt.portHttps, idleTimeoutSeconds(s3opt.idleTimeout), listenOnLocalhost)
			if err != nil {
				glog.Fatalf("S3 API HTTPS listener on %s:%d error: %v", *s3opt.bindIp, *s3opt.portHttps, err)
			}
			if s3ApiLocalListenerHttps != nil {
				localHttpsServer := newHttpServer(vectorsHandler, tlsConfig)
				httpServers = append(httpServers, localHttpsServer)
				go func() {
					if err := localHttpsServer.ServeTLS(s3ApiLocalListenerHttps, "", ""); err != nil && err != http.ErrServerClosed {
						glog.Fatalf("S3 API Server Fail to serve: %v", err)
					}
				}()
			}
			httpsServer := newHttpServer(vectorsHandler, tlsConfig)
			httpServers = append(httpServers, httpsServer)
			go func() {
				if err := httpsServer.ServeTLS(s3ApiListenerHttps, "", ""); err != nil && err != http.ErrServerClosed {
					glog.Fatalf("S3 API Server Fail to serve: %v", err)
				}
			}()
		}
	}
	if *s3opt.tlsPrivateKey == "" || *s3opt.portHttps > 0 {
		glog.V(0).Infof("Start Seaweed S3 API Server %s at http port %d", version.Version(), *s3opt.port)
		if s3ApiLocalListener != nil {
			localServer := newHttpServer(vectorsHandler, nil)
			httpServers = append(httpServers, localServer)
			go func() {
				if err := localServer.Serve(s3ApiLocalListener); err != nil && err != http.ErrServerClosed {
					glog.Fatalf("S3 API Server Fail to serve: %v", err)
				}
			}()
		}
		httpS := newHttpServer(vectorsHandler, nil)
		httpServers = append(httpServers, httpS)
		shutdown := s3opt.newShutdown(stopGrpcServer, s3ApiServer, httpServers)
		if err = httpS.Serve(s3ApiListener); err != nil && err != http.ErrServerClosed {
			glog.Fatalf("S3 API Server Fail to serve: %v", err)
		}
		// Serve returns when listeners close, before active requests finish.
		shutdown()
	}

	return true

}

// gatewayPorts lists the ports the gateway binds itself, the derived gRPC
// port included.
func (s3opt *S3Options) gatewayPorts() []int {
	ports := []int{*s3opt.port}
	grpcPort := 10000 + *s3opt.port
	if s3opt.portGrpc != nil && *s3opt.portGrpc != 0 {
		grpcPort = *s3opt.portGrpc
	}
	ports = append(ports, grpcPort)
	if s3opt.tlsPrivateKey != nil && *s3opt.tlsPrivateKey != "" && s3opt.portHttps != nil && *s3opt.portHttps > 0 {
		ports = append(ports, *s3opt.portHttps)
	}
	for _, p := range []*int{s3opt.portIceberg, s3opt.portLance, s3opt.metricsHttpPort} {
		if p != nil && *p > 0 {
			ports = append(ports, *p)
		}
	}
	return ports
}

// checkMqBrokerPort keeps the broker off the gateway's own ports and off
// processPorts, those of the servers started with it: the broker can bind
// first, and a server exits when its port is taken. A default port that
// clashes drops the broker; a port given as flagName is an error.
func (s3opt *S3Options) checkMqBrokerPort(flagName string, explicit bool, processPorts ...int) error {
	b := s3opt.mqBroker
	if b == nil {
		return nil
	}
	for _, port := range append(s3opt.gatewayPorts(), processPorts...) {
		if port != *b.port {
			continue
		}
		if explicit {
			return fmt.Errorf("-%s=%d is also a port of the S3 gateway or a server started with it", flagName, port)
		}
		glog.Warningf("not starting the message queue broker: its default port %d is a port of the S3 gateway or a server started with it; set -%s to run it", port, flagName)
		s3opt.mqBroker = nil
		return nil
	}
	return nil
}

// brokerBeside points b at the address this gateway binds and advertises.
// Call it before startS3Server, which rewrites an empty -ip.bind.
func (s3opt *S3Options) brokerBeside(b *MessageQueueBrokerOptions) *MessageQueueBrokerOptions {
	advertised := (&s3api.S3ApiServerOption{Ip: *s3opt.ip, BindIp: *s3opt.bindIp}).AdvertisedHost()
	bindIp := *s3opt.bindIp
	listenOnLocalhost := bindIp == ""
	if s3opt.listenOnLocalhost != nil {
		listenOnLocalhost = *s3opt.listenOnLocalhost
	}
	b.ip = &advertised
	b.ipBind = &bindIp
	b.listenOnLocalhost = &listenOnLocalhost
	b.dataCenter = s3opt.dataCenter
	if b.rack == nil {
		b.rack = new(string)
	}
	if b.logFlushInterval == nil {
		flushInterval := defaultMqBrokerLogFlushInterval
		b.logFlushInterval = &flushInterval
	}
	return b
}

// startMqBroker starts the gateway's broker on its own port and lifecycle. A
// broker that cannot start is logged and the gateway keeps serving.
func (s3opt *S3Options) startMqBroker(masters []pb.ServerAddress, filerGroup string) {
	b := s3opt.mqBroker
	if b == nil {
		return
	}
	if len(masters) == 0 {
		glog.Warningf("S3 gateway not starting its message queue broker: filers %s reported no masters", *s3opt.filer)
		return
	}
	b.masters = make(map[string]pb.ServerAddress, len(masters))
	for _, master := range masters {
		b.masters[string(master)] = master
	}
	b.filerGroup = &filerGroup
	b.shutdownCtx = s3opt.shutdownCtx
	// Bind here, before the gateway serves, so once the S3 port answers
	// b.bound is final, as for the auxiliary catalogs.
	grpcL, localL, err := b.listenQueueServer()
	if err != nil {
		glog.Errorf("S3 gateway continues without its message queue broker: %v", err)
		return
	}
	done := trackMiniClient()
	go func() {
		defer done()
		if err := b.serveQueueServer(grpcL, localL); err != nil {
			glog.Errorf("S3 gateway continues without its message queue broker: %v", err)
		}
	}()
}

func (s3opt *S3Options) newShutdown(stopGrpc func(), s3ApiServer *s3api.S3ApiServer, httpServers []*http.Server) func() {
	shutdown := newGracefulShutdown(s3opt.stopTimeout(), stopGrpc, s3ApiServer.Shutdown, httpServers...)
	var cancelled <-chan struct{}
	if s3opt.shutdownCtx != nil {
		cancelled = s3opt.shutdownCtx.Done()
		go func() {
			<-cancelled
			shutdown()
		}()
	}
	preStop := sync.OnceFunc(preStopWait(s3ApiServer.StartDraining, s3opt.preStopDelay(), cancelled))
	// The wait has to finish before weed mini cancels shutdownCtx, and before
	// weed server shuts down the filer and volume server, whose hooks may be
	// registered after this one.
	beforeMiniClientsShutdown(preStop)
	grace.OnInterruptFirst(preStop)
	grace.OnInterrupt(shutdown)
	return shutdown
}

func (s3opt *S3Options) stopTimeout() time.Duration {
	if s3opt.gracefulStopTimeout > 0 {
		return s3opt.gracefulStopTimeout
	}
	return 15 * time.Second
}

func (s3opt *S3Options) preStopDelay() time.Duration {
	if s3opt.preStopSeconds == nil || *s3opt.preStopSeconds <= 0 {
		return 0
	}
	return time.Duration(*s3opt.preStopSeconds) * time.Second
}

func preStopWait(startDraining func(), delay time.Duration, cancelled <-chan struct{}) func() {
	return func() {
		if delay <= 0 {
			return
		}
		startDraining()
		glog.V(0).Infof("S3 API Server failing health checks for %s before shutdown", delay)
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-cancelled:
		}
	}
}

// vendsCredentials reports whether -iceberg.credentialRole is set, which
// both catalogs vend through, whichever of them runs.
func (s3opt *S3Options) vendsCredentials() bool {
	return s3opt.icebergCredentialRole != nil && *s3opt.icebergCredentialRole != ""
}

// setCredentialRole hands -iceberg.credentialRole to the S3 server.
func (s3opt *S3Options) setCredentialRole(s3ApiServer *s3api.S3ApiServer) {
	if !s3opt.vendsCredentials() {
		return
	}
	duration := int64(0)
	if s3opt.icebergCredentialDuration != nil {
		duration = int64(*s3opt.icebergCredentialDuration)
	}
	s3ApiServer.SetIcebergCredentialRole(*s3opt.icebergCredentialRole, duration)
	if s3opt.icebergCredentialMinDuration != nil {
		minDuration := int64(*s3opt.icebergCredentialMinDuration)
		if minDuration <= 0 || minDuration > sts.MinSessionDurationSeconds {
			glog.Warningf("Iceberg: credentialMinDurationSeconds=%d is outside 1-%d; vended sessions keep a %d s floor",
				minDuration, sts.MinSessionDurationSeconds, sts.MinSessionDurationSeconds)
		}
		s3ApiServer.SetIcebergCredentialMinDuration(minDuration)
	}
}

// serverTLSConfig is the HTTPS configuration of the S3 port, which the catalog
// ports share, or nil when -s3.key.file is not set.
func (s3opt *S3Options) serverTLSConfig() *tls.Config {
	if *s3opt.tlsPrivateKey == "" {
		return nil
	}
	getCert, certProvider, err := security.NewReloadingServerCertificate(*s3opt.tlsCertificate, *s3opt.tlsPrivateKey)
	if err != nil {
		glog.Fatalf("S3 API Server failed to load HTTPS certificate: %v", err)
	}
	grace.OnInterrupt(certProvider.Close)

	clientAuth := tls.NoClientCert
	if *s3opt.tlsVerifyClientCert {
		clientAuth = tls.RequireAndVerifyClientCert
	}

	tlsConfig := &tls.Config{
		GetCertificate: getCert,
		ClientAuth:     clientAuth,
		ClientCAs:      x509.NewCertPool(),
	}
	if *s3opt.tlsCACertificate != "" {
		caProvider, err := security.AttachReloadingClientCAs(tlsConfig, *s3opt.tlsCACertificate)
		if err != nil {
			glog.Fatalf("S3 API Server failed to load HTTPS CA certificate: %v", err)
		}
		grace.OnInterrupt(caProvider.Close)
	}
	err = security.FixTlsConfig(util.GetViper(), tlsConfig)
	if err != nil {
		glog.Fatalf("error with tls config: %v", err)
	}
	return tlsConfig
}

// catalogTLS reports whether the catalog ports speak TLS. They follow -s3.port,
// which stays plain HTTP when -s3.port.https serves TLS beside it.
func (s3opt *S3Options) catalogTLS() bool {
	return *s3opt.tlsPrivateKey != "" && *s3opt.portHttps == 0
}

func (s3opt *S3Options) catalogTLSConfig(tlsConfig *tls.Config) *tls.Config {
	if !s3opt.catalogTLS() {
		return nil
	}
	return tlsConfig
}

func schemeOf(tlsConfig *tls.Config) string {
	if tlsConfig != nil {
		return "https"
	}
	return "http"
}

// serveHttp serves l over TLS when httpS has a TLS configuration.
func serveHttp(httpS *http.Server, l net.Listener) error {
	if httpS.TLSConfig != nil {
		return httpS.ServeTLS(l, "", "")
	}
	return httpS.Serve(l)
}

// startIcebergServer starts the Iceberg REST Catalog server on a separate port.
func (s3opt *S3Options) startIcebergServer(s3ApiServer *s3api.S3ApiServer, listenOnLocalhost bool, tlsConfig *tls.Config) *http.Server {
	icebergRouter := mux.NewRouter().SkipClean(true)
	// warehouse/parent query values may legally contain ';', which Go's
	// url.ParseQuery would otherwise drop
	icebergRouter.Use(util_http.EscapeSemicolonsInQuery)
	icebergRouter.Use(s3api.OneValuePerHeader)
	icebergRouter.Use(s3ApiServer.WithTrustConditions)

	// Create Iceberg server using the S3ApiServer as filer client
	icebergServer := iceberg.NewServer(s3ApiServer, s3ApiServer)
	icebergServer.SetCredentialValidator(s3ApiServer)
	if s3opt.vendsCredentials() {
		icebergServer.SetCredentialVendor(icebergCredentialVendor{s3ApiServer})
	}
	icebergServer.SetS3Endpoint(s3opt.deriveS3AdvertisedEndpoint())
	icebergServer.SetS3Region(s3opt.resolveRegion())
	icebergServer.SetCipher(s3opt.cipher != nil && *s3opt.cipher)
	icebergServer.RegisterRoutes(icebergRouter)

	listenAddress := fmt.Sprintf("%s:%d", *s3opt.bindIp, *s3opt.portIceberg)
	icebergListener, icebergLocalListener, err := util.NewIpAndLocalListeners(
		*s3opt.bindIp, *s3opt.portIceberg, idleTimeoutSeconds(s3opt.idleTimeout), listenOnLocalhost)
	if err != nil {
		// The catalog is auxiliary to the S3 gateway; a port conflict must not
		// take the whole server down.
		glog.Errorf("Iceberg REST Catalog listener on %s error: %v", listenAddress, err)
		return nil
	}
	s3opt.icebergBound.Store(true)

	glog.V(0).Infof("Start Iceberg REST Catalog Server at %s://%s", schemeOf(tlsConfig), listenAddress)

	httpS := newHttpServer(icebergRouter, tlsConfig)
	// Serve on localhost as well if we're bound to a different interface
	if icebergLocalListener != nil {
		go func() {
			if err := serveHttp(httpS, icebergLocalListener); err != nil && err != http.ErrServerClosed {
				glog.V(0).Infof("Iceberg localhost listener error: %v", err)
			}
		}()
	}
	go func() {
		if err := serveHttp(httpS, icebergListener); err != nil && err != http.ErrServerClosed {
			glog.Errorf("Iceberg REST Catalog Server Fail to serve: %v", err)
		}
	}()
	return httpS
}

// newLanceServer builds the Lance Namespace catalog. It shares the Iceberg
// catalog's credential role: one deployment vends table credentials one way,
// whichever catalog the client speaks to.
func (s3opt *S3Options) newLanceServer(s3ApiServer *s3api.S3ApiServer) *lance.Server {
	lanceServer := lance.NewServer(s3ApiServer, s3ApiServer)
	lanceServer.SetCredentialValidator(s3ApiServer)
	signingKey := s3ApiServer.FilerSigningKey
	if workerKey := s3opt.lanceWorkerKey; len(workerKey) > 0 {
		signingKey = func() security.SigningKey {
			if key := s3ApiServer.FilerSigningKey(); len(key) > 0 {
				return key
			}
			return workerKey
		}
	}
	lanceServer.SetSigningKey(signingKey)
	if s3opt.vendsCredentials() {
		lanceServer.SetCredentialVendor(lanceCredentialVendor{s3ApiServer})
	}
	lanceServer.SetS3Endpoint(s3opt.deriveLanceStorageEndpoint())
	lanceServer.SetS3Region(cmp.Or(s3opt.resolveRegion(), s3tables.DefaultRegion))
	return lanceServer
}

// lancePort is the port the Lance Namespace is served on, or 0 when it is not.
func (s3opt *S3Options) lancePort() uint32 {
	if !s3opt.lanceBound.Load() {
		return 0
	}
	return uint32(*s3opt.portLance)
}

// listenLance binds the Lance Namespace port before the gateway registers
// with the master, so a port that failed to bind is never advertised.
func (s3opt *S3Options) listenLance(listenOnLocalhost bool) (lanceListener, lanceLocalListener net.Listener) {
	if s3opt.portLance == nil || *s3opt.portLance <= 0 {
		return nil, nil
	}
	listenAddress := fmt.Sprintf("%s:%d", *s3opt.bindIp, *s3opt.portLance)
	lanceListener, lanceLocalListener, err := util.NewIpAndLocalListeners(
		*s3opt.bindIp, *s3opt.portLance, idleTimeoutSeconds(s3opt.idleTimeout), listenOnLocalhost)
	if err != nil {
		glog.Errorf("Lance Namespace listener on %s error: %v", listenAddress, err)
		return nil, nil
	}
	s3opt.lanceBound.Store(true)
	return lanceListener, lanceLocalListener
}

// startLanceServer serves the Lance Namespace catalog on its own port.
func (s3opt *S3Options) startLanceServer(s3ApiServer *s3api.S3ApiServer, lanceListener, lanceLocalListener net.Listener, tlsConfig *tls.Config) *http.Server {
	lanceRouter := mux.NewRouter().SkipClean(true)
	lanceRouter.Use(util_http.EscapeSemicolonsInQuery)
	lanceRouter.Use(s3api.OneValuePerHeader)
	lanceRouter.Use(s3ApiServer.WithTrustConditions)
	s3opt.lanceServer.RegisterRoutes(lanceRouter)

	listenAddress := fmt.Sprintf("%s:%d", *s3opt.bindIp, *s3opt.portLance)
	glog.V(0).Infof("Start Lance Namespace Server at %s://%s", schemeOf(tlsConfig), listenAddress)

	httpS := newHttpServer(lanceRouter, tlsConfig)
	if lanceLocalListener != nil {
		go func() {
			if err := serveHttp(httpS, lanceLocalListener); err != nil && err != http.ErrServerClosed {
				glog.V(0).Infof("Lance localhost listener error: %v", err)
			}
		}()
	}
	go func() {
		if err := serveHttp(httpS, lanceListener); err != nil && err != http.ErrServerClosed {
			glog.Errorf("Lance Namespace Server Fail to serve: %v", err)
		}
	}()
	return httpS
}

// vectorsRouter builds the S3 Vectors API router — weed-vector servers
// register to the master and the backend resolves them lazily, so a server
// that comes up after the gateway still gets picked up on first query.
func (s3opt *S3Options) vectorsRouter(s3ApiServer *s3api.S3ApiServer, grpcDialOption grpc.DialOption, masterAddresses []pb.ServerAddress, filerGroup string) *mux.Router {
	if len(masterAddresses) == 0 {
		glog.Warningf("S3 Vectors API disabled: no weed-vector registered on master")
		return nil
	}
	backend := s3vectors.NewVectorDiscovery(func() []pb.ServerAddress { return masterAddresses }, grpcDialOption, filerGroup)
	// In-process describe — the router resolves locations through the
	// catalog directly, never over HTTP. The
	// lookup itself runs under the trusted identity: the caller's vector
	// permission already authorized the query, and catalog grants must not
	// gate an internal resolution.
	describe := func(ctx context.Context, id []string) (string, map[string]string, error) {
		if s3opt.lanceServer == nil {
			return "", nil, fmt.Errorf("lance catalog is not running")
		}
		r := (&http.Request{Method: http.MethodPost, Header: make(http.Header)}).WithContext(ctx)
		return s3opt.lanceServer.DescribeTableInternal(r, id)
	}
	vectorsRouter := mux.NewRouter().SkipClean(true)
	vectorsRouter.Use(s3api.OneValuePerHeader)

	vectorsServer := s3vectors.NewServer(s3ApiServer, s3ApiServer, backend)
	vectorsServer.SetRegion(s3tables.DefaultRegion)
	vectorsServer.SetAccountID(s3tables.DefaultAccountID)
	vectorsServer.SetEncryptionChecker(s3api.GetSSES3KeyManager().IsConfigured)
	vectorsServer.SetDescribe(describe)
	vectorsServer.SetLimiter(s3ApiServer.Limit)
	vectorsServer.SetBucketLimiter(s3ApiServer.LimitBucketOnly)
	vectorsServer.SetRequestLimits(int64(*s3opt.concurrentFileUploadLimit), int64(*s3opt.concurrentUploadLimitMB)*1024*1024)
	vectorsServer.RegisterRoutes(vectorsRouter)
	return vectorsRouter
}

// s3Handler serves router, and vectors for Vectors API requests when set. mux
// matches Queries() before router middleware runs, so the escape wraps the
// router for routing and authorization to read one query.
func s3Handler(router, vectors *mux.Router) http.Handler {
	main := util_http.EscapeSemicolonsInQuery(router)
	if vectors == nil {
		return main
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isVectorsRequest(r) {
			vectors.ServeHTTP(w, r)
			return
		}
		main.ServeHTTP(w, r)
	})
}

// isVectorsRequest routes by the SigV4 credential scope — the s3vectors
// service name lives there, not in the path.
func isVectorsRequest(r *http.Request) bool {
	_, service := s3api.RequestSigningScope(r)
	return service == "s3vectors"
}

// deriveLanceStorageEndpoint picks the endpoint the Lance namespace puts in
// storage_options. It falls back to the advertised -ip where the Iceberg
// derivation gives up, because the two clients are not in the same position: a
// Spark or Trino Iceberg client brings its own s3.endpoint and advertising the
// wrong one hijacks it, whereas storage_options is the only place a Lance
// client learns where the store is. Without one, object_store quietly falls
// back to real AWS S3 and the failure reads like a credentials problem.
func (s3opt *S3Options) deriveLanceStorageEndpoint() string {
	if endpoint := s3opt.deriveS3AdvertisedEndpoint(); endpoint != "" {
		return endpoint
	}
	host := ""
	if s3opt.ip != nil {
		host = *s3opt.ip
	}
	switch host {
	case "", "0.0.0.0", "::", "[::]":
		return ""
	}
	return s3opt.endpointOn(host)
}

// s3Endpoint is the URL advertised to the master. Unlike the Lance endpoint it
// falls back to the detected address, as the gateway's own registration does.
func (s3opt *S3Options) s3Endpoint() string {
	if endpoint := s3opt.deriveLanceStorageEndpoint(); endpoint != "" {
		return endpoint
	}
	return s3opt.endpointOn(util.DetectedHostAddress())
}

// endpointOn is the S3 URL on host, using the TLS port when TLS is on.
func (s3opt *S3Options) endpointOn(host string) string {
	port, isTLS := s3opt.servedPort()
	scheme := "http"
	if isTLS {
		scheme = "https"
	}
	return fmt.Sprintf("%s://%s", scheme, util.JoinHostPort(host, port))
}

// servedPort is the port of the S3 API, the TLS one when TLS is on.
func (s3opt *S3Options) servedPort() (port int, isTLS bool) {
	if s3opt.port != nil {
		port = *s3opt.port
	}
	if s3opt.tlsPrivateKey != nil && *s3opt.tlsPrivateKey != "" {
		isTLS = true
		if s3opt.portHttps != nil && *s3opt.portHttps > 0 {
			port = *s3opt.portHttps
		}
	}
	return port, isTLS
}

// deriveS3AdvertisedEndpoint builds the S3 endpoint URL to advertise to
// Iceberg catalog clients as part of LoadTable FileIO config. To avoid
// hijacking correctly-configured clients (Spark/Trino/PyIceberg all bring
// their own s3.endpoint), advertising is strictly opt-in and returns ""
// whenever no reliable value is available:
//   - -s3.externalUrl / S3_EXTERNAL_URL wins and supports reverse-proxy
//     deployments.
//   - Otherwise the bind IP is used only when it is explicit and not a
//     wildcard (0.0.0.0 / ::), with the scheme picked from TLS config and
//     IPv6 literals bracketed via util.JoinHostPort.
//
// See issue #9103.
func (s3opt *S3Options) deriveS3AdvertisedEndpoint() string {
	if ext := strings.TrimRight(s3opt.resolveExternalUrl(), "/"); ext != "" {
		return ext
	}

	host := ""
	if s3opt.bindIp != nil {
		host = *s3opt.bindIp
	}
	switch host {
	case "", "0.0.0.0", "::", "[::]":
		return ""
	}
	return s3opt.endpointOn(host)
}

// icebergCredentialVendor adapts the S3 gateway's STS-backed vending to the
// catalog's interface, keeping the two packages independent of each other.
type icebergCredentialVendor struct {
	server *s3api.S3ApiServer
}

func (v icebergCredentialVendor) VendTableCredentials(ctx context.Context, principal, bucket, prefix string, readOnly bool, requestedSeconds int64) (*iceberg.VendedCredentials, error) {
	credentials, err := v.server.VendTableCredentials(ctx, principal, bucket, prefix, readOnly, requestedSeconds)
	if err != nil || credentials == nil {
		return nil, err
	}
	return &iceberg.VendedCredentials{
		AccessKeyID:     credentials.AccessKeyID,
		SecretAccessKey: credentials.SecretAccessKey,
		SessionToken:    credentials.SessionToken,
		Expiration:      credentials.Expiration,
	}, nil
}

// lanceCredentialVendor adapts the S3 gateway's STS-backed vending to the Lance
// namespace's interface, keeping the two packages independent of each other.
type lanceCredentialVendor struct {
	server *s3api.S3ApiServer
}

func (v lanceCredentialVendor) VendTableCredentials(ctx context.Context, principal, bucket, prefix string, readOnly bool) (*lance.VendedCredentials, error) {
	// Lance has no way to ask for a shorter session: the configured lifetime.
	credentials, err := v.server.VendTableCredentials(ctx, principal, bucket, prefix, readOnly, 0)
	if err != nil || credentials == nil {
		return nil, err
	}
	return &lance.VendedCredentials{
		AccessKeyID:     credentials.AccessKeyID,
		SecretAccessKey: credentials.SecretAccessKey,
		SessionToken:    credentials.SessionToken,
		Expiration:      credentials.Expiration,
	}, nil
}
