package command

import (
	"context"
	"crypto/tls"
	"fmt"
	"net/http"
	"os"
	"os/user"
	"strconv"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util/version"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse"
	"github.com/seaweedfs/seaweedfs/weed/security"
	weed_server "github.com/seaweedfs/seaweedfs/weed/server"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

var (
	webDavStandaloneOptions WebDavOption
)

type WebDavOption struct {
	filer          *string
	ipBind         *string
	filerRootPath  *string
	port           *int
	collection     *string
	replication    *string
	disk           *string
	tlsPrivateKey  *string
	tlsCertificate *string
	cacheDir       *string
	cacheSizeMB    *int64
	maxMB          *int
	idleTimeout    *int
	// shutdownCtx, when non-nil, tells startWebDav to gracefully shut down the
	// HTTP server once the ctx is cancelled. Used by weed mini; nil for
	// standalone weed webdav.
	shutdownCtx context.Context
	// skipAutoSSE keeps WebDAV from activating SSE-S3 from a synthetic dev KEK
	// seeded by weed mini when the operator did not configure [s3.sse].
	skipAutoSSE bool
}

func init() {
	cmdWebDav.Run = runWebDav // break init cycle
	webDavStandaloneOptions.filer = cmdWebDav.Flag.String("filer", "localhost:8888", "filer server address")
	webDavStandaloneOptions.ipBind = cmdWebDav.Flag.String("ip.bind", "", "ip address to bind to. Default listen to all.")
	webDavStandaloneOptions.port = cmdWebDav.Flag.Int("port", 7333, "webdav server http listen port")
	webDavStandaloneOptions.collection = cmdWebDav.Flag.String("collection", "", "collection to create the files")
	webDavStandaloneOptions.replication = cmdWebDav.Flag.String("replication", "", "replication to create the files")
	webDavStandaloneOptions.disk = cmdWebDav.Flag.String("disk", "", "[hdd|ssd|<tag>] hard drive or solid state drive or any tag")
	webDavStandaloneOptions.tlsPrivateKey = cmdWebDav.Flag.String("key.file", "", "path to the TLS private key file")
	webDavStandaloneOptions.tlsCertificate = cmdWebDav.Flag.String("cert.file", "", "path to the TLS certificate file")
	webDavStandaloneOptions.cacheDir = cmdWebDav.Flag.String("cacheDir", os.TempDir(), "local cache directory for file chunks")
	webDavStandaloneOptions.cacheSizeMB = cmdWebDav.Flag.Int64("cacheCapacityMB", 0, "local cache capacity in MB")
	webDavStandaloneOptions.maxMB = cmdWebDav.Flag.Int("maxMB", 4, "split files larger than the limit")
	webDavStandaloneOptions.filerRootPath = cmdWebDav.Flag.String("filer.path", "/", "use this remote path from filer server")
	webDavStandaloneOptions.idleTimeout = cmdWebDav.Flag.Int("idleTimeout", 10, "connection idle seconds")
}

var cmdWebDav = &Command{
	UsageLine: "webdav -port=7333 -filer=<ip:port>",
	Short:     "start a webdav server that is backed by a filer",
	Long: `start a webdav server that is backed by a filer.

When [s3.sse] (s3.sse.kek or s3.sse.key) is set in security.toml (or
WEED_S3_SSE_KEK / WEED_S3_SSE_KEY), WebDAV decrypts SSE-S3 objects for GET
and HEAD. The legacy filer KEK file (/etc/s3/sse_kek) is not used; copy it
into security.toml first. SSE-KMS and SSE-C objects, and COPY of encrypted
objects, stay refused.
`,
}

func runWebDav(cmd *Command, args []string) bool {

	webDavStandaloneOptions.resolvePaths()
	util.LoadSecurityConfiguration()

	listenAddress := util.JoinHostPort(*webDavStandaloneOptions.ipBind, *webDavStandaloneOptions.port)
	glog.V(0).Infof("Starting Seaweed WebDav Server %s at %s", version.Version(), listenAddress)

	return webDavStandaloneOptions.startWebDav()

}

// resolvePaths expands "~" in every user-supplied path flag.
// Idempotent — safe to call from any entry point.
func (wo *WebDavOption) resolvePaths() {
	*wo.cacheDir = util.ResolvePath(*wo.cacheDir)
	*wo.tlsCertificate = util.ResolvePath(*wo.tlsCertificate)
	*wo.tlsPrivateKey = util.ResolvePath(*wo.tlsPrivateKey)
}

func (wo *WebDavOption) startWebDav() bool {

	util.SetOutboundLocalIP(*wo.ipBind)

	// SSE-S3 turns on automatically when s3.sse.kek or s3.sse.key is set in
	// security.toml (or WEED_S3_SSE_KEK / WEED_S3_SSE_KEY). WebDAV gets its own
	// key manager so it never reads /etc/s3/sse_kek or activates a key S3
	// rejected. On config error, log and leave SSE-S3 disabled (fail-closed)
	// rather than killing co-hosted services in weed filer/server/mini.
	var sseKM *s3_sse.SSES3KeyManager
	if !wo.skipAutoSSE {
		var err error
		sseKM, err = s3_sse.NewSSES3KeyManagerFromConfig(util.GetViper())
		if err != nil {
			glog.Errorf("WebDAV SSE-S3 disabled: %v", err)
		} else if sseKM != nil {
			glog.V(0).Infof("WebDAV SSE-S3 decryption enabled from configuration")
		}
	}

	basicAuth := webDavBasicAuth()
	if basicAuth == nil && !isLoopbackIp(*wo.ipBind) {
		glog.Warningf("WebDAV has no authentication: anyone who can reach %s can read, write and delete under %s. Set [webdav.basic_auth] in security.toml.", util.JoinHostPort(*wo.ipBind, *wo.port), *wo.filerRootPath)
	}

	// detect current user
	uid, gid := uint32(0), uint32(0)
	if u, err := user.Current(); err == nil {
		if parsedId, pe := strconv.ParseUint(u.Uid, 10, 32); pe == nil {
			uid = uint32(parsedId)
		}
		if parsedId, pe := strconv.ParseUint(u.Gid, 10, 32); pe == nil {
			gid = uint32(parsedId)
		}
	}

	// parse filer grpc address
	filerAddress := pb.ServerAddress(*wo.filer)

	grpcDialOption := security.LoadClientTLS(util.GetViper(), "grpc.client")

	var cipher bool
	var digest string
	var bucketsPath string
	// connect to filer
	for {
		err := pb.WithGrpcFilerClient(false, 0, filerAddress, grpcDialOption, security.FilerAdminToken, func(client filer_pb.SeaweedFilerClient) error {
			resp, err := client.GetFilerConfiguration(context.Background(), &filer_pb.GetFilerConfigurationRequest{})
			if err != nil {
				return fmt.Errorf("get filer %s configuration: %v", filerAddress, err)
			}
			cipher = resp.Cipher
			digest = resp.Digest
			bucketsPath = resp.DirBuckets
			return nil
		})
		if err != nil {
			glog.V(2).Infof("wait to connect to filer %s grpc address %s", *wo.filer, filerAddress.ToGrpcAddress())
			time.Sleep(time.Second)
		} else {
			glog.V(0).Infof("connected to filer %s grpc address %s", *wo.filer, filerAddress.ToGrpcAddress())
			break
		}
	}
	adoptFilerDigest(*wo.filer, digest)

	ws, webdavServer_err := weed_server.NewWebDavServer(&weed_server.WebDavOption{
		Filer:          filerAddress,
		FilerRootPath:  *wo.filerRootPath,
		BucketsPath:    bucketsPath,
		GrpcDialOption: grpcDialOption,
		Collection:     *wo.collection,
		Replication:    *wo.replication,
		DiskType:       *wo.disk,
		Uid:            uid,
		Gid:            gid,
		Cipher:         cipher,
		CacheDir:       *wo.cacheDir,
		CacheSizeMB:    *wo.cacheSizeMB,
		MaxMB:          *wo.maxMB,
		BasicAuth:      basicAuth,
		SSEKeyManager:  sseKM,
	})
	if webdavServer_err != nil {
		glog.Fatalf("WebDav Server startup error: %v", webdavServer_err)
	}

	httpS := newHttpServer(ws.Handler, nil)

	idleTimeout := idleTimeoutSeconds(wo.idleTimeout)

	listenAddress := util.JoinHostPort(*wo.ipBind, *wo.port)
	webDavListener, err := util.NewListener(listenAddress, idleTimeout)
	if err != nil {
		glog.Fatalf("WebDav Server listener on %s error: %v", listenAddress, err)
	}

	if wo.shutdownCtx != nil {
		go func() {
			<-wo.shutdownCtx.Done()
			httpS.Shutdown(context.Background())
		}()
	}

	if *wo.tlsPrivateKey != "" {
		glog.V(0).Infof("Start Seaweed WebDav Server %s at https %s", version.Version(), listenAddress)
		getCert, certProvider, err := security.NewReloadingServerCertificate(*wo.tlsCertificate, *wo.tlsPrivateKey)
		if err != nil {
			glog.Fatalf("WebDav Server failed to load TLS certificate: %v", err)
		}
		defer certProvider.Close()
		httpS.TLSConfig = &tls.Config{GetCertificate: getCert}
		if err = httpS.ServeTLS(webDavListener, "", ""); err != nil && err != http.ErrServerClosed {
			glog.Fatalf("WebDav Server Fail to serve: %v", err)
		}
	} else {
		glog.V(0).Infof("Start Seaweed WebDav Server %s at http %s", version.Version(), listenAddress)
		if err = httpS.Serve(webDavListener); err != nil && err != http.ErrServerClosed {
			glog.Fatalf("WebDav Server Fail to serve: %v", err)
		}
	}

	return true

}

// webDavBasicAuth reads [webdav.basic_auth] from security.toml and the WEED_
// environment; nil means WebDAV is open.
func webDavBasicAuth() *security.BasicAuth {
	v := util.GetViper()
	return security.NewBasicAuth(v.GetString("webdav.basic_auth.user"), v.GetString("webdav.basic_auth.password"))
}
