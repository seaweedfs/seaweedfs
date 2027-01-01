package command

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"strings"
	"syscall"
	"time"

	flag "github.com/seaweedfs/seaweedfs/weed/util/fla9"

	"github.com/gorilla/mux"
	"github.com/gorilla/sessions"
	"github.com/spf13/viper"

	"github.com/seaweedfs/seaweedfs/weed/admin"
	"github.com/seaweedfs/seaweedfs/weed/admin/dash"
	"github.com/seaweedfs/seaweedfs/weed/admin/handlers"
	_ "github.com/seaweedfs/seaweedfs/weed/credential/filer_etc" // Register filer_etc credential store
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	stats_collect "github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/grace"
)

var (
	a AdminOptions
)

type AdminOptions struct {
	port             *int
	grpcPort         *int
	legacyPort       *int
	ip               *string
	master           *string
	masters          *string // deprecated, for backward compatibility
	filerGroup       *string
	adminUser        *string
	adminPassword    *string
	readOnlyUser     *string
	readOnlyPassword *string
	// nil for callers other than runAdmin (e.g. `weed mini`)
	allowInsecureBind *bool
	dataDir           *string
	icebergPort       *int
	lancePort         *int
	urlPrefix         *string
	metricsHttpPort   *int
	metricsHttpIp     *string
	debug             *bool
	debugPort         *int
	cpuProfile        *string
	memProfile        *string
	uploadMaxSizeMB   *int
	// nil for callers other than runAdmin; the lock keeps its default then
	lockFairnessWindow *time.Duration

	// workerGrpcListener, when set, is a listener already bound to grpcPort by
	// the caller. `weed mini` reserves the port this way because the admin
	// binds it only after every other service is up.
	workerGrpcListener net.Listener

	// workerGrpcLegacyListener is the same reservation for the legacy
	// compat gRPC port. Its bind failure is tolerated: the legacy port lives
	// in the ephemeral range, so best-effort compat must not take startup down.
	workerGrpcLegacyListener net.Listener

	// workerGrpcLegacySkip disables just the legacy gRPC listener. `weed
	// mini` sets it when another mini service already owns the legacy gRPC
	// port, so the compat bind can neither steal the port nor warn about a
	// failure that is expected.
	workerGrpcLegacySkip bool

	// adminHttpLegacySkip is the same for the legacy HTTP port. Skipping
	// matters even when the bind would succeed: a service bound on a
	// different address family or wildcard can leave loopback free, and the
	// compat listener would then shadow it for loopback clients.
	adminHttpLegacySkip bool

	// workerGrpcBindIp, when non-empty, is the address the worker gRPC
	// listener binds to. It is separate from ip because the worker gRPC has
	// no password auth (its mTLS comes from grpc.admin, not https.admin), so
	// it must not follow ip's auto-upgrade to 0.0.0.0 based on adminPassword.
	// `weed mini` leaves it empty to fall back to ip.
	workerGrpcBindIp string

	// defaultS3PublicEndpoint, when set, is used for object URLs when
	// s3.public_endpoint is not configured. `weed mini` sets it to its own
	// S3 address.
	defaultS3PublicEndpoint string
}

func init() {
	cmdAdmin.Run = runAdmin // break init cycle
	a.port = cmdAdmin.Flag.Int("port", defaultAdminHTTPPort, "admin server port")
	a.grpcPort = cmdAdmin.Flag.Int("port.grpc", 0, "gRPC server port for worker connections (default: http port + 10000)")
	a.legacyPort = cmdAdmin.Flag.Int("port.legacy", defaultAdminHTTPLegacyPort, "also serve admin http and gRPC (port + 10000) on this port for backward compatibility (0 to disable)")
	a.ip = cmdAdmin.Flag.String("ip", "127.0.0.1", "ip address to listen on. Defaults to loopback when auth is disabled, or 0.0.0.0 when -adminPassword or [https.admin] mTLS is configured. Set explicitly to override.")
	a.master = cmdAdmin.Flag.String("master", "localhost:9333", "comma-separated master servers")
	a.masters = cmdAdmin.Flag.String("masters", "", "comma-separated master servers (deprecated, use -master instead)")
	a.filerGroup = cmdAdmin.Flag.String("filerGroup", "", "filerGroup for the filers, brokers, and S3 servers")
	a.dataDir = cmdAdmin.Flag.String("dataDir", ".", "directory to store admin configuration and data files (default current dir; required for maintenance task state to persist)")

	a.adminUser = cmdAdmin.Flag.String("adminUser", "admin", "admin interface username")
	a.adminPassword = cmdAdmin.Flag.String("adminPassword", "", "admin interface password (if empty, auth is disabled)")
	a.readOnlyUser = cmdAdmin.Flag.String("readOnlyUser", "", "read-only user username (optional, for view-only access)")
	a.readOnlyPassword = cmdAdmin.Flag.String("readOnlyPassword", "", "read-only user password (optional, for view-only access; requires adminPassword to be set)")
	a.allowInsecureBind = cmdAdmin.Flag.Bool("allowInsecureBind", false, "INSECURE: allow binding a non-loopback ip without adminPassword or mTLS, exposing the admin API unauthenticated on the network")
	a.icebergPort = cmdAdmin.Flag.Int("iceberg.port", 8181, "Iceberg REST Catalog port (0 to hide in UI)")
	a.lancePort = cmdAdmin.Flag.Int("lance.port", 9101, "Lance Namespace port (0 to hide in UI)")
	a.urlPrefix = cmdAdmin.Flag.String("urlPrefix", "", "URL path prefix when running behind a reverse proxy under a subdirectory (e.g. /seaweedfs)")
	a.metricsHttpPort = cmdAdmin.Flag.Int("metricsPort", 0, "Prometheus metrics listen port")
	a.metricsHttpIp = cmdAdmin.Flag.String("metricsIp", "", "metrics listen ip. If empty, listens on all interfaces.")
	a.debug = cmdAdmin.Flag.Bool("debug", false, "serves runtime profiling data via pprof on the port specified by -debug.port")
	a.debugPort = cmdAdmin.Flag.Int("debug.port", 6060, "http port for debugging")
	a.cpuProfile = cmdAdmin.Flag.String("cpuprofile", "", "cpu profile output file")
	a.memProfile = cmdAdmin.Flag.String("memprofile", "", "memory profile output file")
	a.uploadMaxSizeMB = cmdAdmin.Flag.Int("uploadMaxSizeMB", dash.DefaultUploadMaxSizeMB, "maximum total size in MB of one file browser upload (0 for no limit)")
	a.lockFairnessWindow = cmdAdmin.Flag.Duration("adminLock.fairnessWindow", dash.DefaultAdminLockFairnessWindow, "once scheduled jobs have held the cluster admin lock this long, new jobs wait until every holder releases it so shell clients get a turn; 0 lets jobs keep joining the hold, and shell clients then get the lock when the scheduler next drains")
}

var cmdAdmin = &Command{
	UsageLine: "admin -port=12535 -master=localhost:9333 [-filerGroup=group] [-port.grpc=22535] [-dataDir=/path/to/data]",
	Short:     "start SeaweedFS web admin interface",
	Long: `Start a web admin interface for SeaweedFS cluster management.

  The admin interface provides a modern web interface for:
  - Cluster topology visualization and monitoring
  - Volume management and operations
  - File browser and management
  - System metrics and performance monitoring
  - Configuration management
  - Maintenance operations

  The admin interface automatically discovers filers from the master servers.
  A gRPC server for worker connections runs on the configured gRPC port (default: HTTP port + 10000).

  Example Usage:
    weed admin -port=12535 -master="master1:9333,master2:9333"
    weed admin -port=12535 -master="localhost:9333" -filerGroup="tenant-a"
    weed admin -port=12535 -master="localhost:9333" -dataDir="/var/lib/seaweedfs-admin"
    weed admin -port=12535 -port.grpc=22535 -master="localhost:9333" -dataDir="~/seaweedfs-admin"
    weed admin -port=9900 -port.grpc=19900 -master="localhost:9333"
    weed admin -port=12535 -master="localhost:9333" -urlPrefix="/seaweedfs"

  Data Directory:
    - If dataDir is specified, admin configuration and maintenance data is persisted
    - The directory will be created if it doesn't exist
    - Configuration files are stored in JSON format for easy editing
    - Without dataDir, all configuration is kept in memory only

  Authentication:
    - If adminPassword is not set, the admin interface runs without authentication
    - If adminPassword is set, users must login with adminUser/adminPassword (full access)
    - Optional read-only access: set readOnlyUser and readOnlyPassword for view-only access
    - Read-only users can view cluster status and configurations but cannot make changes
    - IMPORTANT: When read-only credentials are configured, adminPassword MUST also be set
    - This ensures an admin account exists to manage and authorize read-only access
    - Sessions are secured with auto-generated session keys
    - A session ends when the password of its user changes or the user is removed
    - Credentials can also be set via security.toml [admin] section or environment variables:
      WEED_ADMIN_USER, WEED_ADMIN_PASSWORD, WEED_ADMIN_READONLY_USER, WEED_ADMIN_READONLY_PASSWORD
    - Precedence: CLI flag > env var / security.toml > default value

  Object Portal:
    - If adminPassword is set, S3 users can sign in on the same login page with their
      access key and secret key. They see only the object portal under /portal, where
      they list and download what the S3 gateway allows that key
    - The S3 gateway address is s3.public_endpoint in admin.toml, or else the address
      a running gateway reported to the master
    - For policies with aws:SourceIp, list the admin server in [s3.trusted_proxies] of the gateway

  Network Binding:
    - When authentication is disabled, the admin server binds to 127.0.0.1
      (loopback only) so the unauthenticated API is never exposed on the network.
    - When -adminPassword or [https.admin] mTLS is configured, the default
      upgrades to 0.0.0.0 (all interfaces) so authenticated deployments stay
      reachable from the network without an explicit -ip flag.
    - Set -ip explicitly to override either default.
    - Binding a non-loopback address with authentication disabled (no
      -adminPassword and no mTLS) is refused unless -allowInsecureBind is set
      (INSECURE; only for trusted isolated networks).

  Security Configuration:
    - The admin server reads TLS configuration from security.toml
    - Configure [https.admin] section in security.toml for HTTPS support
    - If https.admin.key is set, the server will start in TLS mode
    - If https.admin.ca is set, mutual TLS authentication is enabled
    - Set strong adminPassword for production deployments
    - Configure firewall rules to restrict admin interface access

  security.toml Example:
    [https.admin]
    cert = "/etc/ssl/admin.crt"
    key = "/etc/ssl/admin.key"
    ca = "/etc/ssl/ca.crt"     # optional, for mutual TLS

  Worker Communication:
    - Workers connect via gRPC on HTTP port + 10000
    - Workers use [grpc.admin] configuration from security.toml
    - TLS is automatically used if certificates are configured
    - Workers fall back to insecure connections if TLS is unavailable

  Plugin:
    - Always enabled on the worker gRPC port
    - Registers plugin.proto gRPC service on the same worker gRPC port
    - External workers connect with: weed worker -admin=<admin_host:admin_port>
    - Persists plugin metadata under dataDir/plugin when dataDir is configured

  URL Prefix (Subdirectory Deployment):
    - Use -urlPrefix to run the admin UI behind a reverse proxy under a subdirectory
    - Example: -urlPrefix="/seaweedfs" makes the UI available at /seaweedfs/admin
    - The reverse proxy should forward /seaweedfs/* requests to the admin server
    - All static assets, API endpoints, and navigation links will use the prefix
    - Session cookies are scoped to the prefix path

  Debugging and Profiling:
    - Use -debug to start a pprof HTTP server for live profiling (localhost only)
    - Set -debug.port to choose the pprof port (default 6060)
    - Profiles are accessible at http://127.0.0.1:<debug.port>/debug/pprof/
    - Use -cpuprofile and -memprofile to write profiles to files on shutdown
    - WARNING: -debug exposes runtime internals; use only in trusted environments
    - Examples:
      weed admin -debug -debug.port=6060 -master="localhost:9333"
      weed admin -cpuprofile=cpu.prof -memprofile=mem.prof -master="localhost:9333"

  Metrics:
    - Use -metricsPort to expose Prometheus metrics at http://<host>:<metricsPort>/metrics
    - Use -metricsIp to bind the metrics endpoint to a specific ip (default: all interfaces)
    - Metrics are disabled when -metricsPort is 0 (the default)
    - Example: weed admin -metricsPort=9327 -master="localhost:9333"

  Maintenance Configuration:
    - An optional admin.toml declares maintenance settings ([maintenance]
      to toggle the whole system, plus per-task [maintenance.vacuum],
      [maintenance.balance], [maintenance.erasure_coding])
    - Settings in admin.toml are applied at every startup, overriding values
      saved from the admin UI, so they can be managed declaratively
    - Requires -dataDir; values can also be set via WEED_* environment
      variables, e.g. WEED_MAINTENANCE_VACUUM_GARBAGE_THRESHOLD=0.3
    - Settings are applied to both the legacy task policy and the plugin
      config store, so they take effect for the admin UI and plugin workers
    - Generate example admin.toml: weed scaffold -config=admin

  Configuration File:
    - The security.toml and admin.toml files are read from ".", "$HOME/.seaweedfs/",
      "/usr/local/etc/seaweedfs/", or "/etc/seaweedfs/", in that order
    - Generate example security.toml: weed scaffold -config=security

`,
}

func runAdmin(cmd *Command, args []string) bool {
	if *a.debug {
		grace.StartDebugServer(*a.debugPort)
	}

	*a.cpuProfile = util.ResolvePath(*a.cpuProfile)
	*a.memProfile = util.ResolvePath(*a.memProfile)
	grace.SetupProfiling(*a.cpuProfile, *a.memProfile)

	// Load security configuration
	util.LoadSecurityConfiguration()

	// Optional admin.toml with maintenance task settings
	util.LoadConfiguration("admin", false)

	// Apply security.toml / env var fallbacks for credential flags.
	// CLI flags take precedence over security.toml / WEED_* env vars.
	applyViperFallback(cmd, a.adminUser, "adminUser", "admin.user")
	applyViperFallback(cmd, a.adminPassword, "adminPassword", "admin.password")
	applyViperFallback(cmd, a.readOnlyUser, "readOnlyUser", "admin.readonly.user")
	applyViperFallback(cmd, a.readOnlyPassword, "readOnlyPassword", "admin.readonly.password")

	// Backward compatibility: if -masters is provided, use it
	if *a.masters != "" {
		*a.master = *a.masters
	}

	// Validate required parameters
	if *a.master == "" {
		fmt.Println("Error: master parameter is required")
		fmt.Println("Usage: weed admin -master=master1:9333,master2:9333")
		return false
	}

	// Validate that master string can be parsed
	masterAddresses := pb.ServerAddresses(*a.master).ToAddresses()
	if len(masterAddresses) == 0 {
		fmt.Println("Error: no valid master addresses found")
		fmt.Println("Usage: weed admin -master=master1:9333,master2:9333")
		return false
	}

	// Security validation: prevent empty username when password is set
	if *a.adminPassword != "" && *a.adminUser == "" {
		fmt.Println("Error: -adminUser cannot be empty when -adminPassword is set")
		return false
	}
	if *a.readOnlyPassword != "" && *a.readOnlyUser == "" {
		fmt.Println("Error: -readOnlyUser is required when -readOnlyPassword is set")
		return false
	}
	// Security validation: prevent username conflicts between admin and read-only users
	if *a.adminUser != "" && *a.readOnlyUser != "" && *a.adminUser == *a.readOnlyUser {
		fmt.Println("Error: -adminUser and -readOnlyUser must be different when both are configured")
		return false
	}
	// Security validation: admin password is required for read-only user
	if *a.readOnlyPassword != "" && *a.adminPassword == "" {
		fmt.Println("Error: -adminPassword must be set when -readOnlyPassword is configured")
		return false
	}

	// Set default gRPC port if not specified
	if *a.grpcPort == 0 {
		*a.grpcPort = *a.port + 10000
	}
	if *a.grpcPort >= linuxEphemeralPortFloor {
		glog.Warningf("Admin gRPC port %d is at or above the Linux ephemeral floor %d; an outbound connection may claim it before Admin binds it. Pick a lower -port.", *a.grpcPort, linuxEphemeralPortFloor)
	}

	hasMTLS := viper.GetString("https.admin.key") != "" && viper.GetString("https.admin.ca") != ""

	// The worker gRPC control plane has no password auth (its mTLS comes from
	// grpc.admin, separate from https.admin), so its bind address must not
	// follow the HTTP auto-upgrade below. Capture the raw -ip value first;
	// the worker gRPC stays on loopback unless the operator sets -ip
	// explicitly, matching the pre-existing behavior.
	a.workerGrpcBindIp = *a.ip

	// -ip defaults to loopback so an unauthenticated admin API is never
	// exposed on the network by accident. An authenticated deployment
	// (adminPassword or mTLS) is safe to reach from the network, so upgrade
	// the default to 0.0.0.0 and keep existing deployments reachable after
	// upgrade without forcing a -ip=0.0.0.0 config change. An operator who
	// explicitly set -ip is left alone.
	if !isFlagExplicitlySet(cmd, "ip") && (*a.adminPassword != "" || hasMTLS) {
		*a.ip = "0.0.0.0"
	}

	// Security validation: refuse to bind a non-loopback address without
	// authentication or mTLS. This prevents accidental exposure of the
	// unauthenticated admin REST API on the network. Server-only TLS
	// (https.admin.key without ca) encrypts transport but does not authenticate
	// clients, so it is not sufficient — the operator must also set a password
	// or configure mTLS (both key and ca).
	// -allowInsecureBind opts out of this check for operators who knowingly
	// keep the pre-existing unauthenticated setup.
	insecureAllowed := a.allowInsecureBind != nil && *a.allowInsecureBind
	if !isLoopbackIp(*a.ip) && *a.adminPassword == "" && !hasMTLS {
		if !insecureAllowed {
			fmt.Printf("Error: the admin server is configured to bind to %s (non-loopback) with\n", *a.ip)
			fmt.Printf("       authentication disabled. This would expose the admin API unauthenticated\n")
			fmt.Printf("       on the network.\n")
			fmt.Printf("       To fix this, either:\n")
			fmt.Printf("         - set -adminPassword to enable authentication, or\n")
			fmt.Printf("         - configure [https.admin] key and ca in security.toml for mTLS, or\n")
			fmt.Printf("         - set -ip=127.0.0.1 to bind to loopback only, or\n")
			fmt.Printf("         - set -allowInsecureBind to start anyway (INSECURE).\n")
			return false
		}
		fmt.Printf("WARNING: -allowInsecureBind is set: the admin API is exposed on %s without\n", *a.ip)
		fmt.Printf("         authentication. Anyone who can reach this address has full control\n")
		fmt.Printf("         of the cluster. Set -adminPassword or configure mTLS instead.\n")
	}

	// Security warnings
	if *a.adminPassword == "" && isLoopbackIp(*a.ip) {
		fmt.Println("WARNING: Admin interface is running without authentication!")
		fmt.Println("         Set -adminPassword for production use")
	}
	fmt.Printf("Starting SeaweedFS Admin Interface on %s\n", util.JoinHostPort(*a.ip, *a.port))
	if isLoopbackIp(*a.ip) {
		fmt.Printf("  (loopback only; not reachable from other hosts. Set -ip=0.0.0.0 with -adminPassword or mTLS to expose.)\n")
	}
	fmt.Printf("Worker gRPC server will run on port %d\n", *a.grpcPort)
	fmt.Printf("Masters: %s\n", *a.master)
	fmt.Printf("Filers will be discovered automatically from masters\n")
	if *a.dataDir != "" {
		fmt.Printf("Data Directory: %s\n", *a.dataDir)
	} else {
		fmt.Printf("Data Directory: Not specified (configuration will be in-memory only)\n")
	}
	if *a.adminPassword != "" {
		fmt.Printf("Authentication: Enabled (admin user: %s)\n", *a.adminUser)
		if *a.readOnlyPassword != "" {
			fmt.Printf("Read-only access: Enabled (read-only user: %s)\n", *a.readOnlyUser)
		}
	} else {
		fmt.Printf("Authentication: Disabled\n")
	}
	fmt.Printf("Plugin: Enabled\n")

	// Start Prometheus metrics endpoint if a port is configured
	if *a.metricsHttpPort > 0 {
		fmt.Printf("Metrics: http://%s/metrics\n", stats_collect.JoinHostPort(*a.metricsHttpIp, *a.metricsHttpPort))
	}
	go stats_collect.StartMetricsServer(*a.metricsHttpIp, *a.metricsHttpPort)

	// Set up graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle interrupt signals
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		sig := <-sigChan
		fmt.Printf("\nReceived signal %v, shutting down gracefully...\n", sig)
		cancel()
	}()

	// Normalize URL prefix
	urlPrefix := strings.TrimRight(*a.urlPrefix, "/")
	if urlPrefix != "" && !strings.HasPrefix(urlPrefix, "/") {
		urlPrefix = "/" + urlPrefix
	}
	if urlPrefix != "" {
		fmt.Printf("URL Prefix: %s\n", urlPrefix)
	}

	// Start the admin server with all masters (UI enabled by default)
	err := startAdminServer(ctx, a, true, *a.icebergPort, *a.lancePort, urlPrefix)
	if err != nil {
		fmt.Printf("Admin server error: %v\n", err)
		return false
	}

	fmt.Println("Admin server stopped")
	return true
}

// startAdminServer starts the actual admin server
func startAdminServer(ctx context.Context, options AdminOptions, enableUI bool, icebergPort, lancePort int, urlPrefix string) error {
	// Create router
	r := mux.NewRouter()
	r.Use(loggingMiddleware)
	r.Use(recoveryMiddleware)

	// Inject URL prefix into request context for use by handlers and templates
	if urlPrefix != "" {
		r.Use(func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				ctx := dash.WithURLPrefix(r.Context(), urlPrefix)
				next.ServeHTTP(w, r.WithContext(ctx))
			})
		})
	}

	// Create data directory first if specified (needed for session key storage)
	var dataDir string
	if *options.dataDir != "" {
		dataDir = util.ResolvePath(*options.dataDir)
		if dataDir != *options.dataDir {
			fmt.Printf("Expanded dataDir: %s -> %s\n", *options.dataDir, dataDir)
		}
		if err := os.MkdirAll(dataDir, 0755); err != nil {
			return fmt.Errorf("failed to create data directory %s: %v", dataDir, err)
		}
		glog.Infof("Data directory created/verified: %s", dataDir)
	}

	// Write maintenance task settings from admin.toml into the persisted
	// task configs before the server loads them
	if err := dash.NewConfigPersistence(dataDir).ApplyMaintenanceConfigFromToml(util.GetViper()); err != nil {
		return fmt.Errorf("apply admin.toml: %w", err)
	}

	// Detect TLS configuration to set Secure cookie flag
	cookieSecure := viper.GetString("https.admin.key") != ""

	// Session store - load or generate session keys
	authKey, encKey, err := loadOrGenerateSessionKeys(dataDir)
	if err != nil {
		return fmt.Errorf("failed to get session key: %w", err)
	}
	store := sessions.NewCookieStore(authKey, encKey)

	// Configure session options to ensure cookies are properly saved
	cookiePath := "/"
	if urlPrefix != "" {
		cookiePath = urlPrefix + "/"
	}
	store.Options = &sessions.Options{
		Path:     cookiePath,
		MaxAge:   3600 * 24,    // 24 hours
		HttpOnly: true,         // Prevent JavaScript access
		Secure:   cookieSecure, // Set based on actual TLS configuration
		SameSite: http.SameSiteLaxMode,
	}
	// Options.MaxAge alone is only for the browser.
	store.MaxAge(store.Options.MaxAge)

	// Static files - pre-gzipped and embedded in the binary
	r.Handle("/static", http.RedirectHandler("/static/", http.StatusMovedPermanently))
	r.PathPrefix("/static/").Handler(http.StripPrefix("/static/", admin.StaticHandler()))

	// Create admin server (plugin is always enabled)
	s3PublicEndpoint := util.GetViper().GetString("s3.public_endpoint")
	if s3PublicEndpoint == "" {
		s3PublicEndpoint = options.defaultS3PublicEndpoint
	}
	adminServer := dash.NewAdminServer(*options.master, *options.filerGroup, nil, dataDir, icebergPort, lancePort, s3PublicEndpoint)
	if options.uploadMaxSizeMB != nil {
		adminServer.SetUploadMaxSize(int64(*options.uploadMaxSizeMB) << 20)
	}
	if options.lockFairnessWindow != nil {
		adminServer.SetAdminLockFairnessWindow(*options.lockFairnessWindow)
	}

	if err := adminServer.ApplyPluginConfigFromToml(util.GetViper()); err != nil {
		return fmt.Errorf("apply admin.toml to plugin config: %w", err)
	}

	// Start worker gRPC server for worker connections. The worker gRPC binds
	// to its own address (workerGrpcBindIp) which, unlike the HTTP ip, does
	// not auto-upgrade to 0.0.0.0 based on adminPassword, since the worker
	// gRPC has no password auth.
	workerGrpcIp := options.workerGrpcBindIp
	if workerGrpcIp == "" {
		workerGrpcIp = *options.ip
	}
	err = adminServer.StartWorkerGrpcServer(workerGrpcIp, *options.grpcPort, options.workerGrpcListener)
	if err != nil {
		return fmt.Errorf("failed to start worker gRPC server: %w", err)
	}
	warnInsecureWorkerGrpcBind(workerGrpcIp, *options.grpcPort, adminServer.WorkerGrpcMTLSEnabled())

	// Legacy compat listeners keep the previous default admin port reachable
	// for old workers, bookmarks and scripts while the deployment moves to the
	// new default. Best-effort only: the legacy gRPC port sits inside the
	// Linux ephemeral range, so it may already be taken and must never fail
	// startup.
	legacyPort := 0
	if options.legacyPort != nil && *options.legacyPort > 0 && *options.legacyPort != *options.port {
		legacyPort = *options.legacyPort
	}
	if legacyPort > 0 && !options.workerGrpcLegacySkip {
		legacyGrpcPort := legacyPort + GrpcPortOffset
		legacyGrpcListener := options.workerGrpcLegacyListener
		if legacyGrpcListener == nil {
			if l, listenErr := net.Listen("tcp", util.JoinHostPort(workerGrpcIp, legacyGrpcPort)); listenErr == nil {
				legacyGrpcListener = l
			} else {
				glog.Warningf("Legacy admin gRPC port %d unavailable, skipping compat listener: %v", legacyGrpcPort, listenErr)
			}
		}
		if legacyGrpcListener != nil {
			adminServer.ServeWorkerGrpcOn(legacyGrpcListener)
			glog.Infof("Worker gRPC compat listener on %s", legacyGrpcListener.Addr())
		}
	}

	// Set up cleanup for gRPC server
	defer func() {
		if stopErr := adminServer.StopWorkerGrpcServer(); stopErr != nil {
			log.Printf("Error stopping worker gRPC server: %v", stopErr)
		}
	}()

	// Create handlers and setup routes
	authRequired := *options.adminPassword != ""
	adminHandlers := handlers.NewAdminHandlers(adminServer, store)
	adminHandlers.SetupRoutes(r, authRequired, *options.adminUser, *options.adminPassword, *options.readOnlyUser, *options.readOnlyPassword, enableUI)

	// Server configuration
	addr := util.JoinHostPort(*options.ip, *options.port)
	var handler http.Handler = r
	if urlPrefix != "" {
		stripped := http.StripPrefix(urlPrefix, r)
		handler = http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			// Redirect /prefix (no trailing slash) to /prefix/
			if req.URL.Path == urlPrefix {
				target := urlPrefix + "/"
				if req.URL.RawQuery != "" {
					target += "?" + req.URL.RawQuery
				}
				http.Redirect(w, req, target, http.StatusFound)
				return
			}
			stripped.ServeHTTP(w, req)
		})
	}
	server := &http.Server{
		Addr:    addr,
		Handler: handler,
	}

	// Decide TLS configuration BEFORE launching the server goroutine, so a
	// bad cert or a missing key surfaces as a startup error instead of a
	// silently returned goroutine that leaves startAdminServer blocked on
	// ctx.Done() with no listener.
	var (
		clientCertFile,
		certFile,
		keyFile string
	)
	useTLS := false
	useMTLS := false

	if viper.GetString("https.admin.key") != "" {
		useTLS = true
		certFile = viper.GetString("https.admin.cert")
		keyFile = viper.GetString("https.admin.key")
	}

	if viper.GetString("https.admin.ca") != "" {
		useMTLS = true
		clientCertFile = viper.GetString("https.admin.ca")
	}

	if useMTLS {
		cfg, caProvider, caErr := security.NewReloadingClientTLSHTTP(clientCertFile)
		if caErr != nil {
			return fmt.Errorf("load admin HTTPS CA certificate: %w", caErr)
		}
		defer caProvider.Close()
		server.TLSConfig = cfg
	}

	if useTLS {
		getCert, certProvider, certErr := security.NewReloadingServerCertificate(certFile, keyFile)
		if certErr != nil {
			return fmt.Errorf("load admin HTTPS certificate: %w", certErr)
		}
		defer certProvider.Close()
		if server.TLSConfig == nil {
			server.TLSConfig = &tls.Config{}
		}
		server.TLSConfig.GetCertificate = getCert
	}

	// Serve the same handler on the legacy port so old clients keep working.
	// Best-effort like the gRPC compat listener above.
	var legacyServer *http.Server
	if legacyPort > 0 && !options.adminHttpLegacySkip {
		legacyAddr := util.JoinHostPort(*options.ip, legacyPort)
		if legacyListener, listenErr := net.Listen("tcp", legacyAddr); listenErr != nil {
			glog.Warningf("Legacy admin HTTP port %d unavailable, skipping compat listener: %v", legacyPort, listenErr)
		} else {
			legacyServer = &http.Server{
				Addr:      legacyAddr,
				Handler:   server.Handler,
				TLSConfig: server.TLSConfig,
			}
			// Close on every exit path so a failed primary startup cannot
			// leave the compat port held by a zombie admin. On the normal
			// path the graceful Shutdown below runs first; this Close then
			// no-ops. Close the raw listener too: Serve may not have
			// registered it with legacyServer yet when this runs.
			defer func() {
				_ = legacyListener.Close()
				_ = legacyServer.Close()
			}()
			go func() {
				glog.Infof("Admin compat listener on %s", legacyAddr)
				var serveErr error
				if useTLS {
					serveErr = legacyServer.ServeTLS(legacyListener, "", "")
				} else {
					serveErr = legacyServer.Serve(legacyListener)
				}
				if serveErr != nil && serveErr != http.ErrServerClosed && !errors.Is(serveErr, net.ErrClosed) {
					glog.Warningf("Admin compat listener on %s stopped: %v", legacyAddr, serveErr)
				}
			}()
		}
	}

	// Start server. Surface immediate failures (e.g. bind error) via
	// serveErrCh so the caller doesn't block on ctx.Done() while no server
	// is actually listening. http.ErrServerClosed after Shutdown is normal
	// and not forwarded.
	serveErrCh := make(chan error, 1)
	go func() {
		glog.Infof("Starting SeaweedFS Admin Server on %s", addr)
		var serveErr error
		if useTLS {
			glog.Infof("Starting SeaweedFS Admin Server with TLS on %s", addr)
			serveErr = server.ListenAndServeTLS("", "")
		} else {
			serveErr = server.ListenAndServe()
		}
		if serveErr != nil && serveErr != http.ErrServerClosed {
			serveErrCh <- fmt.Errorf("admin server: %w", serveErr)
		}
	}()

	// Wait for context cancellation or an early serve failure.
	select {
	case <-ctx.Done():
	case err := <-serveErrCh:
		return err
	}

	// Graceful shutdown
	glog.Infof("Shutting down admin server...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// A file-browser upload deletes its failed chunk attempts after answering;
	// wait for them however the HTTP shutdown ends.
	defer func() {
		if !operation.WaitForChunkCleanups(10 * time.Second) {
			glog.Warningf("admin shutdown: chunks of failed uploads are still being deleted after 10s")
		}
	}()

	if err := server.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("admin server forced to shutdown: %w", err)
	}
	if legacyServer != nil {
		_ = legacyServer.Shutdown(shutdownCtx)
	}

	adminServer.Shutdown()

	return nil
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(status int) {
	r.status = status
	r.ResponseWriter.WriteHeader(status)
}

func (r *statusRecorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.ResponseWriter.Write(b)
}

func (r *statusRecorder) Flush() {
	if f, ok := r.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (r *statusRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	if h, ok := r.ResponseWriter.(http.Hijacker); ok {
		return h.Hijack()
	}
	return nil, nil, http.ErrNotSupported
}

func (r *statusRecorder) Push(target string, opts *http.PushOptions) error {
	if p, ok := r.ResponseWriter.(http.Pusher); ok {
		return p.Push(target, opts)
	}
	return http.ErrNotSupported
}

func (r *statusRecorder) Unwrap() http.ResponseWriter {
	return r.ResponseWriter
}

func loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		recorder := &statusRecorder{ResponseWriter: w}

		next.ServeHTTP(recorder, r)

		status := recorder.status
		if status == 0 {
			status = http.StatusOK
		}
		// Only log errors; 2xx/3xx (including 304 Not Modified cache hits) are normal.
		if status < 400 {
			return
		}

		log.Printf("[HTTP] %v | %3d | %13v | %15s | %-7s %s",
			time.Now().Format("2006/01/02 - 15:04:05"),
			status,
			time.Since(start),
			r.RemoteAddr,
			r.Method,
			r.URL.Path,
		)
	})
}

func recoveryMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if err := recover(); err != nil {
				log.Printf("panic: %v\n%s", err, debug.Stack())
				http.Error(w, "Internal Server Error", http.StatusInternalServerError)
			}
		}()

		next.ServeHTTP(w, r)
	})
}

// loadOrGenerateSessionKeys loads or creates authentication/encryption keys for session cookies.
func loadOrGenerateSessionKeys(dataDir string) ([]byte, []byte, error) {
	const keyLen = 32

	if dataDir == "" {
		// No persistence, generate ephemeral keys
		log.Println("No dataDir specified, generating ephemeral session keys")
		authKey := make([]byte, keyLen)
		encKey := make([]byte, keyLen)
		if _, err := rand.Read(authKey); err != nil {
			return nil, nil, err
		}
		if _, err := rand.Read(encKey); err != nil {
			return nil, nil, err
		}
		return authKey, encKey, nil
	}

	sessionKeyPath := filepath.Join(dataDir, ".session_key")

	if data, err := os.ReadFile(sessionKeyPath); err == nil {
		switch len(data) {
		case keyLen:
			authKey := make([]byte, keyLen)
			copy(authKey, data)

			encKey := make([]byte, keyLen)
			if _, err := rand.Read(encKey); err != nil {
				return nil, nil, err
			}
			log.Printf("Warning: Upgrading session key at %s by adding an encryption key; existing cookies will be invalidated", sessionKeyPath)

			combined := append(authKey, encKey...)
			if err := os.WriteFile(sessionKeyPath, combined, 0600); err != nil {
				log.Printf("Warning: Failed to persist upgraded session key: %v", err)
			} else {
				log.Printf("Upgraded session key file to include encryption key: %s", sessionKeyPath)
			}
			return authKey, encKey, nil
		case 2 * keyLen:
			authKey := make([]byte, keyLen)
			encKey := make([]byte, keyLen)
			copy(authKey, data[:keyLen])
			copy(encKey, data[keyLen:])
			glog.Infof("Loaded persisted session key from %s", sessionKeyPath)
			return authKey, encKey, nil
		default:
			glog.Warningf("Invalid session key file (expected %d or %d bytes, got %d), generating new key", keyLen, 2*keyLen, len(data))
		}
	} else if !os.IsNotExist(err) {
		glog.Warningf("Failed to read session key from %s: %v. A new key will be generated.", sessionKeyPath, err)
	}

	key := make([]byte, 2*keyLen)
	if _, err := rand.Read(key); err != nil {
		return nil, nil, err
	}

	if err := os.WriteFile(sessionKeyPath, key, 0600); err != nil {
		glog.Warningf("Failed to persist session key: %v", err)
	} else {
		glog.Infof("Generated and persisted new session key to %s", sessionKeyPath)
	}

	return key[:keyLen], key[keyLen:], nil
}

// isFlagExplicitlySet reports whether the named flag was passed on the
// command line (as opposed to left at its default).
func isFlagExplicitlySet(cmd *Command, flagName string) bool {
	set := false
	cmd.Flag.Visit(func(f *flag.Flag) {
		if f.Name == flagName {
			set = true
		}
	})
	return set
}

// applyViperFallback sets a flag's value from viper (security.toml / env var)
// when the flag was not explicitly set on the command line.
func applyViperFallback(cmd *Command, flagPtr *string, flagName, viperKey string) {
	if isFlagExplicitlySet(cmd, flagName) {
		return
	}
	if v := util.GetViper().GetString(viperKey); v != "" {
		*flagPtr = v
	}
}

// isLoopbackIp reports whether the given bind address is loopback.
// An empty string or "0.0.0.0" / "::" is treated as non-loopback (all
// interfaces), since those expose the server to the network.
func isLoopbackIp(ip string) bool {
	if ip == "" {
		return false
	}
	parsed := net.ParseIP(strings.TrimSuffix(strings.TrimPrefix(ip, "["), "]"))
	if parsed == nil {
		// Unresolved hostname — treat as non-loopback to be safe.
		return false
	}
	return parsed.IsLoopback()
}

// warnInsecureWorkerGrpcBind warns when the worker gRPC control plane is
// reachable off loopback without grpc.admin mTLS, its only auth once exposed.
// mtlsEnabled reflects whether the worker gRPC actually loaded mTLS, so a
// misconfigured cert/key that fails to load still triggers the warning.
func warnInsecureWorkerGrpcBind(ip string, grpcPort int, mtlsEnabled bool) {
	if isLoopbackIp(ip) {
		return
	}
	if mtlsEnabled {
		return
	}
	glog.Warningf("Worker gRPC control plane is bound to %s (non-loopback) without grpc.admin mTLS.", ip)
	glog.Warningf("Anyone who can reach port %d can register a maintenance worker unauthenticated.", grpcPort)
	glog.Warningf("Enable [grpc.admin] cert/key and [grpc.ca] in security.toml, or bind to loopback.")
}
