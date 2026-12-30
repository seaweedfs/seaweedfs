use std::sync::{Arc, RwLock};

use tracing::{error, info, warn};

use seaweed_volume::config::{self, VolumeServerConfig};
use seaweed_volume::metrics;
use seaweed_volume::pb::volume_server_pb::volume_server_server::VolumeServerServer;
use seaweed_volume::security::health_check_access::HealthCheckOnlyLayer;
use seaweed_volume::security::tls::{
    GrpcClientAuthPolicy, TlsPolicy, build_rustls_server_config,
    build_rustls_server_config_with_grpc_client_auth,
};
use seaweed_volume::security::{Guard, SigningKey};
#[cfg(unix)]
use seaweed_volume::server::debug::build_debug_router;
use seaweed_volume::server::grpc_client::{
    GRPC_INITIAL_WINDOW_SIZE, GRPC_KEEPALIVE_INTERVAL, GRPC_KEEPALIVE_TIMEOUT,
    GRPC_MAX_MESSAGE_SIZE, load_outgoing_grpc_tls,
};
use seaweed_volume::server::grpc_server::VolumeGrpcService;
#[cfg(unix)]
use seaweed_volume::server::profiling::CpuProfileSession;
use seaweed_volume::server::request_id::GrpcRequestIdLayer;
use seaweed_volume::server::upload_pace::UploadPace;
use seaweed_volume::server::volume_server::{
    RuntimeMetricsConfig, VolumeServerState, build_metrics_router,
};
use seaweed_volume::server::write_queue::{self, WriteQueue};
use seaweed_volume::storage::store::Store;
use seaweed_volume::storage::types::DiskType;

use tokio_rustls::TlsAcceptor;

#[cfg(unix)]
type CpuProfileParam = Option<CpuProfileSession>;
#[cfg(not(unix))]
type CpuProfileParam = Option<()>;

// The two settings that only make sense for the inbound server. The rest of
// this server's HTTP/2 tuning — keepalive, window sizes, message size — is
// imported from `server::grpc_client` above, which is also what the outgoing
// clients dial with, so the two directions cannot drift apart.
const GRPC_MAX_HEADER_LIST_SIZE: u32 = 8 * 1024 * 1024;
const GRPC_MAX_CONCURRENT_STREAMS: u32 = 1000;

fn main() {
    // Before anything allocates: stop glibc from training its mmap threshold
    // upward on our large EC buffers and turning them into heap it never
    // returns. See seaweed_volume::malloc_tuning for the measurements.
    let malloc_tuning = seaweed_volume::malloc_tuning::pin_mmap_threshold();
    // As the Go runtime does for the Go server: every connection holds a file
    // descriptor, and the soft limit a container starts with is far below what
    // a loaded volume server holds.
    let open_file_limit = seaweed_volume::open_file_limit::raise_to_hard_limit();

    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let config = config::parse_cli();
    install_crypto_provider_for_fips_mode(&config);
    check_jwt_keys_for_fips_mode(&config);
    seaweed_volume::server::server_stats::init_process_start();
    #[cfg(unix)]
    let cpu_profile = match CpuProfileSession::start(&config) {
        Ok(session) => session,
        Err(e) => {
            error!("{}", e);
            std::process::exit(1);
        }
    };
    #[cfg(not(unix))]
    let cpu_profile: Option<()> = None;
    info!(
        "SeaweedFS Volume Server (Rust) v{}",
        seaweed_volume::version::full_version()
    );
    match malloc_tuning {
        seaweed_volume::malloc_tuning::MallocTuning::Pinned(bytes) => {
            info!("pinned glibc M_MMAP_THRESHOLD to {} bytes", bytes)
        }
        seaweed_volume::malloc_tuning::MallocTuning::DeferredToEnv => info!(
            "an allocator mmap-threshold override ({}) is set; leaving glibc's mmap threshold to the environment",
            seaweed_volume::malloc_tuning::MMAP_THRESHOLD_ENV
        ),
        seaweed_volume::malloc_tuning::MallocTuning::Failed => {
            warn!("mallopt(M_MMAP_THRESHOLD) failed; large freed buffers may stay resident")
        }
        seaweed_volume::malloc_tuning::MallocTuning::NotApplicable => {}
    }
    match open_file_limit {
        seaweed_volume::open_file_limit::OpenFileLimit::Raised(from, to) => {
            info!("raised the open file limit from {} to {}", from, to)
        }
        seaweed_volume::open_file_limit::OpenFileLimit::Failed(e) => {
            warn!("could not raise the open file limit: {}", e)
        }
        seaweed_volume::open_file_limit::OpenFileLimit::AlreadyAtHardLimit(_)
        | seaweed_volume::open_file_limit::OpenFileLimit::NotApplicable => {}
    }

    // Register Prometheus metrics
    metrics::register_metrics();

    // Build the tokio runtime and run the async entry point
    let disks = config.folders.len() + usize::from(!config.idx_folder.is_empty());
    let queues = disks * (1 + usize::from(!config.has_slow_read));
    let threads = seaweed_volume::storage::disk_queue::blocking_threads(queues);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .max_blocking_threads(threads)
        .enable_all()
        .build()
        .expect("Failed to build tokio runtime");

    if let Err(e) = rt.block_on(run(config, cpu_profile)) {
        error!("Volume server failed: {}", e);
        std::process::exit(1);
    }
}

/// Resolves the FIPS mode from `fips.mode` or `WEED_FIPS_MODE`, logs it and
/// installs the matching rustls provider before anything builds TLS; exits
/// when the value is unknown.
fn install_crypto_provider_for_fips_mode(config: &config::VolumeServerConfig) {
    let installed = config
        .fips_setting
        .clone()
        .map_err(|e| e.to_string())
        .and_then(|setting| {
            seaweed_common::tls::install_process_provider(setting.mode)
                .map(|()| setting)
                .map_err(|e| e.to_string())
        });
    match installed {
        Ok(setting) if setting.mode.is_fips() => info!(
            "{}: TLS limited to the FIPS 140-3 versions, suites, groups and signature schemes Go allows; {}",
            setting,
            seaweed_common::fips::MODULE_NOTE
        ),
        Ok(setting) => info!("{}", setting),
        Err(e) => {
            error!("{}", e);
            std::process::exit(1);
        }
    }
}

/// Checks the JWT HMAC signing keys from security.toml and their WEED_
/// variables for a length of at least 14 characters, as FIPS 140 requires.
/// Under `fips.mode = strict`, if any of them is shorter, it logs an error
/// naming each such setting and its length and exits the server with status 1.
/// In any other mode the server starts, and each such key except a
/// `previous_key` gets a warning that strict mode would refuse it.
fn check_jwt_keys_for_fips_mode(config: &config::VolumeServerConfig) {
    use seaweed_common::jwt_keys;
    let mode = seaweed_common::fips::process_mode();
    let file = &config.security_file_name;
    for (setting, key) in &config.jwt_keys {
        if let Some(warning) = jwt_keys::short_key_warning(mode, file, setting, key) {
            warn!("{}", warning);
        }
    }
    let keys: Vec<(&str, &[u8])> = config
        .jwt_keys
        .iter()
        .map(|(setting, key)| (*setting, key.as_slice()))
        .collect();
    if let Some(short) = jwt_keys::short_keys(mode, &keys) {
        error!("{}", jwt_keys::startup_refusal(file, &short));
        std::process::exit(1);
    }
}

/// Mirrors Go's rejectHttpsDowngrade: a redirect must not downgrade a request
/// carrying data and auth headers from https to plaintext.
fn redirect_is_https_downgrade(previous: &[reqwest::Url], next: &reqwest::Url) -> bool {
    matches!(previous.first(), Some(url) if url.scheme() == "https") && next.scheme() != "https"
}

fn reject_https_downgrade(attempt: reqwest::redirect::Attempt) -> reqwest::redirect::Action {
    if attempt.previous().len() >= 10 {
        attempt.error("redirect limit reached")
    } else if redirect_is_https_downgrade(attempt.previous(), attempt.url()) {
        attempt.error("redirect downgraded https to plaintext")
    } else {
        attempt.follow()
    }
}

fn reject_blocked_peer(attempt: reqwest::redirect::Attempt) -> reqwest::redirect::Action {
    match seaweed_volume::remote_storage::check_peer_redirect(attempt.url()) {
        Ok(()) => reject_https_downgrade(attempt),
        Err(e) => attempt.error(e),
    }
}

/// A peer that never answers a SYN (silent partition) must not stall new
/// outgoing connections; requests set their own overall bounds as needed.
const OUTGOING_CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Base of every outgoing HTTP client: redirect policy and connect bound.
fn outgoing_client_builder(redirect_policy: reqwest::redirect::Policy) -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .redirect(redirect_policy)
        .connect_timeout(OUTGOING_CONNECT_TIMEOUT)
}

/// Base of the client for caller-supplied replica targets: it refuses to
/// connect to an address the replica deny list blocks, and uses no proxy, which
/// would resolve the target itself.
fn guarded_peer_client_builder() -> reqwest::ClientBuilder {
    outgoing_client_builder(reqwest::redirect::Policy::custom(reject_blocked_peer))
        .dns_resolver(Arc::new(
            seaweed_volume::remote_storage::GuardedPeerResolver,
        ))
        .no_proxy()
}

fn build_outgoing_http_client(
    config: &VolumeServerConfig,
    guarded: bool,
) -> Result<(reqwest::Client, String), Box<dyn std::error::Error>> {
    let scheme = if config.https_client_enabled {
        "https"
    } else {
        "http"
    };
    let mut builder = if guarded {
        guarded_peer_client_builder()
    } else {
        outgoing_client_builder(reqwest::redirect::Policy::custom(reject_https_downgrade))
    };
    if !config.https_client_enabled {
        return Ok((builder.build()?, scheme.to_string()));
    }

    let ca_pem = if config.https_client_ca_file.is_empty() {
        None
    } else {
        Some(std::fs::read(&config.https_client_ca_file).map_err(|e| {
            format!(
                "Failed to read HTTPS client CA file '{}': {}",
                config.https_client_ca_file, e
            )
        })?)
    };

    let identity = match (
        config.https_client_cert_file.is_empty(),
        config.https_client_key_file.is_empty(),
    ) {
        (true, true) => None,
        (false, false) => {
            let cert_pem = std::fs::read(&config.https_client_cert_file).map_err(|e| {
                format!(
                    "Failed to read HTTPS client cert file '{}': {}",
                    config.https_client_cert_file, e
                )
            })?;
            let key_pem = std::fs::read(&config.https_client_key_file).map_err(|e| {
                format!(
                    "Failed to read HTTPS client key file '{}': {}",
                    config.https_client_key_file, e
                )
            })?;
            Some((cert_pem, key_pem))
        }
        _ => {
            return Err(format!(
                "HTTPS client requires both cert and key, got cert='{}' key='{}'",
                config.https_client_cert_file, config.https_client_key_file
            )
            .into());
        }
    };

    if seaweed_common::fips::process_mode().is_fips() {
        let tls = fips_outgoing_tls_config(
            ca_pem.as_deref(),
            identity.as_ref().map(|(cert, key)| (cert.as_slice(), key.as_slice())),
            Arc::new(seaweed_common::tls::crypto_provider()),
        )
        .map_err(|e| {
            format!(
                "Failed to build the HTTPS client TLS configuration (ca '{}', cert '{}', key '{}'): {}",
                config.https_client_ca_file,
                config.https_client_cert_file,
                config.https_client_key_file,
                e
            )
        })?;
        builder = builder.use_preconfigured_tls(tls);
    } else {
        if let Some(ca_pem) = &ca_pem {
            let cert = reqwest::Certificate::from_pem(ca_pem).map_err(|e| {
                format!(
                    "Failed to parse HTTPS client CA PEM '{}': {}",
                    config.https_client_ca_file, e
                )
            })?;
            builder = builder.add_root_certificate(cert);
        }
        if let Some((cert_pem, key_pem)) = identity {
            let mut identity_pem = cert_pem;
            if !identity_pem.ends_with(b"\n") {
                identity_pem.push(b'\n');
            }
            identity_pem.extend_from_slice(&key_pem);
            let identity = reqwest::Identity::from_pem(&identity_pem).map_err(|e| {
                format!(
                    "Failed to parse HTTPS client identity '{}'+ '{}': {}",
                    config.https_client_cert_file, config.https_client_key_file, e
                )
            })?;
            builder = builder.identity(identity);
        }
    }

    Ok((builder.build()?, scheme.to_string()))
}

/// The outgoing HTTPS client configuration in FIPS mode: the roots, CA and
/// identity reqwest would use, with the Extended Master Secret required on
/// TLS 1.2 as Go requires it. reqwest leaves `require_ems` at rustls's
/// default, which is off for a provider that is not FIPS-validated.
fn fips_outgoing_tls_config(
    ca_pem: Option<&[u8]>,
    identity: Option<(&[u8], &[u8])>,
    provider: Arc<rustls::crypto::CryptoProvider>,
) -> Result<rustls::ClientConfig, Box<dyn std::error::Error>> {
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};

    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    if let Some(ca) = ca_pem {
        for cert in CertificateDer::pem_slice_iter(ca) {
            roots.add(cert?)?;
        }
    }
    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots);
    let mut tls = match identity {
        Some((cert, key)) => {
            let chain = CertificateDer::pem_slice_iter(cert).collect::<Result<Vec<_>, _>>()?;
            builder.with_client_auth_cert(chain, PrivateKeyDer::from_pem_slice(key)?)?
        }
        None => builder.with_no_client_auth(),
    };
    tls.alpn_protocols = vec![b"http/1.1".to_vec()];
    tls.require_ems = true;
    Ok(tls)
}

fn tls_policy_is_configured(policy: &TlsPolicy) -> bool {
    !policy.min_version.is_empty()
        || !policy.max_version.is_empty()
        || !policy.cipher_suites.is_empty()
}

fn effective_http_tls_policy(ca_path: &str, configured_policy: &TlsPolicy) -> TlsPolicy {
    if ca_path.is_empty() {
        TlsPolicy::default()
    } else {
        configured_policy.clone()
    }
}

fn build_grpc_server_tls_acceptor(
    cert_path: &str,
    key_path: &str,
    ca_path: &str,
    tls_policy: &TlsPolicy,
    allowed_wildcard_domain: &str,
    allowed_common_names: &[String],
    health_check_common_names: &[String],
) -> Result<Option<TlsAcceptor>, Box<dyn std::error::Error>> {
    if cert_path.is_empty() && key_path.is_empty() {
        return Ok(None);
    }
    if cert_path.is_empty() || key_path.is_empty() {
        return Err("grpc.volume.cert and grpc.volume.key must both be set".into());
    }
    if ca_path.is_empty() {
        return Err("grpc.volume cert and key are set but grpc.ca is not".into());
    }
    let client_auth_policy = GrpcClientAuthPolicy {
        allowed_common_names: allowed_common_names.to_vec(),
        allowed_wildcard_domain: allowed_wildcard_domain.to_string(),
        health_check_common_names: health_check_common_names.to_vec(),
    };
    let mut server_config = build_rustls_server_config_with_grpc_client_auth(
        cert_path,
        key_path,
        ca_path,
        tls_policy,
        &client_auth_policy,
    )?;
    server_config.alpn_protocols = vec![b"h2".to_vec()];
    Ok(Some(TlsAcceptor::from(Arc::new(server_config))))
}

fn build_http_server_tls_acceptor(
    config: &VolumeServerConfig,
) -> Result<Option<TlsAcceptor>, Box<dyn std::error::Error>> {
    if config.https_cert_file.is_empty() || config.https_key_file.is_empty() {
        return Ok(None);
    }

    let effective_policy = effective_http_tls_policy(&config.https_ca_file, &config.tls_policy);
    let tls_config = match build_rustls_server_config(
        &config.https_cert_file,
        &config.https_key_file,
        &config.https_ca_file,
        &effective_policy,
    ) {
        Ok(tls_config) => tls_config,
        Err(e)
            if !config.https_ca_file.is_empty()
                && tls_policy_is_configured(&config.tls_policy)
                && !seaweed_common::fips::process_mode().is_fips() =>
        {
            warn!(
                "Failed to apply HTTP TLS policy '{}', falling back to default rustls policy",
                e
            );
            build_rustls_server_config(
                &config.https_cert_file,
                &config.https_key_file,
                &config.https_ca_file,
                &TlsPolicy::default(),
            )?
        }
        Err(e) => return Err(e.into()),
    };

    Ok(Some(TlsAcceptor::from(Arc::new(tls_config))))
}

fn build_grpc_server_builder() -> tonic::transport::Server {
    tonic::transport::Server::builder()
        .http2_keepalive_interval(Some(GRPC_KEEPALIVE_INTERVAL))
        .http2_keepalive_timeout(Some(GRPC_KEEPALIVE_TIMEOUT))
        .max_concurrent_streams(Some(GRPC_MAX_CONCURRENT_STREAMS))
        .initial_stream_window_size(Some(GRPC_INITIAL_WINDOW_SIZE))
        .initial_connection_window_size(Some(GRPC_INITIAL_WINDOW_SIZE))
        .http2_max_header_list_size(Some(GRPC_MAX_HEADER_LIST_SIZE))
}

fn build_volume_grpc_service(
    grpc_service: VolumeGrpcService,
) -> VolumeServerServer<VolumeGrpcService> {
    VolumeServerServer::new(grpc_service)
        .max_decoding_message_size(GRPC_MAX_MESSAGE_SIZE)
        .max_encoding_message_size(GRPC_MAX_MESSAGE_SIZE)
}

const GRPC_HEALTH_SERVICES: [&str; 3] = [
    "",
    <VolumeServerServer<VolumeGrpcService> as tonic::server::NamedService>::NAME,
    <tonic_health::pb::health_server::HealthServer<tonic_health::server::HealthService> as tonic::server::NamedService>::NAME,
];

async fn build_grpc_health_service() -> (
    tonic_health::server::HealthReporter,
    tonic_health::pb::health_server::HealthServer<impl tonic_health::pb::health_server::Health>,
) {
    let (reporter, service) = tonic_health::server::health_reporter();
    for name in GRPC_HEALTH_SERVICES {
        reporter
            .set_service_status(name, tonic_health::ServingStatus::Serving)
            .await;
    }
    (reporter, service)
}

/// Ends open Watch streams, which graceful shutdown would otherwise wait on.
async fn end_grpc_health_watches(mut reporter: tonic_health::server::HealthReporter) {
    for name in GRPC_HEALTH_SERVICES {
        reporter.clear_service_status(name).await;
    }
}

fn apply_idle_timeout<S>(
    stream: S,
    idle_timeout: std::time::Duration,
) -> std::pin::Pin<Box<tokio_io_timeout::TimeoutStream<S>>>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite,
{
    let mut stream = tokio_io_timeout::TimeoutStream::new(stream);
    if !idle_timeout.is_zero() {
        stream.set_read_timeout(Some(idle_timeout));
        stream.set_write_timeout(Some(idle_timeout));
    }
    Box::pin(stream)
}

async fn run(
    config: VolumeServerConfig,
    #[allow(unused_variables)] cpu_profile: CpuProfileParam,
) -> Result<(), Box<dyn std::error::Error>> {
    seaweed_volume::storage::dat_read_mode::set_dat_read_mode(config.dat_read_mode);
    // Initialize the store
    let mut store = Store::new(config.index_type);
    store.id = config.id.clone();
    store.ip = config.ip.clone();
    store.port = config.port;
    store.grpc_port = config.grpc_port;
    store.public_url = config.public_url.clone();
    store.data_center = config.data_center.clone();
    store.rack = config.rack.clone();

    // Shared between the gRPC claims and the disk locations' load scans so
    // a reload cannot sweep files an in-flight VolumeCopy still writes.
    let volume_copies_in_flight =
        std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashSet::new()));
    store.set_volume_load_guard(volume_copies_in_flight.clone());

    // Build shared state
    let mut guard = Guard::new(
        &config.white_list,
        SigningKey(config.jwt_signing_key.clone()),
        config.jwt_signing_expires_seconds,
        SigningKey(config.jwt_read_signing_key.clone()),
        config.jwt_read_signing_expires_seconds,
    );
    let master_url = config.masters.first().cloned().unwrap_or_default();
    // Defensive-copy the configured seed masters before freezing the lookup
    // set, so any later mutation of config.masters cannot desync them.
    let master_urls: Vec<String> = config.masters.clone();
    let seed_master_set = VolumeServerState::build_seed_master_set(&master_urls);
    let self_url = format!("{}:{}", config.ip, config.port);
    let (http_client, outgoing_http_scheme) = build_outgoing_http_client(&config, false)?;
    let (guarded_peer_http_client, _) = build_outgoing_http_client(&config, true)?;
    let outgoing_grpc_tls = load_outgoing_grpc_tls(&config)?;

    let security_file = config.security_file.clone();
    let cli_white_list = config.white_list.clone();
    guard.previous_signing_key = SigningKey(config.jwt_previous_signing_key.clone());
    guard.previous_read_signing_key = SigningKey(config.jwt_previous_read_signing_key.clone());

    let state = Arc::new(VolumeServerState {
        store: RwLock::new(store),
        guard: RwLock::new(guard),
        is_stopping: RwLock::new(false),
        maintenance: std::sync::atomic::AtomicBool::new(false),
        state_version: std::sync::atomic::AtomicU32::new(0),
        concurrent_upload_limit: config.concurrent_upload_limit,
        concurrent_download_limit: config.concurrent_download_limit,
        inflight_upload_data_timeout: config.inflight_upload_data_timeout,
        inflight_download_data_timeout: config.inflight_download_data_timeout,
        inflight_upload_bytes: std::sync::atomic::AtomicI64::new(0),
        inflight_download_bytes: std::sync::atomic::AtomicI64::new(0),
        upload_notify: tokio::sync::Notify::new(),
        upload_intakes: Default::default(),
        upload_pace: UploadPace::new(config.concurrent_upload_limit > 0),
        download_notify: tokio::sync::Notify::new(),
        data_center: config.data_center.clone(),
        rack: config.rack.clone(),
        file_size_limit_bytes: config.file_size_limit_bytes,
        maintenance_byte_per_second: config.maintenance_byte_per_second,
        vacuum_commit_slots: if config.max_parallel_vacuum_commits > 0 {
            Some(tokio::sync::Semaphore::new(
                config.max_parallel_vacuum_commits,
            ))
        } else {
            None
        },
        vacuum_commits_waiting: std::sync::atomic::AtomicU32::new(0),
        // Go sets isHeartbeating: true unconditionally at startup
        is_heartbeating: std::sync::atomic::AtomicBool::new(true),
        has_master: !config.masters.is_empty(),
        pre_stop_seconds: config.pre_stop_seconds,
        volume_state_notify: tokio::sync::Notify::new(),
        write_queue: std::sync::OnceLock::new(),
        read_mode: config.read_mode,
        allow_untrusted_remote_endpoints: config.allow_untrusted_remote_endpoints,
        master_url,
        master_urls,
        seed_master_set,
        current_master_url: tokio::sync::RwLock::new(String::new()),
        self_url,
        http_client,
        guarded_peer_http_client,
        outgoing_http_scheme,
        outgoing_grpc_tls,
        metrics_runtime: std::sync::RwLock::new(RuntimeMetricsConfig::default()),
        metrics_notify: tokio::sync::Notify::new(),
        fix_jpg_orientation: config.fix_jpg_orientation,
        has_slow_read: config.has_slow_read,
        read_buffer_size_bytes: (config.read_buffer_size_mb.max(1) as usize) * 1024 * 1024,
        security_file,
        cli_white_list,
        state_file_path: if config.folders.is_empty() {
            String::new()
        } else {
            std::path::Path::new(&config.folders[0])
                .join("state.pb")
                .to_string_lossy()
                .into_owned()
        },
        ec_lifecycle_locks: std::sync::Mutex::new(std::collections::HashMap::new()),
        ec_decodes_in_flight: std::sync::Mutex::new(std::collections::HashSet::new()),
        tier_moves_in_flight: std::sync::Mutex::new(std::collections::HashSet::new()),
        volume_copies_in_flight,
        ec_decode_tail: std::sync::Mutex::new(std::collections::HashSet::new()),
        ec_decode_tail_notify: tokio::sync::Notify::new(),
        memory_pressure: Default::default(),
    });

    match seaweed_volume::memory_pressure::start(
        config.memory_refuse_percent,
        state.memory_pressure.clone(),
    ) {
        Ok(false) => {}
        Ok(true) => info!(
            "memory pressure: refusing new data requests at {}% of the container memory limit",
            config.memory_refuse_percent
        ),
        Err(e) => warn!(
            "memory pressure: -memoryRefusePercent={} ignored: {}",
            config.memory_refuse_percent, e
        ),
    }

    // Load persisted state from disk if it exists (matches Go's State.Load on startup)
    if let Some(saved) =
        seaweed_volume::server::grpc_server::load_state_file(&state.state_file_path)
    {
        state
            .maintenance
            .store(saved.maintenance, std::sync::atomic::Ordering::Relaxed);
        state
            .state_version
            .store(saved.version, std::sync::atomic::Ordering::Relaxed);
    }

    if !config.masters.is_empty() {
        let hb_config = seaweed_volume::server::heartbeat::HeartbeatConfig {
            ip: config.ip.clone(),
            port: config.port,
            grpc_port: config.grpc_port,
            public_url: config.public_url.clone(),
            data_center: config.data_center.clone(),
            rack: config.rack.clone(),
            master_addresses: config.masters.clone(),
            pulse_seconds: 5,
        };
        seaweed_volume::server::heartbeat::prime_master_configuration(&hb_config, &state).await;
    }

    {
        let mut store = state.store.write().unwrap();
        store.store_dirs = config.folders.clone();
        for (i, dir) in config.folders.iter().enumerate() {
            let idx_dir = if config.idx_folder.is_empty() {
                dir.as_str()
            } else {
                config.idx_folder.as_str()
            };
            let max_volumes = config.folder_max_limits[i];
            let disk_type = DiskType::from_string(&config.disk_types[i]);
            let tags = config.folder_tags.get(i).cloned().unwrap_or_default();

            info!(
                "Adding storage location: {} (max_volumes={}, disk_type={:?})",
                dir, max_volumes, disk_type
            );
            let min_free_space = config.min_free_spaces[i].clone();
            store
                .add_location(dir, idx_dir, max_volumes, disk_type, min_free_space, tags)
                .map_err(|e| format!("Failed to add storage location {}: {}", dir, e))?;
        }
    }

    // The write queue is always on: durable (fsync) uploads go through it so
    // a batch shares one .dat/.idx sync, the way Go's per-volume async writer
    // group-commits. Non-fsync writes stay on the synchronous path.
    let min_bytes = usize::try_from(config.fsync_min_batch_bytes)
        .map_err(|_| "fsyncMinBatchBytes exceeds this platform's maximum usize value")?;
    let wq = WriteQueue::new(
        state.clone(),
        128,
        write_queue::SyncBatchOption {
            min_bytes,
            min_requests: config.fsync_min_batch_requests,
            wait: config.fsync_batch_wait,
        },
    );
    let _ = state.write_queue.set(wq);

    // Set initial metric gauges for concurrent limits and max volumes
    metrics::CONCURRENT_UPLOAD_LIMIT.set(state.concurrent_upload_limit);
    metrics::CONCURRENT_DOWNLOAD_LIMIT.set(state.concurrent_download_limit);
    {
        let store = state.store.read().unwrap();
        let mut max_vols: i64 = 0;
        for loc in &store.locations {
            max_vols += loc
                .max_volume_count
                .load(std::sync::atomic::Ordering::Relaxed) as i64;
        }
        metrics::MAX_VOLUMES.set(max_vols);
    }

    // Run initial disk space check
    {
        let store = state.store.read().unwrap();
        for loc in &store.locations {
            loc.check_disk_space();
        }
    }

    // Spawn background disk space monitor (checks every 60 seconds)
    {
        let monitor_state = state.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(60));
            interval.tick().await; // skip the first immediate tick
            loop {
                interval.tick().await;
                let store = monitor_state.store.read().unwrap();
                for loc in &store.locations {
                    loc.check_disk_space();
                }
            }
        });
    }

    // Build HTTP routers
    #[allow(unused_mut)]
    let mut admin_router = seaweed_volume::server::volume_server::build_admin_router_with_ui(
        state.clone(),
        config.ui_enabled,
    );
    #[cfg(unix)]
    if config.pprof {
        admin_router = admin_router.merge(build_debug_router());
    }
    let admin_addr = format!("{}:{}", config.bind_ip, config.port);

    let public_port = config.public_port;
    let needs_public = public_port != config.port;
    let http_idle_timeout = std::time::Duration::from_secs(config.idle_timeout as u64);

    let grpc_addr = format!("{}:{}", config.bind_ip, config.grpc_port);
    let grpc_tls_acceptor = build_grpc_server_tls_acceptor(
        &config.grpc_cert_file,
        &config.grpc_key_file,
        &config.grpc_ca_file,
        &config.tls_policy,
        &config.grpc_allowed_wildcard_domain,
        &config.grpc_volume_allowed_common_names,
        &config.grpc_health_check_common_names,
    )?;

    info!("Starting HTTP server on {}", admin_addr);
    info!("Starting gRPC server on {}", grpc_addr);
    if needs_public {
        info!(
            "Starting public HTTP server on {}:{}",
            config.bind_ip, public_port
        );
    }

    // Set up graceful shutdown via SIGINT/SIGTERM using broadcast channel
    let (shutdown_tx, _) = tokio::sync::broadcast::channel::<()>(1);

    let state_shutdown = state.clone();
    let shutdown_tx_clone = shutdown_tx.clone();
    tokio::spawn(async move {
        let ctrl_c = tokio::signal::ctrl_c();
        #[cfg(unix)]
        {
            let mut sigterm =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("Failed to install SIGTERM handler");
            tokio::select! {
                _ = ctrl_c => { info!("Received SIGINT, shutting down..."); }
                _ = sigterm.recv() => { info!("Received SIGTERM, shutting down..."); }
            }
        }
        #[cfg(not(unix))]
        {
            ctrl_c.await.ok();
            info!("Received shutdown signal...");
        }
        *state_shutdown.is_stopping.write().unwrap() = true;
        // Wake heartbeat loop immediately so it sends deregister heartbeat
        // before the pre_stop delay (matches Go: StopHeartbeat() closes stopChan
        // before sleeping preStopSeconds)
        state_shutdown.volume_state_notify.notify_one();

        // Graceful drain: wait pre_stop_seconds before shutting down servers
        let pre_stop = state_shutdown.pre_stop_seconds;
        if pre_stop > 0 {
            info!("Pre-stop: waiting {} seconds before shutdown...", pre_stop);
            tokio::time::sleep(std::time::Duration::from_secs(pre_stop as u64)).await;
        }

        let _ = shutdown_tx_clone.send(());
    });

    // Set up SIGHUP handler for config reload (mirrors Go's grace.OnReload)
    #[cfg(unix)]
    {
        let state_reload = state.clone();
        tokio::spawn(async move {
            let mut sighup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
                .expect("Failed to install SIGHUP handler");
            loop {
                sighup.recv().await;
                info!("Received SIGHUP, reloading...");

                // 0. Re-read TLS server certificates (Go's certreload.ReloadAll)
                seaweed_volume::security::tls::reload_all();

                // 1. Load new volumes from disk (Go's LoadNewVolumes)
                {
                    info!("Loading new volume ids...");
                    let mut store = state_reload.store.write().unwrap();
                    store.load_new_volumes();
                }

                // 2. Reload security config (Go's Reload)
                'security: {
                    info!("Reloading security config...");
                    let sec = config::parse_security_config(&state_reload.security_file);
                    if !sec.file_read {
                        warn!("SIGHUP: security config cannot be read, keeping the keys in effect");
                        break 'security;
                    }
                    let mut whitelist = state_reload.cli_white_list.clone();
                    whitelist.extend(sec.guard_white_list.iter().cloned());
                    let mut guard = state_reload.guard.write().unwrap();
                    guard.update_whitelist(&whitelist);
                    guard.update_signing_keys(
                        SigningKey(sec.jwt_signing_key),
                        sec.jwt_signing_expires,
                        SigningKey(sec.jwt_read_signing_key),
                        sec.jwt_read_signing_expires,
                        SigningKey(sec.jwt_previous_signing_key),
                        SigningKey(sec.jwt_previous_read_signing_key),
                    );
                }

                // Trigger heartbeat to report new volumes
                state_reload.volume_state_notify.notify_one();
                info!("SIGHUP reload complete");
            }
        });
    }

    // Build optional TLS acceptor for HTTPS
    let https_tls_acceptor =
        if !config.https_cert_file.is_empty() && !config.https_key_file.is_empty() {
            info!(
                "TLS enabled for HTTP server (cert={}, key={})",
                config.https_cert_file, config.https_key_file
            );
            build_http_server_tls_acceptor(&config)?
        } else {
            None
        };

    // Spawn all servers concurrently
    let admin_listener = tokio::net::TcpListener::bind(&admin_addr)
        .await
        .unwrap_or_else(|e| panic!("Failed to bind HTTP to {}: {}", admin_addr, e));
    let scheme = if https_tls_acceptor.is_some() {
        "HTTPS"
    } else {
        "HTTP"
    };
    info!("{} server listening on {}", scheme, admin_addr);

    let http_handle = if let Some(tls_acceptor) = https_tls_acceptor.clone() {
        let mut shutdown_rx = shutdown_tx.subscribe();
        tokio::spawn(async move {
            serve_https(
                admin_listener,
                admin_router,
                tls_acceptor,
                http_idle_timeout,
                async move {
                    let _ = shutdown_rx.recv().await;
                },
            )
            .await;
        })
    } else {
        let mut shutdown_rx = shutdown_tx.subscribe();
        tokio::spawn(async move {
            serve_http(
                admin_listener,
                admin_router,
                http_idle_timeout,
                async move {
                    let _ = shutdown_rx.recv().await;
                },
            )
            .await;
        })
    };

    // Bind the gRPC listener before spawning to propagate bind errors at startup.
    let grpc_listener = tokio::net::TcpListener::bind(&grpc_addr)
        .await
        .unwrap_or_else(|e| panic!("Failed to bind gRPC to {}: {}", grpc_addr, e));
    let grpc_local_addr = grpc_listener
        .local_addr()
        .unwrap_or_else(|e| panic!("Failed to get gRPC local addr: {}", e));

    let grpc_handle = {
        let grpc_state = state.clone();
        let grpc_tls_acceptor = grpc_tls_acceptor.clone();
        let health_check_only = HealthCheckOnlyLayer::new(&config.grpc_health_check_common_names);
        let mut shutdown_rx = shutdown_tx.subscribe();
        let shutdown_tx_grpc = shutdown_tx.clone();
        tokio::spawn(async move {
            let grpc_service = VolumeGrpcService {
                state: grpc_state.clone(),
            };
            let reflection_v1 = tonic_reflection::server::Builder::configure()
                .register_encoded_file_descriptor_set(seaweed_volume::pb::FILE_DESCRIPTOR_SET)
                .build_v1()
                .expect("Failed to build gRPC reflection v1 service");
            let reflection_v1alpha = tonic_reflection::server::Builder::configure()
                .register_encoded_file_descriptor_set(seaweed_volume::pb::FILE_DESCRIPTOR_SET)
                .build_v1alpha()
                .expect("Failed to build gRPC reflection v1alpha service");
            let (health_reporter, health_service) = build_grpc_health_service().await;
            let result = if let Some(tls_acceptor) = grpc_tls_acceptor {
                let incoming =
                    grpc_tls_incoming(grpc_listener, tls_acceptor, GRPC_TLS_HANDSHAKE_TIMEOUT);
                info!("gRPC server listening on {} (TLS enabled)", grpc_local_addr);
                build_grpc_server_builder()
                    .layer(health_check_only)
                    .layer(GrpcRequestIdLayer)
                    .add_service(reflection_v1)
                    .add_service(reflection_v1alpha)
                    .add_service(health_service)
                    .add_service(build_volume_grpc_service(grpc_service))
                    .serve_with_incoming_shutdown(incoming, async move {
                        let _ = shutdown_rx.recv().await;
                        end_grpc_health_watches(health_reporter).await;
                    })
                    .await
            } else {
                let incoming = grpc_incoming(grpc_listener);
                info!("gRPC server listening on {}", grpc_local_addr);
                build_grpc_server_builder()
                    .layer(GrpcRequestIdLayer)
                    .add_service(reflection_v1)
                    .add_service(reflection_v1alpha)
                    .add_service(health_service)
                    .add_service(build_volume_grpc_service(grpc_service))
                    .serve_with_incoming_shutdown(incoming, async move {
                        let _ = shutdown_rx.recv().await;
                        end_grpc_health_watches(health_reporter).await;
                    })
                    .await
            };
            if let Err(ref e) = result {
                error!("gRPC server error: {}", e);
                let _ = shutdown_tx_grpc.send(());
            }
            result
        })
    };

    // Spawn heartbeat to master (if master addresses are configured)
    let heartbeat_handle = {
        let master_addrs = config.masters.clone();
        if !master_addrs.is_empty() {
            let hb_config = seaweed_volume::server::heartbeat::HeartbeatConfig {
                ip: config.ip.clone(),
                port: config.port,
                grpc_port: config.grpc_port,
                public_url: config.public_url.clone(),
                data_center: config.data_center.clone(),
                rack: config.rack.clone(),
                master_addresses: master_addrs.clone(),
                pulse_seconds: 5,
            };
            let hb_shutdown = shutdown_tx.subscribe();
            let hb_state = state.clone();
            info!("Will send heartbeats to master: {:?}", master_addrs);
            Some(tokio::spawn(async move {
                seaweed_volume::server::heartbeat::run_heartbeat_with_state(
                    hb_config,
                    hb_state,
                    hb_shutdown,
                )
                .await;
            }))
        } else {
            None
        }
    };

    let public_handle = if needs_public {
        let public_router =
            seaweed_volume::server::volume_server::build_public_router(state.clone());
        let public_addr = format!("{}:{}", config.bind_ip, public_port);
        let listener = tokio::net::TcpListener::bind(&public_addr)
            .await
            .unwrap_or_else(|e| panic!("Failed to bind public HTTP to {}: {}", public_addr, e));
        info!("Public HTTP server listening on {}", public_addr);
        let mut shutdown_rx = shutdown_tx.subscribe();
        Some(tokio::spawn(async move {
            serve_http(listener, public_router, http_idle_timeout, async move {
                let _ = shutdown_rx.recv().await;
            })
            .await;
        }))
    } else {
        None
    };

    let metrics_handle = if config.metrics_port > 0 {
        let metrics_router = build_metrics_router();
        let metrics_addr = format!("{}:{}", config.metrics_ip, config.metrics_port);
        info!("Metrics server listening on {}", metrics_addr);
        let listener = tokio::net::TcpListener::bind(&metrics_addr)
            .await
            .unwrap_or_else(|e| panic!("Failed to bind metrics HTTP to {}: {}", metrics_addr, e));
        let mut shutdown_rx = shutdown_tx.subscribe();
        Some(tokio::spawn(async move {
            if let Err(e) = axum::serve(listener, metrics_router)
                .with_graceful_shutdown(async move {
                    let _ = shutdown_rx.recv().await;
                })
                .await
            {
                error!("Metrics HTTP server error: {}", e);
            }
        }))
    } else {
        None
    };

    #[cfg(unix)]
    let debug_handle = if config.debug {
        let debug_addr = format!("0.0.0.0:{}", config.debug_port);
        info!("Debug pprof server listening on {}", debug_addr);
        let listener = tokio::net::TcpListener::bind(&debug_addr)
            .await
            .unwrap_or_else(|e| panic!("Failed to bind debug HTTP to {}: {}", debug_addr, e));
        let debug_router = build_debug_router();
        let mut shutdown_rx = shutdown_tx.subscribe();
        Some(tokio::spawn(async move {
            if let Err(e) = axum::serve(listener, debug_router)
                .with_graceful_shutdown(async move {
                    let _ = shutdown_rx.recv().await;
                })
                .await
            {
                error!("Debug HTTP server error: {}", e);
            }
        }))
    } else {
        None
    };
    #[cfg(not(unix))]
    let debug_handle: Option<tokio::task::JoinHandle<()>> = None;

    let metrics_push_handle = {
        let push_state = state.clone();
        let push_instance = format!("{}:{}", config.ip, config.port);
        let push_shutdown = shutdown_tx.subscribe();
        Some(tokio::spawn(async move {
            run_metrics_push_loop(push_state, push_instance, push_shutdown).await;
        }))
    };

    // Whichever server stops first takes the other down, as a serve failure
    // is fatal for the Go volume server.
    let mut server_err: Option<String> = None;
    let mut grpc_handle = grpc_handle;
    let mut http_handle = http_handle;
    let (http_result, grpc_result) = tokio::select! {
        r = &mut grpc_handle => {
            let _ = shutdown_tx.send(());
            (http_handle.await, r)
        }
        r = &mut http_handle => {
            let _ = shutdown_tx.send(());
            (r, grpc_handle.await)
        }
    };
    if let Err(e) = http_result {
        let msg = format!("HTTP task panicked: {}", e);
        error!("{}", msg);
        server_err = Some(msg);
    }
    match grpc_result {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            let msg = format!("gRPC server exited with error: {}", e);
            error!("{}", msg);
            server_err = Some(msg);
        }
        Err(e) => {
            let msg = format!("gRPC task panicked: {}", e);
            error!("{}", msg);
            server_err = Some(msg);
        }
    }
    if let Some(h) = public_handle {
        let _ = h.await;
    }
    if let Some(h) = metrics_handle {
        let _ = h.await;
    }
    if let Some(h) = debug_handle {
        let _ = h.await;
    }
    if let Some(h) = heartbeat_handle {
        let _ = h.await;
    }
    if let Some(h) = metrics_push_handle {
        let _ = h.await;
    }

    // Close all volumes (flush and release file handles) matching Go's Shutdown()
    state.store.write().unwrap().close();

    #[cfg(unix)]
    if let Some(cpu_profile) = cpu_profile {
        cpu_profile.finish().map_err(std::io::Error::other)?;
    }

    if let Some(err_msg) = server_err {
        return Err(std::io::Error::other(err_msg).into());
    }

    info!("Volume server stopped.");
    Ok(())
}

async fn run_metrics_push_loop(
    state: Arc<VolumeServerState>,
    instance: String,
    mut shutdown_rx: tokio::sync::broadcast::Receiver<()>,
) {
    loop {
        let push_cfg = { state.metrics_runtime.read().unwrap().push_gateway.clone() };

        if push_cfg.address.is_empty() || push_cfg.interval_seconds == 0 {
            tokio::select! {
                _ = state.metrics_notify.notified() => continue,
                _ = shutdown_rx.recv() => return,
            }
        }

        if let Err(e) = metrics::push_metrics_once(
            &state.http_client,
            &push_cfg.address,
            "volumeServer",
            &instance,
        )
        .await
        {
            info!("could not push metrics to {}: {}", push_cfg.address, e);
        }

        let interval = std::time::Duration::from_secs(push_cfg.interval_seconds.max(1) as u64);
        tokio::select! {
            _ = tokio::time::sleep(interval) => {}
            _ = state.metrics_notify.notified() => {}
            _ = shutdown_rx.recv() => return,
        }
    }
}

/// Accepts the next connection. A failed accept is tried again after a pause,
/// 5 ms at first and doubled up to a second, as net/http and grpc-go do. Out of
/// file descriptors it fails at once every time: without the pause the loop
/// would take a whole CPU core and fill the disk with its log lines. A peer that
/// gave up while it waited in the queue says nothing about the next one.
async fn accept_next<T, F>(server: &str, mut accept: impl FnMut() -> F) -> T
where
    F: std::future::Future<Output = std::io::Result<T>>,
{
    let mut pause = std::time::Duration::ZERO;
    loop {
        match accept().await {
            Ok(accepted) => return accepted,
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::ConnectionAborted | std::io::ErrorKind::ConnectionReset
                ) => {}
            Err(e) => {
                pause = (pause * 2).clamp(
                    std::time::Duration::from_millis(5),
                    std::time::Duration::from_secs(1),
                );
                tracing::warn!("{} accept error: {}; retrying in {:?}", server, e, pause);
                tokio::time::sleep(pause).await;
            }
        }
    }
}

/// The connections to a gRPC server without TLS.
fn grpc_incoming(
    listener: tokio::net::TcpListener,
) -> impl tokio_stream::Stream<Item = std::io::Result<tokio::net::TcpStream>> {
    futures::stream::unfold(listener, |listener| async move {
        let (tcp_stream, _) = accept_next("gRPC", || listener.accept()).await;
        set_grpc_ack_timeout(&tcp_stream);
        Some((Ok(tcp_stream), listener))
    })
}

/// grpc-go's default ConnectionTimeout, which bounds a Go server's handshake.
const GRPC_TLS_HANDSHAKE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);

/// Has the kernel end the connection once what was sent stays unacknowledged for
/// GRPC_KEEPALIVE_TIMEOUT, as the Go listeners do. The probes of an idle one are
/// repeated every second, so that a single lost packet does not end it.
#[cfg(target_os = "linux")]
fn set_grpc_ack_timeout(stream: &tokio::net::TcpStream) {
    use std::os::fd::AsRawFd;
    let ack_timeout = GRPC_KEEPALIVE_TIMEOUT.as_millis() as libc::c_int;
    let options: [(libc::c_int, libc::c_int, libc::c_int); 5] = [
        (libc::SOL_SOCKET, libc::SO_KEEPALIVE, 1),
        (libc::IPPROTO_TCP, libc::TCP_KEEPIDLE, 15),
        (libc::IPPROTO_TCP, libc::TCP_KEEPINTVL, 1),
        (libc::IPPROTO_TCP, libc::TCP_KEEPCNT, 9),
        (libc::IPPROTO_TCP, libc::TCP_USER_TIMEOUT, ack_timeout),
    ];
    for (level, name, value) in options {
        // SAFETY: the stream owns the descriptor, and value outlives the call.
        let ret = unsafe {
            libc::setsockopt(
                stream.as_raw_fd(),
                level,
                name,
                std::ptr::from_ref(&value).cast(),
                std::mem::size_of_val(&value) as libc::socklen_t,
            )
        };
        if ret != 0 {
            let e = std::io::Error::last_os_error();
            tracing::debug!(
                "set the acknowledgement timeout of a gRPC connection: {}",
                e
            );
            return;
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn set_grpc_ack_timeout(_stream: &tokio::net::TcpStream) {}

/// Each handshake runs on its own task, so a peer that connects and stays
/// silent holds up no other connection, as with a Go gRPC server.
fn grpc_tls_incoming(
    listener: tokio::net::TcpListener,
    tls_acceptor: TlsAcceptor,
    handshake_timeout: std::time::Duration,
) -> impl tokio_stream::Stream<
    Item = Result<tokio_rustls::server::TlsStream<tokio::net::TcpStream>, std::io::Error>,
> {
    let (tx, rx) = tokio::sync::mpsc::channel(64);
    tokio::spawn(async move {
        loop {
            let (tcp_stream, remote_addr) = tokio::select! {
                _ = tx.closed() => return,
                accepted = accept_next("gRPC", || listener.accept()) => accepted,
            };
            set_grpc_ack_timeout(&tcp_stream);
            let tls_acceptor = tls_acceptor.clone();
            let tx = tx.clone();
            tokio::spawn(async move {
                match tokio::time::timeout(handshake_timeout, tls_acceptor.accept(tcp_stream)).await
                {
                    Ok(Ok(tls_stream)) => {
                        let _ = tx.send(Ok(tls_stream)).await;
                    }
                    Ok(Err(e)) => {
                        tracing::debug!("gRPC TLS handshake failed from {}: {}", remote_addr, e);
                    }
                    Err(_) => {
                        tracing::debug!("gRPC TLS handshake from {} timed out", remote_addr);
                    }
                }
            });
        }
    });
    tokio_stream::wrappers::ReceiverStream::new(rx)
}

/// Serve an axum Router over TLS using tokio-rustls.
/// Accepts TCP connections, performs TLS handshake, then serves HTTP over the encrypted stream.
async fn serve_http<F>(
    tcp_listener: tokio::net::TcpListener,
    app: axum::Router,
    idle_timeout: std::time::Duration,
    shutdown_signal: F,
) where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use hyper_util::server::conn::auto::Builder as HttpBuilder;
    use hyper_util::service::TowerToHyperService;
    use tower::Service;

    let mut make_svc = app.into_make_service_with_connect_info::<std::net::SocketAddr>();

    tokio::pin!(shutdown_signal);

    loop {
        tokio::select! {
            _ = &mut shutdown_signal => {
                info!("HTTP server shutting down");
                break;
            }
            (tcp_stream, remote_addr) = accept_next("HTTP", || tcp_listener.accept()) => {
                let tower_svc = make_svc.call(remote_addr).await.expect("infallible");
                let hyper_svc = TowerToHyperService::new(tower_svc);
                tokio::spawn(async move {
                    let io = TokioIo::new(apply_idle_timeout(tcp_stream, idle_timeout));
                    let builder = HttpBuilder::new(TokioExecutor::new());
                    if let Err(e) = builder.serve_connection(io, hyper_svc).await {
                        tracing::debug!("HTTP connection error: {}", e);
                    }
                });
            }
        }
    }
}

async fn serve_https<F>(
    tcp_listener: tokio::net::TcpListener,
    app: axum::Router,
    tls_acceptor: TlsAcceptor,
    idle_timeout: std::time::Duration,
    shutdown_signal: F,
) where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use hyper_util::server::conn::auto::Builder as HttpBuilder;
    use hyper_util::service::TowerToHyperService;
    use tower::Service;

    let mut make_svc = app.into_make_service_with_connect_info::<std::net::SocketAddr>();

    tokio::pin!(shutdown_signal);

    loop {
        tokio::select! {
            _ = &mut shutdown_signal => {
                info!("HTTPS server shutting down");
                break;
            }
            (tcp_stream, remote_addr) = accept_next("HTTPS", || tcp_listener.accept()) => {
                let tls_acceptor = tls_acceptor.clone();
                let tower_svc = make_svc.call(remote_addr).await.expect("infallible");
                let hyper_svc = TowerToHyperService::new(tower_svc);
                tokio::spawn(async move {
                    match tls_acceptor.accept(tcp_stream).await {
                        Ok(tls_stream) => {
                            let io = TokioIo::new(apply_idle_timeout(tls_stream, idle_timeout));
                            let builder = HttpBuilder::new(TokioExecutor::new());
                            if let Err(e) = builder.serve_connection(io, hyper_svc).await {
                                tracing::debug!("HTTPS connection error: {}", e);
                            }
                        }
                        Err(e) => {
                            tracing::debug!("TLS handshake failed: {}", e);
                        }
                    }
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        GRPC_TLS_HANDSHAKE_TIMEOUT, build_grpc_server_tls_acceptor, effective_http_tls_policy,
        grpc_tls_incoming, tls_policy_is_configured,
    };
    use seaweed_volume::security::tls::TlsPolicy;

    /// A connect that never finishes fails at the 5 s bound. It stalls in the
    /// resolver, which the connect bound also covers, because that needs no
    /// routing: a real unanswered SYN depends on the host's network.
    #[tokio::test]
    async fn grpc_health_answers_for_the_volume_server() {
        use tonic_health::pb::{HealthCheckRequest, health_client::HealthClient};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (health_reporter, health_service) = super::build_grpc_health_service().await;
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(health_service)
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        let channel = tonic::transport::Endpoint::from_shared(format!("http://{}", addr))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = HealthClient::new(channel);
        for service in ["", "volume_server_pb.VolumeServer", "grpc.health.v1.Health"] {
            let response = client
                .check(HealthCheckRequest {
                    service: service.to_string(),
                })
                .await
                .unwrap_or_else(|e| panic!("Check({:?}): {}", service, e));
            assert_eq!(
                response.into_inner().status,
                tonic_health::pb::health_check_response::ServingStatus::Serving as i32,
                "Check({:?})",
                service
            );
        }
        let err = client
            .check(HealthCheckRequest {
                service: "master_pb.Seaweed".to_string(),
            })
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::NotFound);

        let mut watch = client
            .watch(HealthCheckRequest {
                service: String::new(),
            })
            .await
            .unwrap()
            .into_inner();
        assert!(watch.message().await.unwrap().is_some());
        super::end_grpc_health_watches(health_reporter).await;
        let ended = tokio::time::timeout(std::time::Duration::from_secs(5), watch.message())
            .await
            .expect("Watch still open after end_grpc_health_watches");
        assert!(matches!(ended, Ok(None)), "{:?}", ended);
    }

    /// Out of file descriptors, every accept fails at once.
    #[tokio::test(start_paused = true)]
    async fn a_failed_accept_is_tried_again_after_a_pause() {
        const EMFILE: i32 = 24;
        let mut calls = 0;
        let started = tokio::time::Instant::now();
        let accepted = super::accept_next("test", || {
            calls += 1;
            std::future::ready(if calls <= 10 {
                Err(std::io::Error::from_raw_os_error(EMFILE))
            } else {
                Ok("connection")
            })
        })
        .await;
        assert_eq!((accepted, calls), ("connection", 11));
        // 5 ms doubled seven times, then a second twice
        assert_eq!(
            started.elapsed(),
            std::time::Duration::from_millis(5 * 255 + 2 * 1000)
        );
    }

    /// A peer that gave up in the queue holds up no other.
    #[tokio::test(start_paused = true)]
    async fn an_aborted_connection_costs_no_pause() {
        let mut calls = 0;
        let started = tokio::time::Instant::now();
        super::accept_next("test", || {
            calls += 1;
            std::future::ready(match calls {
                1 => Err(std::io::ErrorKind::ConnectionAborted.into()),
                2 => Err(std::io::ErrorKind::ConnectionReset.into()),
                _ => Ok(()),
            })
        })
        .await;
        assert_eq!(calls, 3);
        assert_eq!(started.elapsed(), std::time::Duration::ZERO);
    }

    /// The stream goes on after each connection.
    #[tokio::test]
    async fn grpc_incoming_yields_every_connection() {
        use tokio_stream::StreamExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut incoming = std::pin::pin!(super::grpc_incoming(listener));
        for _ in 0..3 {
            let client = tokio::net::TcpStream::connect(addr).await.unwrap();
            let served = incoming.next().await.unwrap().unwrap();
            assert_eq!(served.peer_addr().unwrap(), client.local_addr().unwrap());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn outgoing_client_bounds_a_stalled_connect() {
        struct Stalled;
        impl reqwest::dns::Resolve for Stalled {
            fn resolve(&self, _: reqwest::dns::Name) -> reqwest::dns::Resolving {
                Box::pin(std::future::pending())
            }
        }
        let client = super::outgoing_client_builder(reqwest::redirect::Policy::none())
            .no_proxy()
            .dns_resolver(std::sync::Arc::new(Stalled))
            .build()
            .unwrap();
        let started = tokio::time::Instant::now();
        let sent = tokio::time::timeout(
            std::time::Duration::from_secs(600),
            client.get("http://silent-peer.invalid:8080/status").send(),
        )
        .await
        .expect("a stalled connect must not outlive its bound");
        assert!(sent.is_err(), "a stalled connect cannot answer");
        assert_eq!(started.elapsed(), super::OUTGOING_CONNECT_TIMEOUT);
    }

    #[tokio::test]
    async fn guarded_peer_client_refuses_a_name_resolving_to_loopback() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "http://localhost:{}/",
            listener.local_addr().unwrap().port()
        );
        let http = tokio::spawn(async move {
            let app = axum::Router::new().fallback(|| async { "ok" });
            axum::serve(listener, app).await.unwrap();
        });
        let plain = super::outgoing_client_builder(reqwest::redirect::Policy::none())
            .no_proxy()
            .build()
            .unwrap();
        assert!(plain.get(&url).send().await.unwrap().status().is_success());

        let guarded = super::guarded_peer_client_builder().build().unwrap();
        let err = guarded.get(&url).send().await.unwrap_err();
        assert!(format!("{err:?}").contains("loopback"), "{err:?}");
        http.abort();
    }

    #[test]
    fn fips_outgoing_tls_requires_ems() {
        let provider = std::sync::Arc::new(seaweed_common::tls::provider_for(
            seaweed_common::fips::FipsMode::On,
        ));
        let tls = super::fips_outgoing_tls_config(
            Some(TEST_CA_PEM.as_bytes()),
            Some((TEST_LEAF_PEM.as_bytes(), TEST_LEAF_KEY_PEM.as_bytes())),
            provider.clone(),
        )
        .unwrap();
        assert!(tls.require_ems);
        assert_eq!(tls.alpn_protocols, vec![b"http/1.1".to_vec()]);

        let malformed_ca = b"-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n";
        assert!(super::fips_outgoing_tls_config(Some(malformed_ca), None, provider).is_err());
    }

    fn write_pem(dir: &tempfile::TempDir, name: &str, body: &str) -> String {
        let path = dir.path().join(name);
        std::fs::write(&path, body).unwrap();
        path.to_string_lossy().into_owned()
    }

    // A CA and a leaf it signed for localhost, usable on either side.
    const TEST_CA_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBhzCCAS2gAwIBAgIUWQMpep+B+ShfbwEfk20OGMkBgpAwCgYIKoZIzj0EAwIw\nGTEXMBUGA1UEAwwOdm9sdW1lLXRlc3QtY2EwHhcNMjYxMTAzMTgzOTI2WhcNMzYx\nMDMxMTgzOTI2WjAZMRcwFQYDVQQDDA52b2x1bWUtdGVzdC1jYTBZMBMGByqGSM49\nAgEGCCqGSM49AwEHA0IABD8L549bGTiFShKDcA2UFhz2MH9wxVuFCWCfJ7OVYM2x\nweY/5uCLjBRAnFx5FuWnaNtdTWkImXBSguHe861foCajUzBRMB0GA1UdDgQWBBQH\nOSZ93m5jmlLJpS5cFzH2hicEdjAfBgNVHSMEGDAWgBQHOSZ93m5jmlLJpS5cFzH2\nhicEdjAPBgNVHRMBAf8EBTADAQH/MAoGCCqGSM49BAMCA0gAMEUCIEetcimwxiDU\n8RS0b5uaev3c/kbnOT1nOV6n2wdtplZ4AiEAlWDH77I9ssy+yqXArkdiEadePIl5\nUyXg6crXqITwUeE=\n-----END CERTIFICATE-----\n";
    const TEST_LEAF_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBuTCCAV+gAwIBAgIUC4xhlzsyNZi0XHzyCwV/xquGQLkwCgYIKoZIzj0EAwIw\nGTEXMBUGA1UEAwwOdm9sdW1lLXRlc3QtY2EwHhcNMjYxMTAzMTgzOTI2WhcNMzYx\nMDMxMTgzOTI2WjAUMRIwEAYDVQQDDAlsb2NhbGhvc3QwWTATBgcqhkjOPQIBBggq\nhkjOPQMBBwNCAASKt0T/i1pt7Aw3DloYFRoaX8+w/reR3tIEaMo911/fIvQhqkg4\nLPCXKocq0KNw3Na3HnZeU9Ls+FLoSHynBsyIo4GJMIGGMBoGA1UdEQQTMBGCCWxv\nY2FsaG9zdIcEfwAAATAdBgNVHSUEFjAUBggrBgEFBQcDAQYIKwYBBQUHAwIwCQYD\nVR0TBAIwADAdBgNVHQ4EFgQUp8jNqBiE0UeYRkCny2In6SyKEKkwHwYDVR0jBBgw\nFoAUBzkmfd5uY5pSyaUuXBcx9oYnBHYwCgYIKoZIzj0EAwIDSAAwRQIhAIzNfGpS\n+rIxr3eGInfD+0DzQxSuqfcQZTkV2eGkebcuAiAIV73Y7wKg7D08qfmmrH/TaAZB\nm2wr/1assOVDaw8dMg==\n-----END CERTIFICATE-----\n";
    const TEST_LEAF_KEY_PEM: &str = "-----BEGIN PRIVATE KEY-----\nMIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgmMs2vKPN5ymhYOXl\nztUUiSWAcmKVVWxveajzfxIwqBehRANCAASKt0T/i1pt7Aw3DloYFRoaX8+w/reR\n3tIEaMo911/fIvQhqkg4LPCXKocq0KNw3Na3HnZeU9Ls+FLoSHynBsyI\n-----END PRIVATE KEY-----\n";

    fn test_grpc_tls_acceptor(dir: &tempfile::TempDir) -> tokio_rustls::TlsAcceptor {
        seaweed_volume::security::tls::install_default_crypto_provider();
        let ca = write_pem(dir, "ca.pem", TEST_CA_PEM);
        let cert = write_pem(dir, "leaf.pem", TEST_LEAF_PEM);
        let key = write_pem(dir, "leaf.key", TEST_LEAF_KEY_PEM);
        build_grpc_server_tls_acceptor(&cert, &key, &ca, &TlsPolicy::default(), "", &[], &[])
            .unwrap()
            .unwrap()
    }

    #[cfg(target_os = "linux")]
    fn assert_grpc_ack_timeout(stream: &tokio::net::TcpStream) {
        use std::os::fd::AsRawFd;
        for (name, want) in [
            (libc::TCP_USER_TIMEOUT, 20_000),
            (libc::TCP_KEEPIDLE, 15),
            (libc::TCP_KEEPINTVL, 1),
        ] {
            let mut got: libc::c_int = 0;
            let mut len = std::mem::size_of_val(&got) as libc::socklen_t;
            // SAFETY: got and len are valid for the call, and len is got's size.
            let ret = unsafe {
                libc::getsockopt(
                    stream.as_raw_fd(),
                    libc::IPPROTO_TCP,
                    name,
                    std::ptr::from_mut(&mut got).cast(),
                    &mut len,
                )
            };
            assert_eq!((ret, got), (0, want), "TCP option {}", name);
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn test_grpc_incoming_sets_the_ack_timeout() {
        use tokio_stream::StreamExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut incoming = std::pin::pin!(super::grpc_incoming(listener));
        let _client = tokio::net::TcpStream::connect(addr).await.unwrap();
        assert_grpc_ack_timeout(&incoming.next().await.unwrap().unwrap());
    }

    #[tokio::test]
    async fn test_grpc_tls_incoming_serves_past_a_silent_peer() {
        use tokio_stream::StreamExt;
        let dir = tempfile::tempdir().unwrap();
        let acceptor = test_grpc_tls_acceptor(&dir);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut incoming = Box::pin(grpc_tls_incoming(
            listener,
            acceptor,
            GRPC_TLS_HANDSHAKE_TIMEOUT,
        ));
        let _silent = tokio::net::TcpStream::connect(addr).await.unwrap();

        let mut roots = rustls::RootCertStore::empty();
        for c in rustls_pemfile::certs(&mut TEST_CA_PEM.as_bytes()) {
            roots.add(c.unwrap()).unwrap();
        }
        let config = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_client_auth_cert(
                rustls_pemfile::certs(&mut TEST_LEAF_PEM.as_bytes())
                    .map(|c| c.unwrap())
                    .collect(),
                rustls_pemfile::private_key(&mut TEST_LEAF_KEY_PEM.as_bytes())
                    .unwrap()
                    .unwrap(),
            )
            .unwrap();
        let client = tokio::spawn(async move {
            let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
            tokio_rustls::TlsConnector::from(std::sync::Arc::new(config))
                .connect("localhost".try_into().unwrap(), tcp)
                .await
        });
        let served = tokio::time::timeout(std::time::Duration::from_secs(5), incoming.next()).await;
        let Ok(Some(Ok(served))) = served else {
            panic!("the handshake waited behind a silent peer");
        };
        #[cfg(target_os = "linux")]
        assert_grpc_ack_timeout(served.get_ref().0);
        #[cfg(not(target_os = "linux"))]
        drop(served);
        client.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_grpc_tls_incoming_closes_a_silent_peer_after_the_handshake_timeout() {
        use tokio::io::AsyncReadExt;
        let dir = tempfile::tempdir().unwrap();
        let acceptor = test_grpc_tls_acceptor(&dir);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _incoming =
            grpc_tls_incoming(listener, acceptor, std::time::Duration::from_millis(100));
        let mut silent = tokio::net::TcpStream::connect(addr).await.unwrap();
        let mut buf = [0u8; 1];
        let read =
            tokio::time::timeout(std::time::Duration::from_secs(5), silent.read(&mut buf)).await;
        assert!(
            matches!(read, Ok(Ok(0)) | Ok(Err(_))),
            "the silent peer stayed connected past the handshake timeout"
        );
    }

    #[test]
    fn test_grpc_server_tls_requires_ca() {
        let dir = tempfile::tempdir().unwrap();
        let cert = write_pem(
            &dir,
            "server.crt",
            "-----BEGIN CERTIFICATE-----\nZmFrZQ==\n-----END CERTIFICATE-----\n",
        );
        let key = write_pem(
            &dir,
            "server.key",
            "-----BEGIN PRIVATE KEY-----\nZmFrZQ==\n-----END PRIVATE KEY-----\n",
        );

        assert!(
            build_grpc_server_tls_acceptor(&cert, &key, "", &TlsPolicy::default(), "", &[], &[])
                .is_err()
        );
    }

    /// A certificate on grpc.health_check_commonNames passes the handshake even
    /// with allowed_commonNames set, and reaches only the health service.
    #[tokio::test]
    async fn test_grpc_health_check_common_name_reaches_only_health() {
        use seaweed_volume::pb::volume_server_pb::{
            VolumeServerStatusRequest, volume_server_client::VolumeServerClient,
        };
        use seaweed_volume::security::health_check_access::HealthCheckOnlyLayer;
        use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity};
        use tonic_health::pb::{HealthCheckRequest, health_client::HealthClient};

        seaweed_volume::security::tls::install_default_crypto_provider();
        let dir = tempfile::tempdir().unwrap();
        let cert = write_pem(&dir, "leaf.pem", TEST_LEAF_PEM);
        let key = write_pem(&dir, "leaf.key", TEST_LEAF_KEY_PEM);
        let ca = write_pem(&dir, "ca.pem", TEST_CA_PEM);
        let health_names = vec!["localhost".to_string()];
        let acceptor = build_grpc_server_tls_acceptor(
            &cert,
            &key,
            &ca,
            &TlsPolicy::default(),
            "",
            &["volume".to_string()],
            &health_names,
        )
        .unwrap()
        .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming = grpc_tls_incoming(listener, acceptor, GRPC_TLS_HANDSHAKE_TIMEOUT);
        let (_health_reporter, health_service) = super::build_grpc_health_service().await;
        tokio::spawn(
            tonic::transport::Server::builder()
                .layer(HealthCheckOnlyLayer::new(&health_names))
                .add_service(health_service)
                .serve_with_incoming(incoming),
        );

        let tls = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(TEST_CA_PEM))
            .identity(Identity::from_pem(TEST_LEAF_PEM, TEST_LEAF_KEY_PEM))
            .domain_name("localhost");
        let channel = Endpoint::from_shared(format!("https://{}", addr))
            .unwrap()
            .tls_config(tls)
            .unwrap()
            .connect()
            .await
            .unwrap();
        let response = HealthClient::new(channel.clone())
            .check(HealthCheckRequest {
                service: String::new(),
            })
            .await
            .unwrap();
        assert_eq!(
            response.into_inner().status,
            tonic_health::pb::health_check_response::ServingStatus::Serving as i32
        );
        let err = VolumeServerClient::new(channel)
            .volume_server_status(VolumeServerStatusRequest {})
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::PermissionDenied, "{}", err);
    }

    #[test]
    fn test_grpc_server_tls_errors_when_files_are_missing() {
        assert!(
            build_grpc_server_tls_acceptor(
                "/missing/server.crt",
                "/missing/server.key",
                "/missing/ca.crt",
                &TlsPolicy::default(),
                "",
                &[],
                &[],
            )
            .is_err()
        );
    }

    #[test]
    fn test_grpc_server_tls_errors_on_unsupported_tls_policy() {
        let dir = tempfile::tempdir().unwrap();
        let cert = write_pem(
            &dir,
            "server.crt",
            "-----BEGIN CERTIFICATE-----\nZmFrZQ==\n-----END CERTIFICATE-----\n",
        );
        let key = write_pem(
            &dir,
            "server.key",
            "-----BEGIN PRIVATE KEY-----\nZmFrZQ==\n-----END PRIVATE KEY-----\n",
        );
        let ca = write_pem(
            &dir,
            "ca.crt",
            "-----BEGIN CERTIFICATE-----\nZmFrZQ==\n-----END CERTIFICATE-----\n",
        );

        assert!(
            build_grpc_server_tls_acceptor(
                &cert,
                &key,
                &ca,
                &TlsPolicy {
                    min_version: "TLS 1.0".to_string(),
                    max_version: "TLS 1.1".to_string(),
                    cipher_suites: String::new(),
                },
                "",
                &[],
                &[],
            )
            .is_err()
        );
    }

    #[test]
    fn test_effective_http_tls_policy_ignores_tls_policy_without_ca() {
        let configured = TlsPolicy {
            min_version: "TLS 1.3".to_string(),
            max_version: "TLS 1.3".to_string(),
            cipher_suites: "TLS_AES_128_GCM_SHA256".to_string(),
        };
        assert_eq!(
            effective_http_tls_policy("", &configured),
            TlsPolicy::default()
        );
        assert_eq!(
            effective_http_tls_policy("/etc/seaweedfs/http-ca.pem", &configured),
            configured
        );
    }

    #[test]
    fn test_tls_policy_is_configured_detects_non_empty_fields() {
        assert!(!tls_policy_is_configured(&TlsPolicy::default()));
        assert!(tls_policy_is_configured(&TlsPolicy {
            min_version: "TLS 1.2".to_string(),
            max_version: String::new(),
            cipher_suites: String::new(),
        }));
    }

    #[test]
    fn test_redirect_is_https_downgrade() {
        use super::redirect_is_https_downgrade;
        let https = reqwest::Url::parse("https://peer:8443/1?type=replicate").unwrap();
        let http = reqwest::Url::parse("http://other:8080/1?type=replicate").unwrap();
        assert!(redirect_is_https_downgrade(&[https.clone()], &http));
        assert!(!redirect_is_https_downgrade(&[http.clone()], &https));
        assert!(!redirect_is_https_downgrade(&[http.clone()], &http));
        assert!(!redirect_is_https_downgrade(&[https.clone()], &https));
        assert!(!redirect_is_https_downgrade(&[], &http));
        // Only the origin scheme counts (Go's via[0]): a chain that started
        // plaintext loses nothing by returning to plaintext.
        assert!(!redirect_is_https_downgrade(&[http.clone(), https.clone()], &http));
    }
}
