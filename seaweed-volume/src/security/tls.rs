use std::collections::HashSet;
use std::fmt;
use std::sync::{Arc, Mutex, RwLock, Weak};

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::{
    ResolvesClientCert, Resumption, WebPkiServerVerifier,
    verify_server_cert_signed_by_trust_anchor, verify_server_name,
};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::UnixTime;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::server::{
    ClientHello, NoServerSessionStorage, ParsedCertificate, ResolvesServerCert,
    WebPkiClientVerifier,
};
use rustls::sign::CertifiedKey;
use rustls::{
    CipherSuite, ClientConfig, DigitallySignedStruct, DistinguishedName, RootCertStore,
    ServerConfig, SignatureScheme, SupportedCipherSuite, SupportedProtocolVersion,
};
use seaweed_common::fips::FipsMode;
use tonic::transport::Identity;
use x509_parser::der_parser::asn1_rs::{Any, Tag};
use x509_parser::extensions::GeneralName;
use x509_parser::oid_registry::OID_X509_COMMON_NAME;
use x509_parser::prelude::{AttributeTypeAndValue, FromDer, X509Certificate};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TlsPolicy {
    pub min_version: String,
    pub max_version: String,
    pub cipher_suites: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GrpcClientAuthPolicy {
    pub allowed_common_names: Vec<String>,
    pub allowed_wildcard_domain: String,
    /// Pass the handshake like allowed_common_names, but HealthCheckOnlyLayer
    /// lets them call only the gRPC health service.
    pub health_check_common_names: Vec<String>,
}

/// Which servers an outgoing gRPC connection accepts, beyond the certificate
/// chaining to `grpc.ca`. As in Go, the host dialed is compared with the
/// certificate only when `verify_host` is set: component certificates often
/// name the component, not its address.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GrpcServerAuthPolicy {
    pub verify_host: bool,
    /// Comma-separated.
    pub allowed_common_names: String,
    pub allowed_wildcard_domain: String,
    /// An allowlist that is set for one kind of server only. The volume server
    /// dials all of them with one, and does not start rather than ignore it.
    pub unapplied_allowlist: Option<String>,
}

impl GrpcServerAuthPolicy {
    /// These settings of a component, with the general ones where it has none.
    pub fn or(self, general: Self) -> Self {
        Self {
            verify_host: self.verify_host || general.verify_host,
            allowed_common_names: if self.allowed_common_names.is_empty() {
                general.allowed_common_names
            } else {
                self.allowed_common_names
            },
            allowed_wildcard_domain: if self.allowed_wildcard_domain.is_empty() {
                general.allowed_wildcard_domain
            } else {
                self.allowed_wildcard_domain
            },
            unapplied_allowlist: self.unapplied_allowlist,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsPolicyError(String);

impl fmt::Display for TlsPolicyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for TlsPolicyError {}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum GoTlsVersion {
    Ssl3,
    Tls10,
    Tls11,
    Tls12,
    Tls13,
}

#[derive(Debug)]
struct CommonNameVerifier {
    inner: Arc<dyn ClientCertVerifier>,
    allowed_common_names: HashSet<String>,
    allowed_wildcard_domain: String,
    health_check_common_names: HashSet<String>,
}

impl ClientCertVerifier for CommonNameVerifier {
    fn offer_client_auth(&self) -> bool {
        self.inner.offer_client_auth()
    }

    fn client_auth_mandatory(&self) -> bool {
        self.inner.client_auth_mandatory()
    }

    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        self.inner.root_hint_subjects()
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> Result<ClientCertVerified, rustls::Error> {
        self.inner
            .verify_client_cert(end_entity, intermediates, now)?;
        let common_name = parse_common_name(end_entity).map_err(|e| {
            rustls::Error::General(format!(
                "parse client certificate common name failed: {}",
                e
            ))
        })?;
        if common_name_is_allowed(
            &common_name,
            &self.allowed_common_names,
            &self.allowed_wildcard_domain,
        ) || self.health_check_common_names.contains(&common_name)
        {
            return Ok(ClientCertVerified::assertion());
        }
        Err(rustls::Error::General(format!(
            "Authenticate: invalid subject client common name: {}",
            common_name
        )))
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.inner.supported_verify_schemes()
    }
}

/// Go's `advancedtls` client options: the chain, the host when asked for, and
/// `Authenticator.AuthenticateServer`.
#[derive(Debug)]
struct ServerIdentityVerifier {
    ca_path: String,
    roots: RwLock<Arc<RootCertStore>>,
    provider: Arc<CryptoProvider>,
    verify_host: bool,
    allowed_common_names: HashSet<String>,
    allowed_wildcard_domain: String,
}

impl ServerCertVerifier for ServerIdentityVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let cert = ParsedCertificate::try_from(end_entity)?;
        let roots = self.roots.read().unwrap().clone();
        verify_server_cert_signed_by_trust_anchor(
            &cert,
            &roots,
            intermediates,
            now,
            self.provider.signature_verification_algorithms.all,
        )?;
        if self.verify_host {
            verify_server_name(&cert, server_name)?;
        }
        if self.allowed_common_names.is_empty() && self.allowed_wildcard_domain.is_empty() {
            return Ok(ServerCertVerified::assertion());
        }
        let (names, uris) = server_identities(end_entity)
            .map_err(|e| rustls::Error::General(format!("parse server certificate failed: {e}")))?;
        // A URI has to be listed: one that happens to end in the wildcard
        // domain is not a name under it.
        if names.iter().any(|name| {
            common_name_is_allowed(
                name,
                &self.allowed_common_names,
                &self.allowed_wildcard_domain,
            )
        }) || uris
            .iter()
            .any(|uri| self.allowed_common_names.contains(uri))
        {
            return Ok(ServerCertVerified::assertion());
        }
        Err(rustls::Error::General(format!(
            "AuthenticateServer: untrusted server identity {:?}",
            names.into_iter().chain(uris).collect::<Vec<_>>()
        )))
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

impl Reloadable for ServerIdentityVerifier {
    fn describe(&self) -> String {
        format!("CA {}", self.ca_path)
    }

    fn reload(&self) -> Result<(), TlsPolicyError> {
        let next = read_root_store(&self.ca_path)?;
        *self.roots.write().unwrap() = Arc::new(next);
        Ok(())
    }
}

/// The certificate check of outgoing gRPC connections.
pub fn build_grpc_server_verifier(
    ca_path: &str,
    policy: &GrpcServerAuthPolicy,
) -> Result<Arc<dyn ServerCertVerifier>, TlsPolicyError> {
    let allowed_common_names: HashSet<String> = policy
        .allowed_common_names
        .split(',')
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(String::from)
        .collect();
    if allowed_common_names.is_empty()
        && policy.allowed_wildcard_domain.is_empty()
        && let Some(key) = &policy.unapplied_allowlist
    {
        return Err(TlsPolicyError(format!(
            "{key} is set, but grpc.volume dials every server with one allowlist: set grpc.volume.allowed_server_commonNames"
        )));
    }
    let verifier = Arc::new(ServerIdentityVerifier {
        ca_path: ca_path.to_string(),
        roots: RwLock::new(Arc::new(read_root_store(ca_path)?)),
        provider: Arc::new(seaweed_common::tls::crypto_provider()),
        verify_host: policy.verify_host,
        allowed_common_names,
        allowed_wildcard_domain: policy.allowed_wildcard_domain.clone(),
    });
    let weak: Weak<ServerIdentityVerifier> = Arc::downgrade(&verifier);
    register_reloadable(weak);
    Ok(verifier)
}

// aws-lc-rs and ring both get linked transitively, so rustls can't auto-select
// a provider and tonic's client TLS panics on first use. Pin the default to
// aws-lc-rs, matching the server config (filtered to the FIPS lists in FIPS
// mode). Idempotent. The body lives in seaweed-common so this binary and the
// Rust plugin workers cannot end up installing different providers;
// re-exported here so callers keep their import path.
pub use seaweed_common::tls::install_default_crypto_provider;

pub fn build_rustls_server_config(
    cert_path: &str,
    key_path: &str,
    ca_path: &str,
    policy: &TlsPolicy,
) -> Result<ServerConfig, TlsPolicyError> {
    build_rustls_server_config_with_client_auth(cert_path, key_path, ca_path, policy, None)
}

pub fn build_rustls_server_config_with_grpc_client_auth(
    cert_path: &str,
    key_path: &str,
    ca_path: &str,
    policy: &TlsPolicy,
    client_auth_policy: &GrpcClientAuthPolicy,
) -> Result<ServerConfig, TlsPolicyError> {
    build_rustls_server_config_with_client_auth(
        cert_path,
        key_path,
        ca_path,
        policy,
        Some(client_auth_policy),
    )
}

fn build_rustls_server_config_with_client_auth(
    cert_path: &str,
    key_path: &str,
    ca_path: &str,
    policy: &TlsPolicy,
    client_auth_policy: Option<&GrpcClientAuthPolicy>,
) -> Result<ServerConfig, TlsPolicyError> {
    let provider = build_crypto_provider(policy)?;
    let versions = build_supported_versions(policy)?;

    let builder = ServerConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&versions)
        .map_err(|e| TlsPolicyError(format!("invalid TLS version policy: {}", e)))?;

    let builder = if ca_path.is_empty() {
        builder.with_no_client_auth()
    } else {
        let verifier: Arc<dyn ClientCertVerifier> =
            ReloadableClientCa::new(ca_path, provider.clone())?;
        let verifier: Arc<dyn ClientCertVerifier> = if let Some(client_auth_policy) =
            client_auth_policy.filter(|policy| {
                !policy.allowed_common_names.is_empty()
                    || !policy.allowed_wildcard_domain.is_empty()
            }) {
            Arc::new(CommonNameVerifier {
                inner: verifier,
                allowed_common_names: client_auth_policy
                    .allowed_common_names
                    .iter()
                    .cloned()
                    .collect(),
                allowed_wildcard_domain: client_auth_policy.allowed_wildcard_domain.clone(),
                health_check_common_names: client_auth_policy
                    .health_check_common_names
                    .iter()
                    .cloned()
                    .collect(),
            })
        } else {
            verifier
        };
        builder.with_client_cert_verifier(verifier)
    };

    let cert = ReloadableCert::new(cert_path, key_path, provider)?;
    let mut config = builder.with_cert_resolver(cert);
    if !ca_path.is_empty() {
        // A resumed session skips the client certificate check, so a client
        // could outlive the removal of its CA.
        config.session_storage = Arc::new(NoServerSessionStorage {});
    }
    config.require_ems = config.require_ems || seaweed_common::tls::require_ems();
    Ok(config)
}

/// The configuration of outgoing HTTPS connections. Servers are verified against
/// the web PKI roots and the CA file; an empty path leaves that file out.
pub fn build_rustls_client_config(
    cert_path: &str,
    key_path: &str,
    ca_path: &str,
    mode: FipsMode,
) -> Result<ClientConfig, TlsPolicyError> {
    if cert_path.is_empty() != key_path.is_empty() {
        return Err(TlsPolicyError(format!(
            "HTTPS client requires both cert and key, got cert='{}' key='{}'",
            cert_path, key_path
        )));
    }
    let provider = Arc::new(seaweed_common::tls::provider_for(mode));
    let builder = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|e| TlsPolicyError(format!("invalid TLS versions: {}", e)))?;
    let builder = if ca_path.is_empty() {
        builder.with_root_certificates(web_pki_roots())
    } else {
        builder
            .dangerous()
            .with_custom_certificate_verifier(ReloadableServerCa::new(ca_path, provider.clone())?)
    };
    let mut config = if cert_path.is_empty() {
        builder.with_no_client_auth()
    } else {
        builder.with_client_cert_resolver(ReloadableCert::new(cert_path, key_path, provider)?)
    };
    if !ca_path.is_empty() || !cert_path.is_empty() {
        // A resumed session skips the certificate checks of both sides, so it
        // could outlive the removal of a CA. Go does not resume either.
        config.resumption = Resumption::disabled();
    }
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    config.require_ems = config.require_ems || mode.is_fips();
    Ok(config)
}

/// A TLS file that `reload_all` (SIGHUP) re-reads.
trait Reloadable: Send + Sync {
    fn describe(&self) -> String;
    fn reload(&self) -> Result<(), TlsPolicyError>;
}

static RELOADABLES: Mutex<Vec<Weak<dyn Reloadable>>> = Mutex::new(Vec::new());

fn register_reloadable(reloadable: Weak<dyn Reloadable>) {
    let mut reloadables = RELOADABLES.lock().unwrap();
    reloadables.retain(|r| r.strong_count() > 0);
    reloadables.push(reloadable);
}

/// Presents the cert/key pair read from disk and re-reads it on `reload_all`
/// (SIGHUP), mirroring Go's certreload provider.
#[derive(Debug)]
struct ReloadableCert {
    cert_path: String,
    key_path: String,
    provider: Arc<CryptoProvider>,
    current: RwLock<Arc<CertifiedKey>>,
}

impl ReloadableCert {
    fn new(
        cert_path: &str,
        key_path: &str,
        provider: Arc<CryptoProvider>,
    ) -> Result<Arc<Self>, TlsPolicyError> {
        let current = load_certified_key(cert_path, key_path, &provider)?;
        let cert = Arc::new(Self {
            cert_path: cert_path.to_string(),
            key_path: key_path.to_string(),
            provider,
            current: RwLock::new(Arc::new(current)),
        });
        let weak: Weak<Self> = Arc::downgrade(&cert);
        register_reloadable(weak);
        Ok(cert)
    }
}

impl Reloadable for ReloadableCert {
    fn describe(&self) -> String {
        format!("cert {}", self.cert_path)
    }

    fn reload(&self) -> Result<(), TlsPolicyError> {
        let next = load_certified_key(&self.cert_path, &self.key_path, &self.provider)?;
        *self.current.write().unwrap() = Arc::new(next);
        Ok(())
    }
}

/// The client pair of outgoing gRPC connections, as the PEM that tonic takes.
/// Re-read on `reload_all`; a new connection presents the current pair.
pub struct ReloadableIdentity {
    cert_path: String,
    key_path: String,
    provider: CryptoProvider,
    current: RwLock<Identity>,
}

impl ReloadableIdentity {
    pub fn new(cert_path: &str, key_path: &str) -> Result<Arc<Self>, TlsPolicyError> {
        let provider = seaweed_common::tls::crypto_provider();
        let current = load_identity(cert_path, key_path, &provider)?;
        let identity = Arc::new(Self {
            cert_path: cert_path.to_string(),
            key_path: key_path.to_string(),
            provider,
            current: RwLock::new(current),
        });
        let weak: Weak<Self> = Arc::downgrade(&identity);
        register_reloadable(weak);
        Ok(identity)
    }

    pub fn current(&self) -> Identity {
        self.current.read().unwrap().clone()
    }
}

/// Without the pair: tonic's `Identity` prints the private key.
impl fmt::Debug for ReloadableIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReloadableIdentity")
            .field("cert_path", &self.cert_path)
            .field("key_path", &self.key_path)
            .finish_non_exhaustive()
    }
}

impl Reloadable for ReloadableIdentity {
    fn describe(&self) -> String {
        format!("cert {}", self.cert_path)
    }

    fn reload(&self) -> Result<(), TlsPolicyError> {
        let next = load_identity(&self.cert_path, &self.key_path, &self.provider)?;
        *self.current.write().unwrap() = next;
        Ok(())
    }
}

/// Verifies client certificates against the CA file read from disk and re-reads
/// it on `reload_all`, mirroring Go's AttachReloadingClientCAs.
#[derive(Debug)]
struct ReloadableClientCa {
    ca_path: String,
    provider: Arc<CryptoProvider>,
    current: RwLock<Arc<dyn ClientCertVerifier>>,
}

impl ReloadableClientCa {
    fn new(ca_path: &str, provider: Arc<CryptoProvider>) -> Result<Arc<Self>, TlsPolicyError> {
        let current = load_client_verifier(ca_path, &provider)?;
        let ca = Arc::new(Self {
            ca_path: ca_path.to_string(),
            provider,
            current: RwLock::new(current),
        });
        let weak: Weak<Self> = Arc::downgrade(&ca);
        register_reloadable(weak);
        Ok(ca)
    }

    fn current(&self) -> Arc<dyn ClientCertVerifier> {
        self.current.read().unwrap().clone()
    }
}

impl Reloadable for ReloadableClientCa {
    fn describe(&self) -> String {
        format!("CA {}", self.ca_path)
    }

    fn reload(&self) -> Result<(), TlsPolicyError> {
        let next = load_client_verifier(&self.ca_path, &self.provider)?;
        *self.current.write().unwrap() = next;
        Ok(())
    }
}

impl ClientCertVerifier for ReloadableClientCa {
    /// None: the names borrow from `self`, and a CA that is added later would
    /// be missing. Clients then offer the certificate they have.
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> Result<ClientCertVerified, rustls::Error> {
        self.current()
            .verify_client_cert(end_entity, intermediates, now)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.current().verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.current().verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.current().supported_verify_schemes()
    }
}

fn load_client_verifier(
    ca_path: &str,
    provider: &Arc<CryptoProvider>,
) -> Result<Arc<dyn ClientCertVerifier>, TlsPolicyError> {
    let roots = read_root_store(ca_path)?;
    WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider.clone())
        .build()
        .map_err(|e| TlsPolicyError(format!("build client verifier failed: {}", e)))
}

/// Verifies servers against the web PKI roots and the CA file read from disk,
/// and re-reads the file on `reload_all`.
#[derive(Debug)]
struct ReloadableServerCa {
    ca_path: String,
    provider: Arc<CryptoProvider>,
    current: RwLock<Arc<WebPkiServerVerifier>>,
}

impl ReloadableServerCa {
    fn new(ca_path: &str, provider: Arc<CryptoProvider>) -> Result<Arc<Self>, TlsPolicyError> {
        let current = load_server_verifier(ca_path, &provider)?;
        let ca = Arc::new(Self {
            ca_path: ca_path.to_string(),
            provider,
            current: RwLock::new(current),
        });
        let weak: Weak<Self> = Arc::downgrade(&ca);
        register_reloadable(weak);
        Ok(ca)
    }

    fn current(&self) -> Arc<WebPkiServerVerifier> {
        self.current.read().unwrap().clone()
    }
}

impl Reloadable for ReloadableServerCa {
    fn describe(&self) -> String {
        format!("CA {}", self.ca_path)
    }

    fn reload(&self) -> Result<(), TlsPolicyError> {
        let next = load_server_verifier(&self.ca_path, &self.provider)?;
        *self.current.write().unwrap() = next;
        Ok(())
    }
}

impl ServerCertVerifier for ReloadableServerCa {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        self.current().verify_server_cert(
            end_entity,
            intermediates,
            server_name,
            ocsp_response,
            now,
        )
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.current().verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.current().verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.current().supported_verify_schemes()
    }
}

fn web_pki_roots() -> RootCertStore {
    webpki_roots::TLS_SERVER_ROOTS.iter().cloned().collect()
}

fn load_server_verifier(
    ca_path: &str,
    provider: &Arc<CryptoProvider>,
) -> Result<Arc<WebPkiServerVerifier>, TlsPolicyError> {
    let mut roots = web_pki_roots();
    roots.extend(read_root_store(ca_path)?.roots);
    WebPkiServerVerifier::builder_with_provider(Arc::new(roots), provider.clone())
        .build()
        .map_err(|e| TlsPolicyError(format!("build server verifier failed: {}", e)))
}

impl ResolvesServerCert for ReloadableCert {
    fn resolve(&self, _client_hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(self.current.read().unwrap().clone())
    }
}

impl ResolvesClientCert for ReloadableCert {
    fn resolve(
        &self,
        _root_hint_subjects: &[&[u8]],
        _sigschemes: &[SignatureScheme],
    ) -> Option<Arc<CertifiedKey>> {
        Some(self.current.read().unwrap().clone())
    }

    fn has_certs(&self) -> bool {
        true
    }
}

fn load_certified_key(
    cert_path: &str,
    key_path: &str,
    provider: &CryptoProvider,
) -> Result<CertifiedKey, TlsPolicyError> {
    let (cert_pem, key_pem) = read_pem_pair(cert_path, key_path)?;
    parse_certified_key(cert_path, &cert_pem, key_path, &key_pem, provider)
}

fn load_identity(
    cert_path: &str,
    key_path: &str,
    provider: &CryptoProvider,
) -> Result<Identity, TlsPolicyError> {
    let (cert_pem, key_pem) = read_pem_pair(cert_path, key_path)?;
    parse_certified_key(cert_path, &cert_pem, key_path, &key_pem, provider)?;
    Ok(Identity::from_pem(cert_pem, key_pem))
}

fn read_pem_pair(cert_path: &str, key_path: &str) -> Result<(Vec<u8>, Vec<u8>), TlsPolicyError> {
    let cert_pem = std::fs::read(cert_path).map_err(|e| {
        TlsPolicyError(format!(
            "Failed to read TLS cert file '{}': {}",
            cert_path, e
        ))
    })?;
    let key_pem = std::fs::read(key_path).map_err(|e| {
        TlsPolicyError(format!("Failed to read TLS key file '{}': {}", key_path, e))
    })?;
    Ok((cert_pem, key_pem))
}

fn parse_certified_key(
    cert_path: &str,
    cert_pem: &[u8],
    key_path: &str,
    key_pem: &[u8],
    provider: &CryptoProvider,
) -> Result<CertifiedKey, TlsPolicyError> {
    let cert_chain = parse_cert_chain(cert_path, cert_pem)?;
    let private_key = parse_private_key(key_path, key_pem)?;
    CertifiedKey::from_der(cert_chain, private_key, provider).map_err(|e| {
        TlsPolicyError(format!(
            "load TLS cert '{}' and key '{}' failed: {}",
            cert_path, key_path, e
        ))
    })
}

/// Re-reads the cert/key and CA files of every live TLS server and client
/// config.
/// A file that fails to load keeps the previous one in use.
pub fn reload_all() {
    // Held to the end, so that an overlapping call cannot store older files last.
    let mut reloadables = RELOADABLES.lock().unwrap();
    reloadables.retain(|r| r.strong_count() > 0);
    for reloadable in reloadables.iter().filter_map(Weak::upgrade) {
        match reloadable.reload() {
            Ok(()) => tracing::info!("reloaded TLS {}", reloadable.describe()),
            Err(e) => tracing::warn!("keeping TLS {}: {}", reloadable.describe(), e),
        }
    }
}

fn parse_cert_chain(
    cert_path: &str,
    mut cert_pem: &[u8],
) -> Result<Vec<CertificateDer<'static>>, TlsPolicyError> {
    rustls_pemfile::certs(&mut cert_pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| {
            TlsPolicyError(format!(
                "Failed to parse TLS cert PEM '{}': {}",
                cert_path, e
            ))
        })
}

fn parse_private_key(
    key_path: &str,
    mut key_pem: &[u8],
) -> Result<PrivateKeyDer<'static>, TlsPolicyError> {
    rustls_pemfile::private_key(&mut key_pem)
        .map_err(|e| TlsPolicyError(format!("Failed to parse TLS key PEM '{}': {}", key_path, e)))?
        .ok_or_else(|| TlsPolicyError(format!("No private key found in '{}'", key_path)))
}

fn read_root_store(ca_path: &str) -> Result<RootCertStore, TlsPolicyError> {
    let ca_pem = std::fs::read(ca_path)
        .map_err(|e| TlsPolicyError(format!("Failed to read TLS CA file '{}': {}", ca_path, e)))?;
    let ca_certs = rustls_pemfile::certs(&mut &ca_pem[..])
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| TlsPolicyError(format!("Failed to parse TLS CA PEM '{}': {}", ca_path, e)))?;
    let mut roots = RootCertStore::empty();
    for cert in ca_certs {
        roots
            .add(cert)
            .map_err(|e| TlsPolicyError(format!("Failed to add CA cert '{}': {}", ca_path, e)))?;
    }
    if roots.is_empty() {
        return Err(TlsPolicyError(format!(
            "No certificate found in TLS CA file '{}'",
            ca_path
        )));
    }
    Ok(roots)
}

/// The process's provider (see `seaweed_common::tls::crypto_provider`) with
/// `tls.cipher_suites` applied. In FIPS mode a configured suite outside the
/// FIPS list is an error, so the setting cannot widen what the mode allows.
fn build_crypto_provider(policy: &TlsPolicy) -> Result<Arc<CryptoProvider>, TlsPolicyError> {
    build_crypto_provider_for(seaweed_common::fips::process_mode(), policy)
}

fn build_crypto_provider_for(
    mode: seaweed_common::fips::FipsMode,
    policy: &TlsPolicy,
) -> Result<Arc<CryptoProvider>, TlsPolicyError> {
    let mut provider = seaweed_common::tls::provider_for(mode);
    if mode.is_fips() {
        refuse_non_fips_cipher_suites(mode, &policy.cipher_suites)?;
    }
    let cipher_suites = parse_cipher_suites(&provider.cipher_suites, &policy.cipher_suites)?;
    if !cipher_suites.is_empty() {
        provider.cipher_suites = cipher_suites;
    }
    Ok(Arc::new(provider))
}

/// Errors naming the first suite in `value` (`tls.cipher_suites`) that rustls
/// implements but FIPS mode does not allow, such as ChaCha20-Poly1305.
fn refuse_non_fips_cipher_suites(
    mode: seaweed_common::fips::FipsMode,
    value: &str,
) -> Result<(), TlsPolicyError> {
    for name in value.split(',').map(str::trim).filter(|n| !n.is_empty()) {
        if let Ok(suite) = parse_cipher_suite_name(name)
            && !seaweed_common::tls::FIPS_CIPHER_SUITES.contains(&suite)
        {
            return Err(TlsPolicyError(format!(
                "tls.cipher_suites names '{}', which FIPS mode {} does not allow",
                name, mode
            )));
        }
    }
    Ok(())
}

pub fn build_supported_versions(
    policy: &TlsPolicy,
) -> Result<Vec<&'static SupportedProtocolVersion>, TlsPolicyError> {
    let min_version = parse_go_tls_version(&policy.min_version)?;
    let max_version = parse_go_tls_version(&policy.max_version)?;
    let versions = [&rustls::version::TLS13, &rustls::version::TLS12]
        .into_iter()
        .filter(|version| {
            let current = go_tls_version_for_supported(version);
            min_version.map(|min| current >= min).unwrap_or(true)
                && max_version.map(|max| current <= max).unwrap_or(true)
        })
        .collect::<Vec<_>>();

    if versions.is_empty() {
        return Err(TlsPolicyError(format!(
            "TLS version range min='{}' max='{}' is unsupported by rustls",
            policy.min_version, policy.max_version
        )));
    }

    Ok(versions)
}

fn parse_go_tls_version(value: &str) -> Result<Option<GoTlsVersion>, TlsPolicyError> {
    match value.trim() {
        "" => Ok(None),
        "SSLv3" => Ok(Some(GoTlsVersion::Ssl3)),
        "TLS 1.0" => Ok(Some(GoTlsVersion::Tls10)),
        "TLS 1.1" => Ok(Some(GoTlsVersion::Tls11)),
        "TLS 1.2" => Ok(Some(GoTlsVersion::Tls12)),
        "TLS 1.3" => Ok(Some(GoTlsVersion::Tls13)),
        other => Err(TlsPolicyError(format!("invalid TLS version {}", other))),
    }
}

fn parse_cipher_suites(
    available: &[SupportedCipherSuite],
    value: &str,
) -> Result<Vec<SupportedCipherSuite>, TlsPolicyError> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }

    trimmed
        .split(',')
        .map(|name| {
            let suite = parse_cipher_suite_name(name.trim())?;
            available
                .iter()
                .copied()
                .find(|candidate| candidate.suite() == suite)
                .ok_or_else(|| {
                    TlsPolicyError(format!(
                        "TLS cipher suite '{}' is unsupported by the Rust implementation",
                        name.trim()
                    ))
                })
        })
        .collect()
}

fn parse_cipher_suite_name(value: &str) -> Result<CipherSuite, TlsPolicyError> {
    match value {
        "TLS_AES_128_GCM_SHA256" => Ok(CipherSuite::TLS13_AES_128_GCM_SHA256),
        "TLS_AES_256_GCM_SHA384" => Ok(CipherSuite::TLS13_AES_256_GCM_SHA384),
        "TLS_CHACHA20_POLY1305_SHA256" => Ok(CipherSuite::TLS13_CHACHA20_POLY1305_SHA256),
        "TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256" => {
            Ok(CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256)
        }
        "TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384" => {
            Ok(CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384)
        }
        "TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256" => {
            Ok(CipherSuite::TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256)
        }
        "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256" => {
            Ok(CipherSuite::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256)
        }
        "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384" => {
            Ok(CipherSuite::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384)
        }
        "TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256" => {
            Ok(CipherSuite::TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256)
        }
        other => Err(TlsPolicyError(format!(
            "TLS cipher suite '{}' is unsupported by the Rust implementation",
            other
        ))),
    }
}

pub(crate) fn parse_common_name(cert: &CertificateDer<'_>) -> Result<String, TlsPolicyError> {
    let (_, certificate) = X509Certificate::from_der(cert.as_ref())
        .map_err(|e| TlsPolicyError(format!("parse X.509 certificate failed: {}", e)))?;
    subject_common_name(&certificate)
}

/// Whether the certificate holds a common name that `parse_common_name` leaves
/// out, like Go's hasUnreadableCommonName.
pub(crate) fn has_unreadable_common_name(cert: &CertificateDer<'_>) -> bool {
    let Ok((_, certificate)) = X509Certificate::from_der(cert.as_ref()) else {
        return true;
    };
    subject_common_names(&certificate).map_or(true, |names| names.contains(&None))
}

/// Go's Subject.CommonName: the last CN of the subject that can be decoded.
fn subject_common_name(certificate: &X509Certificate<'_>) -> Result<String, TlsPolicyError> {
    Ok(subject_common_names(certificate)?
        .into_iter()
        .flatten()
        .last()
        .unwrap_or_default())
}

/// Every CN of the subject, None for one that cannot be decoded. Reads the
/// certificate's bytes, because `X509Name` and its `as_raw` silently end at an
/// RDN that it cannot parse.
fn subject_common_names(
    certificate: &X509Certificate<'_>,
) -> Result<Vec<Option<String>>, TlsPolicyError> {
    let invalid = |e: String| TlsPolicyError(format!("parse X.509 subject failed: {}", e));
    let tbs: &[u8] = certificate.tbs_certificate.as_ref();
    let start = certificate.subject().as_raw().as_ptr() as usize - tbs.as_ptr() as usize;
    let (_, subject) = Any::from_der(&tbs[start..]).map_err(|e| invalid(e.to_string()))?;
    let mut names = Vec::new();
    let mut rdns = subject.data;
    while !rdns.is_empty() {
        let (rest, rdn) = Any::from_der(rdns).map_err(|e| invalid(e.to_string()))?;
        rdn.tag()
            .assert_eq(Tag::Set)
            .map_err(|e| invalid(e.to_string()))?;
        rdns = rest;
        let mut attributes = rdn.data;
        while !attributes.is_empty() {
            let (rest, attribute) =
                AttributeTypeAndValue::from_der(attributes).map_err(|e| invalid(e.to_string()))?;
            attributes = rest;
            if *attribute.attr_type() == OID_X509_COMMON_NAME {
                names.push(decode_directory_string(&attribute));
            }
        }
    }
    Ok(names)
}

/// The string types that Go's parseASN1String decodes: T61String as Latin-1,
/// BMPString as UCS-2 with an optional terminator.
fn decode_directory_string(attribute: &AttributeTypeAndValue<'_>) -> Option<String> {
    let value = attribute.attr_value();
    if !value.header.is_universal() || value.header.is_constructed() {
        return None;
    }
    match value.tag() {
        Tag::T61String => Some(value.data.iter().copied().map(char::from).collect()),
        Tag::BmpString if value.data.len() % 2 == 0 => value
            .data
            .strip_suffix(&[0, 0])
            .unwrap_or(value.data)
            .chunks_exact(2)
            .map(|unit| char::from_u32(u16::from_be_bytes([unit[0], unit[1]]).into()))
            .collect(),
        _ => attribute.as_str().ok().map(str::to_string),
    }
}

/// The names a server certificate carries: the common name with the DNS names,
/// and the URIs.
fn server_identities(
    cert: &CertificateDer<'_>,
) -> Result<(Vec<String>, Vec<String>), TlsPolicyError> {
    let (_, certificate) = X509Certificate::from_der(cert.as_ref())
        .map_err(|e| TlsPolicyError(format!("parse X.509 certificate failed: {}", e)))?;
    let mut names = vec![subject_common_name(&certificate)?];
    let mut uris = Vec::new();
    if let Ok(Some(san)) = certificate.subject_alternative_name() {
        for name in &san.value.general_names {
            match name {
                GeneralName::DNSName(dns) => names.push(dns.to_string()),
                // Go's url.Parse lowercases the scheme.
                GeneralName::URI(uri) => uris.push(match uri.split_once(':') {
                    Some((scheme, rest)) => format!("{}:{rest}", scheme.to_ascii_lowercase()),
                    None => uri.to_string(),
                }),
                _ => {}
            }
        }
    }
    Ok((names, uris))
}

fn common_name_is_allowed(
    common_name: &str,
    allowed_common_names: &HashSet<String>,
    allowed_wildcard_domain: &str,
) -> bool {
    allowed_common_names.contains(common_name)
        || wildcard_domain_matches(common_name, allowed_wildcard_domain)
}

// Mirrors the Go wildcard check: the name must end with the domain, carry a
// non-empty label in front of it, and be a valid DNS name so a CA-signed name
// like ".example.com" cannot satisfy the suffix check. A leading "*." label
// is allowed so wildcard certs keep matching. One trailing root dot is
// ignored on both sides so absolute DNS names still match.
fn wildcard_domain_matches(name: &str, wildcard_domain: &str) -> bool {
    let name = name.strip_suffix('.').unwrap_or(name);
    let wildcard_domain = wildcard_domain.strip_suffix('.').unwrap_or(wildcard_domain);
    if wildcard_domain.is_empty()
        || name.len() <= wildcard_domain.len()
        || !name.ends_with(wildcard_domain)
    {
        return false;
    }
    if !wildcard_domain.starts_with('.')
        && name.as_bytes()[name.len() - wildcard_domain.len() - 1] != b'.'
    {
        return false;
    }
    is_domain_name(name.strip_prefix("*.").unwrap_or(name))
}

// Mirrors Go's net.IsDomainName: non-empty labels of letters, digits, '-',
// '_', each up to 63 chars and not '-'-edged, with at least one non-digit so
// a bare IP cannot pass a domain wildcard.
fn is_domain_name(name: &str) -> bool {
    if name.is_empty() || name.len() > 253 {
        return false;
    }
    let mut non_numeric = false;
    let valid = name.split('.').all(|label| {
        non_numeric |= label.bytes().any(|c| !c.is_ascii_digit());
        !label.is_empty()
            && label.len() <= 63
            && !label.starts_with('-')
            && !label.ends_with('-')
            && label
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_')
    });
    valid && non_numeric
}

fn go_tls_version_for_supported(version: &SupportedProtocolVersion) -> GoTlsVersion {
    match version.version {
        rustls::ProtocolVersion::TLSv1_2 => GoTlsVersion::Tls12,
        rustls::ProtocolVersion::TLSv1_3 => GoTlsVersion::Tls13,
        _ => unreachable!("rustls only exposes TLS 1.2 and 1.3"),
    }
}

#[cfg(test)]
mod tests {
    use super::{
        GrpcServerAuthPolicy, Reloadable, ReloadableCert, ReloadableClientCa, TlsPolicy,
        build_crypto_provider_for, build_grpc_server_verifier, build_rustls_client_config,
        build_rustls_server_config, build_supported_versions, common_name_is_allowed,
        install_default_crypto_provider, parse_cipher_suites, reload_all, server_identities,
    };
    use crate::server::grpc_client::tests::{CA_PEM, COMPONENT_CERT_PEM, COMPONENT_KEY_PEM};
    use rustls::crypto::aws_lc_rs;
    use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
    use rustls::server::danger::ClientCertVerifier;
    use seaweed_common::fips::FipsMode;
    use std::collections::HashSet;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};
    use x509_parser::prelude::{FromDer, X509Certificate};

    #[test]
    fn test_build_supported_versions_defaults_to_tls12_and_tls13() {
        let versions = build_supported_versions(&TlsPolicy::default()).unwrap();
        assert_eq!(
            versions,
            vec![&rustls::version::TLS13, &rustls::version::TLS12]
        );
    }

    #[test]
    fn test_build_supported_versions_filters_to_tls13() {
        let versions = build_supported_versions(&TlsPolicy {
            min_version: "TLS 1.3".to_string(),
            max_version: "TLS 1.3".to_string(),
            cipher_suites: String::new(),
        })
        .unwrap();
        assert_eq!(versions, vec![&rustls::version::TLS13]);
    }

    #[test]
    fn test_build_supported_versions_rejects_unsupported_legacy_range() {
        let err = build_supported_versions(&TlsPolicy {
            min_version: "TLS 1.0".to_string(),
            max_version: "TLS 1.1".to_string(),
            cipher_suites: String::new(),
        })
        .unwrap_err();
        assert!(err.to_string().contains("unsupported by rustls"));
    }

    #[test]
    fn test_parse_cipher_suites_accepts_go_names() {
        let cipher_suites = parse_cipher_suites(
            &aws_lc_rs::default_provider().cipher_suites,
            "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,TLS_AES_128_GCM_SHA256",
        )
        .unwrap();
        assert_eq!(cipher_suites.len(), 2);
    }

    #[test]
    fn test_fips_mode_refuses_a_configured_chacha20_suite() {
        let policy = |suites: &str| TlsPolicy {
            cipher_suites: suites.to_string(),
            ..TlsPolicy::default()
        };
        let err = build_crypto_provider_for(
            FipsMode::On,
            &policy("TLS_AES_128_GCM_SHA256,TLS_CHACHA20_POLY1305_SHA256"),
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "tls.cipher_suites names 'TLS_CHACHA20_POLY1305_SHA256', which FIPS mode on does not allow"
        );
        let provider = build_crypto_provider_for(
            FipsMode::Strict,
            &policy("TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,TLS_AES_128_GCM_SHA256"),
        )
        .unwrap();
        assert_eq!(provider.cipher_suites.len(), 2);
        let off = build_crypto_provider_for(FipsMode::Off, &policy("TLS_CHACHA20_POLY1305_SHA256"));
        if seaweed_common::fips::VALIDATED_MODULE {
            assert!(off.is_err(), "the AWS-LC FIPS module has no ChaCha20");
        } else {
            assert_eq!(off.unwrap().cipher_suites.len(), 1);
        }
    }

    #[test]
    fn test_fips_mode_provider_drops_chacha20_and_x25519() {
        let provider = build_crypto_provider_for(FipsMode::On, &TlsPolicy::default()).unwrap();
        assert!(
            provider
                .cipher_suites
                .iter()
                .all(|s| s.suite() != rustls::CipherSuite::TLS13_CHACHA20_POLY1305_SHA256)
        );
        assert!(
            provider
                .kx_groups
                .iter()
                .all(|g| g.name() != rustls::NamedGroup::X25519)
        );
        let default = build_crypto_provider_for(FipsMode::Off, &TlsPolicy::default()).unwrap();
        assert_eq!(
            default.cipher_suites.len(),
            aws_lc_rs::default_provider().cipher_suites.len()
        );
    }

    #[test]
    fn test_common_name_is_allowed_matches_exact_and_wildcard() {
        let allowed_common_names =
            HashSet::from([String::from("volume-a.internal"), String::from("worker-7")]);
        assert!(common_name_is_allowed(
            "volume-a.internal",
            &allowed_common_names,
            "",
        ));
        assert!(common_name_is_allowed(
            "node.prod.example.com",
            &allowed_common_names,
            ".example.com",
        ));
        assert!(common_name_is_allowed(
            "node.example.com.",
            &allowed_common_names,
            ".example.com",
        ));
        assert!(common_name_is_allowed(
            "node.example.com.",
            &allowed_common_names,
            ".example.com.",
        ));
        assert!(!common_name_is_allowed(
            "node.example.com..",
            &allowed_common_names,
            ".example.com",
        ));
        assert!(!common_name_is_allowed(
            "node..example.com.",
            &allowed_common_names,
            ".example.com",
        ));
        assert!(!common_name_is_allowed(
            "node.prod.other.net",
            &allowed_common_names,
            ".example.com",
        ));
        assert!(!common_name_is_allowed(
            ".example.com",
            &allowed_common_names,
            ".example.com",
        ));
        assert!(!common_name_is_allowed(
            "node..example.com",
            &allowed_common_names,
            ".example.com",
        ));
        assert!(!common_name_is_allowed(
            "badexample.com",
            &allowed_common_names,
            "example.com",
        ));
        assert!(common_name_is_allowed(
            "*.example.com",
            &allowed_common_names,
            ".example.com",
        ));
    }

    // Two unrelated self-signed localhost pairs used to rotate the files.
    const FIRST_CERT_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBizCCATGgAwIBAgIUauDdiWDFpHLXr8Xtf8s4d4f394kwCgYIKoZIzj0EAwIw\nEDEOMAwGA1UEAwwFZmlyc3QwHhcNMjYxMTI3MjEzMDExWhcNMzYxMTI0MjEzMDEx\nWjAQMQ4wDAYDVQQDDAVmaXJzdDBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABNH8\nYX6HlRaup0oiSFzhG2Vei3ffH8gX3JLYsa7GkwebmplCYvTEQIE/2lRyBy2t10k4\n9LCQl/5UXqPSGtxClsWjaTBnMB0GA1UdDgQWBBQka2xHibxVJIsJUgcjCzX08XB/\nsDAfBgNVHSMEGDAWgBQka2xHibxVJIsJUgcjCzX08XB/sDAPBgNVHRMBAf8EBTAD\nAQH/MBQGA1UdEQQNMAuCCWxvY2FsaG9zdDAKBggqhkjOPQQDAgNIADBFAiEAo5fC\nW8S7MfBHy+pa0T6eWzx3bkJx/p8EazaH2QL0bPoCIHmCoQocMMjGHWC4VvvxazeJ\nQjV6OINpIcehqJIeHEk7\n-----END CERTIFICATE-----\n";
    const FIRST_KEY_PEM: &str = "-----BEGIN PRIVATE KEY-----\nMIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgBKOApzLisI0tXK5d\nYxiPB4BJhegPo67l3teNjLzJKIShRANCAATR/GF+h5UWrqdKIkhc4RtlXot33x/I\nF9yS2LGuxpMHm5qZQmL0xECBP9pUcgctrddJOPSwkJf+VF6j0hrcQpbF\n-----END PRIVATE KEY-----\n";
    const SECOND_CERT_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBjjCCATOgAwIBAgIUKaOd+9Eypm1Iomu9vkP70b/92bswCgYIKoZIzj0EAwIw\nETEPMA0GA1UEAwwGc2Vjb25kMB4XDTI2MTEyNzIxMzAxMVoXDTM2MTEyNDIxMzAx\nMVowETEPMA0GA1UEAwwGc2Vjb25kMFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAE\nqbQV86SqTM3nyKlr5jFjhZ0hjZuMemeXomV7OPcZSVovXCfHlZsuaQAXzaOZNtrd\nU2FbpFxcGXVYw+K2f1NoDaNpMGcwHQYDVR0OBBYEFDMw3Xj86fk1HYTSk4VQBQ3N\nhwkkMB8GA1UdIwQYMBaAFDMw3Xj86fk1HYTSk4VQBQ3NhwkkMA8GA1UdEwEB/wQF\nMAMBAf8wFAYDVR0RBA0wC4IJbG9jYWxob3N0MAoGCCqGSM49BAMCA0kAMEYCIQCO\nucyTGgXImXfmbDF404yiBExWDoiLdgecAeN65DtZwgIhANqJtBqN5KL/FAfdKtit\nPaDLh5HHPhJNbXinIz/7a6Nf\n-----END CERTIFICATE-----\n";
    const SECOND_KEY_PEM: &str = "-----BEGIN PRIVATE KEY-----\nMIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgTqvWMTK2wl1pB63u\nnJoiarARgNRRoTcULqrG8OkrvTahRANCAASptBXzpKpMzefIqWvmMWOFnSGNm4x6\nZ5eiZXs49xlJWi9cJ8eVmy5pABfNo5k22t1TYVukXFwZdVjD4rZ/U2gN\n-----END PRIVATE KEY-----\n";

    fn write_pair(dir: &tempfile::TempDir, cert: &str, key: &str) -> (String, String) {
        let cert_path = dir.path().join("tls.crt");
        let key_path = dir.path().join("tls.key");
        std::fs::write(&cert_path, cert).unwrap();
        std::fs::write(&key_path, key).unwrap();
        (
            cert_path.to_string_lossy().into_owned(),
            key_path.to_string_lossy().into_owned(),
        )
    }

    /// Go's advancedtls options of weed's gRPC clients, rule by rule.
    #[test]
    fn test_grpc_server_verifier_checks_what_go_checks() {
        install_default_crypto_provider();
        let dir = tempfile::TempDir::new().unwrap();
        let ca = dir.path().join("ca.pem");
        let accepts = |ca_pem: &str, policy: &GrpcServerAuthPolicy, dialed: &str| {
            std::fs::write(&ca, ca_pem).unwrap();
            build_grpc_server_verifier(ca.to_str().unwrap(), policy)
                .unwrap()
                .verify_server_cert(
                    &CertificateDer::from(leaf_der(COMPONENT_CERT_PEM)),
                    &[],
                    &ServerName::try_from(dialed.to_string()).unwrap(),
                    &[],
                    UnixTime::now(),
                )
                .is_ok()
        };
        let any = GrpcServerAuthPolicy::default();
        let host = GrpcServerAuthPolicy {
            verify_host: true,
            ..Default::default()
        };
        let names = |names: &str| GrpcServerAuthPolicy {
            allowed_common_names: names.to_string(),
            ..Default::default()
        };
        let domain = |domain: &str| GrpcServerAuthPolicy {
            allowed_wildcard_domain: domain.to_string(),
            ..Default::default()
        };

        assert!(accepts(CA_PEM, &any, "127.0.0.1"));
        assert!(!accepts(FIRST_CERT_PEM, &any, "127.0.0.1"), "another CA");
        assert!(!accepts(CA_PEM, &host, "127.0.0.1"));
        assert!(accepts(CA_PEM, &host, "master01.dev"));
        for (policy, ok) in [
            (names("volume01.dev, master01.dev"), true),
            (names("volume01.dev"), false),
            (names("spiffe://cluster/master"), true),
            (domain(".dev"), true),
            (domain(".prod"), false),
            // the URI ends in it, but is not a name under it
            (domain("cluster/master"), false),
        ] {
            assert_eq!(accepts(CA_PEM, &policy, "127.0.0.1"), ok, "{policy:?}");
        }

        let mut unapplied = GrpcServerAuthPolicy {
            unapplied_allowlist: Some("grpc.volume.master_allowed_server_commonnames".into()),
            ..Default::default()
        };
        let err = build_grpc_server_verifier(ca.to_str().unwrap(), &unapplied).unwrap_err();
        assert!(err.0.contains("master_allowed_server_commonnames is set"));
        unapplied.allowed_common_names = "master01.dev".into();
        assert!(accepts(CA_PEM, &unapplied, "127.0.0.1"));
    }

    #[test]
    fn test_server_identity_uses_the_last_common_name() {
        const TWO_CN_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBpjCCAU2gAwIBAgIUWUgoi3RI9VxYnXr/TjJLYddd+9gwCgYIKoZIzj0EAwIw\nKDEPMA0GA1UEAwwGbGVnYWN5MRUwEwYDVQQDDAxtYXN0ZXIwMS5kZXYwIBcNMjYx\nMjI3MTcxOTI1WhgPMjEyNjEyMDMxNzE5MjVaMCgxDzANBgNVBAMMBmxlZ2FjeTEV\nMBMGA1UEAwwMbWFzdGVyMDEuZGV2MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAE\nVSXMsHoCDv1jAwtlQwHBOqB4PsdCpAuA7GsnVJT6xq/lXAc5cJ/Ji7zAXi2GMe61\nEOgDKTpoYDpm3MHZAdQoWqNTMFEwHQYDVR0OBBYEFOqyu0yrywWwcwvo/fYVt8cx\n7CINMB8GA1UdIwQYMBaAFOqyu0yrywWwcwvo/fYVt8cx7CINMA8GA1UdEwEB/wQF\nMAMBAf8wCgYIKoZIzj0EAwIDRwAwRAIhAPPry63ccT/QHTrjl0mSP2xucxd2YyBU\nGYNqRvsxNSsjAh8tGGmoEjqWR1b/7Laf0Ojp+7go5Grs6Oig27TmIus2\n-----END CERTIFICATE-----\n";
        let cert = CertificateDer::from(leaf_der(TWO_CN_PEM));
        assert_eq!(server_identities(&cert).unwrap().0, vec!["master01.dev"]);
    }

    #[test]
    fn test_server_identity_uri_scheme_is_lowercased() {
        const URI_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBoTCCAUegAwIBAgIUNtvtiGnyBE0olwkGz4P0wGZfTuEwCgYIKoZIzj0EAwIw\nEzERMA8GA1UEAwwIdm9sdW1lMDEwIBcNMjYxMjI3MTczMjQ4WhgPMjEyNjEyMDMx\nNzMyNDhaMBMxETAPBgNVBAMMCHZvbHVtZTAxMFkwEwYHKoZIzj0CAQYIKoZIzj0D\nAQcDQgAE9DOpRS8RuIPnV3OgZbawGn9mqRYx16df9xC+F3Ggp3THsd9WFf0UFG/l\nzz+elSg1VhGGaZIVMqi6LkC3VsDoBqN3MHUwHQYDVR0OBBYEFIOvWQKFgyDnI+Qa\nY5moKLDE5dnGMB8GA1UdIwQYMBaAFIOvWQKFgyDnI+QaY5moKLDE5dnGMA8GA1Ud\nEwEB/wQFMAMBAf8wIgYDVR0RBBswGYYXU1BJRkZFOi8vY2x1c3Rlci9NYXN0ZXIw\nCgYIKoZIzj0EAwIDSAAwRQIhAMghuYkBNrnvFLu49Eyh6cUsj+CgEfhsXTz3MppU\nE39OAiANOUy/rxowmnmXDF+6vnxkO51mpN4fTFSQFprMv6RZ3Q==\n-----END CERTIFICATE-----\n";
        let cert = CertificateDer::from(leaf_der(URI_PEM));
        assert_eq!(
            server_identities(&cert).unwrap().1,
            vec!["spiffe://cluster/Master"]
        );
    }

    fn leaf_der(pem: &str) -> Vec<u8> {
        rustls_pemfile::certs(&mut pem.as_bytes())
            .next()
            .unwrap()
            .unwrap()
            .to_vec()
    }

    fn served_leaf(cert: &ReloadableCert) -> Vec<u8> {
        cert.current.read().unwrap().cert[0].to_vec()
    }

    #[test]
    fn test_reload_all_serves_the_rotated_pair() {
        let dir = tempfile::tempdir().unwrap();
        let (cert_path, key_path) = write_pair(&dir, FIRST_CERT_PEM, FIRST_KEY_PEM);
        let cert = ReloadableCert::new(
            &cert_path,
            &key_path,
            Arc::new(aws_lc_rs::default_provider()),
        )
        .unwrap();
        assert_eq!(served_leaf(&cert), leaf_der(FIRST_CERT_PEM));

        write_pair(&dir, SECOND_CERT_PEM, SECOND_KEY_PEM);
        reload_all();
        assert_eq!(served_leaf(&cert), leaf_der(SECOND_CERT_PEM));
    }

    /// Reads `file`, then stores it; slow while the file is old.
    struct SlowReload {
        file: AtomicU32,
        stored: AtomicU32,
        old_read: std::sync::mpsc::SyncSender<()>,
    }

    impl Reloadable for SlowReload {
        fn describe(&self) -> String {
            "slow".to_string()
        }

        fn reload(&self) -> Result<(), super::TlsPolicyError> {
            let read = self.file.load(Ordering::SeqCst);
            if read == 1 {
                let _ = self.old_read.try_send(());
                std::thread::sleep(std::time::Duration::from_millis(200));
            }
            self.stored.store(read, Ordering::SeqCst);
            Ok(())
        }
    }

    #[test]
    fn test_overlapping_reload_all_keeps_the_newest_files() {
        let (old_read, wait_old_read) = std::sync::mpsc::sync_channel(1);
        let slow = Arc::new(SlowReload {
            file: AtomicU32::new(1),
            stored: AtomicU32::new(0),
            old_read,
        });
        let weak: std::sync::Weak<SlowReload> = Arc::downgrade(&slow);
        super::register_reloadable(weak);
        let first = std::thread::spawn(reload_all);
        wait_old_read.recv().unwrap();

        slow.file.store(2, Ordering::SeqCst);
        reload_all();
        first.join().unwrap();
        assert_eq!(slow.stored.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn test_reload_keeps_the_previous_pair_when_the_files_are_bad() {
        let dir = tempfile::tempdir().unwrap();
        let (cert_path, key_path) = write_pair(&dir, FIRST_CERT_PEM, FIRST_KEY_PEM);
        let cert = ReloadableCert::new(
            &cert_path,
            &key_path,
            Arc::new(aws_lc_rs::default_provider()),
        )
        .unwrap();

        write_pair(&dir, SECOND_CERT_PEM, FIRST_KEY_PEM);
        assert!(cert.reload().is_err(), "a key that does not match the cert");
        assert_eq!(served_leaf(&cert), leaf_der(FIRST_CERT_PEM));

        write_pair(&dir, "not a certificate", FIRST_KEY_PEM);
        assert!(cert.reload().is_err(), "a cert file without a certificate");
        assert_eq!(served_leaf(&cert), leaf_der(FIRST_CERT_PEM));
    }

    #[test]
    fn test_reload_all_verifies_clients_against_the_rotated_ca() {
        let dir = tempfile::tempdir().unwrap();
        let ca_path = dir.path().join("ca.crt");
        std::fs::write(&ca_path, FIRST_CERT_PEM).unwrap();
        let ca = ReloadableClientCa::new(
            ca_path.to_str().unwrap(),
            Arc::new(aws_lc_rs::default_provider()),
        )
        .unwrap();
        let trusts = |pem: &str| {
            let der = leaf_der(pem);
            let (_, cert) = X509Certificate::from_der(&der).unwrap();
            let current = ca.current();
            let hints = current.root_hint_subjects();
            hints.len() == 1 && hints[0].as_ref() == cert.subject().as_raw()
        };
        assert!(trusts(FIRST_CERT_PEM));
        assert!(ca.client_auth_mandatory());

        std::fs::write(&ca_path, SECOND_CERT_PEM).unwrap();
        reload_all();
        assert!(trusts(SECOND_CERT_PEM));

        std::fs::write(&ca_path, "not a certificate").unwrap();
        assert!(ca.reload().is_err());
        assert!(trusts(SECOND_CERT_PEM));
    }

    /// Answers every request on a connection of its own, as `master01.dev`.
    async fn serve_https(dir: &tempfile::TempDir) -> std::net::SocketAddr {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (cert, key) = write_pair(dir, COMPONENT_CERT_PEM, COMPONENT_KEY_PEM);
        let config = build_rustls_server_config(&cert, &key, "", &TlsPolicy::default()).unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let (tcp, _) = listener.accept().await.unwrap();
                let Ok(mut tls) = acceptor.accept(tcp).await else {
                    continue;
                };
                let _ = tls.read(&mut [0u8; 4096]).await;
                let answer = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                let _ = tls.write_all(answer).await;
                let _ = tls.shutdown().await;
            }
        });
        addr
    }

    #[tokio::test]
    async fn test_reload_all_verifies_servers_against_the_rotated_ca() {
        let server_dir = tempfile::tempdir().unwrap();
        let addr = serve_https(&server_dir).await;
        let dir = tempfile::tempdir().unwrap();
        let ca_path = dir.path().join("ca.crt");
        std::fs::write(&ca_path, FIRST_CERT_PEM).unwrap();
        let config =
            build_rustls_client_config("", "", ca_path.to_str().unwrap(), FipsMode::Off).unwrap();
        let client = reqwest::Client::builder()
            .no_proxy()
            .resolve("master01.dev", addr)
            .resolve("other.dev", addr)
            .use_preconfigured_tls(config)
            .build()
            .unwrap();
        let trusts = async |host: &str| {
            let url = format!("https://{}:{}/", host, addr.port());
            client.get(url).send().await.is_ok()
        };
        assert!(!trusts("master01.dev").await, "another CA");

        std::fs::write(&ca_path, CA_PEM).unwrap();
        reload_all();
        assert!(trusts("master01.dev").await);
        assert!(!trusts("other.dev").await, "another host");

        for bad in ["", "not a certificate"] {
            std::fs::write(&ca_path, bad).unwrap();
            reload_all();
            assert!(trusts("master01.dev").await, "the previous CA stays");
        }

        std::fs::write(&ca_path, FIRST_CERT_PEM).unwrap();
        reload_all();
        assert!(!trusts("master01.dev").await, "the CA was removed");
    }

    #[test]
    fn test_reload_all_presents_the_rotated_client_pair() {
        let dir = tempfile::tempdir().unwrap();
        let (cert_path, key_path) = write_pair(&dir, FIRST_CERT_PEM, FIRST_KEY_PEM);
        let config = build_rustls_client_config(&cert_path, &key_path, "", FipsMode::Off).unwrap();
        let presented = || {
            let pair = config.client_auth_cert_resolver.resolve(&[], &[]).unwrap();
            pair.cert[0].to_vec()
        };
        assert_eq!(presented(), leaf_der(FIRST_CERT_PEM));

        write_pair(&dir, SECOND_CERT_PEM, SECOND_KEY_PEM);
        reload_all();
        assert_eq!(presented(), leaf_der(SECOND_CERT_PEM));
    }

    #[test]
    fn test_build_rustls_client_config() {
        let dir = tempfile::tempdir().unwrap();
        let (cert, key) = write_pair(&dir, FIRST_CERT_PEM, FIRST_KEY_PEM);
        for mode in [FipsMode::Off, FipsMode::On] {
            let config = build_rustls_client_config(&cert, &key, &cert, mode).unwrap();
            assert_eq!(config.alpn_protocols, vec![b"http/1.1".to_vec()]);
            assert!(config.require_ems || !mode.is_fips());
            assert!(build_rustls_client_config("", "", "", mode).is_ok());
            assert!(build_rustls_client_config(&cert, "", "", mode).is_err());
            assert!(build_rustls_client_config("", "", &key, mode).is_err());
        }
    }

    #[test]
    fn test_build_rustls_server_config_rejects_a_mismatched_pair() {
        let dir = tempfile::tempdir().unwrap();
        let (cert_path, key_path) = write_pair(&dir, SECOND_CERT_PEM, FIRST_KEY_PEM);
        assert!(
            build_rustls_server_config(&cert_path, &key_path, "", &TlsPolicy::default()).is_err()
        );
        write_pair(&dir, SECOND_CERT_PEM, SECOND_KEY_PEM);
        assert!(
            build_rustls_server_config(&cert_path, &key_path, "", &TlsPolicy::default()).is_ok()
        );
    }
}
