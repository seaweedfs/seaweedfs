//! Volume data-plane transport: moves needle bytes to/from volume servers.
//!
//! Everything *above* this — resolving a file's chunks, looking up a volume's
//! locations, assigning a volume for a write — stays in the filer client. A
//! transport only transfers bytes for an already-resolved `fileId` at an
//! already-known location, so it is the single seam where the wire technology
//! lives: HTTP today ([`HttpTransport`]), RDMA (SoftRoCE / real NICs) next.
//!
//! The trait is deliberately narrow (read a range, write a needle) so an RDMA
//! implementation — registered memory regions, queue pairs, one-sided READ —
//! drops in without touching `read.rs` / `write.rs` or the kernel daemon.

use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use bytes::Bytes;
use reqwest::header::{AUTHORIZATION, RANGE};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{DigitallySignedStruct, SignatureScheme};
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VolumeWriteReceipt {
    /// SHA-256 computed by the volume over the bytes it committed. `None`
    /// means the transport/server pair does not advertise that proof.
    pub committed_sha256: Option<String>,
    /// Exact volume endpoint that accepted this commit. Fenced capacity writes
    /// persist it with their ownership receipt so GC can retire the original
    /// writer even after the volume topology changes.
    pub committed_location: Option<String>,
}

/// Transfers needle bytes for a resolved `fileId` + location. Implementations
/// must be cheap to clone/share (wrapped in `Arc`) and safe for concurrent use.
#[async_trait]
pub trait VolumeTransport: Send + Sync {
    /// Read `file_id` from any one of `locations` (`host:port`), optionally the
    /// logical byte range `(offset, len)`. Returns the (server-decompressed)
    /// needle bytes. Implementations should try locations in order until one
    /// succeeds.
    async fn read(
        &self,
        locations: &[String],
        file_id: &str,
        range: Option<(u64, u64)>,
    ) -> Result<Vec<u8>>;

    /// Read with a short-lived exact-FID capability. Transports which cannot
    /// carry read authorization fail closed instead of silently dropping it.
    async fn read_with_auth(
        &self,
        locations: &[String],
        file_id: &str,
        range: Option<(u64, u64)>,
        auth: &str,
    ) -> Result<Vec<u8>> {
        if !auth.is_empty() {
            bail!(
                "{} transport cannot carry an exact-FID read capability",
                self.name()
            );
        }
        self.read(locations, file_id, range).await
    }

    /// Upload `data` as needle `file_id` to `location` (`host:port`). `filename`
    /// names the needle (volume servers use it for content-type/compression
    /// heuristics); `auth` is the per-fileId write JWT (`""` if none).
    async fn write(
        &self,
        location: &str,
        file_id: &str,
        auth: &str,
        filename: &str,
        data: Bytes,
    ) -> Result<()>;

    /// Upload and return any proof produced by the volume commit. The default
    /// keeps existing transports source-compatible without claiming a digest.
    async fn write_with_receipt(
        &self,
        location: &str,
        file_id: &str,
        auth: &str,
        filename: &str,
        data: Bytes,
    ) -> Result<VolumeWriteReceipt> {
        self.write(location, file_id, auth, filename, data).await?;
        Ok(VolumeWriteReceipt::default())
    }

    /// [`Self::write_with_receipt`] with the volume told to sync the needle to
    /// disk before it answers, when `fsync` is set. A transport that cannot ask
    /// for that fails closed rather than acknowledge a write still in memory.
    async fn write_synced(
        &self,
        location: &str,
        file_id: &str,
        auth: &str,
        filename: &str,
        data: Bytes,
        fsync: bool,
    ) -> Result<VolumeWriteReceipt> {
        if fsync {
            bail!("{} transport cannot request fsync", self.name());
        }
        self.write_with_receipt(location, file_id, auth, filename, data)
            .await
    }

    /// Delete needle `file_id` at `location`; `auth` is the write JWT its
    /// assignment came with (`""` if none). A needle already gone is no error.
    async fn delete(&self, location: &str, file_id: &str, auth: &str) -> Result<()> {
        let _ = (location, file_id, auth);
        bail!("{} transport cannot delete needles", self.name())
    }

    /// Short label for logs/diagnostics (e.g. `"http"`, `"rdma"`).
    fn name(&self) -> &'static str;
}

/// Marker a [`VolumeTransport::write`] attaches when the write may have already
/// been committed but its outcome is unknown, so retrying or falling back could
/// duplicate data. Callers should fence the write instead of retrying; detect it
/// with `err.chain().any(|c| c.is::<CommitAmbiguous>())`.
#[derive(Debug)]
pub struct CommitAmbiguous;

impl std::fmt::Display for CommitAmbiguous {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "write commit status unknown; no safe fallback")
    }
}

impl std::error::Error for CommitAmbiguous {}

/// Marker a [`VolumeTransport::write`] attaches when the Volume refused the
/// write before any of it was committed, for example a required RDMA write to
/// a Volume that was sealed after the assignment. The needle does not exist,
/// so the caller may write it again under a fresh assignment; detect it with
/// [`is_not_written`].
#[derive(Debug)]
pub struct NotWritten;

impl std::fmt::Display for NotWritten {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "write refused before commit; nothing was written")
    }
}

impl std::error::Error for NotWritten {}

/// Whether `error` carries [`NotWritten`] anywhere in its context chain.
pub fn is_not_written(error: &anyhow::Error) -> bool {
    error.downcast_ref::<NotWritten>().is_some()
}

/// Connect bound for every volume request: a server that never answers a SYN
/// (silently partitioned) must not hold a read or a write.
pub const VOLUME_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Bound on one GET from one location, connect to end of body. Two locations
/// fit inside a caller's 30 s op budget, so a silent first location fails
/// over to the next instead of holding the read (chaos C3).
pub const VOLUME_READ_TIMEOUT: Duration = Duration::from_secs(10);
/// Bound on one upload. Longer than the volume server's own 10 s bound on its
/// replica forwards, so a dead replica comes back as the server's error
/// first; still inside a caller's 30 s op budget.
pub const VOLUME_WRITE_TIMEOUT: Duration = Duration::from_secs(20);

/// TLS for volume servers, as `https.client` in security.toml configures it
/// for weed processes: enabled, volume servers are dialed over HTTPS, their
/// certificates checked against `ca` (the system roots without one), and
/// this client presents `cert`/`key` when set.
#[derive(Clone, Default)]
pub struct HttpsTls {
    pub ca_pem: Option<Vec<u8>>,
    pub cert_pem: Option<Vec<u8>>,
    pub key_pem: Option<Vec<u8>>,
    /// `https.client.insecure_skip_verify`
    pub insecure_skip_verify: bool,
}

impl std::fmt::Debug for HttpsTls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpsTls")
            .field("ca", &self.ca_pem.is_some())
            .field("identity", &self.cert_pem.is_some())
            .field("insecure_skip_verify", &self.insecure_skip_verify)
            .finish()
    }
}

/// Both tonic and reqwest link rustls; with more than one crypto provider
/// compiled in, rustls needs one picked before TLS is configured. It is the
/// one every SeaweedFS Rust binary installs (`seaweed_common::tls`): aws-lc-rs,
/// filtered to the FIPS lists in FIPS mode. A binary's own earlier install
/// wins, so a library caller cannot replace it.
pub fn install_crypto_provider() {
    seaweed_common::tls::install_default_crypto_provider();
}

/// Default transport: the SeaweedFS volume HTTP API — `GET /<fileId>` with an
/// optional `Range` header, and a multipart `POST` to upload a needle.
pub struct HttpTransport {
    http: reqwest::Client,
    scheme: &'static str,
    read_timeout: Duration,
    write_timeout: Duration,
}

impl Default for HttpTransport {
    fn default() -> Self {
        Self::new()
    }
}

impl HttpTransport {
    pub fn new() -> Self {
        Self::with_timeouts(VOLUME_READ_TIMEOUT, VOLUME_WRITE_TIMEOUT)
    }

    fn with_timeouts(read_timeout: Duration, write_timeout: Duration) -> Self {
        Self {
            http: reqwest::Client::builder()
                .connect_timeout(VOLUME_CONNECT_TIMEOUT)
                .build()
                .expect("volume HTTP client"),
            scheme: "http",
            read_timeout,
            write_timeout,
        }
    }

    /// A transport dialing volume servers over HTTPS.
    pub fn with_tls(tls: &HttpsTls) -> Result<Self> {
        let builder = https_client(
            reqwest::Client::builder().connect_timeout(VOLUME_CONNECT_TIMEOUT),
            tls,
        )?;
        Ok(Self {
            http: builder.build().context("volume HTTPS client")?,
            scheme: "https",
            read_timeout: VOLUME_READ_TIMEOUT,
            write_timeout: VOLUME_WRITE_TIMEOUT,
        })
    }
}

/// `builder` dialing HTTPS servers with `tls`.
pub fn https_client(
    builder: reqwest::ClientBuilder,
    tls: &HttpsTls,
) -> Result<reqwest::ClientBuilder> {
    install_crypto_provider();
    if seaweed_common::fips::process_mode().is_fips() {
        Ok(builder.use_preconfigured_tls(fips_tls_config(
            tls,
            Arc::new(seaweed_common::tls::crypto_provider()),
        )?))
    } else {
        reqwest_tls(builder, tls)
    }
}

/// reqwest's own rustls configuration for `tls`: the CA, the client identity,
/// and with `insecure_skip_verify` reqwest's verifier that accepts any server.
fn reqwest_tls(builder: reqwest::ClientBuilder, tls: &HttpsTls) -> Result<reqwest::ClientBuilder> {
    let mut builder = builder
        .use_rustls_tls()
        .danger_accept_invalid_certs(tls.insecure_skip_verify);
    if let Some(ca) = &tls.ca_pem {
        builder = builder
            .tls_built_in_root_certs(false)
            .add_root_certificate(reqwest::Certificate::from_pem(ca).context("https.client.ca")?);
    }
    match (&tls.cert_pem, &tls.key_pem) {
        (Some(cert), Some(key)) => {
            let mut pem = cert.clone();
            if !pem.ends_with(b"\n") {
                pem.push(b'\n');
            }
            pem.extend_from_slice(key);
            builder = builder
                .identity(reqwest::Identity::from_pem(&pem).context("https.client cert and key")?);
        }
        (None, None) => {}
        _ => bail!("https.client needs both cert and key, or neither"),
    }
    Ok(builder)
}

/// The client configuration for `tls` in FIPS mode, on `provider`. It is
/// built here rather than by reqwest for two reasons: reqwest leaves
/// `require_ems` at rustls's default, which is off for a provider that is not
/// FIPS-validated, while Go requires the Extended Master Secret for TLS 1.2
/// in FIPS mode; and reqwest's verifier for `insecure_skip_verify` advertises
/// its own signature schemes (SHA-1, Ed448) whatever the provider allows.
/// Server certificates are checked against `ca` (the system roots without
/// one); with `insecure_skip_verify` they are not, but handshake signatures
/// still are, with the provider's algorithms, and only its schemes are
/// offered, and a malformed `ca` is still refused, as reqwest refuses it on
/// every path. HTTP/1.1 only, as the volume servers speak it.
fn fips_tls_config(tls: &HttpsTls, provider: Arc<CryptoProvider>) -> Result<rustls::ClientConfig> {
    let builder = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .context("TLS versions")?;
    let builder = if tls.insecure_skip_verify {
        if let Some(ca) = &tls.ca_pem {
            ca_roots(ca)?;
        }
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(UnverifiedServer { provider }))
    } else {
        builder.with_root_certificates(root_certificates(tls)?)
    };
    let mut config = match (&tls.cert_pem, &tls.key_pem) {
        (Some(cert), Some(key)) => {
            let chain = CertificateDer::pem_slice_iter(cert)
                .collect::<std::result::Result<Vec<_>, _>>()
                .context("https.client cert")?;
            let key = PrivateKeyDer::from_pem_slice(key).context("https.client key")?;
            builder
                .with_client_auth_cert(chain, key)
                .context("https.client cert and key")?
        }
        (None, None) => builder.with_no_client_auth(),
        _ => bail!("https.client needs both cert and key, or neither"),
    };
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    config.require_ems = true;
    Ok(config)
}

/// The roots server certificates are checked against: the certificates in
/// `https.client.ca`, else the system's.
fn root_certificates(tls: &HttpsTls) -> Result<rustls::RootCertStore> {
    match &tls.ca_pem {
        Some(ca) => ca_roots(ca),
        None => native_roots(),
    }
}

/// The certificates in an `https.client.ca` PEM, refused when one does not
/// parse, as reqwest refuses them.
fn ca_roots(ca: &[u8]) -> Result<rustls::RootCertStore> {
    let mut roots = rustls::RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(ca) {
        roots
            .add(cert.context("https.client.ca")?)
            .context("https.client.ca")?;
    }
    Ok(roots)
}

/// The system's root certificates as reqwest loads them: ones rustls cannot
/// parse are skipped, and it is an error only when none parses and some did
/// not.
fn native_roots() -> Result<rustls::RootCertStore> {
    let loaded = rustls_native_certs::load_native_certs();
    let mut roots = rustls::RootCertStore::empty();
    let (added, ignored) = roots.add_parsable_certificates(loaded.certs);
    if added == 0 && ignored > 0 {
        bail!(
            "no valid certificate in the system root store: {:?}",
            loaded.errors
        );
    }
    Ok(roots)
}

/// Accepts any server certificate and host name, as `insecure_skip_verify`
/// asks, while verifying the handshake signatures with the provider's
/// algorithms and offering only their schemes.
#[derive(Debug)]
struct UnverifiedServer {
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for UnverifiedServer {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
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
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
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

#[async_trait]
impl VolumeTransport for HttpTransport {
    async fn read(
        &self,
        locations: &[String],
        file_id: &str,
        range: Option<(u64, u64)>,
    ) -> Result<Vec<u8>> {
        self.read_with_auth(locations, file_id, range, "").await
    }

    async fn read_with_auth(
        &self,
        locations: &[String],
        file_id: &str,
        range: Option<(u64, u64)>,
        auth: &str,
    ) -> Result<Vec<u8>> {
        let range_header = match range {
            Some((_, 0)) => return Ok(Vec::new()),
            Some((start, len)) => {
                let end = start
                    .checked_add(len - 1)
                    .with_context(|| format!("range {start}+{len} of {file_id}"))?;
                Some(format!("bytes={start}-{end}"))
            }
            None => None,
        };
        let mut last_err = None;
        for url in locations {
            let full = format!("{}://{url}/{file_id}", self.scheme);
            let mut req = self.http.get(&full).timeout(self.read_timeout);
            if let Some(range) = &range_header {
                req = req.header(RANGE, range);
            }
            if !auth.is_empty() {
                req = req.header(AUTHORIZATION, format!("BEARER {auth}"));
            }
            match req.send().await {
                Ok(resp) if resp.status().is_success() => {
                    // A 200 to a ranged GET is the whole needle.
                    let whole = resp.status() != reqwest::StatusCode::PARTIAL_CONTENT;
                    match resp.bytes().await {
                        Ok(b) => {
                            return Ok(match range {
                                Some((start, len)) if whole => {
                                    let start = start.min(b.len() as u64) as usize;
                                    let end = start + (len.min((b.len() - start) as u64) as usize);
                                    b[start..end].to_vec()
                                }
                                _ => b.to_vec(),
                            });
                        }
                        Err(e) => last_err = Some(e.into()),
                    }
                }
                Ok(resp) => last_err = Some(anyhow!("GET {full} -> HTTP {}", resp.status())),
                Err(e) => last_err = Some(e.into()),
            }
        }
        Err(last_err.unwrap_or_else(|| anyhow!("no volume URL for {file_id}")))
    }

    async fn write(
        &self,
        location: &str,
        file_id: &str,
        auth: &str,
        filename: &str,
        data: Bytes,
    ) -> Result<()> {
        self.upload(location, file_id, auth, filename, data, false)
            .await
    }

    async fn write_synced(
        &self,
        location: &str,
        file_id: &str,
        auth: &str,
        filename: &str,
        data: Bytes,
        fsync: bool,
    ) -> Result<VolumeWriteReceipt> {
        self.upload(location, file_id, auth, filename, data, fsync)
            .await?;
        Ok(VolumeWriteReceipt::default())
    }

    async fn delete(&self, location: &str, file_id: &str, auth: &str) -> Result<()> {
        let url = format!("{}://{location}/{file_id}", self.scheme);
        let mut req = self.http.delete(&url).timeout(self.write_timeout);
        if !auth.is_empty() {
            req = req.header(AUTHORIZATION, format!("BEARER {auth}"));
        }
        let resp = req.send().await.with_context(|| format!("delete {url}"))?;
        if resp.status().is_success() || resp.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(());
        }
        bail!("delete {url} -> HTTP {}", resp.status())
    }

    fn name(&self) -> &'static str {
        "http"
    }
}

/// The header in which an upload carries the CRC32C of its bytes, which the
/// volume server checks before storing them (Go's needle.ContentCrc32cHeader).
pub const CONTENT_CRC32C_HEADER: &str = "X-Seaweed-Content-Crc32c";

/// The [`CONTENT_CRC32C_HEADER`] value for `data`: the base64 of its CRC32C,
/// big-endian, as Go's needle.ContentCrc32c writes it.
pub fn content_crc32c(data: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(crc32c::crc32c(data).to_be_bytes())
}

impl HttpTransport {
    async fn upload(
        &self,
        location: &str,
        file_id: &str,
        auth: &str,
        filename: &str,
        data: Bytes,
        fsync: bool,
    ) -> Result<()> {
        let mut url = format!("{}://{location}/{file_id}", self.scheme);
        if fsync {
            url.push_str("?fsync=true");
        }
        let size = data.len() as u64;
        let crc32c = content_crc32c(&data);
        let part = reqwest::multipart::Part::stream_with_length(data, size)
            .file_name(filename.to_string());
        let form = reqwest::multipart::Form::new().part("file", part);
        let mut req = self
            .http
            .post(&url)
            .timeout(self.write_timeout)
            .header(CONTENT_CRC32C_HEADER, crc32c)
            .multipart(form);
        if !auth.is_empty() {
            req = req.header(AUTHORIZATION, format!("BEARER {auth}"));
        }
        let resp = match req.send().await {
            Ok(resp) => resp,
            // Timed out after the request went out: the volume may have
            // committed it, so callers must fence instead of retrying.
            Err(e) if e.is_timeout() && !e.is_connect() => {
                return Err(e)
                    .with_context(|| format!("upload to {url}"))
                    .context(CommitAmbiguous);
            }
            Err(e) => return Err(e).with_context(|| format!("upload to {url}")),
        };
        if !resp.status().is_success() {
            let error = anyhow!("upload {url} -> HTTP {}", resp.status());
            // Only an explicit pre-append refusal permits reassignment.
            if resp.status() == reqwest::StatusCode::CONFLICT
                && resp
                    .headers()
                    .get("x-seaweed-write-outcome")
                    .is_some_and(|value| value == "refused-before-append")
            {
                return Err(error.context(NotWritten));
            }
            return Err(error);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    /// The signature schemes a client with `config` offers in its ClientHello,
    /// as a server sees them: one flight through in-memory connections.
    fn offered_schemes(config: rustls::ClientConfig) -> Vec<SignatureScheme> {
        #[derive(Debug, Default)]
        struct Recorder(std::sync::Mutex<Vec<SignatureScheme>>);
        impl rustls::server::ResolvesServerCert for Recorder {
            fn resolve(
                &self,
                hello: rustls::server::ClientHello<'_>,
            ) -> Option<Arc<rustls::sign::CertifiedKey>> {
                *self.0.lock().unwrap() = hello.signature_schemes().to_vec();
                None
            }
        }
        let recorder = Arc::new(Recorder::default());
        let server_config = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_cert_resolver(recorder.clone());
        let name = ServerName::try_from("volume.example").unwrap();
        let mut client = rustls::ClientConnection::new(Arc::new(config), name).unwrap();
        let mut server = rustls::ServerConnection::new(Arc::new(server_config)).unwrap();
        let mut flight = Vec::new();
        client.write_tls(&mut flight).unwrap();
        server.read_tls(&mut flight.as_slice()).unwrap();
        let _ = server.process_new_packets();
        recorder.0.lock().unwrap().clone()
    }

    /// The provider FIPS mode installs.
    fn fips_provider() -> Arc<CryptoProvider> {
        Arc::new(seaweed_common::tls::provider_for(
            seaweed_common::fips::FipsMode::On,
        ))
    }

    /// `https.client` with certificate checks off, as FIPS mode builds it.
    fn unverified() -> HttpsTls {
        HttpsTls {
            insecure_skip_verify: true,
            ..HttpsTls::default()
        }
    }

    /// `https.client` with `ca` set to the lance test CA.
    fn with_test_ca() -> HttpsTls {
        HttpsTls {
            ca_pem: Some(TEST_CA.to_vec()),
            ..HttpsTls::default()
        }
    }

    const TEST_CA: &[u8] = include_bytes!("../../lance/tests/tls/ca.pem");
    const TEST_LEAF: &[u8] = include_bytes!("../../lance/tests/tls/a.pem");
    const TEST_LEAF_KEY: &[u8] = include_bytes!("../../lance/tests/tls/a.key");

    /// Runs a full handshake between `config` and a server presenting the
    /// lance test leaf for `localhost`, in memory.
    fn handshake(config: rustls::ClientConfig) -> std::result::Result<(), rustls::Error> {
        let chain = CertificateDer::pem_slice_iter(TEST_LEAF)
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();
        let key = PrivateKeyDer::from_pem_slice(TEST_LEAF_KEY).unwrap();
        let server_config = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(chain, key)
        .unwrap();
        let name = ServerName::try_from("localhost").unwrap();
        let mut client = rustls::ClientConnection::new(Arc::new(config), name).unwrap();
        let mut server = rustls::ServerConnection::new(Arc::new(server_config)).unwrap();
        while client.is_handshaking() || server.is_handshaking() {
            let mut flight = Vec::new();
            client.write_tls(&mut flight).unwrap();
            if !flight.is_empty() {
                server.read_tls(&mut flight.as_slice()).unwrap();
                server.process_new_packets()?;
            }
            let mut flight = Vec::new();
            server.write_tls(&mut flight).unwrap();
            if !flight.is_empty() {
                client.read_tls(&mut flight.as_slice()).unwrap();
                client.process_new_packets()?;
            }
        }
        Ok(())
    }

    /// `offered` and the signature schemes FIPS mode allows, each sorted.
    fn sorted_against_fips(
        mut offered: Vec<SignatureScheme>,
    ) -> (Vec<SignatureScheme>, Vec<SignatureScheme>) {
        let mut want: Vec<_> = seaweed_common::tls::FIPS_SIGNATURE_SCHEMES
            .iter()
            .copied()
            .filter(|s| seaweed_common::tls::fips_scheme_allowed(*s))
            .collect();
        offered.sort_by_key(|s| u16::from(*s));
        want.sort_by_key(|s| u16::from(*s));
        (offered, want)
    }

    #[test]
    fn unverified_tls_in_fips_mode_offers_only_the_fips_schemes() {
        let config = fips_tls_config(&unverified(), fips_provider()).unwrap();
        assert!(config.require_ems);
        let (offered, want) = sorted_against_fips(offered_schemes(config));
        assert_eq!(offered, want);
        assert!(!offered.contains(&SignatureScheme::ED448));
        assert!(!offered.contains(&SignatureScheme::RSA_PKCS1_SHA1));
    }

    #[test]
    fn verified_tls_in_fips_mode_requires_ems_and_checks_the_server() {
        let config = fips_tls_config(&with_test_ca(), fips_provider()).unwrap();
        assert!(config.require_ems);
        let (offered, want) = sorted_against_fips(offered_schemes(config.clone()));
        assert_eq!(offered, want);
        handshake(config).unwrap();

        let wrong_ca = HttpsTls {
            ca_pem: Some(TEST_LEAF.to_vec()),
            ..HttpsTls::default()
        };
        let config = fips_tls_config(&wrong_ca, fips_provider()).unwrap();
        let err = handshake(config).unwrap_err();
        assert!(
            matches!(err, rustls::Error::InvalidCertificate(_)),
            "{err:?}"
        );
    }

    /// A PEM certificate block whose DER is not a certificate.
    const MALFORMED_CA: &[u8] = b"-----BEGIN CERTIFICATE-----
AAAA
-----END CERTIFICATE-----
";

    #[test]
    fn a_malformed_ca_is_refused_with_and_without_certificate_checks() {
        for insecure_skip_verify in [false, true] {
            let tls = HttpsTls {
                ca_pem: Some(MALFORMED_CA.to_vec()),
                insecure_skip_verify,
                ..HttpsTls::default()
            };
            let err = fips_tls_config(&tls, fips_provider()).unwrap_err();
            assert!(format!("{err:#}").contains("https.client.ca"), "{err:#}");
            assert!(
                HttpTransport::with_tls(&tls).is_err(),
                "off mode, insecure_skip_verify = {insecure_skip_verify}"
            );
        }
        let tls = HttpsTls {
            ca_pem: Some(TEST_CA.to_vec()),
            ..unverified()
        };
        assert!(fips_tls_config(&tls, fips_provider()).is_ok());
    }

    #[test]
    fn fips_tls_needs_both_halves_of_the_identity() {
        let half = HttpsTls {
            cert_pem: Some(b"x".to_vec()),
            ..unverified()
        };
        assert!(fips_tls_config(&half, fips_provider()).is_err());
        let half = HttpsTls {
            cert_pem: Some(b"x".to_vec()),
            ..with_test_ca()
        };
        assert!(fips_tls_config(&half, fips_provider()).is_err());
    }

    #[test]
    fn not_written_is_found_under_later_contexts_and_only_there() {
        use anyhow::Context;
        let refused: anyhow::Result<()> = Err(anyhow::anyhow!("prepare rejected"))
            .context(NotWritten)
            .context("required RDMA write failed in PrepareRejected");
        let wrapped = refused
            .context("upload 38,03e1 to 10.0.2.3:19601")
            .context("loader write /lmcache/k")
            .unwrap_err();
        assert!(is_not_written(&wrapped));

        let ambiguous: anyhow::Result<()> =
            Err(anyhow::anyhow!("commit rpc timed out")).context(CommitAmbiguous);
        assert!(!is_not_written(&ambiguous.context("upload").unwrap_err()));
    }

    #[tokio::test]
    async fn authenticated_read_sends_exact_fid_bearer_token() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = vec![0; 4096];
            let length = socket.read(&mut request).await.unwrap();
            let request = String::from_utf8_lossy(&request[..length]).to_ascii_lowercase();
            assert!(request.starts_with("get /7,abc http/1.1\r\n"));
            assert!(request.contains("\r\nauthorization: bearer signed-token\r\n"));
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nabc")
                .await
                .unwrap();
        });

        let bytes = HttpTransport::new()
            .read_with_auth(&[address.to_string()], "7,abc", None, "signed-token")
            .await
            .unwrap();
        assert_eq!(bytes, b"abc");
        server.await.unwrap();
    }

    /// A server that ignores Range and answers 200 with the whole needle
    /// yields only the bytes asked for.
    #[tokio::test]
    async fn a_whole_needle_answer_to_a_ranged_read_is_sliced() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server = tokio::spawn(async move {
            for _ in 0..3 {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = vec![0; 4096];
                let _ = socket.read(&mut request).await.unwrap();
                socket
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\nConnection: close\r\n\r\n0123456789",
                    )
                    .await
                    .unwrap();
            }
        });
        let http = HttpTransport::new();
        let at = std::slice::from_ref(&address);
        assert_eq!(http.read(at, "7,abc", Some((3, 4))).await.unwrap(), b"3456");
        assert_eq!(http.read(at, "7,abc", Some((8, 4))).await.unwrap(), b"89");
        assert!(
            http.read(at, "7,abc", Some((12, 4)))
                .await
                .unwrap()
                .is_empty()
        );
        server.await.unwrap();
    }

    /// An empty range needs no request, and one past the end of the address
    /// space sends none.
    #[tokio::test]
    async fn empty_and_overflowing_ranges_send_no_request() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed = listener.local_addr().unwrap().to_string();
        drop(listener);
        let http = HttpTransport::new();
        let read = http
            .read(std::slice::from_ref(&closed), "7,abc", Some((5, 0)))
            .await
            .unwrap();
        assert!(read.is_empty());
        let error = http
            .read(&[closed], "7,abc", Some((u64::MAX, 2)))
            .await
            .expect_err("the range cannot be expressed");
        assert!(format!("{error:#}").contains("range"), "{error:#}");
    }

    /// A server that accepts the connection and never answers: a silently
    /// partitioned volume server after the connect (chaos C3).
    async fn silent_server() -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let held = tokio::spawn(async move {
            let mut sockets = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                sockets.push(socket);
            }
        });
        (address, held)
    }

    /// Chaos C3: a GET with the silent copy listed first must reach the
    /// healthy copy within its per-location bound, not wait on the first.
    #[tokio::test]
    async fn read_fails_over_from_a_silent_location() {
        let (silent, held) = silent_server().await;
        let healthy = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let healthy_address = healthy.local_addr().unwrap().to_string();
        let server = tokio::spawn(async move {
            let (mut socket, _) = healthy.accept().await.unwrap();
            let mut request = vec![0; 4096];
            let _ = socket.read(&mut request).await.unwrap();
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nabc")
                .await
                .unwrap();
        });
        let bound = Duration::from_millis(300);
        let started = std::time::Instant::now();
        let bytes = tokio::time::timeout(
            Duration::from_secs(10),
            HttpTransport::with_timeouts(bound, bound).read(
                &[silent, healthy_address],
                "7,abc",
                None,
            ),
        )
        .await
        .expect("a silent first location must not hold the read")
        .unwrap();
        assert_eq!(bytes, b"abc");
        assert!(started.elapsed() >= bound && started.elapsed() < bound * 10);
        server.await.unwrap();
        held.abort();
    }

    /// A write to a silent server fails at its bound instead of waiting.
    #[tokio::test]
    async fn write_to_a_silent_server_fails_at_its_bound() {
        let (silent, held) = silent_server().await;
        let bound = Duration::from_millis(300);
        let started = std::time::Instant::now();
        let written = tokio::time::timeout(
            Duration::from_secs(10),
            HttpTransport::with_timeouts(bound, bound).write(
                &silent,
                "7,abc",
                "",
                "k",
                Bytes::from(vec![0u8; 1 << 20]),
            ),
        )
        .await
        .expect("a silent server must not hold the write");
        // The request went out, so the commit is unknown: fence, never
        // reassign. Detected through the context, as sw-kd does (#918).
        let error = written.expect_err("a silent server cannot ack the write");
        assert!(
            error.downcast_ref::<CommitAmbiguous>().is_some(),
            "{error:#}"
        );
        assert!(!is_not_written(&error));
        assert!(started.elapsed() >= bound && started.elapsed() < bound * 10);
        held.abort();
    }

    /// An assignment that wants the needle on disk asks the volume for it.
    #[tokio::test]
    async fn synced_write_asks_the_volume_to_fsync() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server = tokio::spawn(async move {
            let mut lines = Vec::new();
            for _ in 0..2 {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = vec![0; 4096];
                let length = socket.read(&mut request).await.unwrap();
                let request = String::from_utf8_lossy(&request[..length]).to_string();
                lines.push(request.lines().next().unwrap_or_default().to_string());
                socket
                    .write_all(
                        b"HTTP/1.1 201 Created\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .await
                    .unwrap();
            }
            lines
        });
        let http = HttpTransport::new();
        for fsync in [true, false] {
            http.write_synced(&address, "7,abc", "", "k", Bytes::from_static(b"kv"), fsync)
                .await
                .unwrap();
        }
        assert_eq!(
            server.await.unwrap(),
            ["POST /7,abc?fsync=true HTTP/1.1", "POST /7,abc HTTP/1.1"]
        );
    }

    /// Reads one HTTP request from `socket`, however TCP splits it: the head up
    /// to its blank line, then as many body bytes as its Content-Length says.
    /// Returns the head.
    async fn read_request_head_and_body(socket: &mut tokio::net::TcpStream) -> String {
        let mut request = Vec::new();
        let mut buf = [0u8; 4096];
        let head_end = loop {
            if let Some(at) = request.windows(4).position(|w| w == b"\r\n\r\n") {
                break at + 4;
            }
            let n = socket.read(&mut buf).await.unwrap();
            assert!(n > 0, "connection closed inside the request head");
            request.extend_from_slice(&buf[..n]);
        };
        let head = String::from_utf8_lossy(&request[..head_end]).to_string();
        let body_len: usize = head
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse().ok())?
            })
            .unwrap_or(0);
        while request.len() < head_end + body_len {
            let n = socket.read(&mut buf).await.unwrap();
            assert!(n > 0, "connection closed inside the request body");
            request.extend_from_slice(&buf[..n]);
        }
        head
    }

    /// An upload carries the CRC32C of its bytes for the volume server to
    /// check, in the form Go writes it.
    #[tokio::test]
    async fn upload_carries_the_crc32c_of_its_bytes() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let head = read_request_head_and_body(&mut socket).await;
            socket
                .write_all(
                    b"HTTP/1.1 201 Created\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
                .unwrap();
            head.lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case(CONTENT_CRC32C_HEADER)
                        .then(|| value.trim().to_string())
                })
                .unwrap_or_default()
        });
        HttpTransport::new()
            .write(&address, "7,abc", "", "k", Bytes::from_static(b"hello"))
            .await
            .unwrap();
        assert_eq!(server.await.unwrap(), content_crc32c(b"hello"));
        assert_eq!(content_crc32c(b"hello"), "mnG7TA==");
    }

    /// A write that never reached the server (connection refused) is a plain
    /// error, not an ambiguous commit.
    #[tokio::test]
    async fn write_that_never_connected_is_not_ambiguous() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed = listener.local_addr().unwrap().to_string();
        drop(listener);
        let error = HttpTransport::new()
            .write(&closed, "7,abc", "", "k", Bytes::from_static(b"kv"))
            .await
            .expect_err("nothing listens there");
        assert!(
            error.downcast_ref::<CommitAmbiguous>().is_none(),
            "{error:#}"
        );
    }
}
