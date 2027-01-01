//! TLS as weed clients do it. For gRPC the server's certificate has to chain to
//! `grpc.ca`, and is checked against the host dialed only with
//! `verify_server_host`.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioIo;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::{
    verify_server_cert_signed_by_trust_anchor, verify_server_name, ResolvesClientCert,
};
use rustls::crypto::{verify_tls12_signature, verify_tls13_signature, WebPkiSupportedAlgorithms};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, DnsName, PrivateKeyDer, ServerName, UnixTime};
use rustls::server::ParsedCertificate;
use rustls::sign::{CertifiedKey, SingleCertAndKey};
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme};
use tokio::net::TcpStream;
use tokio_rustls::client::TlsStream;
use tokio_rustls::TlsConnector;
use tonic::transport::Uri;
use tower::{Service, ServiceExt};
use x509_parser::extensions::GeneralName;
use x509_parser::prelude::{FromDer, X509Certificate};

/// `grpc.client` in security.toml. The files are read at every connection, so
/// that renewed ones are taken up.
#[derive(Clone, Debug)]
pub struct GrpcTls {
    /// `grpc.ca`
    pub ca: PathBuf,
    pub cert: PathBuf,
    pub key: PathBuf,
    /// `verify_server_host`
    pub verify_host: bool,
    /// `allowed_server_commonNames`: with this or the domain set, the server's
    /// common name, a DNS name or a URI has to be one of them.
    pub allowed_names: Vec<String>,
    /// `allowed_server_wildcard_domain`
    pub allowed_wildcard_domain: String,
}

/// `https.client` in security.toml, for the volume servers.
#[derive(Clone, Debug, Default)]
pub struct HttpsTls {
    /// The system roots without one.
    pub ca: Option<PathBuf>,
    /// Certificate and key, looked at for every connection, so that renewed ones
    /// are taken up.
    pub identity: Option<(PathBuf, PathBuf)>,
    pub insecure_skip_verify: bool,
}

fn roots(ca: &Path) -> Result<RootCertStore> {
    let mut roots = RootCertStore::empty();
    for cert in certificates(ca)? {
        roots.add(cert).with_context(|| ca.display().to_string())?;
    }
    Ok(roots)
}

fn certified_key(cert: &Path, key: &Path) -> Result<CertifiedKey> {
    let certs = certificates(cert)?;
    let key = PrivateKeyDer::from_pem_file(key).map_err(|e| anyhow!("{}: {e}", key.display()))?;
    CertifiedKey::from_der(certs, key, &rustls::crypto::ring::default_provider())
        .with_context(|| cert.display().to_string())
}

fn certificates(path: &Path) -> Result<Vec<CertificateDer<'static>>> {
    let found: Vec<_> = CertificateDer::pem_file_iter(path)
        .and_then(|certs| certs.collect())
        .map_err(|e| anyhow!("{}: {e}", path.display()))?;
    if found.is_empty() {
        bail!("{} holds no certificate", path.display());
    }
    Ok(found)
}

impl GrpcTls {
    pub(crate) fn client_config(&self) -> Result<ClientConfig> {
        crate::transport::install_crypto_provider();
        let identity = certified_key(&self.cert, &self.key)?;
        let mut config = ClientConfig::builder()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(Verifier {
                roots: roots(&self.ca)?,
                algorithms: rustls::crypto::ring::default_provider()
                    .signature_verification_algorithms,
                tls: Some(self.clone()),
            }))
            .with_client_cert_resolver(Arc::new(SingleCertAndKey::from(identity)));
        config.alpn_protocols = vec![b"h2".to_vec()];
        Ok(config)
    }

    /// For [`tonic::transport::Endpoint::connect_with_connector`].
    pub(crate) fn connector(
        &self,
        keepalive: Duration,
    ) -> impl Service<
        Uri,
        Response = TokioIo<TlsStream<TcpStream>>,
        Error = Box<dyn std::error::Error + Send + Sync>,
        Future = impl Send,
    > + Clone
           + Send
           + 'static {
        let tls = self.clone();
        let mut tcp = HttpConnector::new();
        tcp.set_nodelay(true);
        tcp.set_keepalive(Some(keepalive));
        tower::service_fn(move |uri: Uri| {
            let (tls, tcp) = (tls.clone(), tcp.clone());
            async move {
                let config = tls.client_config()?;
                let host = uri.host().ok_or("no host in the filer's address")?;
                let host = host.trim_matches(|c| c == '[' || c == ']').to_string();
                let stream = tcp.oneshot(uri).await?.into_inner();
                let name = ServerName::try_from(host)?;
                let stream = TlsConnector::from(Arc::new(config))
                    .connect(name, stream)
                    .await?;
                Ok(TokioIo::new(stream))
            }
        })
    }
}

impl HttpsTls {
    pub(crate) fn client_config(&self) -> Result<ClientConfig> {
        crate::transport::install_crypto_provider();
        let builder = ClientConfig::builder();
        let builder = if self.insecure_skip_verify {
            builder
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(Verifier {
                    roots: RootCertStore::empty(),
                    algorithms: rustls::crypto::ring::default_provider()
                        .signature_verification_algorithms,
                    tls: None,
                }))
        } else if let Some(ca) = &self.ca {
            builder.with_root_certificates(roots(ca)?)
        } else {
            let mut roots = RootCertStore::empty();
            roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
            builder.with_root_certificates(roots)
        };
        Ok(match &self.identity {
            Some((cert, key)) => {
                builder.with_client_cert_resolver(Arc::new(Identity::load(cert, key)?))
            }
            None => builder.with_no_client_auth(),
        })
    }
}

/// A client certificate that follows its files. While they do not fit each
/// other, the last ones that did are used.
#[derive(Debug)]
struct Identity {
    cert: PathBuf,
    key: PathBuf,
    last: Mutex<Arc<CertifiedKey>>,
}

impl Identity {
    fn load(cert: &Path, key: &Path) -> Result<Self> {
        Ok(Self {
            cert: cert.into(),
            key: key.into(),
            last: Mutex::new(Arc::new(certified_key(cert, key)?)),
        })
    }

    fn current(&self) -> Arc<CertifiedKey> {
        let mut last = self.last.lock().unwrap();
        match certified_key(&self.cert, &self.key) {
            Ok(identity) => *last = Arc::new(identity),
            Err(e) => log::warn!("keeping the last client certificate: {e:#}"),
        }
        last.clone()
    }
}

impl ResolvesClientCert for Identity {
    fn resolve(&self, _: &[&[u8]], _: &[SignatureScheme]) -> Option<Arc<CertifiedKey>> {
        Some(self.current())
    }

    fn has_certs(&self) -> bool {
        true
    }
}

#[derive(Debug)]
struct Verifier {
    roots: RootCertStore,
    algorithms: WebPkiSupportedAlgorithms,
    /// `None` accepts every certificate.
    tls: Option<GrpcTls>,
}

impl ServerCertVerifier for Verifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let Some(tls) = &self.tls else {
            return Ok(ServerCertVerified::assertion());
        };
        let cert = ParsedCertificate::try_from(end_entity)?;
        verify_server_cert_signed_by_trust_anchor(
            &cert,
            &self.roots,
            intermediates,
            now,
            self.algorithms.all,
        )?;
        if tls.verify_host {
            verify_server_name(&cert, server_name)?;
        }
        if !tls.allows(end_entity)? {
            return Err(rustls::Error::General(
                "the server's certificate has none of the allowed_server_commonNames".into(),
            ));
        }
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(message, cert, dss, &self.algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(message, cert, dss, &self.algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}

impl GrpcTls {
    fn allows(&self, cert: &CertificateDer<'_>) -> Result<bool, rustls::Error> {
        if self.allowed_names.is_empty() && self.allowed_wildcard_domain.is_empty() {
            return Ok(true);
        }
        let (_, cert) = X509Certificate::from_der(cert)
            .map_err(|e| rustls::Error::General(format!("server certificate: {e}")))?;
        let listed = |name: &str| self.allowed_names.iter().any(|allowed| allowed == name);
        let allowed = |name: &str| listed(name) || in_domain(name, &self.allowed_wildcard_domain);
        // Go's Subject.CommonName: the last CN of the subject.
        let common_name = cert
            .subject()
            .iter_common_name()
            .filter_map(|name| name.as_str().ok())
            .last();
        if common_name.is_some_and(allowed) {
            return Ok(true);
        }
        let Ok(Some(others)) = cert.subject_alternative_name() else {
            return Ok(false);
        };
        Ok(others.value.general_names.iter().any(|name| match name {
            GeneralName::DNSName(name) => allowed(name),
            GeneralName::URI(uri) => listed(uri),
            _ => false,
        }))
    }
}

/// Whether `name` is a DNS name under `domain`, which may start with a dot.
fn in_domain(name: &str, domain: &str) -> bool {
    let name = name.strip_suffix('.').unwrap_or(name);
    let domain = domain.strip_suffix('.').unwrap_or(domain);
    let Some(rest) = name.strip_suffix(domain) else {
        return false;
    };
    !domain.is_empty()
        && !rest.is_empty()
        && (domain.starts_with('.') || rest.ends_with('.'))
        && DnsName::try_from(name.strip_prefix("*.").unwrap_or(name)).is_ok()
}

#[cfg(test)]
mod tests {
    use super::{in_domain, GrpcTls, Identity};
    use std::path::PathBuf;

    #[test]
    fn the_last_common_name_counts() {
        // CN=probe,CN=Users,DC=example,DC=com
        const TWO_CN_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIB9DCCAZmgAwIBAgIUHlmLNmRTpTrMiLHfr8hyU/fCDhEwCgYIKoZIzj0EAwIw\nTjETMBEGCgmSJomT8ixkARkWA2NvbTEXMBUGCgmSJomT8ixkARkWB2V4YW1wbGUx\nDjAMBgNVBAMMBVVzZXJzMQ4wDAYDVQQDDAVwcm9iZTAgFw0yNjEyMzEyMzE3NDJa\nGA8yMTI2MTIwNzIzMTc0MlowTjETMBEGCgmSJomT8ixkARkWA2NvbTEXMBUGCgmS\nJomT8ixkARkWB2V4YW1wbGUxDjAMBgNVBAMMBVVzZXJzMQ4wDAYDVQQDDAVwcm9i\nZTBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABNqH6vDl8rjTWl4J1hn+E6EWMIxe\n0Um25CWWddDNF5Mc5S4Tq1f9vR01K1O5/iJ8teql/od+WEyYI+CC1B9/T7qjUzBR\nMB0GA1UdDgQWBBTu5681Z5b8vl/1+um3sdsLDVtWMjAfBgNVHSMEGDAWgBTu5681\nZ5b8vl/1+um3sdsLDVtWMjAPBgNVHRMBAf8EBTADAQH/MAoGCCqGSM49BAMCA0kA\nMEYCIQDzkaI2w7ucoqWMEnsGhv+U6wbnXSPLRT4uUc/avacrQAIhAPSHC7N1ldWW\nzkLykPEmtrYx9ZfU54PhiIrQwl+x52YG\n-----END CERTIFICATE-----\n";
        let cert = rustls_pemfile::certs(&mut TWO_CN_PEM.as_bytes())
            .next()
            .unwrap()
            .unwrap();
        let allows = |name: &str| {
            let tls = GrpcTls {
                ca: PathBuf::new(),
                cert: PathBuf::new(),
                key: PathBuf::new(),
                verify_host: false,
                allowed_names: vec![name.to_string()],
                allowed_wildcard_domain: String::new(),
            };
            tls.allows(&cert).unwrap()
        };
        assert!(allows("probe"));
        assert!(!allows("Users"));
    }

    #[test]
    fn a_renewed_certificate_is_taken_up() {
        let certs = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/tls");
        let read = |name: &str| std::fs::read_to_string(format!("{certs}/{name}")).unwrap();
        let dir = std::env::temp_dir().join(format!("sw-identity-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let (cert, key) = (dir.join("cert.pem"), dir.join("key.pem"));
        std::fs::write(&cert, read("cert.pem")).unwrap();
        std::fs::write(&key, read("key.pem")).unwrap();
        let identity = Identity::load(&cert, &key).unwrap();
        let first = identity.current().cert.len();
        std::fs::write(&cert, read("cert.pem") + &read("ca.pem")).unwrap();
        let renewed = identity.current().cert.len();
        // Not the certificate of the key.
        std::fs::write(&cert, read("ca.pem")).unwrap();
        let kept = identity.current().cert.len();
        std::fs::remove_dir_all(&dir).unwrap();
        assert_eq!((first, renewed, kept), (1, 2, 2));
    }

    #[test]
    fn a_name_is_in_a_domain() {
        for name in ["a.example.com", "a.b.example.com.", "*.a.example.com"] {
            assert!(in_domain(name, ".example.com"), "{name}");
            assert!(in_domain(name, "example.com"), "{name}");
        }
        for name in [
            "example.com",
            ".example.com",
            "aexample.com",
            "a b.example.com",
            "",
        ] {
            assert!(!in_domain(name, "example.com"), "{name}");
        }
        assert!(!in_domain("a.example.com", ""));
    }
}
