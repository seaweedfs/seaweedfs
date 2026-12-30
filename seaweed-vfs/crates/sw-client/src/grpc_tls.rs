//! gRPC TLS as weed clients do it: the server's certificate has to chain to
//! `grpc.ca`, and is checked against the host dialed only with
//! `verify_server_host`.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioIo;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::{verify_server_cert_signed_by_trust_anchor, verify_server_name};
use rustls::crypto::{verify_tls12_signature, verify_tls13_signature, WebPkiSupportedAlgorithms};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, DnsName, PrivateKeyDer, ServerName, UnixTime};
use rustls::server::ParsedCertificate;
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
        let mut roots = RootCertStore::empty();
        for ca in certificates(&self.ca)? {
            roots
                .add(ca)
                .with_context(|| self.ca.display().to_string())?;
        }
        let key = PrivateKeyDer::from_pem_file(&self.key)
            .map_err(|e| anyhow!("{}: {e}", self.key.display()))?;
        let mut config = ClientConfig::builder()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(Verifier {
                roots,
                algorithms: rustls::crypto::ring::default_provider()
                    .signature_verification_algorithms,
                tls: self.clone(),
            }))
            .with_client_auth_cert(certificates(&self.cert)?, key)
            .with_context(|| self.cert.display().to_string())?;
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

#[derive(Debug)]
struct Verifier {
    roots: RootCertStore,
    algorithms: WebPkiSupportedAlgorithms,
    tls: GrpcTls,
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
        let cert = ParsedCertificate::try_from(end_entity)?;
        verify_server_cert_signed_by_trust_anchor(
            &cert,
            &self.roots,
            intermediates,
            now,
            self.algorithms.all,
        )?;
        if self.tls.verify_host {
            verify_server_name(&cert, server_name)?;
        }
        if !self.tls.allows(end_entity)? {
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
        let common_name = cert.subject().iter_common_name().next();
        if common_name
            .and_then(|name| name.as_str().ok())
            .is_some_and(allowed)
        {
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
    use super::in_domain;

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
