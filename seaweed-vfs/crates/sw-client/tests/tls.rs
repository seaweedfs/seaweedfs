//! The filer connection over TLS: the server's certificate is checked against
//! the CA and what security.toml asks, and the client presents its own.

use std::path::Path;
use std::sync::Arc;

use sw_client::{FilerClient, GrpcTls, Security};
use tokio::net::TcpListener;
use tokio_rustls::rustls::pki_types::CertificateDer;
use tokio_rustls::rustls::server::WebPkiClientVerifier;
use tokio_rustls::rustls::{RootCertStore, ServerConfig};
use tokio_rustls::TlsAcceptor;

const CA: &[u8] = include_bytes!("tls/ca.pem");
/// CN=localhost, SAN localhost and 127.0.0.1, signed by CA; serves and
/// authenticates clients.
const CERT: &[u8] = include_bytes!("tls/cert.pem");
const KEY: &[u8] = include_bytes!("tls/key.pem");

fn server_config() -> Arc<ServerConfig> {
    sw_client::install_crypto_provider();
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut &CERT[..])
        .collect::<Result<_, _>>()
        .unwrap();
    let key = rustls_pemfile::private_key(&mut &KEY[..]).unwrap().unwrap();
    let mut roots = RootCertStore::empty();
    for cert in rustls_pemfile::certs(&mut &CA[..]) {
        roots.add(cert.unwrap()).unwrap();
    }
    let verifier = WebPkiClientVerifier::builder(Arc::new(roots))
        .build()
        .unwrap();
    Arc::new(
        ServerConfig::builder()
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, key)
            .unwrap(),
    )
}

/// Serves one TLS handshake; `Some(n)` is a completed handshake in which the
/// client presented `n` certificates.
async fn accept_one(listener: TcpListener) -> Option<usize> {
    let (stream, _) = listener.accept().await.ok()?;
    let tls = TlsAcceptor::from(server_config())
        .accept(stream)
        .await
        .ok()?;
    Some(tls.get_ref().1.peer_certificates().map_or(0, |c| c.len()))
}

fn tls(ca: &str) -> GrpcTls {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/tls");
    GrpcTls {
        ca: dir.join(ca),
        cert: dir.join("cert.pem"),
        key: dir.join("key.pem"),
        verify_host: false,
        allowed_names: Vec::new(),
        allowed_wildcard_domain: String::new(),
    }
}

/// Dials the filer by `host`.
async fn handshake(host: &str, tls: GrpcTls) -> Option<usize> {
    let listener = TcpListener::bind(format!("{host}:0")).await.unwrap();
    let addr = format!("{host}:{}", listener.local_addr().unwrap().port());
    let server = tokio::spawn(accept_one(listener));
    let security = Arc::new(Security {
        grpc_tls: Some(tls),
        ..Default::default()
    });
    let mut client = FilerClient::connect_lazy_with(&addr, &security).unwrap();
    // The stub serves no RPC, so the call fails after the handshake.
    assert!(client.get_configuration().await.is_err());
    server.await.unwrap()
}

#[tokio::test]
async fn the_client_verifies_the_filer_and_presents_its_certificate() {
    let tls_with = |change: fn(&mut GrpcTls)| {
        let mut tls = tls("ca.pem");
        change(&mut tls);
        tls
    };
    for (what, host, tls, accepted) in [
        ("by its CA", "127.0.0.1", tls("ca.pem"), true),
        ("from another CA", "127.0.0.1", tls("other-ca.pem"), false),
        (
            "for the host dialed",
            "127.0.0.1",
            tls_with(|t| t.verify_host = true),
            true,
        ),
        ("not for the host dialed", "[::1]", tls("ca.pem"), true),
        (
            "not for the host dialed, which counts",
            "[::1]",
            tls_with(|t| t.verify_host = true),
            false,
        ),
        (
            "with a name allowed",
            "127.0.0.1",
            tls_with(|t| t.allowed_names = vec!["localhost".into()]),
            true,
        ),
        (
            "with no name allowed",
            "127.0.0.1",
            tls_with(|t| t.allowed_names = vec!["filer.example".into()]),
            false,
        ),
        (
            "outside the domain allowed",
            "127.0.0.1",
            tls_with(|t| t.allowed_wildcard_domain = ".example".into()),
            false,
        ),
    ] {
        assert_eq!(
            handshake(host, tls).await,
            accepted.then_some(1),
            "a certificate {what}"
        );
    }
}

#[tokio::test]
async fn a_plaintext_client_cannot_use_a_tls_filer() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("127.0.0.1:{}", listener.local_addr().unwrap().port());
    let server = tokio::spawn(accept_one(listener));
    let mut client = FilerClient::connect_lazy(&addr).unwrap();
    assert!(client.get_configuration().await.is_err());
    assert_eq!(server.await.unwrap(), None);
}
