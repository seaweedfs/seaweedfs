//! The filer connection over TLS: the server's certificate is checked against
//! the CA and the configured name, and the client presents its own.

use std::sync::Arc;

use sw_client::{FilerClient, GrpcTls};
use tokio::net::TcpListener;
use tokio_rustls::rustls::pki_types::CertificateDer;
use tokio_rustls::rustls::server::WebPkiClientVerifier;
use tokio_rustls::rustls::{RootCertStore, ServerConfig};
use tokio_rustls::TlsAcceptor;

const CA: &[u8] = include_bytes!("tls/ca.pem");
const OTHER_CA: &[u8] = include_bytes!("tls/other-ca.pem");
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

fn tls(ca: &[u8], server_name: Option<&str>) -> GrpcTls {
    GrpcTls {
        ca_pem: ca.to_vec(),
        cert_pem: CERT.to_vec(),
        key_pem: KEY.to_vec(),
        server_name: server_name.map(str::to_string),
    }
}

async fn handshake(tls: &GrpcTls) -> Option<usize> {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("127.0.0.1:{}", listener.local_addr().unwrap().port());
    let server = tokio::spawn(accept_one(listener));
    let mut client = FilerClient::connect_lazy_with(&addr, Some(tls)).unwrap();
    // The stub serves no RPC, so the call fails after the handshake.
    assert!(client.get_configuration().await.is_err());
    server.await.unwrap()
}

#[tokio::test]
async fn the_client_verifies_the_filer_and_presents_its_certificate() {
    assert_eq!(
        handshake(&tls(CA, None)).await,
        Some(1),
        "by the address's IP"
    );
    assert_eq!(
        handshake(&tls(CA, Some("localhost"))).await,
        Some(1),
        "by the configured name"
    );
    assert_eq!(
        handshake(&tls(OTHER_CA, None)).await,
        None,
        "a filer certificate from another CA is refused"
    );
    assert_eq!(
        handshake(&tls(CA, Some("filer.example"))).await,
        None,
        "a certificate for another name is refused"
    );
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
