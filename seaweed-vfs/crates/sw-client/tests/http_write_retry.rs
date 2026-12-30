//! Exercise the public Writer with real loopback gRPC assignments and HTTP uploads.
use std::convert::Infallible;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
};
use sw_client::filer_pb::{AssignVolumeRequest, AssignVolumeResponse, Location};
use sw_client::{FilerClient, Writer};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tonic::codegen::{http, Body, BoxFuture, Service, StdError};

const DATA: &[u8] = b"kv-http-retry-byte-exact";
const REFUSED: &str = "HTTP/1.1 409 Conflict\r\nx-seaweed-write-outcome: refused-before-append\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
const OK: &str = "HTTP/1.1 201 Created\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";

#[derive(Clone)]
struct Assignments {
    volume: String,
    calls: Arc<AtomicUsize>,
}
impl tonic::server::NamedService for Assignments {
    const NAME: &'static str = "filer_pb.SeaweedFiler";
}
impl tonic::server::UnaryService<AssignVolumeRequest> for Assignments {
    type Response = AssignVolumeResponse;
    type Future = BoxFuture<tonic::Response<Self::Response>, tonic::Status>;
    fn call(&mut self, request: tonic::Request<AssignVolumeRequest>) -> Self::Future {
        let this = self.clone();
        Box::pin(async move {
            let request = request.into_inner();
            assert_eq!(request.path, "/d/key");
            assert_eq!(request.expected_data_size, DATA.len() as u64);
            let count = this.calls.fetch_add(1, Ordering::SeqCst) + 1;
            Ok(tonic::Response::new(AssignVolumeResponse {
                file_id: format!("{count},abcd"),
                count: 1,
                location: Some(Location {
                    url: this.volume,
                    ..Default::default()
                }),
                ..Default::default()
            }))
        })
    }
}
impl<B> Service<http::Request<B>> for Assignments
where
    B: Body + Send + 'static,
    B::Error: Into<StdError> + Send + 'static,
{
    type Response = http::Response<tonic::body::BoxBody>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;
    fn poll_ready(
        &mut self,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }
    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        assert_eq!(request.uri().path(), "/filer_pb.SeaweedFiler/AssignVolume");
        let service = self.clone();
        Box::pin(async move {
            Ok(
                tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                    .unary(service, request)
                    .await,
            )
        })
    }
}

struct Cluster {
    filer: String,
    assignments: Arc<AtomicUsize>,
    requests: Arc<Mutex<Vec<(String, Vec<u8>)>>>,
    http: tokio::task::JoinHandle<()>,
    grpc: tokio::task::JoinHandle<()>,
}
impl Drop for Cluster {
    fn drop(&mut self) {
        self.http.abort();
        self.grpc.abort();
    }
}
impl Cluster {
    async fn start(responses: Vec<&'static str>) -> Self {
        let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let volume = http.local_addr().unwrap().to_string();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let seen = requests.clone();
        let http = tokio::spawn(async move {
            for response in responses {
                let (mut socket, _) = http.accept().await.unwrap();
                let mut bytes = Vec::new();
                let header_end = loop {
                    let mut buf = [0; 4096];
                    let n = socket.read(&mut buf).await.unwrap();
                    assert_ne!(n, 0);
                    bytes.extend_from_slice(&buf[..n]);
                    if let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                        break end + 4;
                    }
                    assert!(bytes.len() < 65536);
                };
                let headers = String::from_utf8_lossy(&bytes[..header_end]).to_string();
                let length: usize = headers
                    .lines()
                    .find_map(|line| {
                        let (key, value) = line.split_once(':')?;
                        key.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse().unwrap())
                    })
                    .unwrap();
                assert!(length < 65536);
                while bytes.len() < header_end + length {
                    let mut buf = [0; 4096];
                    let n = socket.read(&mut buf).await.unwrap();
                    assert_ne!(n, 0);
                    bytes.extend_from_slice(&buf[..n]);
                }
                let body = &bytes[header_end..header_end + length];
                let start = body.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
                let end = start
                    + body[start..]
                        .windows(4)
                        .position(|w| w == b"\r\n--")
                        .unwrap();
                seen.lock().unwrap().push((
                    headers.lines().next().unwrap().to_string(),
                    body[start..end].to_vec(),
                ));
                socket.write_all(response.as_bytes()).await.unwrap();
            }
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let filer = listener.local_addr().unwrap().to_string();
        let assignments = Arc::new(AtomicUsize::new(0));
        let service = Assignments {
            volume,
            calls: assignments.clone(),
        };
        let grpc = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(service)
                .serve_with_incoming(
                    tonic::codegen::tokio_stream::wrappers::TcpListenerStream::new(listener),
                )
                .await
                .unwrap();
        });
        Self {
            filer,
            assignments,
            requests,
            http,
            grpc,
        }
    }
    async fn settle_http(&mut self) {
        tokio::time::timeout(std::time::Duration::from_secs(10), &mut self.http)
            .await
            .expect("HTTP fixture did not finish")
            .unwrap();
    }
    async fn upload(&self) -> anyhow::Result<sw_client::filer_pb::FileChunk> {
        let mut filer = FilerClient::connect(&self.filer).await?;
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            Writer::new().upload_chunk(&mut filer, "/d/key", "key", 24, DATA),
        )
        .await
        .unwrap()
    }
}

#[tokio::test]
async fn http_refused_before_append_reassigns_once_and_preserves_bytes() {
    let mut cluster = Cluster::start(vec![REFUSED, OK]).await;
    let chunk = cluster
        .upload()
        .await
        .expect("definitely unwritten HTTP upload should be reassigned once");
    assert_eq!(
        (chunk.file_id.as_str(), chunk.offset, chunk.size),
        ("2,abcd", 24, DATA.len() as u64)
    );
    cluster.settle_http().await;
    assert_eq!(cluster.assignments.load(Ordering::SeqCst), 2);
    assert_eq!(
        *cluster.requests.lock().unwrap(),
        vec![
            ("POST /1,abcd HTTP/1.1".to_string(), DATA.to_vec()),
            ("POST /2,abcd HTTP/1.1".to_string(), DATA.to_vec()),
        ]
    );
}

#[tokio::test]
async fn http_ambiguous_failures_never_reassign_or_retry() {
    // A plain HTTP error, a disconnect after consuming the request, and an
    // unrecognized outcome must not turn into a second write.
    for response in [
        "HTTP/1.1 409 Conflict\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        "HTTP/1.1 409 Conflict\r\nContent-Length: 20\r\nConnection: close\r\n\r\nvolume 1 is read only",
        "HTTP/1.1 500 Internal Server Error\r\nx-seaweed-write-outcome: refused-before-append\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 20\r\nConnection: close\r\n\r\nvolume 1 is read only",
        "HTTP/1.1 503 Service Unavailable\r\nx-seaweed-write-outcome: refused-before-append\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        "",
        "HTTP/1.1 500 Internal Server Error\r\nx-seaweed-write-outcome: unknown\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
    ] {
        let mut cluster = Cluster::start(vec![response]).await;
        let error = cluster.upload().await.unwrap_err();
        cluster.settle_http().await;
        assert!(!sw_client::is_not_written(&error));
        assert_eq!(cluster.assignments.load(Ordering::SeqCst), 1);
        assert_eq!(*cluster.requests.lock().unwrap(), vec![
            ("POST /1,abcd HTTP/1.1".to_string(), DATA.to_vec()),
        ]);
    }
}

#[tokio::test]
async fn http_second_refusal_stops_after_one_reassignment() {
    let mut cluster = Cluster::start(vec![REFUSED, REFUSED]).await;
    let error = cluster.upload().await.unwrap_err();
    cluster.settle_http().await;
    assert!(sw_client::is_not_written(&error));
    assert_eq!(cluster.assignments.load(Ordering::SeqCst), 2);
    assert_eq!(cluster.requests.lock().unwrap().len(), 2);
}
