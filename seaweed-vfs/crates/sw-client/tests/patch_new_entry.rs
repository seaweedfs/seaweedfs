//! An attribute of an entry that the filer owning its path has not heard of yet.

use std::convert::Infallible;
use std::future::{ready, Future, Ready};
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, Ordering::SeqCst};
use std::sync::Arc;
use std::task::{Context, Poll};

use sw_client::filer_pb::{
    Entry, FilerError, FuseAttributes, LookupDirectoryEntryRequest, LookupDirectoryEntryResponse,
    ObjectTransactionRequest, ObjectTransactionResponse,
};
use sw_client::{FilerClient, PatchRefused, XattrMust};
use tonic::body::BoxBody;
use tonic::codec::ProstCodec;
use tonic::codegen::{http, Service};
use tonic::server::{Grpc, NamedService, UnaryService};
use tonic::transport::server::{Server, TcpIncoming};
use tonic::{Request, Response, Status};

/// Has `/d/f` as inode 9. The owner refuses the first `behind` patches as it has
/// no entry, and with `xattr_refused` the next one for the attribute.
#[derive(Clone)]
struct FakeFiler {
    behind: u32,
    xattr_refused: bool,
    patches: Arc<AtomicU32>,
}

impl FakeFiler {
    async fn serve(behind: u32, xattr_refused: bool) -> (Arc<AtomicU32>, FilerClient) {
        let patches = Arc::new(AtomicU32::new(0));
        let filer = FakeFiler {
            behind,
            xattr_refused,
            patches: patches.clone(),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let incoming = TcpIncoming::from_listener(listener, true, None).unwrap();
        tokio::spawn(
            Server::builder()
                .add_service(filer)
                .serve_with_incoming(incoming),
        );
        (patches, FilerClient::connect(&addr).await.unwrap())
    }
}

impl UnaryService<LookupDirectoryEntryRequest> for FakeFiler {
    type Response = LookupDirectoryEntryResponse;
    type Future = Ready<Result<Response<Self::Response>, Status>>;
    fn call(&mut self, _: Request<LookupDirectoryEntryRequest>) -> Self::Future {
        let entry = Entry {
            name: "f".to_string(),
            attributes: Some(FuseAttributes {
                inode: 9,
                ..Default::default()
            }),
            ..Default::default()
        };
        ready(Ok(Response::new(LookupDirectoryEntryResponse {
            entry: Some(entry),
            ..Default::default()
        })))
    }
}

impl UnaryService<ObjectTransactionRequest> for FakeFiler {
    type Response = ObjectTransactionResponse;
    type Future = Ready<Result<Response<Self::Response>, Status>>;
    fn call(&mut self, _: Request<ObjectTransactionRequest>) -> Self::Future {
        let behind = self.patches.fetch_add(1, SeqCst) < self.behind;
        let mut resp = ObjectTransactionResponse::default();
        if behind || self.xattr_refused {
            resp.error = "precondition failed".to_string();
            resp.error_code = FilerError::PreconditionFailed as i32;
            resp.failed_mutation = (!behind).then_some(0);
        }
        ready(Ok(Response::new(resp)))
    }
}

impl NamedService for FakeFiler {
    const NAME: &'static str = "filer_pb.SeaweedFiler";
}

impl Service<http::Request<BoxBody>> for FakeFiler {
    type Response = http::Response<BoxBody>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Infallible>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: http::Request<BoxBody>) -> Self::Future {
        let filer = self.clone();
        Box::pin(async move {
            Ok(match req.uri().path().rsplit('/').next() {
                Some("LookupDirectoryEntry") => {
                    let codec = ProstCodec::<_, LookupDirectoryEntryRequest>::default();
                    Grpc::new(codec).unary(filer, req).await
                }
                Some("ObjectTransaction") => {
                    let codec = ProstCodec::<_, ObjectTransactionRequest>::default();
                    Grpc::new(codec).unary(filer, req).await
                }
                other => panic!("unexpected call {other:?}"),
            })
        })
    }
}

/// Create the attribute `k` of `/d/f` while it is `inode`, and count the patches.
async fn patch(behind: u32, xattr_refused: bool, inode: u64) -> (Result<(), PatchRefused>, u32) {
    let (patches, mut client) = FakeFiler::serve(behind, xattr_refused).await;
    let value = Some(b"v".to_vec());
    let must = Some(XattrMust::NotExist);
    let done = client
        .patch_extended("/d", "f", 1, inode, "k", value, must)
        .await
        .unwrap();
    (done, patches.load(SeqCst))
}

#[tokio::test]
async fn a_patch_waits_for_the_owner_to_hear_of_a_new_entry() {
    for inode in [9, 0] {
        assert!(matches!(patch(3, false, inode).await, (Ok(()), 4)));
    }
}

#[tokio::test]
async fn a_patch_of_a_replaced_entry_is_refused_at_once() {
    let refused = patch(u32::MAX, false, 8).await;
    assert!(matches!(refused, (Err(PatchRefused::StaleInode), 1)));
}

#[tokio::test]
async fn a_patch_does_not_wait_forever_or_for_the_attribute() {
    let refused = patch(u32::MAX, false, 9).await;
    assert!(matches!(refused, (Err(PatchRefused::StaleInode), 2..)));
    let refused = patch(0, true, 9).await;
    assert!(matches!(refused, (Err(PatchRefused::Xattr), 1)));
}
