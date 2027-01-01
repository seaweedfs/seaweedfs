//! A filer with one entry, which another client can change right before an
//! update is checked. sw-kd's tests use it too.

use std::collections::HashMap;
use std::convert::Infallible;
use std::future::{ready, Future, Ready};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use sw_client::filer_pb::write_condition::Kind;
use sw_client::filer_pb::{
    AtomicRenameEntryRequest, AtomicRenameEntryResponse, Entry, FileChunk, FuseAttributes,
    LookupDirectoryEntryRequest, LookupDirectoryEntryResponse, UpdateEntryRequest,
    UpdateEntryResponse,
};
use sw_client::FilerClient;
use tokio::sync::oneshot;
use tonic::body::BoxBody;
use tonic::codec::ProstCodec;
use tonic::codegen::{http, Service};
use tonic::server::{Grpc, NamedService, UnaryService};
use tonic::transport::server::{Server, TcpIncoming};
use tonic::{Request, Response, Status};

type Interfere = Box<dyn FnMut(&mut Option<Entry>) + Send>;

#[derive(Default)]
struct Stored {
    entry: Option<Entry>,
    /// What these paths have instead of `entry`.
    others: HashMap<String, Option<Entry>>,
    interfere: Option<Interfere>,
    /// Answers of lookups to come, of a filer that is behind.
    stale: Vec<Entry>,
    /// Told when the next lookup has read the entry, and what lets it answer.
    held: Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>,
    /// As `held`, for the next rename.
    held_rename: Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>,
    updates: usize,
    /// How many of the next updates are stored without an answer.
    unanswered: usize,
}

#[derive(Clone, Default)]
pub struct FakeFiler(Arc<Mutex<Stored>>);

impl FakeFiler {
    /// Serve `entry`; `interfere` is what another client does to it before each
    /// update is checked.
    pub async fn serve(
        entry: Entry,
        interfere: impl FnMut(&mut Option<Entry>) + Send + 'static,
    ) -> (Self, FilerClient) {
        let filer = Self::default();
        {
            let mut stored = filer.0.lock().unwrap();
            stored.entry = Some(entry);
            stored.interfere = Some(Box::new(interfere));
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let incoming = TcpIncoming::from_listener(listener, true, None).unwrap();
        tokio::spawn(
            Server::builder()
                .add_service(filer.clone())
                .serve_with_incoming(incoming),
        );
        (filer, FilerClient::connect_lazy(&addr).unwrap())
    }

    pub fn entry(&self) -> Option<Entry> {
        self.0.lock().unwrap().entry.clone()
    }

    #[allow(dead_code)]
    pub fn put(&self, path: &str, entry: Option<Entry>) {
        let mut stored = self.0.lock().unwrap();
        stored.others.insert(path.to_string(), entry);
    }

    #[allow(dead_code)]
    pub fn get(&self, path: &str) -> Option<Entry> {
        self.0.lock().unwrap().others[path].clone()
    }

    /// The updates received, refused ones too.
    #[allow(dead_code)]
    pub fn updates(&self) -> usize {
        self.0.lock().unwrap().updates
    }

    #[allow(dead_code)]
    pub fn lose_answers(&self, updates: usize) {
        self.0.lock().unwrap().unanswered = updates;
    }

    #[allow(dead_code)]
    pub fn change(&self, change: impl FnOnce(&mut Entry)) {
        change(self.0.lock().unwrap().entry.as_mut().unwrap());
    }

    #[allow(dead_code)]
    pub fn answer_lookups_with(&self, stale: Vec<Entry>) {
        self.0.lock().unwrap().stale = stale;
    }

    /// The next lookup reads the entry, completes the receiver, and answers once
    /// the sender is used.
    #[allow(dead_code)]
    pub fn hold_next_lookup(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (read, has_read) = oneshot::channel();
        let (answer, may_answer) = oneshot::channel();
        self.0.lock().unwrap().held = Some((read, may_answer));
        (has_read, answer)
    }

    /// The next rename completes the receiver, and answers once the sender is used. The
    /// test changes the entries.
    #[allow(dead_code)]
    pub fn hold_next_rename(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (asked, is_asked) = oneshot::channel();
        let (answer, may_answer) = oneshot::channel();
        self.0.lock().unwrap().held_rename = Some((asked, may_answer));
        (is_asked, answer)
    }

    fn lookup(
        &self,
        req: LookupDirectoryEntryRequest,
    ) -> Result<LookupDirectoryEntryResponse, Status> {
        let mut stored = self.0.lock().unwrap();
        let entry = match stored.stale.pop() {
            Some(stale) => Some(stale),
            None => match stored.others.get(&path_of(&req.directory, &req.name)) {
                Some(other) => other.clone(),
                None => stored.entry.clone(),
            },
        };
        if entry.is_none() {
            return Err(Status::not_found("no entry"));
        }
        Ok(LookupDirectoryEntryResponse {
            entry,
            ..Default::default()
        })
    }

    fn update(&self, req: UpdateEntryRequest) -> Result<UpdateEntryResponse, Status> {
        let stored = &mut *self.0.lock().unwrap();
        stored.updates += 1;
        if let Some(interfere) = stored.interfere.as_mut() {
            interfere(&mut stored.entry);
        }
        let name = req.entry.as_ref().map_or("", |e| &e.name);
        let entry = match stored.others.get_mut(&path_of(&req.directory, name)) {
            Some(other) => other,
            None => &mut stored.entry,
        };
        let Some(current) = entry.as_ref() else {
            return Err(Status::not_found("no entry"));
        };
        let holds = req.condition.iter().flat_map(|c| &c.clauses).all(|c| {
            if c.kind == Kind::IfEntryEqual as i32 {
                c.expected_entry.as_ref() == Some(current)
            } else {
                c.kind == Kind::IfInode as i32 && c.inode == inode_of(current)
            }
        });
        if !holds {
            return Err(Status::failed_precondition("precondition failed"));
        }
        *entry = req.entry;
        if stored.unanswered > 0 {
            stored.unanswered -= 1;
            return Err(Status::unavailable("connection lost"));
        }
        Ok(UpdateEntryResponse::default())
    }
}

fn path_of(dir: &str, name: &str) -> String {
    format!("{}/{name}", dir.trim_end_matches('/'))
}

fn inode_of(entry: &Entry) -> u64 {
    entry.attributes.as_ref().map_or(0, |a| a.inode)
}

/// A file of `inode` with one chunk of 10 bytes for each of `fids`.
pub fn file(name: &str, inode: u64, fids: &[&str]) -> Entry {
    let mut entry = Entry {
        name: name.to_string(),
        attributes: Some(FuseAttributes {
            inode,
            file_mode: 0o644,
            ..Default::default()
        }),
        ..Default::default()
    };
    fids.iter().for_each(|fid| append(&mut entry, fid));
    entry
}

/// What a write of 10 bytes at the end does to the entry.
pub fn append(entry: &mut Entry, fid: &str) {
    let attributes = entry.attributes.as_mut().unwrap();
    entry.chunks.push(FileChunk {
        file_id: fid.to_string(),
        offset: attributes.file_size as i64,
        size: 10,
        ..Default::default()
    });
    attributes.file_size += 10;
}

/// The chunks of the entry, with their sizes.
pub fn chunks(entry: &Entry) -> Vec<(&str, u64)> {
    entry
        .chunks
        .iter()
        .map(|c| (c.file_id.as_str(), c.size))
        .collect()
}

struct Lookup(FakeFiler);
impl UnaryService<LookupDirectoryEntryRequest> for Lookup {
    type Response = LookupDirectoryEntryResponse;
    type Future = Pin<Box<dyn Future<Output = Result<Response<Self::Response>, Status>> + Send>>;
    fn call(&mut self, req: Request<LookupDirectoryEntryRequest>) -> Self::Future {
        let found = self.0.lookup(req.into_inner());
        let held = self.0 .0.lock().unwrap().held.take();
        Box::pin(async move {
            if let Some((read, may_answer)) = held {
                let _ = read.send(());
                let _ = may_answer.await;
            }
            found.map(Response::new)
        })
    }
}

struct Rename(FakeFiler);
impl UnaryService<AtomicRenameEntryRequest> for Rename {
    type Response = AtomicRenameEntryResponse;
    type Future = Pin<Box<dyn Future<Output = Result<Response<Self::Response>, Status>> + Send>>;
    fn call(&mut self, _: Request<AtomicRenameEntryRequest>) -> Self::Future {
        let held = self.0 .0.lock().unwrap().held_rename.take();
        Box::pin(async move {
            if let Some((asked, may_answer)) = held {
                let _ = asked.send(());
                let _ = may_answer.await;
            }
            Ok(Response::new(AtomicRenameEntryResponse::default()))
        })
    }
}

struct Update(FakeFiler);
impl UnaryService<UpdateEntryRequest> for Update {
    type Response = UpdateEntryResponse;
    type Future = Ready<Result<Response<Self::Response>, Status>>;
    fn call(&mut self, req: Request<UpdateEntryRequest>) -> Self::Future {
        ready(self.0.update(req.into_inner()).map(Response::new))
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
                    let mut grpc = Grpc::new(ProstCodec::default());
                    grpc.unary(Lookup(filer), req).await
                }
                Some("AtomicRenameEntry") => {
                    let mut grpc = Grpc::new(ProstCodec::default());
                    grpc.unary(Rename(filer), req).await
                }
                Some("UpdateEntry") => {
                    let mut grpc = Grpc::new(ProstCodec::default());
                    grpc.unary(Update(filer), req).await
                }
                other => panic!("unexpected call {other:?}"),
            })
        })
    }
}
