//! Has the filer index the objects whose handles were given to NFS clients, so
//! that it finds them by inode number after a rename or a restart.

use std::time::Duration;

use sw_client::FilerClient;
use tokio::sync::mpsc;

const BATCH: usize = 256;
const ATTEMPTS: u32 = 3;
/// Handles that wait to be indexed; the next one then waits too.
const MAX_WAITING: usize = 1 << 16;

#[derive(Clone)]
pub struct Indexer(mpsc::Sender<(String, u64)>);

impl Indexer {
    pub fn spawn(rt: &tokio::runtime::Handle, mut client: FilerClient) -> Self {
        let (tx, mut rx) = mpsc::channel(MAX_WAITING);
        rt.spawn(async move {
            let mut batch = Vec::new();
            while rx.recv_many(&mut batch, BATCH).await > 0 {
                for attempt in 1.. {
                    match client.index_inodes(&batch).await {
                        Ok(_) => break,
                        Err(e) if attempt == ATTEMPTS => {
                            log::warn!("index {} inodes for NFS handles: {e:#}", batch.len());
                            break;
                        }
                        Err(_) => tokio::time::sleep(Duration::from_secs(1)).await,
                    }
                }
                batch.clear();
            }
        });
        Self(tx)
    }

    /// Returns once the object is noted.
    pub async fn add(&self, path: &str, ino: u64) {
        let _ = self.0.send((path.to_string(), ino)).await;
    }
}
