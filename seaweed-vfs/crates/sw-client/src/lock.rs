//! Distributed file lock (DLM) for cross-mount write coordination, via the
//! filer's `DistributedLock` RPC. Mirrors `cluster/lock_client.go`'s `LiveLock`:
//! a writable file holds a lock keyed by its path, blocking until acquired,
//! renewing it in the background, and releasing it on close — so only one mount
//! writes a given file at a time.
//!
//! The filer lock ring shards a key to an owning filer; we start at the seed
//! filer and follow the `lock_host_moved_to` redirect in the response, so the
//! client-side hash ring is unnecessary for correctness.

use std::time::Duration;

use tokio::runtime::Handle;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use crate::FilerClient;

/// Matches `lock_manager.LiveLockTTL`: the lock is held for this long and
/// renewed at half the interval.
pub const LIVE_LOCK_TTL: Duration = Duration::from_secs(7);

/// Per-RPC ceiling for a single lock/unlock call, so a hung filer can't stall a
/// renewal or unlock (and, through `stop()`, wedge the single-threaded mount).
const RPC_TIMEOUT: Duration = Duration::from_secs(5);

/// Convert a SeaweedFS `ServerAddress` (`host:httpPort` or
/// `host:httpPort.grpcPort`) to its gRPC `host:port`, which is what
/// [`FilerClient::connect`] dials. `lock_host_moved_to` arrives in this form, so
/// in a multi-filer cluster the redirect must be converted, not dialed verbatim.
/// Mirrors `pb.ServerAddress.ToGrpcAddress`.
fn to_grpc_address(addr: &str) -> String {
    let Some(colon) = addr.rfind(':') else {
        return addr.to_string();
    };
    let (host, ports) = (&addr[..colon], &addr[colon + 1..]);
    if let Some(dot) = ports.rfind('.') {
        if !ports[dot + 1..].is_empty() {
            return format!("{host}:{}", &ports[dot + 1..]);
        }
    }
    match ports.parse::<u32>() {
        Ok(p) => format!("{host}:{}", p + 10000),
        Err(_) => addr.to_string(),
    }
}

/// Creates [`LiveLock`]s against a seed filer. Cheap to clone.
#[derive(Clone)]
pub struct LockClient {
    seed_filer: FilerClient,
    handle: Handle,
}

impl LockClient {
    /// `seed_filer` is asked first; `handle` drives the lock RPCs
    /// and the background renewal.
    pub fn new(seed_filer: FilerClient, handle: Handle) -> Self {
        Self { seed_filer, handle }
    }

    /// Try to acquire the lock named `key` for `owner`, waiting up to `deadline`.
    /// Returns `None` if it could not be taken in time — the caller proceeds
    /// without it rather than wedging.
    ///
    /// Unlike the Go mount, which blocks indefinitely, this is bounded: the FUSE
    /// front-end serializes upcalls (`&mut self`), so an unbounded wait under
    /// contention would stall the whole mount and a killed client would wedge it
    /// permanently. The deadline outlasts the lock TTL, so a crashed holder's
    /// lock (which expires at the TTL) is still acquired. Without contention the
    /// first attempt succeeds immediately.
    pub fn acquire(&self, key: String, owner: String, deadline: Duration) -> Option<LiveLock> {
        let seed = self.seed_filer.clone();
        let (conn, token) = self.handle.block_on(async {
            let mut conn = LockConn::new(seed);
            match tokio::time::timeout(deadline, conn.acquire_blocking(&key, &owner)).await {
                Ok(token) => Some((conn, token)),
                Err(_) => None,
            }
        })?;
        log::debug!("DLM acquired key={key} owner={owner} token={token}");
        let (stop_tx, stop_rx) = oneshot::channel();
        let task = self
            .handle
            .spawn(renew_loop(conn, key, owner, token, stop_rx));
        Some(LiveLock {
            handle: self.handle.clone(),
            stop_tx: Some(stop_tx),
            task: Some(task),
        })
    }
}

/// A held distributed lock. Renews in the background; releases on `stop()` or
/// drop.
pub struct LiveLock {
    handle: Handle,
    stop_tx: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
}

impl LiveLock {
    /// Release the lock and wait for the unlock to complete.
    pub fn stop(mut self) {
        self.signal();
        if let Some(task) = self.task.take() {
            let _ = self.handle.block_on(task);
        }
    }

    fn signal(&mut self) {
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(());
        }
    }
}

impl Drop for LiveLock {
    fn drop(&mut self) {
        // Signal the renewal task to release; it unlocks and exits on its own.
        self.signal();
    }
}

/// A filer connection for one lock, following `lock_host_moved_to` redirects and
/// falling back to the seed after repeated transport failures.
struct LockConn {
    host: String,
    seed: FilerClient,
    client: Option<FilerClient>,
    failures: u32,
}

impl LockConn {
    fn new(seed: FilerClient) -> Self {
        Self {
            host: seed.addr().to_string(),
            seed,
            client: None,
            failures: 0,
        }
    }

    async fn client(&mut self) -> anyhow::Result<&mut FilerClient> {
        if self.client.is_none() {
            self.client = Some(self.seed.connect_to(&self.host).await?);
        }
        Ok(self.client.as_mut().unwrap())
    }

    /// One `DistributedLock` attempt. On success returns `(renew_token,
    /// error_message)`; a non-empty error means contended (not yet held).
    async fn lock_once(
        &mut self,
        key: &str,
        owner: &str,
        renew_token: &str,
    ) -> anyhow::Result<(String, String)> {
        let secs = LIVE_LOCK_TTL.as_secs() as i64;
        let resp = match self.client().await {
            Ok(c) => match tokio::time::timeout(
                RPC_TIMEOUT,
                c.distributed_lock(key, secs, renew_token, owner),
            )
            .await
            {
                Ok(r) => r,
                Err(_) => Err(anyhow::anyhow!("DistributedLock timed out")),
            },
            Err(e) => Err(e),
        };
        match resp {
            Ok(r) => {
                self.failures = 0;
                if !r.lock_host_moved_to.is_empty() {
                    let grpc = to_grpc_address(&r.lock_host_moved_to);
                    if grpc != self.host {
                        self.host = grpc;
                        self.client = None; // reconnect to the new owner
                    }
                }
                Ok((r.renew_token, r.error))
            }
            Err(e) => {
                self.client = None;
                if self.host != self.seed.addr() {
                    self.failures += 1;
                    if self.failures >= 3 {
                        self.host = self.seed.addr().to_string();
                        self.failures = 0;
                    }
                }
                Err(e)
            }
        }
    }

    /// Block until the lock is held, returning its renew token. Retries at a
    /// steady ~1s cadence so a release on another mount is picked up promptly.
    async fn acquire_blocking(&mut self, key: &str, owner: &str) -> String {
        loop {
            match self.lock_once(key, owner, "").await {
                Ok((token, err)) if err.is_empty() && !token.is_empty() => return token,
                Ok((_, err)) => {
                    log::debug!("DLM contended key={key}: {err}");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                Err(e) => {
                    log::debug!("DLM lock_once err key={key}: {e:#}");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    }

    async fn unlock(&mut self, key: &str, renew_token: &str) {
        if let Ok(c) = self.client().await {
            let _ = tokio::time::timeout(RPC_TIMEOUT, c.distributed_unlock(key, renew_token)).await;
        }
    }
}

/// Renew the lock at half the TTL until stopped, then release it.
async fn renew_loop(
    mut conn: LockConn,
    key: String,
    owner: String,
    mut token: String,
    mut stop_rx: oneshot::Receiver<()>,
) {
    let mut ticker = tokio::time::interval(LIVE_LOCK_TTL / 2);
    ticker.tick().await; // the first tick fires immediately; skip it
    loop {
        tokio::select! {
            _ = &mut stop_rx => break,
            _ = ticker.tick() => {
                match conn.lock_once(&key, &owner, &token).await {
                    Ok((new_token, err)) if err.is_empty() && !new_token.is_empty() => {
                        token = new_token;
                    }
                    Ok((_, err)) => log::warn!("DLM renewal lost lock key={key}: {err}"),
                    Err(e) => log::warn!("DLM renewal failed key={key}: {e:#}"),
                }
            }
        }
    }
    log::debug!("DLM releasing key={key}");
    conn.unlock(&key, &token).await;
}

#[cfg(test)]
mod tests {
    use super::to_grpc_address;

    #[test]
    fn server_address_to_grpc() {
        assert_eq!(to_grpc_address("10.0.0.2:8888.18888"), "10.0.0.2:18888");
        assert_eq!(to_grpc_address("10.0.0.2:8888"), "10.0.0.2:18888");
        assert_eq!(to_grpc_address("host:80"), "host:10080");
        assert_eq!(to_grpc_address("noport"), "noport");
    }
}
