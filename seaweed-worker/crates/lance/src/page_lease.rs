//! Page leases: Lance tags named `weed-vector-page-{expiry}-{digest}-{uuid}`
//! that hold the version a paged query read until its page tokens expire,
//! `expiry` in Unix seconds and `digest` the paged request's.

use std::time::{SystemTime, UNIX_EPOCH};

use lance::Dataset;

pub const PREFIX: &str = "weed-vector-page-";

/// The expiry and request digest a page lease's name records.
pub fn parts(tag: &str) -> Option<(u64, &str)> {
    let mut it = tag.strip_prefix(PREFIX)?.splitn(3, '-');
    let expiry = it.next()?.parse().ok()?;
    let digest = it.next()?;
    it.next()?;
    Some((expiry, digest))
}

/// Whether a lease expiring at `expiry` has expired at `now`, both in Unix
/// seconds.
pub fn expired(expiry: u64, now: u64) -> bool {
    expiry <= now
}

pub fn unix_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// Deletes `dataset`'s page leases that expired before `now`, so an index no
/// query reaches again does not keep their versions from cleanup. A tag that
/// cannot be deleted stays, and cleanup refuses its version as before.
pub async fn reap_expired(dataset: &Dataset, now: u64) {
    let Ok(tags) = dataset.tags().list().await else {
        return;
    };
    for name in tags.keys() {
        if parts(name).is_some_and(|(expiry, _)| expired(expiry, now)) {
            let _ = dataset.tags().delete(name).await;
        }
    }
}
