//! `sw-kd` binary — the SeaweedFS kernel-module userspace daemon.
//!
//! Thin entry point: parse args, build the volume HTTP data-plane transport, and
//! hand off to [`sw_kd::run`], which owns the mount loop. The loop is exposed as
//! a library function so another binary can use its own transport without
//! duplicating the daemon.

use std::sync::Arc;

use anyhow::Result;
use clap::Parser;
use sw_client::{Security, VolumeTransport};
use sw_kd::{run, Args};

// Use jemalloc on Linux (the only platform the daemon runs on). glibc malloc
// fragments under the daemon's sustained mixed-size read/protobuf churn and
// ratchets RSS to the allocation high-water mark; jemalloc keeps RSS near the
// live working set.
#[cfg(target_os = "linux")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

// Run a background purge thread and decay dirty/muzzy pages back to the OS within
// ~1s of being freed, so RSS falls after bursts instead of only growing. jemalloc
// reads this symbol at init (enabled by the `unprefixed_malloc_on_supported_platforms`
// feature). Override at runtime with `_RJEM_MALLOC_CONF`.
#[cfg(target_os = "linux")]
#[allow(non_upper_case_globals)]
#[export_name = "malloc_conf"]
pub static malloc_conf: &[u8] = b"background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:1000\0";

fn main() -> Result<()> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    let args = Args::parse();

    let security = Arc::new(Security::load()?);
    log::info!("data plane: volume HTTP");
    let transport: Arc<dyn VolumeTransport> = Arc::new(security.transport()?);

    run(args, security, transport)
}
