//! `sw-fuse` — SeaweedFS userspace VFS daemon (FUSE front-end).
//!
//! This binary mounts a SeaweedFS tree via FUSE. The kernel module's daemon,
//! `sw-kd`, drives the same `sw-client` logic over a char device instead.

use std::path::Path;
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use clap::Parser;
use fuser::MountOption;
use sw_client::{FilerClient, Security};

use sw_fuse::fs;
use sw_fuse::inode::InodeMap;
use sw_fuse::subscribe;

#[derive(Parser, Debug)]
#[command(
    name = "sw-fuse",
    version,
    about = "SeaweedFS userspace VFS daemon (FUSE)"
)]
struct Args {
    /// Mount point (will be created if it does not exist).
    mountpoint: String,

    /// Filer gRPC address, host:port (e.g. 10.0.0.1:18888).
    #[arg(long, default_value = "127.0.0.1:18888")]
    filer: String,

    /// Allow other users to access the mount (requires user_allow_other in /etc/fuse.conf).
    #[arg(long, default_value_t = false)]
    allow_other: bool,

    /// Auto-unmount when the daemon exits. Note: libfuse forces `allow_other`
    /// alongside auto_unmount, so this also requires user_allow_other in /etc/fuse.conf.
    #[arg(long, default_value_t = false)]
    auto_unmount: bool,

    /// Mount read-only.
    #[arg(long, default_value_t = false)]
    read_only: bool,

    /// Take a cross-mount write lock on the filer for every writable open and
    /// create, so two mounts don't write the same file concurrently — what the
    /// Go mount's -dlm calls "only one mount writes a file at a time", and off
    /// by default here for the same reason it is there.
    ///
    /// This is only the write half of distributed locking. It is NOT advisory
    /// locking: flock/fcntl from applications are unaffected either way, and
    /// routing those across mounts is a separate concern (sw-kd's
    /// --distributed-locks). Coherence without this is close-to-open.
    ///
    /// Enable only if concurrent cross-mount writers are a real risk for your
    /// workload, and note the cost: acquisition blocks the single-threaded FUSE
    /// session for up to LIVE_LOCK_TTL + 1s, so a contended file stalls the
    /// whole mount, and on timeout the write proceeds unlocked anyway.
    #[arg(long, default_value_t = false)]
    dlm_writes: bool,
}

fn main() -> Result<()> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    let args = Args::parse();

    std::fs::create_dir_all(&args.mountpoint)
        .with_context(|| format!("creating mountpoint {}", args.mountpoint))?;

    let mut options = vec![
        MountOption::FSName("seaweedfs".to_string()),
        MountOption::Subtype("seaweedvfs".to_string()),
        MountOption::DefaultPermissions,
    ];
    if args.auto_unmount {
        options.push(MountOption::AutoUnmount);
    }
    if args.read_only {
        options.push(MountOption::RO);
    }
    if args.allow_other {
        options.push(MountOption::AllowOther);
    }

    // One multi-threaded tokio runtime drives all async I/O (filer gRPC, and
    // later volume HTTP). The FUSE dispatch thread blocks on it per request.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_name("sw-fuse-io")
        .build()
        .context("building tokio runtime")?;

    let security = Arc::new(Security::load()?);
    log::info!("connecting to filer {}", args.filer);
    let (client, config) = runtime.block_on(async {
        let mut c = FilerClient::connect_with(&args.filer, &security).await?;
        let cfg = c.get_configuration().await?;
        anyhow::Ok((c, cfg))
    })?;
    sw_client::enforce_inode_condition(&config).with_context(|| args.filer.clone())?;
    log::info!(
        "filer config: version={:?} cluster_id={:?} filer_group={:?} collection={:?} replication={:?} cipher={} max_mb={} signature={}",
        config.version, config.cluster_id, config.filer_group, config.collection,
        config.replication, config.cipher, config.max_mb, config.signature,
    );

    log::info!(
        "mounting seaweedfs at {} (filer={})",
        args.mountpoint,
        args.filer
    );
    // This mount's own signature (distinct from the filer's), tagged on our
    // mutations so the follower skips our echoes. Derived from time + pid.
    let self_signature = {
        let n = sw_client::now_ns();
        let pid = std::process::id() as i64;
        (((n ^ (n >> 32)) ^ (pid << 16)) as i32) | 1
    };
    log::info!("self signature: {self_signature}");
    let inodes = Arc::new(Mutex::new(InodeMap::new()));
    let file_handles = fs::FileHandles::default();
    let follower = client.clone();
    let filesystem = fs::SeaweedFs::new(
        runtime,
        client,
        config,
        self_signature,
        inodes.clone(),
        file_handles.clone(),
        args.dlm_writes,
        &security,
    )?;

    // Build the session so we can hand a cache Notifier to the metadata follower.
    let mut session = fuser::Session::new(filesystem, Path::new(&args.mountpoint), &options)
        .context("creating FUSE session")?;
    subscribe::spawn(
        follower,
        self_signature,
        inodes,
        file_handles,
        session.notifier(),
    );

    // Blocks until the filesystem is unmounted (fusermount3 -u or SIGINT).
    session.run().context("FUSE session run")?;

    log::info!("unmounted, exiting");
    Ok(())
}
