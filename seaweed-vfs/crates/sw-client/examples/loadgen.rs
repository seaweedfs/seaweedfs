//! Bulk-create empty filer entries (metadata only, no chunks) for memory-scaling
//! tests. Builds a tree `<base>/d<NNNNN>/f<NNNNNN>`.
//!
//! Usage: loadgen <filer_addr> <base_dir> <num_dirs> <files_per_dir> [start_dir]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use anyhow::Result;
use sw_client::filer_pb::{Entry, FuseAttributes};
use sw_client::{mode, now_unix, FilerClient};

const CONCURRENCY: usize = 128;

#[tokio::main]
async fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    if a.len() < 5 {
        eprintln!(
            "usage: {} <filer> <base_dir> <num_dirs> <files_per_dir> [start_dir]",
            a.first().map(String::as_str).unwrap_or("loadgen")
        );
        std::process::exit(2);
    }
    let filer = a[1].clone();
    let base = a[2].trim_end_matches('/').to_string();
    let num_dirs: usize = a[3].parse()?;
    let files_per_dir: usize = a[4].parse()?;
    let start_dir: usize = a.get(5).and_then(|s| s.parse().ok()).unwrap_or(0);

    let client = FilerClient::connect(&filer).await?;
    let (sec, nsec) = now_unix();
    let attrs = |mode_bits: u32| {
        Some(FuseAttributes {
            file_mode: mode_bits,
            mtime: sec,
            mtime_ns: nsec,
            crtime: sec,
            crtime_ns: nsec,
            ctime: sec,
            ctime_ns: nsec,
            atime: sec,
            atime_ns: nsec,
            ..Default::default()
        })
    };
    let dir_entry = |name: String| Entry {
        name,
        is_directory: true,
        attributes: attrs(mode::GO_MODE_DIR | 0o755),
        ..Default::default()
    };
    let file_entry = |name: String| Entry {
        name,
        is_directory: false,
        attributes: attrs(0o644),
        ..Default::default()
    };

    // Ensure the base dir exists (ignore "already exists").
    let _ = client
        .clone()
        .create_entry(
            "/",
            dir_entry(base.trim_start_matches('/').to_string()),
            0,
            false,
            true,
        )
        .await;

    let sem = Arc::new(tokio::sync::Semaphore::new(CONCURRENCY));
    let done = Arc::new(AtomicUsize::new(0));
    let mut set = tokio::task::JoinSet::new();

    for di in start_dir..(start_dir + num_dirs) {
        let dpath = format!("{base}/d{di:05}");
        if let Err(e) = client
            .clone()
            .create_entry(&base, dir_entry(format!("d{di:05}")), 0, false, true)
            .await
        {
            eprintln!("warning: create dir {dpath}: {e:#}");
        }
        for fi in 0..files_per_dir {
            let permit = sem.clone().acquire_owned().await.unwrap();
            let mut c = client.clone();
            let dpath = dpath.clone();
            let fe = file_entry(format!("f{fi:06}"));
            let done = done.clone();
            set.spawn(async move {
                let _p = permit;
                if c.create_entry(&dpath, fe, 0, false, true).await.is_ok() {
                    done.fetch_add(1, Ordering::Relaxed);
                }
            });
            // Reap finished tasks so the JoinSet stays bounded even when
            // files_per_dir is very large.
            while set.len() > 4000 {
                set.join_next().await;
            }
        }
    }
    while set.join_next().await.is_some() {}
    eprintln!(
        "created {} files under {base} (dirs {start_dir}..{})",
        done.load(Ordering::Relaxed),
        start_dir + num_dirs
    );
    Ok(())
}
