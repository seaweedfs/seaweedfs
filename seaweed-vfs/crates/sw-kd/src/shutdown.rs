//! Saves what writers have not synced yet when the daemon is told to stop.

use std::collections::HashMap;
use std::io::Write;

use anyhow::{Context, Result};
use tokio::signal::unix::{signal, SignalKind};
use tokio::task::JoinSet;

use crate::proto::{self, SwvfsReply};
use crate::{flush_path, State, MUTATION_CONCURRENCY};

/// On SIGTERM or SIGINT, save every write buffer and exit. A second signal exits
/// at once.
pub(crate) fn spawn(rt: &tokio::runtime::Handle, st: State, mut dev: std::fs::File) -> Result<()> {
    let _in_runtime = rt.enter();
    let mut term = signal(SignalKind::terminate()).context("handling SIGTERM")?;
    let mut int = signal(SignalKind::interrupt()).context("handling SIGINT")?;
    rt.spawn(async move {
        tokio::select! {
            _ = term.recv() => {}
            _ = int.recv() => {}
        }
        log::info!("stopping: saving unsynced writes");
        let saved_all = tokio::select! {
            saved = save_all(&st, &mut dev) => saved,
            _ = term.recv() => false,
            _ = int.recv() => false,
        };
        if !saved_all {
            log::error!("stopped with unsaved writes; fsync() and close() will report them");
        }
        std::process::exit(if saved_all { 0 } else { 1 });
    });
    Ok(())
}

/// Wait until the requests that run are answered and start no more, save the write
/// buffers, and tell the kernel module of each file saved: it takes the others for lost.
async fn save_all(st: &State, dev: &mut std::fs::File) -> bool {
    std::mem::forget(st.serving.clone().write_owned().await);
    // Two names of a file replace each other's chunk list if saved at once.
    let mut paths: HashMap<u64, Vec<String>> = HashMap::new();
    for (path, buf) in st.bufs.lock().unwrap().iter() {
        paths.entry(buf.ino).or_default().push(path.clone());
    }
    let mut files = paths.into_iter();
    let mut flushes = JoinSet::new();
    let mut saved_all = st.lost.lock().unwrap().is_empty();
    loop {
        while flushes.len() < MUTATION_CONCURRENCY {
            let Some((ino, paths)) = files.next() else {
                break;
            };
            let mut st = st.clone();
            flushes.spawn(async move {
                let mut saved = true;
                for path in paths {
                    saved &= flush_path(&mut st, 0, &path, ino).await.0.error == 0;
                }
                (ino, saved)
            });
        }
        match flushes.join_next().await {
            Some(Ok((ino, true))) => {
                let mut msg = st.tell_saved(SwvfsReply::ok(0), "", ino);
                msg.attr.ino = ino;
                if let Err(e) = dev.write_all(proto::as_bytes(&msg)) {
                    log::error!("telling the module that inode {ino} is saved: {e}");
                    saved_all = false;
                }
            }
            Some(Ok((_, false))) => saved_all = false,
            Some(Err(e)) => {
                log::error!("saving a file: {e}");
                saved_all = false;
            }
            None => return saved_all,
        }
    }
}
