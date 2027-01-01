//! Saves what writers have not synced yet when the daemon is told to stop.

use std::collections::HashMap;
use std::io::Write;

use anyhow::{Context, Result};
use tokio::signal::unix::{signal, SignalKind};
use tokio::task::JoinSet;

use crate::proto::{self, SwvfsReply};
use crate::{flush_file, State, MUTATION_CONCURRENCY};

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
/// buffers, and tell the kernel module of each inode saved: it takes the others for lost.
pub(crate) async fn save_all(st: &State, dev: &mut std::fs::File) -> bool {
    std::mem::forget(st.serving.clone().write_owned().await);
    let mut files = Vec::new();
    // The write buffers left to save: a file and its copy have the same inode.
    let mut left: HashMap<u64, usize> = HashMap::new();
    for (file, buf) in st.bufs.lock().unwrap().iter() {
        files.push((*file, buf.names.first().cloned().unwrap_or_default()));
        *left.entry(file.ino).or_default() += 1;
    }
    let mut files = files.into_iter();
    let mut flushes = JoinSet::new();
    let mut saved_all = true;
    loop {
        while flushes.len() < MUTATION_CONCURRENCY {
            let Some((file, path)) = files.next() else {
                break;
            };
            let mut st = st.clone();
            flushes.spawn(async move {
                let saved = flush_file(&mut st, 0, &path, file).await.error == 0;
                (file.ino, saved)
            });
        }
        match flushes.join_next().await {
            Some(Ok((ino, true))) => {
                let left = left.entry(ino).or_default();
                *left -= 1;
                if *left > 0 {
                    continue;
                }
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
