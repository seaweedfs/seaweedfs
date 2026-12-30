//! Saves what writers have not synced yet when the daemon is told to stop.

use std::collections::HashSet;
use std::io::Write;

use anyhow::{Context, Result};
use tokio::signal::unix::{signal, SignalKind};
use tokio::task::JoinSet;

use crate::proto::{self, SwvfsReply, PUSH_SAVED};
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

/// Wait for the requests that run and start no more, save the write buffers, and
/// tell the kernel module of each file saved: it takes the others for lost.
async fn save_all(st: &State, dev: &mut std::fs::File) -> bool {
    std::mem::forget(st.serving.clone().write_owned().await);
    let buffers: Vec<(String, u64)> = {
        let bufs = st.bufs.lock().unwrap();
        bufs.iter().map(|(p, b)| (p.clone(), b.ino)).collect()
    };
    let inodes: HashSet<u64> = buffers.iter().map(|(_, ino)| *ino).collect();
    let mut unsaved = HashSet::new();
    let mut flushes = JoinSet::new();
    let mut buffers = buffers.into_iter();
    loop {
        while flushes.len() < MUTATION_CONCURRENCY {
            let Some((path, ino)) = buffers.next() else {
                break;
            };
            let mut st = st.clone();
            flushes.spawn(async move {
                let (reply, _) = flush_path(&mut st, 0, &path).await;
                (ino, reply.error == 0)
            });
        }
        match flushes.join_next().await {
            Some(Ok((_, true))) => {}
            Some(Ok((ino, false))) => {
                unsaved.insert(ino);
            }
            Some(Err(e)) => {
                log::error!("saving a file: {e}");
                return false;
            }
            None => break,
        }
    }
    for ino in inodes.difference(&unsaved) {
        let mut msg = SwvfsReply::ok(0);
        msg.nentries = PUSH_SAVED;
        msg.attr.ino = *ino;
        if let Err(e) = dev.write_all(proto::as_bytes(&msg)) {
            log::error!("telling the module that inode {ino} is saved: {e}");
            return false;
        }
    }
    unsaved.is_empty()
}
