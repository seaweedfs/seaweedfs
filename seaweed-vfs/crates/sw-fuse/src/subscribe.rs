//! Metadata-subscription follower.
//!
//! Runs on its own thread with its own filer connection, streaming
//! `SubscribeMetadata`. Events we caused (matching our signature) are skipped —
//! the mutating call sites already applied them locally. Each remaining event
//! feeds two consumers:
//!
//! * **Open-handle refresh**: an open handle pins the entry (chunk list and
//!   attributes) it was opened on; reads serve from it and flush writes it
//!   back. Remote changes refresh it from the entry the event itself carries
//!   ([`fs::apply_remote_change`]) — no filer round-trip, so a transient
//!   lookup failure cannot leave a handle stale with the stream cursor already
//!   past the event.
//! * **Kernel cache invalidation** (via the FUSE `Notifier`) for paths the
//!   kernel might have cached. The lookup-style FUSE ops query the filer per
//!   call (no local metadata cache), so this part is a latency optimisation
//!   over the attribute TTL.

use std::ffi::OsStr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use fuser::Notifier;
use sw_client::filer_pb::EventNotification;
use sw_client::{now_ns, only_indexed, shown_inode, FilerClient};

use crate::fs::{self, FileHandles, RemoteChange};
use crate::inode::{child_path, InodeMap};

/// Spawn the follower on a dedicated thread (detached).
pub fn spawn(
    filer: FilerClient,
    signature: i32,
    inodes: Arc<Mutex<InodeMap>>,
    handles: FileHandles,
    notifier: Notifier,
) {
    let res = std::thread::Builder::new()
        .name("sw-fuse-meta".into())
        .spawn(move || {
            let rt = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(e) => {
                    log::error!("metadata follower runtime: {e}");
                    return;
                }
            };
            rt.block_on(run(filer, signature, inodes, handles, notifier));
        });
    if let Err(e) = res {
        log::error!("failed to spawn metadata follower: {e}");
    }
}

async fn run(
    filer: FilerClient,
    signature: i32,
    inodes: Arc<Mutex<InodeMap>>,
    handles: FileHandles,
    notifier: Notifier,
) {
    // client_epoch must strictly increase across reconnects for the same id.
    let mut epoch: i64 = 1;
    // Resume point, in the FILER's log clock. Only the initial value comes from
    // this client's clock, and only because there is nothing else to start
    // from; thereafter every event delivered advances it, so a reconnect
    // resumes where the log left off. Re-deriving it from `now_ns()` each time
    // would skip everything logged in the interval whenever this host's clock
    // runs ahead of the filer's, and those events are never re-delivered — an
    // open handle would keep serving pre-update content for its whole life.
    let mut since_ns = now_ns();
    loop {
        match follow(
            &filer,
            signature,
            epoch,
            &mut since_ns,
            &inodes,
            &handles,
            &notifier,
        )
        .await
        {
            Ok(()) => log::info!("metadata subscription closed; reconnecting"),
            Err(e) => log::warn!("metadata subscription error: {e:#}; reconnecting in 3s"),
        }
        epoch = epoch.wrapping_add(1).max(1);
        tokio::time::sleep(Duration::from_secs(3)).await;
    }
}

async fn follow(
    filer: &FilerClient,
    signature: i32,
    epoch: i64,
    since_ns: &mut i64,
    inodes: &Arc<Mutex<InodeMap>>,
    handles: &FileHandles,
    notifier: &Notifier,
) -> Result<()> {
    let filer_addr = filer.addr();
    let mut client = filer.connect_to(filer_addr).await?;
    // Use our self-signature as the (non-zero) client id; only react to changes
    // from now on (existing state is read on demand).
    // The filer knows both front ends as clients of type "sw-vfs".
    let mut stream = client
        .subscribe("sw-vfs", signature, epoch, *since_ns)
        .await?;
    log::info!("metadata follower connected to {filer_addr} (epoch {epoch}, since {since_ns})");

    while let Some(resp) = stream.message().await? {
        // Advance the resume point on everything the filer sends, heartbeats
        // included: they carry the log position the stream has reached, which
        // is what the next reconnect must resume from.
        if resp.ts_ns != 0 {
            *since_ns = resp.ts_ns;
        }
        let Some(ev) = resp.event_notification else {
            continue; // idle heartbeat
        };
        if ev.signatures.contains(&signature) {
            continue; // our own mutation
        }

        let dir = resp.directory;
        log::debug!(
            "meta event dir={dir} old={:?} new={:?} new_parent={:?}",
            ev.old_entry.as_ref().map(|e| &e.name),
            ev.new_entry.as_ref().map(|e| &e.name),
            ev.new_parent_path,
        );

        // Refresh open handles before invalidating the kernel cache: a read
        // upcall arriving between the two must already see the new entry, or
        // it would repopulate the page cache from the stale chunk list. The
        // event's own log position guards the apply, together with the
        // signatures of the filers that logged it — a handle positioned by a
        // different filer's clock cannot be compared against this one.
        if let Some((path, change)) = remote_change(&dir, &ev) {
            let pos = fs::EventPos {
                ts_ns: resp.ts_ns,
                signatures: &ev.signatures,
            };
            fs::apply_remote_change(&mut handles.lock().unwrap(), &path, change, pos);
        }

        if let (Some(old), Some(new)) = (&ev.old_entry, &ev.new_entry) {
            if only_indexed(old, new) {
                continue; // what the kernel has cached is still good
            }
        }
        notify_kernel(inodes, &dir, &ev, |stale| {
            let _ = match stale {
                Stale::Entry(parent, name) => notifier.inval_entry(parent, OsStr::new(&name)),
                Stale::Inode(ino) => notifier.inval_inode(ino, 0, 0),
            };
        });
    }
    Ok(())
}

/// Something the kernel may still cache for a path an event changed.
#[derive(Debug, PartialEq)]
enum Stale {
    Entry(u64, String),
    Inode(u64),
}

/// Has the inode map follow a remote rename or delete, and hands `notify` what
/// the event makes stale in the kernel, with the map unlocked. The kernel drops a
/// name under its directory's lock; a mkdir or create under way there holds that
/// lock until this daemon answers, and the answer needs the map.
fn notify_kernel(
    inodes: &Mutex<InodeMap>,
    dir: &str,
    ev: &EventNotification,
    notify: impl FnMut(Stale),
) {
    let mut map = inodes.lock().unwrap();
    let entry = |parent: &str, name: &str| {
        map.get_inode(parent)
            .map(|ino| Stale::Entry(ino, name.to_string()))
    };
    let inode = |path: &str| map.get_inode(path).map(Stale::Inode);

    let stale = match (ev.old_entry.as_ref(), ev.new_entry.as_ref()) {
        // create
        (None, Some(ne)) => [entry(dir, &ne.name), None, None],
        // delete
        (Some(oe), None) => [
            entry(dir, &oe.name),
            inode(&child_path(dir, &oe.name)),
            None,
        ],
        (Some(oe), Some(ne)) => {
            let renamed =
                !ev.new_parent_path.is_empty() && (ev.new_parent_path != dir || ne.name != oe.name);
            if renamed {
                [
                    entry(dir, &oe.name),
                    inode(&child_path(dir, &oe.name)),
                    entry(&ev.new_parent_path, &ne.name),
                ]
            } else {
                // in-place update (attrs and/or data)
                [inode(&child_path(dir, &ne.name)), None, None]
            }
        }
        (None, None) => return,
    };
    if let Some(oe) = ev.old_entry.as_ref() {
        let path = child_path(dir, &oe.name);
        let file = shown_inode(&path, oe);
        match ev.new_entry.as_ref() {
            None if map.has_name(&path, file) => map.remove_path(&path),
            Some(ne) if !ev.new_parent_path.is_empty() => {
                let target = child_path(&ev.new_parent_path, &ne.name);
                if target != path {
                    map.follow_move(&path, &target, file);
                }
            }
            _ => {}
        }
    }
    drop(map);
    stale.into_iter().flatten().for_each(notify);
}

/// The change an event describes at the path it names, for open-handle
/// refresh. The entry travels with the event, so applying it needs no filer
/// round-trip, and the destructive shapes carry the identity of the object
/// they remove or move so they cannot act on its successor.
fn remote_change<'a>(
    directory: &str,
    ev: &'a EventNotification,
) -> Option<(String, RemoteChange<'a>)> {
    match (ev.old_entry.as_ref(), ev.new_entry.as_ref()) {
        // create (a handle can be open here from before a delete+recreate)
        (None, Some(ne)) => Some((child_path(directory, &ne.name), RemoteChange::Update(ne))),
        // delete
        (Some(oe), None) => Some((
            child_path(directory, &oe.name),
            RemoteChange::Vacate {
                subject: fs::entry_identity(oe),
            },
        )),
        (Some(oe), Some(ne)) => {
            let renamed = !ev.new_parent_path.is_empty()
                && (ev.new_parent_path != directory || ne.name != oe.name);
            if renamed {
                Some((
                    child_path(directory, &oe.name),
                    RemoteChange::Move {
                        to: child_path(&ev.new_parent_path, &ne.name),
                        entry: ne,
                        subject: fs::entry_identity(oe),
                    },
                ))
            } else {
                // in-place update (attrs and/or data)
                Some((child_path(directory, &ne.name), RemoteChange::Update(ne)))
            }
        }
        (None, None) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sw_client::filer_pb::{Entry, FuseAttributes};

    fn entry(name: &str, size: u64) -> Entry {
        Entry {
            name: name.to_string(),
            attributes: Some(FuseAttributes {
                file_size: size,
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn size_of(e: &Entry) -> u64 {
        e.attributes.as_ref().unwrap().file_size
    }

    #[test]
    fn update_carries_the_event_entry() {
        let ev = EventNotification {
            old_entry: Some(entry("x", 88)),
            new_entry: Some(entry("x", 180_020)),
            ..Default::default()
        };
        let (path, change) = remote_change("/a", &ev).unwrap();
        assert_eq!(path, "/a/x");
        assert!(matches!(change, RemoteChange::Update(e) if size_of(e) == 180_020));
    }

    #[test]
    fn create_updates_the_created_path() {
        let ev = EventNotification {
            new_entry: Some(entry("x", 5)),
            ..Default::default()
        };
        let (path, change) = remote_change("/a", &ev).unwrap();
        assert_eq!(path, "/a/x");
        assert!(matches!(change, RemoteChange::Update(e) if size_of(e) == 5));
    }

    #[test]
    fn delete_vacates_the_path() {
        let ev = EventNotification {
            old_entry: Some(entry("x", 88)),
            ..Default::default()
        };
        let (path, change) = remote_change("/a", &ev).unwrap();
        assert_eq!(path, "/a/x");
        assert!(matches!(change, RemoteChange::Vacate { subject: None }));
    }

    #[test]
    fn rename_moves_source_to_destination() {
        let ev = EventNotification {
            old_entry: Some(entry("x", 88)),
            new_entry: Some(entry("y", 88)),
            new_parent_path: "/b".to_string(),
            ..Default::default()
        };
        let (path, change) = remote_change("/a", &ev).unwrap();
        assert_eq!(path, "/a/x");
        assert!(
            matches!(change, RemoteChange::Move { to, entry, .. } if to == "/b/y" && size_of(entry) == 88)
        );
    }

    /// What `notify_kernel` reports for the event, checking at each call that
    /// the inode map is free for the request the kernel may be waiting on.
    fn notified(inodes: &Mutex<InodeMap>, dir: &str, ev: &EventNotification) -> Vec<Stale> {
        let mut seen = Vec::new();
        notify_kernel(inodes, dir, ev, |stale| {
            assert!(inodes.try_lock().is_ok(), "notified with the map locked");
            seen.push(stale);
        });
        seen
    }

    #[test]
    fn kernel_is_notified_with_the_inode_map_unlocked() {
        let mut map = InodeMap::new();
        for (ino, path) in [(10, "/a"), (11, "/a/x"), (20, "/b")] {
            map.reference(ino, path, ino);
        }
        let inodes = Mutex::new(map);
        let name = |ino, name: &str| Stale::Entry(ino, name.to_string());

        let mut ev = EventNotification {
            new_entry: Some(entry("x", 1)),
            ..Default::default()
        };
        assert_eq!(notified(&inodes, "/a", &ev), [name(10, "x")]);
        assert_eq!(notified(&inodes, "/unknown", &ev), []);

        ev.old_entry = Some(entry("x", 1));
        assert_eq!(notified(&inodes, "/a", &ev), [Stale::Inode(11)]);

        ev.new_parent_path = "/b".to_string();
        ev.new_entry = Some(entry("y", 1));
        assert_eq!(
            notified(&inodes, "/a", &ev),
            [name(10, "x"), Stale::Inode(11), name(20, "y")]
        );

        ev.new_entry = None;
        assert_eq!(
            notified(&inodes, "/a", &ev),
            [name(10, "x"), Stale::Inode(11)]
        );
    }

    #[test]
    fn a_remote_rename_and_delete_change_the_names_of_the_inode() {
        let mut map = InodeMap::new();
        map.lookup("/a", 10, false);
        map.lookup("/a/x", 11, false);
        let inodes = Mutex::new(map);
        let numbered = |name: &str, inode: u64| Entry {
            name: name.to_string(),
            attributes: Some(FuseAttributes {
                inode,
                ..Default::default()
            }),
            ..Default::default()
        };

        let mut ev = EventNotification {
            old_entry: Some(numbered("x", 11)),
            new_entry: Some(numbered("y", 11)),
            new_parent_path: "/a".to_string(),
            ..Default::default()
        };
        notified(&inodes, "/a", &ev);
        assert_eq!(inodes.lock().unwrap().path(11), Some("/a/y"));

        ev = EventNotification {
            old_entry: Some(numbered("y", 12)),
            ..Default::default()
        };
        notified(&inodes, "/a", &ev);
        assert_eq!(
            inodes.lock().unwrap().path(11),
            Some("/a/y"),
            "another file's delete"
        );

        ev.old_entry = Some(numbered("y", 11));
        assert_eq!(notified(&inodes, "/a", &ev).len(), 2);
        assert_eq!(inodes.lock().unwrap().path(11), None);
    }

    #[test]
    fn heartbeat_is_no_change() {
        assert!(remote_change("/a", &EventNotification::default()).is_none());
    }
}
