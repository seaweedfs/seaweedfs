//! Persisted volume-id high-water mark ("vid stamp"), mirroring Go's
//! `weed/storage/vid_stamp.go`.
//!
//! Each volume dir carries a `.vid_stamp` JSON file with the highest volume
//! id the server has ever observed plus the topology id it last heartbeated
//! to. The bound is fed by heartbeat echoes, AllocateVolume, and local
//! volume/EC creation, is reported back in `Heartbeat.max_volume_id_seen`,
//! and survives master state loss so rebuilt masters cannot reissue ids an
//! offline server still holds.

use std::fs;
use std::io;
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tracing::warn;

use crate::storage::types::VolumeId;

use super::store::Store;

const VID_STAMP_FILE_NAME: &str = ".vid_stamp";

/// How long an update waits for the disks.
const VID_STAMP_WAIT: Duration = Duration::from_secs(1);

#[derive(Serialize, Deserialize, Default)]
struct VidStamp {
    #[serde(rename = "maxVolumeId")]
    max_volume_id: u32,
    #[serde(rename = "topologyId", default, skip_serializing_if = "String::is_empty")]
    topology_id: String,
}

/// The stamp and what each disk has of it. The threads that write it share it with
/// the store, so none of them needs the store's lock.
#[derive(Default)]
pub struct VidStamps {
    state: Mutex<VidStampState>,
    written: Condvar,
}

#[derive(Default)]
struct VidStampState {
    max_volume_id: u32,
    topology_id: String,
    disks: Vec<DiskVidStamp>,
}

#[derive(Default)]
struct DiskVidStamp {
    directory: String,
    /// What the file holds, empty when that is not known.
    on_disk: Vec<u8>,
    /// A thread is writing to this disk.
    writing: bool,
    /// It took longer than VID_STAMP_WAIT, and is not waited for any more.
    late: bool,
}

impl VidStampState {
    fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(&VidStamp {
            max_volume_id: self.max_volume_id,
            topology_id: self.topology_id.clone(),
        })
        .unwrap_or_default()
    }
}

impl VidStamps {
    pub fn max_volume_id_seen(&self) -> u32 {
        self.state.lock().unwrap().max_volume_id
    }

    pub fn last_seen_topology_id(&self) -> String {
        self.state.lock().unwrap().topology_id.clone()
    }

    /// Raises the bound to `vid`, takes the topology id unless it is empty, and
    /// writes the stamp to the disks that do not have it yet.
    pub fn update(self: &Arc<Self>, vid: u32, topology_id: &str) {
        {
            let mut state = self.state.lock().unwrap();
            state.max_volume_id = state.max_volume_id.max(vid);
            if !topology_id.is_empty() {
                state.topology_id = topology_id.to_string();
            }
        }
        self.save();
    }

    fn add_disk(&self, directory: &str) {
        self.state.lock().unwrap().disks.push(DiskVidStamp {
            directory: directory.to_string(),
            ..Default::default()
        });
    }

    /// Brings the stamp to every disk that does not have it yet. The heartbeat and
    /// the creation of volumes wait for it, so it does not wait for a disk that
    /// hangs: that one gets the latest stamp once it answers.
    fn save(self: &Arc<Self>) {
        let mut state = self.state.lock().unwrap();
        let stamp = state.encode();
        for (i, disk) in state.disks.iter_mut().enumerate() {
            // a thread that is at it looks for a later stamp before it ends
            if disk.on_disk == stamp || disk.writing {
                continue;
            }
            let stamps = self.clone();
            // A plain thread, not spawn_blocking: runtime shutdown waits for
            // blocking tasks.
            disk.writing = std::thread::Builder::new()
                .name("vid-stamp".into())
                .spawn(move || stamps.write_to(i))
                .is_ok();
        }
        let (mut state, _) = self
            .written
            .wait_timeout_while(state, VID_STAMP_WAIT, |state| {
                state.disks.iter().any(|disk| disk.writing && !disk.late)
            })
            .unwrap();
        for disk in &mut state.disks {
            if disk.writing && !disk.late {
                disk.late = true;
                warn!(
                    "vid stamp not written to {} after {:?}",
                    disk.directory, VID_STAMP_WAIT
                );
            }
        }
    }

    /// Writes to one disk until it has the latest stamp. One that fails is tried
    /// again with the next update.
    fn write_to(&self, i: usize) {
        let mut state = self.state.lock().unwrap();
        loop {
            let stamp = state.encode();
            let disk = &mut state.disks[i];
            if disk.on_disk == stamp {
                break;
            }
            disk.on_disk.clear(); // a write that fails may have replaced it
            let directory = disk.directory.clone();
            drop(state);
            // The stamp lives on the data directory, which stays writable
            // when only the index directory is read-only.
            let written = if super::disk_location::is_read_only_mount(&directory) {
                Ok(())
            } else {
                write_vid_stamp(Path::new(&directory), &stamp)
            };
            state = self.state.lock().unwrap();
            if let Err(e) = written {
                warn!("write vid stamp in {}: {}", directory, e);
                break;
            }
            state.disks[i].on_disk = stamp;
        }
        state.disks[i].writing = false;
        state.disks[i].late = false;
        drop(state);
        self.written.notify_all();
    }
}

impl Store {
    pub fn max_volume_id_seen(&self) -> u32 {
        self.vid_stamps.max_volume_id_seen()
    }

    pub fn last_seen_topology_id(&self) -> String {
        self.vid_stamps.last_seen_topology_id()
    }

    /// Seed the bound from a freshly added location: its persisted stamp,
    /// its volumes, and its EC shards. Called per location from
    /// `add_location` after the EC reconcile passes have run. The combined
    /// bound goes back to every dir, including ones whose own stamp or volumes
    /// sit below it — a lost disk must not restart the server below the bound
    /// its remaining dirs once reached.
    pub(crate) fn fold_location_into_vid_stamp(&self, loc: &super::disk_location::DiskLocation) {
        let stamp = read_vid_stamp(Path::new(&loc.directory)).unwrap_or_default();
        let max_vid = loc
            .volume_ids()
            .into_iter()
            .chain(loc.ec_volumes().map(|(vid, _)| *vid))
            .map(|vid| vid.0)
            .fold(stamp.max_volume_id, u32::max);
        self.vid_stamps.add_disk(&loc.directory);
        self.vid_stamps.update(max_vid, &stamp.topology_id);
    }

    /// Stamps the volume id of a newly created volume or EC shard set. Called
    /// from `Store::add_volume` / `Store::mount_ec_shards*` so the bound covers
    /// ids before their files exist.
    pub(crate) fn stamp_allocated_vid(&self, vid: VolumeId) {
        self.vid_stamps.update(vid.0, "");
    }
}

fn read_vid_stamp(dir: &Path) -> io::Result<VidStamp> {
    let data = fs::read(dir.join(VID_STAMP_FILE_NAME))?;
    serde_json::from_slice(&data).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

fn write_vid_stamp(dir: &Path, stamp: &[u8]) -> io::Result<()> {
    let tmp = dir.join(format!("{}.tmp", VID_STAMP_FILE_NAME));
    {
        use std::io::Write;
        let mut f = fs::File::create(&tmp)?;
        f.write_all(stamp)?;
        f.sync_all()?;
    }
    fs::rename(&tmp, dir.join(VID_STAMP_FILE_NAME))?;
    if cfg!(unix) {
        fs::File::open(dir)?.sync_all()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::MinFreeSpace;
    use crate::storage::needle_map::NeedleMapKind;
    use crate::storage::types::DiskType;
    use tempfile::TempDir;

    fn make_store(dir: &str) -> Store {
        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(dir, dir, 10, DiskType::HardDrive, MinFreeSpace::Percent(1.0), Vec::new())
            .unwrap();
        store
    }

    #[test]
    fn stamp_written_on_bound_increase() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let store = make_store(dir);

        store.vid_stamps.update(42, "");

        let stamp = read_vid_stamp(tmp.path()).unwrap();
        assert_eq!(stamp.max_volume_id, 42);
    }

    #[test]
    fn stamp_survives_restart() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();

        let store = make_store(dir);
        store.vid_stamps.update(42, "cluster-a");
        drop(store);

        let restarted = make_store(dir);
        assert_eq!(restarted.max_volume_id_seen(), 42);
        assert_eq!(restarted.last_seen_topology_id(), "cluster-a");
    }

    #[test]
    fn later_disk_gets_combined_stamp() {
        let tmp1 = TempDir::new().unwrap();
        let tmp2 = TempDir::new().unwrap();
        // dir2 carries a stale stamp from an older run
        write_vid_stamp(
            tmp2.path(),
            &serde_json::to_vec(&VidStamp {
                max_volume_id: 10,
                topology_id: String::new(),
            })
            .unwrap(),
        )
        .unwrap();

        let mut store = Store::new(NeedleMapKind::InMemory);
        store
            .add_location(
                tmp1.path().to_str().unwrap(),
                tmp1.path().to_str().unwrap(),
                10,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();
        store.vid_stamps.update(100, "");
        store
            .add_location(
                tmp2.path().to_str().unwrap(),
                tmp2.path().to_str().unwrap(),
                10,
                DiskType::HardDrive,
                MinFreeSpace::Percent(1.0),
                Vec::new(),
            )
            .unwrap();

        let stamp2 = read_vid_stamp(tmp2.path()).unwrap();
        assert_eq!(stamp2.max_volume_id, 100);
    }

    /// Puts a pipe in the place of the file that the next stamp is written to. The
    /// write waits until it is read, as on a disk that hangs.
    #[cfg(unix)]
    fn hold_next_stamp(dir: &Path) -> std::path::PathBuf {
        let pipe = dir.join(format!("{}.tmp", VID_STAMP_FILE_NAME));
        let path = std::ffi::CString::new(pipe.to_str().unwrap()).unwrap();
        // SAFETY: `path` is a NUL-terminated string that outlives the call.
        assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o644) }, 0);
        pipe
    }

    #[cfg(unix)]
    #[test]
    fn restart_does_not_lower_the_stamp() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        make_store(dir).vid_stamps.update(100, "cluster-a");

        let pipe = hold_next_stamp(tmp.path());
        let first = std::thread::spawn(move || fs::read(pipe).unwrap());
        let loc = crate::storage::disk_location::DiskLocation::new(
            dir,
            dir,
            10,
            DiskType::HardDrive,
            MinFreeSpace::Percent(1.0),
            Vec::new(),
        )
        .unwrap();
        Store::new(NeedleMapKind::InMemory).fold_location_into_vid_stamp(&loc);
        let first: VidStamp = serde_json::from_slice(&first.join().unwrap()).unwrap();
        assert_eq!(first.max_volume_id, 100);
        assert_eq!(first.topology_id, "cluster-a");
    }

    #[cfg(unix)]
    #[test]
    fn a_disk_that_hangs_is_not_waited_for() {
        let (good, hanging) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let pipe = hold_next_stamp(hanging.path());
        let stamps = Arc::new(VidStamps::default());
        stamps.add_disk(good.path().to_str().unwrap());
        stamps.add_disk(hanging.path().to_str().unwrap());

        let updates = std::thread::spawn({
            let stamps = stamps.clone();
            move || {
                stamps.update(7, "");
                let second = std::time::Instant::now();
                stamps.update(8, "");
                second.elapsed()
            }
        });
        for _ in 0..1000 {
            if updates.is_finished() {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let returned = updates.is_finished();
        // the disk answers from here on
        let mut reader = fs::File::open(&pipe).unwrap();
        fs::remove_file(&pipe).unwrap();
        let _ = io::copy(&mut reader, &mut io::sink());

        assert!(returned, "an update waits for the disk that hangs");
        assert!(
            updates.join().unwrap() < VID_STAMP_WAIT,
            "the disk that hangs was waited for again"
        );
        assert_eq!(read_vid_stamp(good.path()).unwrap().max_volume_id, 8);
        for _ in 0..500 {
            stamps.update(9, "");
            if read_vid_stamp(hanging.path()).is_ok_and(|stamp| stamp.max_volume_id == 9) {
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!("the disk that hung did not get the stamp once it answered");
    }

    #[test]
    fn bound_is_monotonic() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();
        let store = make_store(dir);

        store.vid_stamps.update(10, "");
        store.vid_stamps.update(5, "");
        assert_eq!(store.max_volume_id_seen(), 10);
    }
}
