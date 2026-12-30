//! Inode ↔ path mapping.
//!
//! FUSE addresses objects by 64-bit inode (nodeid); the SeaweedFS filer is
//! path-addressed. A file or directory has the number stored with its entry
//! ([`sw_client::shown_inode`]), which a rename and every hard link keep and
//! every mount shows. A forward `path → inode` index resolves names; the
//! reverse index resolves the inode-addressed upcalls. Both are bounded by the
//! kernel working set via `forget`. See `docs/rename-hardlinks.md` and
//! `docs/inode-map-memory.md`.

use std::collections::HashMap;

/// The root directory always has inode 1 (FUSE convention).
pub const ROOT_INO: u64 = 1;

/// FNV-1a, 64-bit.
fn fnv1a(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in bytes {
        h ^= *b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

/// Map a raw hash onto a valid non-root inode (`0` is invalid, `1` is root).
fn valid_ino(h: u64) -> u64 {
    if h == 0 || h == ROOT_INO {
        ROOT_INO + 1
    } else {
        h
    }
}

/// A stand-in number for a directory this mount has no entry of.
pub fn ino_for(path: &str) -> u64 {
    if path == "/" {
        return ROOT_INO;
    }
    valid_ino(fnv1a(path.as_bytes()))
}

/// A referenced inode: its live name(s) — more than one only for hard links —
/// and the kernel's outstanding lookup count.
struct Node {
    paths: Vec<String>,
    nlookup: u64,
    /// The number of the file, which the inode is unless another file had it.
    file: u64,
}

pub struct InodeMap {
    /// Reverse: inode → its current names. Bounded by the working set.
    inode2paths: HashMap<u64, Node>,
    /// Forward: name → inode. The rename-stable source of truth.
    path2inode: HashMap<String, u64>,
}

impl InodeMap {
    pub fn new() -> Self {
        let mut inode2paths = HashMap::new();
        inode2paths.insert(
            ROOT_INO,
            Node {
                paths: vec!["/".to_string()],
                nlookup: 1,
                file: ROOT_INO,
            },
        );
        let mut path2inode = HashMap::new();
        path2inode.insert("/".to_string(), ROOT_INO);
        Self {
            inode2paths,
            path2inode,
        }
    }

    /// A current path for an inode (any live name serves the content ops).
    pub fn path(&self, ino: u64) -> Option<&str> {
        self.inode2paths
            .get(&ino)
            .and_then(|n| n.paths.first())
            .map(String::as_str)
    }

    /// Inode currently mapped to `path` (does NOT allocate). Used for `..`,
    /// rename, and the metadata follower's invalidation.
    pub fn get_inode(&self, path: &str) -> Option<u64> {
        self.path2inode.get(path).copied()
    }

    /// The kernel's outstanding lookups on `ino` (0 if unknown). While nonzero,
    /// requests keep arriving for the inode even after its last name is gone.
    pub fn nlookup(&self, ino: u64) -> u64 {
        self.inode2paths.get(&ino).map_or(0, |n| n.nlookup)
    }

    /// Inode for the entry at `path` of the file numbered `file`: the one the
    /// name is mapped to, else the number itself. The names of a hard-linked
    /// file share it; any other file that comes with a number in use, such as a
    /// copy in another bucket, gets the next free one.
    pub fn ino_for(&self, path: &str, file: u64, is_link: bool) -> u64 {
        if let Some(ino) = self.get_inode(path) {
            return ino;
        }
        let mut ino = file;
        while let Some(node) = self.inode2paths.get(&ino) {
            if node.file == file && (is_link || node.paths.is_empty()) {
                break;
            }
            ino = valid_ino(ino.wrapping_add(1));
        }
        ino
    }

    /// Inode for the entry just looked up at `path`, counting one kernel lookup.
    /// The inode of another file that had the name loses it.
    pub fn lookup(&mut self, path: &str, file: u64, is_link: bool) -> u64 {
        if !self.has_name(path, file) {
            self.remove_path(path);
        }
        let ino = self.ino_for(path, file, is_link);
        self.reference(ino, path, file);
        ino
    }

    /// Whether `path` is mapped to the file numbered `file`.
    pub fn has_name(&self, path: &str, file: u64) -> bool {
        self.get_inode(path)
            .and_then(|ino| self.inode2paths.get(&ino))
            .is_some_and(|node| node.file == file)
    }

    /// Take the name `path` from `ino`.
    pub fn drop_name(&mut self, ino: u64, path: &str) {
        if self.get_inode(path) == Some(ino) {
            self.path2inode.remove(path);
        }
        self.detach_reverse(ino, path);
    }

    /// Record `path` under `inode` (both directions) and count one kernel
    /// lookup. A hard link calls this with an inode that already has a name,
    /// adding another.
    pub fn reference(&mut self, inode: u64, path: &str, file: u64) {
        self.path2inode.insert(path.to_string(), inode);
        let node = self.inode2paths.entry(inode).or_insert_with(|| Node {
            paths: Vec::new(),
            nlookup: 0,
            file,
        });
        if !node.paths.iter().any(|p| p == path) {
            node.paths.push(path.to_string());
        }
        node.nlookup += 1;
    }

    /// Another client moved the file numbered `file`. A lookup may have found it
    /// at `target` before, under its own number.
    pub fn follow_move(&mut self, source: &str, target: &str, file: u64) {
        if !self.has_name(source, file) {
            return;
        }
        if self.has_name(target, file) && self.get_inode(source) != self.get_inode(target) {
            self.remove_path(source);
        } else {
            self.move_path(source, target);
        }
    }

    /// Rename: re-key `source → target` under the same inode, evicting an
    /// overwritten target. Returns the (source, overwritten-target) inodes.
    pub fn move_path(&mut self, source: &str, target: &str) -> (Option<u64>, Option<u64>) {
        let target_inode = self.path2inode.get(target).copied();
        if let Some(ti) = target_inode {
            self.path2inode.remove(target);
            self.detach_reverse(ti, target);
        }
        let source_inode = self.path2inode.remove(source);
        if let Some(si) = source_inode {
            self.path2inode.insert(target.to_string(), si);
            self.rekey_reverse(si, source, target);
        }
        // A renamed directory carries its referenced descendants: re-key each
        // `source/x` to `target/x`, keeping their inodes (so an open child stays
        // resolvable at its new path).
        let prefix = format!("{source}/");
        let descendants: Vec<String> = self
            .path2inode
            .keys()
            .filter(|p| p.starts_with(&prefix))
            .cloned()
            .collect();
        for old in descendants {
            let new = format!("{target}/{}", &old[prefix.len()..]);
            if let Some(ino) = self.path2inode.remove(&old) {
                self.path2inode.insert(new.clone(), ino);
                self.rekey_reverse(ino, &old, &new);
            }
        }
        (source_inode, target_inode)
    }

    /// Replace `old` with `new` in an inode's reverse name list.
    fn rekey_reverse(&mut self, inode: u64, old: &str, new: &str) {
        if let Some(node) = self.inode2paths.get_mut(&inode) {
            for p in node.paths.iter_mut() {
                if p == old {
                    *p = new.to_string();
                }
            }
        }
    }

    /// Unlink: drop just this name. The inode and any sibling links survive
    /// until `forget`.
    pub fn remove_path(&mut self, path: &str) {
        if let Some(ino) = self.path2inode.remove(path) {
            self.detach_reverse(ino, path);
        }
    }

    /// Remove `path` from an inode's reverse name list (leaving the inode).
    fn detach_reverse(&mut self, inode: u64, path: &str) {
        if let Some(node) = self.inode2paths.get_mut(&inode) {
            node.paths.retain(|p| p != path);
        }
    }

    /// Drop `n` of an inode's outstanding lookups (FUSE `forget`); release it —
    /// and clear its forward names — once they reach zero, reporting the
    /// release so per-inode state kept elsewhere goes with it. Root is pinned;
    /// over-forget saturates rather than underflowing.
    pub fn forget(&mut self, ino: u64, n: u64) -> bool {
        if ino == ROOT_INO {
            return false;
        }
        let released = match self.inode2paths.get_mut(&ino) {
            Some(node) => {
                node.nlookup = node.nlookup.saturating_sub(n);
                node.nlookup == 0
            }
            None => return false,
        };
        if released {
            if let Some(node) = self.inode2paths.remove(&ino) {
                for p in &node.paths {
                    self.path2inode.remove(p);
                }
            }
        }
        released
    }
}

impl Default for InodeMap {
    fn default() -> Self {
        Self::new()
    }
}

/// Join a directory path and a child name into a full filer path.
pub fn child_path(dir: &str, name: &str) -> String {
    if dir == "/" {
        format!("/{name}")
    } else {
        format!("{dir}/{name}")
    }
}

/// Split a full path into `(directory, name)` for `LookupDirectoryEntry`.
pub fn split_path(path: &str) -> (&str, &str) {
    match path.rfind('/') {
        Some(0) => ("/", &path[1..]),
        Some(i) => (&path[..i], &path[i + 1..]),
        None => ("/", path),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn root_is_one() {
        let m = InodeMap::new();
        assert_eq!(m.path(ROOT_INO), Some("/"));
        assert_eq!(m.get_inode("/"), Some(ROOT_INO));
        assert_eq!(ino_for("/"), ROOT_INO);
    }

    #[test]
    fn reference_is_stable_and_bidirectional() {
        let mut m = InodeMap::new();
        let ino = ino_for("/buckets");
        m.reference(ino, "/buckets", ino);
        m.reference(ino, "/buckets", ino); // a second lookup
        assert_ne!(ino, ROOT_INO);
        assert_eq!(m.path(ino), Some("/buckets"));
        assert_eq!(m.get_inode("/buckets"), Some(ino));
    }

    #[test]
    fn forget_releases_both_directions_at_zero() {
        let mut m = InodeMap::new();
        let ino = ino_for("/a");
        m.reference(ino, "/a", ino);
        m.reference(ino, "/a", ino);
        assert_eq!(m.nlookup(ino), 2);
        assert!(!m.forget(ino, 1));
        assert_eq!(m.path(ino), Some("/a"));
        assert!(m.forget(ino, 1));
        assert_eq!(m.path(ino), None);
        assert_eq!(m.get_inode("/a"), None);
        assert_eq!(m.nlookup(ino), 0);
    }

    #[test]
    fn rename_keeps_the_inode() {
        let mut m = InodeMap::new();
        let ino = ino_for("/a");
        m.reference(ino, "/a", ino);
        let (src, tgt) = m.move_path("/a", "/b");
        assert_eq!(src, Some(ino));
        assert_eq!(tgt, None);
        assert_eq!(m.get_inode("/b"), Some(ino));
        assert_eq!(m.get_inode("/a"), None);
        assert_eq!(m.path(ino), Some("/b"));
    }

    #[test]
    fn a_file_has_its_own_number_under_any_name() {
        let mut m = InodeMap::new();
        assert_eq!(m.lookup("/d/a", 50, false), 50);
        assert_eq!(m.lookup("/d/a", 50, false), 50);
        assert_eq!(m.nlookup(50), 2);
        m.move_path("/d/a", "/d/b");
        assert_eq!(m.lookup("/d/b", 50, false), 50);
        // another file took the old name
        assert_eq!(m.lookup("/d/a", 60, false), 60);
        assert_eq!((m.path(50), m.path(60)), (Some("/d/b"), Some("/d/a")));
    }

    #[test]
    fn a_name_that_became_another_file_leaves_the_old_inode() {
        let mut m = InodeMap::new();
        m.lookup("/d/a", 50, false);
        assert_eq!(m.lookup("/d/a", 60, false), 60);
        assert_eq!(m.path(50), None);
        assert_eq!(m.nlookup(50), 1, "the kernel still has it");
        // the first file turns up again, under another name
        assert_eq!(m.lookup("/d/b", 50, false), 50);
        assert_eq!(m.path(50), Some("/d/b"));
    }

    #[test]
    fn a_number_of_two_files_is_shown_for_one() {
        let mut m = InodeMap::new();
        assert_eq!(m.lookup("/buckets/x/f", 50, false), 50);
        assert_eq!(m.lookup("/buckets/y/f", 50, false), 51);
        assert_eq!(m.lookup("/buckets/y/f", 50, false), 51);
        assert_eq!(m.lookup("/buckets/x/f", 50, false), 50);
        assert_eq!(m.lookup("/d/g", 51, false), 52);
    }

    #[test]
    fn a_remote_move_keeps_the_inode() {
        let mut m = InodeMap::new();
        m.lookup("/d1", 40, false);
        m.lookup("/d1/f", 50, false);
        m.follow_move("/d1", "/d2", 40);
        assert_eq!((m.path(40), m.path(50)), (Some("/d2"), Some("/d2/f")));
        // of a file the name no longer has
        m.follow_move("/d2/f", "/d2/g", 49);
        assert_eq!(m.path(50), Some("/d2/f"));
        // of one looked up under the new name before the event came
        assert_eq!(m.lookup("/d2/g", 50, false), 51);
        m.follow_move("/d2/f", "/d2/g", 50);
        assert_eq!((m.path(50), m.path(51)), (None, Some("/d2/g")));
    }

    #[test]
    fn rename_over_existing_target_evicts_it() {
        let mut m = InodeMap::new();
        let src_ino = ino_for("/a");
        let tgt_ino = ino_for("/b");
        m.reference(src_ino, "/a", src_ino);
        m.reference(tgt_ino, "/b", tgt_ino);
        let (src, tgt) = m.move_path("/a", "/b");
        assert_eq!(src, Some(src_ino));
        assert_eq!(tgt, Some(tgt_ino));
        assert_eq!(m.get_inode("/b"), Some(src_ino));
        // The overwritten target keeps no name; it lingers until forget.
        assert_eq!(m.path(tgt_ino), None);
    }

    #[test]
    fn renaming_a_directory_rekeys_referenced_children() {
        let mut m = InodeMap::new();
        let dir = ino_for("/d1");
        let child = ino_for("/d1/f");
        m.reference(dir, "/d1", dir);
        m.reference(child, "/d1/f", child);
        m.move_path("/d1", "/d2");
        // The child keeps its inode but is now reachable at the new path.
        assert_eq!(m.get_inode("/d2/f"), Some(child));
        assert_eq!(m.get_inode("/d1/f"), None);
        assert_eq!(m.path(child), Some("/d2/f"));
    }

    #[test]
    fn hardlink_shares_one_inode_across_names() {
        let mut m = InodeMap::new();
        let ino = m.lookup("/a", 50, false);
        assert_eq!(m.lookup("/b", 50, true), ino); // linked since
        assert_eq!(m.get_inode("/a"), Some(ino));
        assert_eq!(m.get_inode("/b"), Some(ino));
        // Unlinking one name leaves the other resolvable.
        m.remove_path("/a");
        assert_eq!(m.get_inode("/a"), None);
        assert_eq!(m.path(ino), Some("/b"));
        assert_eq!(m.get_inode("/b"), Some(ino));
    }

    #[test]
    fn path_helpers() {
        assert_eq!(child_path("/", "a"), "/a");
        assert_eq!(child_path("/a", "b"), "/a/b");
        assert_eq!(split_path("/a"), ("/", "a"));
        assert_eq!(split_path("/a/b"), ("/a", "b"));
    }
}
