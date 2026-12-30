//! Inode numbers of filer entries, as every mount shows them.

use md5::{Digest, Md5};

use crate::filer_pb::Entry;

/// Numbers stay below 2^63, the most an SQL filer store keeps, and off 0 (no
/// number) and 1 (the root).
fn valid(n: u64) -> u64 {
    (n & i64::MAX as u64).max(2)
}

fn hash(bytes: &[u8]) -> u64 {
    let digest = Md5::digest(bytes);
    u64::from_be_bytes(digest[..8].try_into().unwrap())
}

/// The number of the entry at `path`: the one stored with it, which a rename
/// and another name of the file keep. An entry stored before entries had one
/// shows a hash of its path and creation time, as the filer has it.
pub fn shown_inode(path: &str, entry: &Entry) -> u64 {
    let attributes = entry.attributes.as_ref();
    match attributes.map_or(0, |a| a.inode) {
        0 | 1 if !entry.hard_link_id.is_empty() => valid(hash(&entry.hard_link_id)),
        0 | 1 => {
            let crtime = attributes.map_or(0, |a| a.crtime);
            valid(hash(path.as_bytes()).wrapping_add((crtime as u64).wrapping_mul(37)))
        }
        stored => stored,
    }
}

/// A number for an entry about to be created at `path`: another one each time,
/// so a file is told apart from the one that had its name before.
pub fn new_inode(path: &str, now_ns: i64) -> u64 {
    let mut bytes = path.as_bytes().to_vec();
    bytes.push(0);
    bytes.extend_from_slice(&now_ns.to_le_bytes());
    valid(hash(&bytes))
}

/// The directory of the bucket that `path` is in, or `/`.
pub fn bucket_dir<'a>(dir_buckets: &str, path: &'a str) -> &'a str {
    let name = path
        .strip_prefix(dir_buckets)
        .and_then(|below| below.strip_prefix('/'))
        .and_then(|below| below.split('/').next());
    match name {
        Some(name) if !dir_buckets.is_empty() && !name.is_empty() => {
            &path[..dir_buckets.len() + 1 + name.len()]
        }
        _ => "/",
    }
}

/// Whether the two directories are of different buckets, or only one of them is
/// in a bucket. A file cannot move or be linked from one to the other: its data
/// is in the collection of its bucket.
pub fn in_different_buckets(dir_buckets: &str, a: &str, b: &str) -> bool {
    bucket_dir(dir_buckets, a) != bucket_dir(dir_buckets, b)
}

/// Whether an entry was only given to the filer's index of inode numbers
/// (`IndexInodes`), so that nothing a client caches of it changed.
pub fn only_indexed(old: &Entry, new: &Entry) -> bool {
    let (Some(was), Some(is)) = (&old.attributes, &new.attributes) else {
        return false;
    };
    if (was.indexed, was.indexed_from_root) == (is.indexed, is.indexed_from_root) {
        return false;
    }
    let mut old = old.clone();
    let attributes = old.attributes.get_or_insert_default();
    attributes.indexed = is.indexed;
    attributes.indexed_from_root = is.indexed_from_root;
    if attributes.inode == 0 {
        attributes.inode = is.inode; // the one that was shown
    }
    old == *new
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::filer_pb::FuseAttributes;

    fn entry(inode: u64, crtime: i64, hard_link_id: &[u8]) -> Entry {
        Entry {
            attributes: Some(FuseAttributes {
                inode,
                crtime,
                ..Default::default()
            }),
            hard_link_id: hard_link_id.to_vec(),
            ..Default::default()
        }
    }

    #[test]
    fn a_stored_number_is_shown_whatever_the_path() {
        assert_eq!(shown_inode("/a", &entry(42, 7, b"")), 42);
        assert_eq!(shown_inode("/b", &entry(42, 7, b"id")), 42);
    }

    /// The values the filer computes for the same entries.
    #[test]
    fn an_entry_without_a_number_shows_the_one_the_filer_has_for_it() {
        assert_eq!(
            shown_inode("/buckets/b/file", &entry(0, 1_700_000_000, b"")),
            3888493351875477056
        );
        assert_eq!(
            shown_inode("/any", &entry(0, 1, b"\x01\x02\x03")),
            5947530470046921510
        );
        assert_eq!(
            shown_inode("/a", &entry(1, 0, b"")),
            shown_inode("/a", &entry(0, 0, b""))
        );
    }

    #[test]
    fn a_recreated_path_gets_another_number() {
        assert_ne!(new_inode("/d/f", 1_000), new_inode("/d/f", 1_001));
        assert_ne!(new_inode("/d/f", 1_000), new_inode("/d/g", 1_000));
        assert!((2..1 << 63).contains(&new_inode("/d/f", 1_000)));
        assert_eq!(
            (valid(0), valid(1), valid(u64::MAX)),
            (2, 2, i64::MAX as u64)
        );
    }

    #[test]
    fn buckets_are_told_apart() {
        for (a, b, different) in [
            ("/buckets/x", "/buckets/x/d", false),
            ("/buckets/x", "/buckets/xy", true),
            ("/buckets/x/d", "/buckets/y/d", true),
            ("/buckets/x", "/home", true),
            ("/buckets", "/home", false),
            ("/home/a", "/home/b", false),
        ] {
            assert_eq!(in_different_buckets("/buckets", a, b), different, "{a} {b}");
        }
        assert!(!in_different_buckets("", "/buckets/x", "/buckets/y"));
    }

    #[test]
    fn bucket_of_a_path() {
        for (path, dir) in [
            ("/buckets/b/d/f", "/buckets/b"),
            ("/buckets/b", "/buckets/b"),
            ("/buckets/", "/"),
            ("/bucketsx/b", "/"),
            ("/etc/f", "/"),
        ] {
            assert_eq!(bucket_dir("/buckets", path), dir, "{path}");
        }
        assert_eq!(bucket_dir("", "/buckets/b"), "/");
    }

    #[test]
    fn indexing_changes_nothing_else() {
        let old = entry(7, 1, &[]);
        let mut new = old.clone();
        assert!(!only_indexed(&old, &new));
        new.attributes.as_mut().unwrap().indexed = true;
        assert!(only_indexed(&old, &new));
        assert!(only_indexed(&entry(0, 1, &[]), &new));
        new.attributes.as_mut().unwrap().file_size = 1;
        assert!(!only_indexed(&old, &new));
    }
}
