//! Translation between SeaweedFS's Go `os.FileMode` encoding and Linux `st_mode`.
//!
//! SeaweedFS stores `FuseAttributes.file_mode` as `uint32(os.FileMode)`: the
//! permission bits live in the low 12 bits (`0o7777`, where the FUSE client also
//! overlays the POSIX setuid/setgid/sticky bits), while the *type* is encoded in
//! high bits (e.g. `ModeDir = 1<<31`) — unlike Linux, which packs the type into
//! the `S_IFMT` field (`0o170000`).

// --- Go os.FileMode type/special bits ---
pub const GO_MODE_DIR: u32 = 1 << 31;
pub const GO_MODE_SYMLINK: u32 = 1 << 27;
pub const GO_MODE_DEVICE: u32 = 1 << 26;
pub const GO_MODE_NAMED_PIPE: u32 = 1 << 25;
pub const GO_MODE_SOCKET: u32 = 1 << 24;
pub const GO_MODE_CHAR_DEVICE: u32 = 1 << 21;

/// POSIX permission + setuid/setgid/sticky bits.
pub const PERM_MASK: u32 = 0o7777;

// --- Linux S_IF* type constants (stable kernel ABI) ---
pub const S_IFMT: u32 = 0o170000;
pub const S_IFDIR: u32 = 0o040000;
pub const S_IFCHR: u32 = 0o020000;
pub const S_IFBLK: u32 = 0o060000;
pub const S_IFREG: u32 = 0o100000;
pub const S_IFIFO: u32 = 0o010000;
pub const S_IFLNK: u32 = 0o120000;
pub const S_IFSOCK: u32 = 0o140000;

/// Map the Go file-mode type bits to the Linux `S_IF*` type.
pub fn go_type_to_linux(fm: u32) -> u32 {
    if fm & GO_MODE_DIR != 0 {
        S_IFDIR
    } else if fm & GO_MODE_SYMLINK != 0 {
        S_IFLNK
    } else if fm & GO_MODE_NAMED_PIPE != 0 {
        S_IFIFO
    } else if fm & GO_MODE_SOCKET != 0 {
        S_IFSOCK
    } else if fm & GO_MODE_DEVICE != 0 {
        if fm & GO_MODE_CHAR_DEVICE != 0 {
            S_IFCHR
        } else {
            S_IFBLK
        }
    } else {
        S_IFREG
    }
}

/// Full Linux `st_mode` (type | perm) from a SeaweedFS `file_mode`.
pub fn go_mode_to_linux(fm: u32) -> u32 {
    go_type_to_linux(fm) | (fm & PERM_MASK)
}

/// Inverse of [`go_type_to_linux`]: Linux `S_IFMT` field to Go type bits.
pub fn linux_type_to_go(st_mode: u32) -> u32 {
    let t = st_mode & S_IFMT;
    if t == S_IFDIR {
        GO_MODE_DIR
    } else if t == S_IFLNK {
        GO_MODE_SYMLINK
    } else if t == S_IFIFO {
        GO_MODE_NAMED_PIPE
    } else if t == S_IFSOCK {
        GO_MODE_SOCKET
    } else if t == S_IFBLK {
        GO_MODE_DEVICE
    } else if t == S_IFCHR {
        GO_MODE_DEVICE | GO_MODE_CHAR_DEVICE
    } else {
        0 // regular file: no type bits in the Go encoding
    }
}

/// Build a SeaweedFS `file_mode` from a Linux `st_mode` (used on create/setattr).
pub fn linux_mode_to_go(st_mode: u32) -> u32 {
    linux_type_to_go(st_mode) | (st_mode & PERM_MASK)
}

pub fn is_dir(fm: u32) -> bool {
    fm & GO_MODE_DIR != 0
}

pub fn is_symlink(fm: u32) -> bool {
    fm & GO_MODE_SYMLINK != 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dir_0777_roundtrip() {
        // /buckets in the live cluster: 0x80000000 | 0o777
        let fm = GO_MODE_DIR | 0o777;
        assert!(is_dir(fm));
        assert_eq!(go_mode_to_linux(fm), S_IFDIR | 0o777);
        assert_eq!(linux_mode_to_go(S_IFDIR | 0o777), fm);
    }

    #[test]
    fn regular_file_0644() {
        let fm = 0o644; // no high type bits => regular file
        assert!(!is_dir(fm));
        assert!(!is_symlink(fm));
        assert_eq!(go_mode_to_linux(fm), S_IFREG | 0o644);
        assert_eq!(linux_mode_to_go(S_IFREG | 0o644), 0o644);
    }

    #[test]
    fn symlink() {
        let fm = GO_MODE_SYMLINK | 0o777;
        assert!(is_symlink(fm));
        assert_eq!(go_mode_to_linux(fm), S_IFLNK | 0o777);
    }
}
