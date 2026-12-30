//! `sw-fuse` building blocks, exposed as a library so examples and benchmarks
//! can exercise them. The mountable daemon is the accompanying `sw-fuse` binary
//! (`src/main.rs`).

pub mod fs;
pub mod inode;
pub mod subscribe;
