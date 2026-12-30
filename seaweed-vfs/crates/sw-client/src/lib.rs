//! SeaweedFS client library.
//!
//! This crate is the "brain" of the SeaweedFS VFS: it speaks the filer gRPC
//! metadata plane and the volume-server HTTP data plane, and resolves files
//! (lists of immutable chunks) into byte ranges. It is deliberately
//! front-end-agnostic so it can be driven by either the FUSE daemon or the
//! kernel module's userspace daemon.

/// Generated protobuf + gRPC client stubs for the SeaweedFS filer
/// (`package filer_pb;` in `weed/pb/filer.proto`).
pub mod filer_pb {
    #![allow(clippy::all)]
    #![allow(rustdoc::all)]
    tonic::include_proto!("filer_pb");
}

mod cache;
pub mod filer;
pub mod inode;
pub mod location_cache;
pub mod lock;
pub mod mode;
pub mod read;
pub mod security;
pub mod tls;
pub mod transport;
pub mod wbuf;
pub mod write;

/// Upper bound on a single read's up-front allocation. `read_file` allocates the
/// requested span, so a malformed request with an absurd size could otherwise
/// trigger a huge allocation (OOM/DoS); a read span over this is rejected. This
/// is purely a per-read guard — file *size* is unbounded, since writes stream
/// chunk-by-chunk via [`wbuf::StreamingWriteBuffer`].
pub const MAX_READ_BYTES: u64 = 1 << 30; /* 1 GiB */

pub use filer::{
    enforce_inode_condition, is_unavailable, seek_page, AssignVolumeOptions, Assignment,
    EntryChange, EntryPage, FilerClient, FilerConfig, LogPos, PatchRefused, Seek, VolumeLocation,
    XattrMust,
};
pub use inode::{bucket_dir, in_different_buckets, new_inode, only_indexed, shown_inode};
pub use location_cache::{LocationCache, DEFAULT_RETAIN_GENERATIONS};
pub use lock::{LiveLock, LockClient, LIVE_LOCK_TTL};
pub use read::{
    compact_shadowed, file_id_string, read_file, read_file_with, read_resolved, resolve_chunks,
    unpublished_covered, ChunkDecoder, ReadOptions, ResolvedChunks, VolumeReader,
};
pub use security::{Security, SigningKey};
pub use tls::{GrpcTls, HttpsTls};
pub use transport::{
    install_crypto_provider, is_not_written, CommitAmbiguous, HttpTransport, NotWritten,
    VolumeTransport, VolumeWriteReceipt,
};
pub use wbuf::{SealPiece, StreamingWriteBuffer};
pub use write::{
    flush_file, now_ns, now_unix, upload_pieces, upload_pieces_with_options, InlineChanged,
    SentSave, UnsavedWrites, Writer,
};
