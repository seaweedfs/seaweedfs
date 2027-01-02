# seaweed-vfs

Two mounts for SeaweedFS written in Rust, on one client library:

- a kernel filesystem, `mount -t seaweedvfs`: a thin kernel module owns the
  inodes and the page cache, and a userspace daemon does all the networking;
- `sw-fuse`, a FUSE mount.

```
  seaweedvfs.ko ◄─ /dev/seaweedvfs ─► sw-kd ───┐
                                               ├─► sw-client ─► filer gRPC :18888
  kernel FUSE   ◄──── /dev/fuse ────► sw-fuse ─┘             └► volume HTTP :8080
```

- **`crates/sw-client`**: filer gRPC for metadata, volume HTTP for data, and the
  resolution of chunks into byte ranges. Only the filer's address is needed; it
  also assigns and looks up volumes.
- **`crates/sw-kd`**: the kernel module's daemon. Each request carries the path
  of its target, so the daemon can be restarted under a live mount. It saves
  unsynced writes when it is stopped; if it crashes, `fsync()` and `close()` of
  the files that lost some fail.
- **`crates/sw-fuse`**: the FUSE mount.
- **`kernel/`**: the module, and the protocol of its device in `swvfs_proto.h`.
  This is the source of the module: change it here. Linux 6.1 and later.
- **`packaging/`**: deb and rpm packages with DKMS, systemd units, the helper of
  `mount -t seaweedvfs`, and Kubernetes and Talos manifests.

Both need a filer that reports `inode-condition` in its capabilities: their
writes name the file they mean by its inode number, so that they never change
another one that took its name.

`fsync()` and `close()` return when the filer has the change, and so do the calls
that change a name: an `fsync()` of a directory has nothing to add. Whether the
change then survives a power loss of the filer's host is up to the filer's store.
With LevelDB or RocksDB, a rule for the path makes it write new and changed
entries to disk first: `fs.configure -locationPrefix=/db/ -fsync -apply` in
`weed shell`.

## Build

Needs Rust, `protoc`, and for the module the headers of the running kernel. The
client is compiled from the filer's own `weed/pb/filer.proto`.

```bash
cd seaweed-vfs
cargo build --release
make -C kernel
```

## Run

```bash
# FUSE
target/release/sw-fuse /mnt/seaweed --filer localhost:18888

# kernel
sudo insmod kernel/seaweedvfs.ko                       # creates /dev/seaweedvfs
sudo target/release/sw-kd --filer localhost:18888 &
sudo mount -i -t seaweedvfs none /mnt/seaweed
```

With the packages installed, `mount -t seaweedvfs localhost:18888 /mnt/seaweed`
does all three steps of the kernel mount, also from `/etc/fstab`. See
[`packaging/README.md`](packaging/README.md).

## Security

Both mounts read `security.toml` where `weed` looks for it: the working
directory, `~/.seaweedfs`, `/usr/local/etc/seaweedfs` and `/etc/seaweedfs`, with
`WEED_*` variables over it. They use `[grpc.client]`, `[https.client]`,
`[jwt.signing.read]`, and `[jwt.filer_signing]` where the filers ask for it on
metadata subscriptions. A file that cannot be read stops the mount.

## Locks

`flock` and `fcntl` locks work within one machine. To have them honoured by
every mount of the filer, load the module with `distributed_locks=1` and start
the daemon with `--distributed-locks`. They then go through the same service
that `weed mount -dlm` uses. `sw-fuse --dlm-writes` lets only one mount write a
file at a time; see [`docs/dlm-file-locking.md`](docs/dlm-file-locking.md).

## NFS

The kernel mount can be exported with `knfsd`, experimentally. Handles survive
renames and a restart of the daemon; see
[`docs/nfs-stale-inode.md`](docs/nfs-stale-inode.md).

## Tests

```bash
cargo test
tests/posix_itest.sh <mountpoint>                      # either mount
tests/shared_inodes.sh <mountpoint> <other mountpoint> # two mounts of one filer
tests/concurrent_attrs.sh <mountpoint> <other mountpoint> # writes and attribute changes of two mounts
tests/pjdfstest/run.sh                                 # sw-fuse, starts its own cluster
sudo tests/nfs_export.sh                               # kernel mount over NFS
```

Known gaps of the kernel mount: a file that is unlinked while open cannot be
read any more, `O_DIRECT` is not supported, and reads do not update `atime`.

## License

Apache-2.0, except for `kernel/`, which is GPL-2.0.
