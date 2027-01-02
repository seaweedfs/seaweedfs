# Packaging the SeaweedFS kernel VFS

| Package | Contents | License | Kernel-coupled? |
|---|---|---|---|
| **`seaweedfs-vfs-dkms`** | `seaweedvfs.ko` **source** + `dkms.conf` | GPL-2.0 | yes → DKMS rebuilds per kernel |
| **`seaweedfs-vfs`** | `sw-kd` daemon + mount helper + systemd units | Apache-2.0 | no (plain binary) |

`seaweedfs-vfs` recommends `seaweedfs-vfs-dkms`, so installing the daemon pulls
in and builds the module.

Why DKMS: an out-of-tree `.ko` must match the running kernel's vermagic. DKMS
ships the module *source* and rebuilds it on install and on every kernel
upgrade. An install or upgrade of the package builds it for every installed kernel
that has headers. If the build for the running kernel fails, the deb install fails;
rpm only prints a warning and returns 0.

## Layout

```
packaging/
  systemd/seaweed-vfs.service    -> optional standalone daemon (filer from config file)
  systemd/seaweed-vfs@.service   -> per-filer daemon, started by the helper from the mount's filer (normal path)
  mount.seaweedvfs               -> /sbin/mount.seaweedvfs (mount(8) helper)
  config.example                 -> /usr/share/seaweedfs-vfs/config.example (per-filer tuning template)
  modules-load.d/seaweedvfs.conf -> autoload module at boot
  modprobe.d/seaweedvfs.conf     -> module params (distributed_locks)
  scripts/                       -> package maintainer hooks (dkms add/build, etc.)
  install.sh                     -> installs or upgrades from the newest release
  set-version.sh                 -> sets the version of a release
  nfpm/*.yaml                    -> build deb + rpm from the same source
```

## Build the packages (nfpm)

[nfpm](https://nfpm.goreleaser.com/) builds both `.deb` and `.rpm` without the
full debhelper/rpmbuild toolchains.

```bash
cd seaweed-vfs
cargo build --release -p sw-kd                      # produces target/release/sw-kd
cd packaging/nfpm
nfpm pkg -f seaweedfs-vfs-dkms.yaml -p deb -t out/   # + -p rpm
nfpm pkg -f seaweedfs-vfs.yaml      -p deb -t out/   # + -p rpm
```

`packaging/set-version.sh X.Y.Z` writes the version into every file that carries
it: the two nfpm specs, `dkms.conf` and `kernel/seaweedvfs.c`.

## Release

Push a tag:

```bash
git tag seaweed-vfs/v0.2.13 && git push origin seaweed-vfs/v0.2.13
```

[`seaweed-vfs-release.yml`](../../.github/workflows/seaweed-vfs-release.yml) takes
the version from the tag, builds and signs the packages (module source, daemon, and
precompiled modules for some kernels) and the node images
`ghcr.io/seaweedfs/seaweedfs-vfs`, and publishes them as a release of this
repository. Nothing is published unless everything was built. Started by hand, it
only builds, as version 99.0.0.

Keep the `seaweed-vfs/` in the tag: a tag without a slash releases the servers.

## Install

The newest release, or an upgrade to it:

```bash
curl -fsSL https://raw.githubusercontent.com/seaweedfs/seaweedfs/master/seaweed-vfs/packaging/install.sh \
  | sudo FILER=10.0.0.1:18888 bash
```

Or from packages:

```bash
apt install ./seaweedfs-vfs-dkms_0.1.2_all.deb ./seaweedfs-vfs_0.1.2_amd64.deb
#   dkms builds + installs seaweedvfs.ko for every installed kernel that has headers
mkdir -p /mnt/seaweed
mount -t seaweedvfs 10.0.0.1:18888 /mnt/seaweed     # helper starts seaweed-vfs@10.0.0.1:18888
#   or persistently:
echo '10.0.0.1:18888 /mnt/seaweed seaweedvfs _netdev 0 0' >> /etc/fstab
```

The filer is named at mount time, so there's nothing to configure first. The
module is rebuilt per kernel automatically by DKMS; the daemon is built once per
CPU arch.

Prereqs on the box (declared as package deps): `dkms`, `make`, `gcc`, the
**kernel headers for the running kernel** (`linux-headers-$(uname -r)` /
`kernel-devel`), and `psmisc` (for the mount helper's `fuser`).

To go back to 0.2.13 or older with rpm, remove `seaweedfs-vfs-dkms` and then
install the older package. A downgrade in place leaves the newer version in DKMS
without its source, and no module of the older one.

## Source of the module

The kernel module is GPL-2.0 and the daemon Apache-2.0; they talk over the
`/dev/seaweedvfs` device, not by linking. The source of the module is
[`kernel/`](../kernel), and CI builds it across kernels 6.1 → current.

## Not done

- **Secure Boot**: DKMS can sign the freshly built module with a local MOK key;
  the one-time `mokutil --import` enrollment is up to the admin.
- **Support matrix**: the module targets recent (6.x and later) kernels.
