# SeaweedFS kernel VFS on Talos Linux (system extension)

Talos (what [Cozystack](https://cozystack.io) runs) has **no package manager, no
shell, and no kernel headers** on the host, so neither the `seaweedfs-vfs-dkms`
nor the `seaweedfs-vfs-kmod` package applies. And on a **Secure Boot** Talos host
the kernel refuses any module not signed by a trusted key — a privileged
DaemonSet `insmod` cannot get around that. The only robust delivery is a Talos
**system extension**: `seaweedvfs.ko` compiled against the *exact* Talos kernel
and signed with *that kernel's own key*, baked into the boot image.

> **Non-Secure-Boot shortcut.** If your Talos nodes do **not** enforce Secure
> Boot, you don't need this extension — the DaemonSet in `../k8s/` can load a
> vermagic-matching `.ko` baked into the node image (`:<ver>-k<kver>`, built by
> the `kmod` job). The extension below is the host-native path and the *only*
> one that works under Secure Boot.

## Why it can't build standalone

siderolabs compiles out-of-tree modules inside a `kernel-build` bldr stage that
exposes the prepared kernel tree **and holds the kernel's module-signing key**
(`CONFIG_MODULE_SIG_ALL=y` signs the `.ko` with it). That key is what makes the
module load under Secure Boot, and it lives only in their build harness. So we
build *through* that harness rather than reinventing it — two bldr packages,
exactly mirroring how upstream ships `drbd`/`zfs`:

```
seaweedvfs-pkg   (siderolabs/pkgs fork)         compiles + signs seaweedvfs.ko
       │  produces ghcr.io/<you>/seaweedvfs-pkg:<pkgs-tag>
       ▼
seaweedvfs       (siderolabs/extensions fork)   repackages it as an extension
       │  produces ghcr.io/<you>/seaweedvfs:<driver>-<talos-tag>
       ▼
Talos boot image (Image Factory / imager)       baked in, loaded at boot
```

The files here:

| file | goes into | role |
|------|-----------|------|
| `seaweedvfs-pkg.yaml` | a **siderolabs/pkgs** fork at `seaweedvfs/pkg.yaml` | compile + sign the `.ko` |
| `pkg.yaml`, `manifest.yaml.tmpl`, `vars.yaml` | a **siderolabs/extensions** fork at `storage/seaweedvfs/` | repackage into an extension |

## Build

**1. Pin to your Talos release.** Find the `pkgs` tag for the Talos version you
target (e.g. `v1.10.0`) here:
`https://github.com/siderolabs/talos/blob/<talos-ver>/pkg/machinery/gendata/data/pkgs`
— that string is `PKGS` below.

**2. Build + push `seaweedvfs-pkg`** from a `siderolabs/pkgs` fork. Add the source
ref/checksums to that repo's `Pkgfile` `vars:` (mirroring `DRBD_DRIVER_VERSION`):

```yaml
  seaweedvfs_ref: "<commit or release tag of seaweedfs/seaweedfs>"
  seaweedvfs_sha256: "<sha256 of the source tarball of that ref>"
  seaweedvfs_sha512: "<sha512 of the source tarball of that ref>"
```

Then:

```bash
make seaweedvfs PKGS=<pkgs-tag> PUSH=true REGISTRY=ghcr.io USERNAME=seaweedfs
```

**3. Build + push the extension** from a `siderolabs/extensions` fork with this
dir copied to `storage/seaweedvfs/` (the `talos-extension` CI job automates this).
Set `VERSION` in `vars.yaml` to the `SEAWEEDVFS_VERSION` of the source ref first:

```bash
make seaweedvfs PKGS=<pkgs-tag> PKGS_PREFIX=ghcr.io/seaweedfs \
  PUSH=true REGISTRY=ghcr.io USERNAME=seaweedfs
# -> ghcr.io/seaweedfs/seaweedvfs:0.1.2-<talos-tag>
```

## Consume it on Talos

**Custom (not in the Image Factory catalog) — use `imager`** to bake a boot asset
that includes the extension OCI image, then load the module at boot:

```bash
docker run --rm -t -v "$PWD/_out:/out" -v /dev:/dev --privileged \
  ghcr.io/siderolabs/imager:<talos-ver> installer \
  --system-extension-image ghcr.io/seaweedfs/seaweedvfs:0.1.2-<talos-tag>
```

```yaml
# machine config
machine:
  install:
    image: <your custom installer image>
  kernel:
    modules:
      - name: seaweedvfs
```

**If upstreamed** (see below) it appears in the Image Factory catalog and you just
reference it in a schematic:

```yaml
customization:
  systemExtensions:
    officialExtensions:
      - siderolabs/seaweedvfs
```

Either way, run the `sw-kd` daemon as the DaemonSet in `../k8s/` (it will find the
module already loaded and skip its own load/insmod path).

## Recommended: upstream it

The lowest-maintenance path is to contribute `storage/seaweedvfs` to
[siderolabs/extensions](https://github.com/siderolabs/extensions) (and the
`seaweedvfs-pkg` to `siderolabs/pkgs`). Then siderolabs builds and **signs it
against each Talos release** for you, and users get it from the Image Factory
catalog with no fork to maintain — at the cost of tracking their release cadence.
These files are written to drop straight into that contribution.

## Secure Boot note

The signature comes from the `kernel-build` stage's key (step 2). On a **custom**
Secure Boot Talos image you control the keys end to end via `imager`. If you rely
on the **official** Talos Secure Boot keys, the extension must be built/signed in
siderolabs' pipeline — i.e. the upstream path above — because only they hold that
key.
