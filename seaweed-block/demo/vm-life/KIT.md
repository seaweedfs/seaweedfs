# The 1.2 demonstration kit: run it on your own machine

```mermaid
flowchart LR
    S["your checkout of the 1.2 repository<br/>this folder: seaweed-block/demo/vm-life"] --> A["./setup.sh<br/>once, 3 to 30 min, with network"]
    A --> M["on a Mac: a Linux guest of its own"]
    A --> L["on Linux with KVM: this host"]
    M & L --> D["./demo-local.sh<br/>the eight acts, about 2 min"]
    D --> R["./setup.sh --remove<br/>everything gone"]
```

The kit runs the same demonstration two ways. On an Apple silicon Mac it builds a Linux guest with Lima and runs
everything inside it. On a Linux host with KVM it runs everything on the host itself, as root. Both ways build the
product from the checkout this folder sits in, and use the official Firecracker v1.15.1 release.

Get the checkout first, and start every command below in this folder:

```
git clone --depth 1 -b block-1.2-preview https://github.com/seaweedfs/seaweedfs
cd seaweedfs/seaweed-block/demo/vm-life
```

## On a Mac

| Need | Why |
|---|---|
| Apple silicon M3 or later, macOS 15 or later | the guest runs microVMs inside it (nested virtualization) |
| 16 GB memory | the guest takes 4 CPUs and 8 GiB while it runs |
| 40 GB free disk in the checkout's volume, and 20 GB under `~/.vm-life` if that is another volume | the guest's disk grows to about 20 GB; downloads and build |
| network during `setup.sh` only | the pinned downloads below; `demo-local.sh` needs none |
| `curl` (comes with macOS), `git` (Apple's Command Line Tools; macOS offers them at the first use) | the downloads; the checkout |

No sudo, nothing installed. Lima (the guest manager, if fetched), the downloads and the build inputs go into this
folder's `.work/` (ignored by git). The guest and its disk live in `~/.vm-life` (`KIT_HOME` to change it): a short
path, because macOS limits the length of the guest's socket paths and a checkout's path is often too deep. This folder
is the kit's own: a `LIMA_HOME` you use for other Lima guests is not read and not touched. Results go
to `runs/` (ignored by git). Inside the guest everything is laid out as on a Linux host (below).

```
./setup.sh
./demo-local.sh
./setup.sh --remove
```

`--remove` deletes the guest, `~/.vm-life` (its disk) and `.work/`. It deletes the guest's folder only if `setup.sh`
made it (marker file `.vm-life-kit`) and no other guest is in it. `runs/` (results) stays. Variables (optional):
`LIMACTL` a limactl already on the Mac, `KIT_IMAGE` the Ubuntu image already on the Mac, `KIT_VM` the guest's name
(default `bvdemo`; no other Lima guest is touched). Give the same variables to all three
commands. If `setup.sh` stops half way, run `./setup.sh --remove` and then `./setup.sh` again.

## On Linux with KVM

| Need | Why |
|---|---|
| Ubuntu 24.04, `/dev/kvm` (bare metal, or a VM with nested virtualization) | Firecracker needs KVM; the packages come from apt |
| aarch64 (arm64) | the kit pins its downloads for aarch64 only so far; x86_64 hosts are not supported yet (see Good to know) |
| 8 GB memory, 4 CPUs | the microVMs, the build |
| 20 GB free under `/srv` | downloads, Go toolchain and build, the object store, results |
| network during `setup.sh` only | the pinned downloads below; `demo-local.sh` needs none |
| root (`sudo`) for both commands | see the next table |
| no other SeaweedFS (`weed`) process, no NVMe/TCP target or connection of your own, and these ports free on 127.0.0.1: 8080, 8888, 9333, 18080, 18888, 19333, 4600 to 4640, 5600 to 5640, 6600 to 6640, 7600 to 7640 | the demo starts its own store and volumes on them; it checks before each run and stops if anything is in the way, and never stops a process that is not its own |

Use a machine you can spare for it: a test host or a VM. What root is used for, and what stays:

| What `setup.sh` and `demo-local.sh` do as root | Removed by `sudo ./setup.sh --remove` |
|---|---|
| install Ubuntu packages: nvme-cli, squashfs-tools, build-essential, strace, curl, python3, e2fsprogs, and `linux-modules-extra-$(uname -r)` when the kernel lacks the NVMe target modules | no: they stay installed |
| load kernel modules: kvm, nvme-tcp, nvmet, nvmet-tcp | no: loaded until reboot (or `modprobe -r`) |
| create `/srv/vm` (Firecracker, kernel, root file system, Go, build, the three product binaries in `/srv/vm/bin`, results) and `/srv/sw` (the demo's object store) | yes, both (only if they carry the kit's marker `/srv/vm/.vm-life`) |
| start and stop the demo's processes: the store (`weed`, working directory `/srv/sw`), volume processes, microVMs; NVMe/TCP connections on 127.0.0.1; a read-only mount with `--keep` | stopped and disconnected first |

Nothing goes into `/usr/local` or a home folder. `setup.sh` refuses to start when `/srv/vm` or `/srv/sw` exists
without the marker, or when another `weed` runs.

```
sudo ./setup.sh
sudo ./demo-local.sh
sudo ./setup.sh --remove
```

## What the two commands do

`setup.sh` checks the machine, prints the source head it builds, gets the pinned downloads, builds the product and
two small decision tools, starts the demo's object store once to set its rules for the chunk path (below), and ends
with the 11 staged files' hashes, then `READY`. It stops at the first problem and says which. `./setup.sh PATH` builds
another source tree instead. `demo-local.sh` is the demonstration: about 2 minutes. RUN-LOCAL.md is its page (what
you will see, how to look around, how to stop).

**The store's rules.** Before any volume exists, `setup.sh` sets two rules on the demo's object store for the chunk
path `/swblock/chunks`, exactly as the operations manual requires for named volumes: a sync on every write
(`-fsync`) and a collection of its own (`-collection=swblock`). It reads the rules back and stops if they are not in
effect.

## What is downloaded, from where (each checked against its sha256 before use)

| What | From | sha256 |
|---|---|---|
| Lima 2.3.1 for macOS arm64 (Mac only) | https://github.com/lima-vm/lima/releases/download/v2.3.1/lima-2.3.1-Darwin-arm64.tar.gz | 79d2b6c357cfd1c4a93ead440d7f545c5b5e159d1c2090c4a2b418cfa4198bc1 |
| Ubuntu 24.04 server cloud image, arm64, release 20261017 (Mac only) | https://cloud-images.ubuntu.com/releases/noble/release-20261017/ubuntu-24.04-server-cloudimg-arm64.img | 50e24e1fb79e89116e939d90aa7738f7af48c442fa1bc2510131e0b39c50348e |
| Firecracker v1.15.1 release, aarch64 | https://github.com/firecracker-microvm/firecracker/releases/download/v1.15.1/firecracker-v1.15.1-aarch64.tgz | 00654ac1e702a22744121ea9f10a4f792ebd7c3a744cba587dfac9fcb79b41a5 |
| microVM kernel 6.1.155 (Firecracker CI), aarch64 | https://s3.amazonaws.com/spec.ccfc.min/firecracker-ci/v1.15/aarch64/vmlinux-6.1.155 | e3544b10603acbf3db492cb52e000d22ba202cb4b63b9add027565683e11c591 |
| microVM root file system, Ubuntu 24.04 (Firecracker CI), aarch64 | https://s3.amazonaws.com/spec.ccfc.min/firecracker-ci/v1.15/aarch64/ubuntu-24.04.squashfs | 0efb6a3ff2982baa6ca7e3d940966516ba7ddd2df5deb3e6c2161d369a15d608 |
| Go 1.27.5 linux/arm64 | https://dl.google.com/go/go1.27.5.linux-arm64.tar.gz | 6646f0fca41f88090aef3ebbfc2b93a80b33c329f16f8a140302809eea0ebbdb |
| Ubuntu packages (listed above) | the Ubuntu archive | checked by apt's signatures (versions not pinned by the kit) |
| Go modules of the 1.2 source | proxy.golang.org | checked against the source's own `go.sum` |

On a Mac the last six go into the guest; on Linux into `/srv/vm/opt`. The Go sources under `guest/_go/` (the decision
tools) are built only there; the leading underscore keeps them out of `go build ./...` of the `seaweed-block` module.

## Good to know

- **Proven and not proven.** Proven on one Apple silicon Mac (macOS 26), on an exported tree of the 1.2 source with
  this folder in place, both ways, each from a fresh start with the commands typed from this page: the Mac path
  (with Lima and the Ubuntu image already on the Mac, given by `LIMACTL` and `KIT_IMAGE`), and the Linux path on a
  fresh Ubuntu 24.04 aarch64 VM with nested virtualization standing in for the Linux host. Not proven: the Mac-side
  fetches of Lima and the image (written, not run); a bare-metal Linux host; any x86_64 host (not supported yet: the
  kit does not pin the x86_64 downloads, and `setup.sh` stops on one before changing anything); Ubuntu releases
  other than 24.04.
- **The 11 hashes.** The downloaded files and the drivers must equal the reference build exactly, or `setup.sh` stops.
  The built binaries, the two tools and the root file system are compared and reported: a different hash there is not an error (other source, or a rebuild; the root
  file system's creation stamps a fresh id and time). This install's own hashes become its pins
  (`/srv/vm/local/pins.txt`), checked before every demo run.
- **Names inside.** The demo's NVMe targets are named `nqn.2026-12.lab.local:*`, a placeholder domain for test targets
  on the loopback address.
