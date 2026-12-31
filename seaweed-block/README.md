# Seaweed Block

[![Go](https://img.shields.io/github/go-mod/go-version/seaweedfs/seaweedfs?filename=seaweed-block%2Fgo.mod)](go.mod)
[![License](https://img.shields.io/github/license/seaweedfs/seaweedfs)](LICENSE)
[![Status: first version of the 1.3 line](https://img.shields.io/badge/status-first%20version%20of%201.3-orange)](#status)

**Local-first block storage for AI agents and their VMs, on your SeaweedFS.**

*Run locally. Persist incrementally. Resume anywhere.*

<p align="center">
  <img src="docs/assets/block12-life-of-a-volume.svg" alt="The life of a volume in eight stations, across host A, the SeaweedFS store and host B; stations 5 and 6 are alternatives, each starting from host A. 1 Create: a record for the name is written in the store, detached, with no holder. 2 Boot a VM on it: on host A the volume starts by name and claims the record, and the guest attaches over NVMe/TCP. 3 Checkpoint: a write is durable on the host's disk once the guest's flush completes; the changed 4 MiB chunks go to the store, then one conditional write switches the record. 4 Sleep and wake: the VM sleeps and the platform keeps its memory image, while the volume stays, stops, or is released. 5 Move: a detach seals the record with a final checkpoint, and host B claims the volume on a fresh local copy, fetching chunks on first read. 6 Restore after a lost host: host A is lost and fenced off by the operator, and host B brings the volume back from the last checkpoint; later writes are lost and the guest cold boots. 7 Fork: a detached volume is published as an image, and new volumes start from the image. 8 Delete: a detached volume is deleted and its name stays taken; a published image is never deleted." width="100%">
</p>

Seaweed Block gives a VM its own disk, served over NVMe/TCP. The disk lives on the host, so writes and `fsync`
complete on local storage, and the parts that changed are saved in the background to your
[SeaweedFS](https://github.com/seaweedfs/seaweedfs) cluster. From those saved copies a disk can move to another
host, come back after its host is lost, and be forked into new disks.

This page describes **Block 1.3: one system**. A volume is one process on one host with one record in the store,
and it has one life, from create to delete. Nothing is chosen between modes. What v1.1.x called modes, and the
volumes started with a `blockmaster`, are on [the page of the v1.1.x line](docs/v1.1/README.md).

**Get a version from the [Releases page](https://github.com/seaweedfs/seaweedfs/releases)** (the entries named
Seaweed Block): take a name that starts with `v1.3`; one with `-rc` is a candidate. This is the first version of
the 1.3 line: read
[the limits](#what-you-accept) and, if you come from 1.2, [the upgrade](docs/releases/v1.3.0.md#upgrade-from-v122-one-way), which is one way
and starts from v1.2.2 only, first. Do not use it for data you cannot lose.

[Why](#why-seaweed-block) · [One system, four ideas](#one-system-four-ideas) · [The life cycle](#the-life-cycle) ·
[One program per server](#one-program-per-server) · [A VM on the volume](#a-vm-on-the-volume) · **[Quick start](#quick-start)** · [How it works](#how-it-works) ·
[What you accept](#what-you-accept) · [Status](#status) · [Coming from v1.1.x](#coming-from-v11x)

## Why Seaweed Block

A block device is what the operating system sees as a raw disk: you format it with ext4 or XFS and mount it. The
guest uses its standard NVMe/TCP client; nothing Seaweed-specific runs inside it.

Disks usually come in two kinds, each with a trade-off. Seaweed Block sits between them:

| | Local disk | Network disk | Seaweed Block |
|---|---|---|---|
| Where writes and `fsync` complete | On the host | Typically on a remote storage service | On the host |
| Network in the read and write path | No | Typically, for every read and write | No, for data on the host. A moved, restored or forked disk fetches each missing chunk on its first read |
| If the host is lost | The data is lost with it | The disk typically survives | The disk comes back from its last checkpoint, by an operator's restore; later writes are lost |
| What leaves the host | Nothing | Typically every write | Only the 4 MiB chunks that changed, at each checkpoint |

A **checkpoint** uploads the 4 MiB pieces of the disk (chunks) that changed since the previous checkpoint, then
records the new disk image in SeaweedFS. The commands and the status call a checkpoint a **cut**.

The first use is agent workspaces: disks that must outlive the microVM that uses them.

| You want to | What you do |
|---|---|
| Keep a workspace between sessions | Put the VM to sleep and wake it later: the volume keeps running, or is stopped and started again on the same host ([ways A and B](#a-vm-on-the-volume)). |
| Start several sandboxes from one prepared environment | Publish the prepared volume as an image and start new volumes from the image. |
| Move a workspace to another host | Detach it on the old host and claim it on the new one. |
| Survive the loss of a host | An operator's restore brings the volume back from its last checkpoint. |

<p align="center">
  <img src="docs/assets/block12-agent-workspace.svg" alt="Agent workspaces on Seaweed Block: a disk per microVM, at local speed for data on the host. On host A each agent microVM has its own volume, a blockvolume process serving it over NVMe/TCP from a log and a data file on the host's local disk. The platform keeps a sleeping VM's memory image; the image is used only if the pairing rule holds, and anything else is a cold boot. Checkpoints send the changed 4 MiB chunks to SeaweedFS, where unchanged chunks are shared and each volume has one record. A detached volume is published as a read-only image, and forks on any host are new volumes started from that image, each with its own id and its own changes, fetching missing chunks from the store on first read." width="100%">
</p>

Seaweed Block manages the disk, not the whole VM. Memory, running processes and network connections belong to
your VM runtime; [a VM on the volume](#a-vm-on-the-volume) says how a memory image and its disk go together.

## One system, four ideas

<p align="center">
  <img src="docs/assets/block12-one-volume-one-host.svg" alt="One volume on one host. A guest VM writes over NVMe/TCP to the volume's process, blockvolume, one process per volume, which serves this volume and nothing else. A write is durable once the guest's flush completes, in the log, 64 MiB on the host's disk; the data file, of the volume's size, is filled from the log in the background. The host's local disk holds every flushed write. To SeaweedFS: a checkpoint publishes the changed 4 MiB chunks, which are immutable, and then one conditional record write switches the volume's record; on first read, a missing chunk comes back. The record names the current image and its holder and is the only fact of who holds the volume; an old holder's write is refused there, by the store itself. There is no control process." width="100%">
</p>

1. **A volume is one process on one host.** `blockvolume` serves one named volume to its guest over NVMe/TCP.
2. **A write is durable on the host's disk once the guest's flush (or a FUA write) completes.** The device
   advertises a volatile write cache, as a disk does: a plain write that was answered is not yet durable. Until
   then a host crash or a power loss can lose it. A process kill does not: what the kernel holds stays. No
   network is in the way of a write or an `fsync`. If a VM runs on the volume, the program that runs the VM has to
   keep this promise for its guest: see [a VM on the volume](#a-vm-on-the-volume).
3. **A checkpoint uploads the changed 4 MiB chunks and switches the volume's record with one conditional write.**
   A timer attempts a checkpoint every 5 minutes by default; a polite stop and a detach take one; you can ask for
   one by command.
4. **That record is the only fact of who holds the volume.** There is no control process: no `blockmaster` serves
   a named volume (SeaweedFS's own master still runs the store). A holder that has been replaced is refused by the
   store itself, at its next record write. The one exception is a restore, which rests on the operator's
   statement that the old host is fenced. Placement and moves are your platform's work. On each server
   [one program](#one-program-per-server) can start, stop and list the volumes for it.

## The life cycle

One row per operation, each command as it ran in one whole-life run. `N` is the volume's name and `F` the
filer's gRPC address: by default the filer's HTTP port plus 10000, unless `weed filer -port.grpc` sets another.

| Operation | Command | What happens | Measured once |
|---|---|---|---|
| Create | `sw-block ops chunk named-create --name N --size-bytes BYTES --chunk-filer F` | One exclusive create of the volume's record: detached, no holder, generation 1. The size is fixed from here. | 3.39 s from the create to a device on the host (through the start and the attach; a 2 GiB volume). Most of it is the store's FIRST write after its start: the first create took 3.1 s, 7.2 s and about 10 s in three runs, a later create answered in under 0.1 s, and a start by name served in about 0.3 s |
| Start | `blockvolume --named-volume N --at ID,GEN`, with the flags of the [quick start](#quick-start) | The process claims the record (a first start, or a start after a detach) or restarts on its own local copy, and serves the guest over NVMe/TCP. | a microVM's boot to its first write on the volume: 3.14 s |
| Checkpoint | `sw-block ops chunk cut --volume N --status-addr HOST:PORT --at ID,EPOCH` | The changed 4 MiB chunks are uploaded; one conditional write switches the record to the new image. | after 100 files: 41,943,040 bytes uploaded (10 chunks); after a small change: 20,971,520 bytes (5 chunks) |
| Stop | a polite stop (TERM) of the volume's process | Guest admission closes, one final checkpoint runs, and the process exits 0 (`stop_covered`) only when everything it acknowledged is in the store. The final checkpoint has 20 s from the signal: if it does not fit, the process exits 75 and says not committed (`stop_not_committed`) or outcome unknown (`stop_outcome_unknown`). A successful Flush covers prior writes; successful FUA covers that write. If a write or sync of the local store failed or may have, nothing is started for the volume in this host boot ([the manual](docs/operations-manual.md#after-a-local-write-or-sync-error)). With much unpublished data, cut first, then stop; never discard the disk after an exit that is not 0. The record stays live on this host. If the local store did not fail, start it again by name on the same disk. | started again on the same host: 2.85 s from the start line to reading the file back |
| Detach | `sw-block ops chunk detach --volume N --status-addr HOST:PORT --at ID,EPOCH` | A final checkpoint seals the record: detached. The answer carries the seal, `"sealed":"ID,GEN"`. | with the claim below |
| Claim | the start line again with `--at` the seal, another `--server-id`, a fresh `--durable-root` and its own addresses, on any host | A new local copy, filled from the store on demand: the volume has moved. | a move with the memory image (detach, claim elsewhere, wake): 1.141 s to the guest's first I/O |
| Restore | `sw-block ops chunk named-restore-show --name N --chunk-filer F`, then `blockvolume --named-volume N --restore ID,GEN,HISTORY --restore-from OLD --restore-fenced off\|links` on a fresh `--durable-root` | For a volume whose host is lost, and only after the old host is fenced. The volume comes back from its last checkpoint; writes after it are lost; the guest cold boots. | host killed and its directory gone: 2.873 s to the first read elsewhere; every synced file before the last checkpoint equal, the ten files after it gone |
| Publish | `sw-block ops chunk named-publish --name N --at ID,GEN --chunk-filer F` | A detached volume becomes a read-only image. It is permanent. | with the two clones below |
| Start from an image | `sw-block ops chunk named-start-from --name NEW --image N --chunk-filer F` | A new volume with its own id and the image's size. It shares the image's chunks and keeps its own changes. | two clones under two microVMs at once: 4.29 s and 5.07 s from the start-from to the first read |
| Delete | `sw-block ops chunk named-delete --name N --at ID,GEN --chunk-filer F` | A detached volume is deleted: its own objects are removed, its record is kept, its name stays taken. | refused while live; done after the detach; the other clone still read everything |
| List | `sw-block ops chunk named-list [--state deleting] [--after NAME] [--limit N] --chunk-filer F` | Every named volume with its state, id, generation, holder and size, from the records alone. `next` in the answer is the `--after` of the next page. A record that cannot be read is listed with its error, and the exit is not 0. A volume that stays `deleting` is one whose delete stopped half way: repeat `named-delete` with the id and generation of its row. | 14 ms for 1000 names, 1.3 s for 100,000 (test on one machine) |

The measured column, from 1.2: one run, one machine, single readings on loopback; the three hosts were stand-ins on that machine. Every volume ran with
`--chunk-snapshot-schedule off`, and no timer checkpoint fell into the run. No number here is a promise.

Four things about `--at` and the store's path, as the run showed them:
- `detach` and `cut` take `--at ID,EPOCH`. It names the HOLDER's epoch as `named-restore-show` prints it; it
  changes at a claim or a restore (1 on the first holder, 2 after a claim, 3 after a restore); a start again on the
  same host with the same local data keeps it. It identifies the holder, not the process. `start`, `claim`,
  `publish` and `delete` take `--at ID,GEN`, the record's generation; after a detach that is the seal the detach
  answered.
- Only a detached volume can be deleted; a live one is refused. Detach it first, then delete at the seal the detach
  answers. A pause in place is not enough: after a polite stop the record still reads live, and the delete is refused
  again. The refusal's own message says "pause it first"; do the detach instead.
- A start again on the same host after a polite stop takes `--at ID,GEN` as `named-restore-show` prints it AFTER
  the stop (the record still reads live, its holder unchanged) and the same `--durable-root`.
- `named-restore-show`, `named-publish` and `named-start-from` work without `--chunk-path`; its default is
  `/swblock/chunks`.

<p align="center">
  <img src="docs/assets/block12-who-holds-the-volume.svg" alt="Who holds the volume: the states of the volume's record in the store. Created: detached, no holder. A start claims it: live on host A at a generation, with one holder and one copy; a restart on the same copy and its checkpoints leave it live on host A. A detach seals it at its last checkpoint: detached. A start elsewhere claims it: live on host B, a new copy, and the old one is void. If host A is lost and fenced, the operator's restore makes it live on host B from the last checkpoint, and later writes are lost. A detached volume can be published as an image, read-only and permanent, from which a new volume with its own id starts, sharing the chunks; or deleted, and the name stays taken. Every change of a record is decided by conditional writes on it (a delete marks twice), and a start from an image creates a new record. A stale holder, the old process after the record moved, has its next record write refused by the store. No control process and no clock decide; a restore also rests on the operator's statement that the old host is fenced, which nothing can check. A snapshot is an entry in the record, not a state." width="100%">
</p>

## One program per server

New in 1.3. `sw-block host` runs as root on a block server. It takes data disks, starts each named volume in a process
of its own under an unprivileged user, and lists them. After a reboot the volumes that should run come back by
themselves. Your platform calls it over a local socket; it never decides that another server is dead, and it calls
nobody.

| The platform wants to | The call |
|---|---|
| start, stop and see volumes | `/start`, `/stop`, `/list` |
| give a volume to a VM's host, and take it from the host before in the same step | `/attach` |
| let a VM sleep with its memory, and wake it | `/save`, `/wake` |
| know that everything written until now is in the store | `/agentsync` |
| bring the volumes of a lost server back on another one | `sw-block ops chunk recover-plan`, then its `/start` calls |
| see how long writes have been unsaved | `/list`, `/metrics` |

The set-up, every answer and what to do with it:
[one program per server](docs/operations-manual.md#one-program-per-server-starts-the-named-volumes). You can also go on
without it, as the quick start does; then the volumes of that server are all yours to start and to watch.

## A VM on the volume

A platform that puts a VM to sleep keeps its memory image; the product holds none. There are three ways to sleep:

| Way | The platform does | The volume | Measured (one run each) |
|---|---|---|---|
| A. Keep running (the default for a sleep on the same host) | the VM sleeps; the volume's process stays | nothing happens to it; checkpoints go on | with a memory image: 0.39 s from the image's load to the first guest I/O |
| B. Pause in place | a polite stop; later a start by name on the same host | the record stays live on this host; the local copy is used again | wake 0.16 to 0.20 s from the load; about 0.9 s from "start the volume" |
| C. Release | a detach; later a claim on any host, on a fresh root | a new copy, filled from the store on demand | wake 0.16 to 0.20 s from the load; a cold boot 2.6 to 2.9 s including the guest's boot |

These numbers are from 1.2. They come from one setup (one hypervisor release, one guest, one host, linux/arm64), each measured in one
run. In the whole-life run of [the life cycle](#the-life-cycle) (one run, one machine, single readings on loopback): a
sleep and a wake on the same host with the volume kept running took 0.581 s, with the pairing check holding on
8 of 8 terms, twice, and a checkpoint taken while the guest slept; after a move, a wake with the label from before
the move was refused; after a restore, the old memory image was refused and the guest cold booted with a clean
file-system check.

**The pairing rule**, between a memory image and its volume:
- It means: the guest's view of the disk equals the disk at the moment the guest is given it.
- It is the platform's rule; the product does not enforce all of it. With `--attach-rights` a save closes the volume and
  only one wake opens it again; that the VM stood still and its memory was whole, nobody but the platform can know. Every check is made **before** the guest gets the
  device, on a new connection. Leaving a check out can corrupt the guest with no detector firing afterwards.
- Anything the checks do not allow is a **cold boot**: always after a restore, after an unclean end, and for a
  guest that was not frozen from inside.

What the guest was told is durable **must be durable on the volume**. The usual way: the hypervisor offers the guest a
flush and passes it on to the device. A hypervisor that answers a write only after the device has synced it keeps the
promise too. With a drive cache mode that does neither, a guest `fsync` can return before its data is durable on the
volume, and a crash can lose it. Verify the setting at the start and again after a memory image is loaded.

> **Firecracker: set `"cache_type": "Writeback"`** in the `PUT /drives` of the volume, before the VM boots. Without it
> the drive is `Unsafe`, [which is the default](https://github.com/firecracker-microvm/firecracker/blob/main/docs/api_requests/block-caching.md): the guest is offered no flush, its `fsync`
> never leaves the VM, and no error is seen. In [our measurements](docs/workspace-measurements.md) every guest
> `fsync` reached the volume's sync, and none did in a control with the unsafe cache.

The operations manual has the pairing rule in full, check by check:
[a memory image and its volume](docs/operations-manual.md#a-memory-image-and-its-volume-the-pairing-rule). It also
has the restore, with the statement that the old host is fenced:
[the restore](docs/operations-manual.md#a-named-volume-whose-holder-is-gone-the-restore).

## Quick start

One host, over loopback: the store, one named volume, a file, a checkpoint, a stop, a look, a start again, and
the file read back. This sequence ran once on one volume, typed from this page by someone who used only the
page. Step 1's `mkdir`, its `fs.configure` sync rule and the notes about that run were added afterwards. Step 1's
wait line and step 5's two command blocks were added later as well. The whole page then ran once more, steps 1 to
11, from a script with these lines, in a fresh virtual machine (Linux 6.8, arm64) with a second NVMe disk attached;
that disk was unchanged at the end. A third whole run, in another fresh virtual machine (Linux 6.8, arm64) with a
second NVMe disk, had each block of the page pasted by a driver program into terminals, one per process. It used
SeaweedFS 4.59 and programs built from source, not the release tarball. The file read back equal, and the second
disk was unchanged. The commands of steps 1 to 11 were the ones on this page now. All three runs were made with 1.2. The first `nvme connect` of that
run, for the second disk, failed for lack of the kernel module named below; after its install the run went on.

It is a trial, not a deployment: nothing here is for data you keep. Run it in a virtual machine you can throw away,
with no disk attached that you keep.

`N` is a name you choose, `DIR` a directory for the volume's local data (it need not exist), `NQN` an NVMe
subsystem name you choose, `ID` and `G` what the answers print.

**The programs.** `blockvolume` and `sw-block` come from the linux-amd64 tarball of a 1.3 release, one whose version
starts with `v1.3` on the [Releases page](https://github.com/seaweedfs/seaweedfs/releases), or from your own build
([appendix A](docs/operations-manual.md#appendix-a-build-from-source) of the operations manual), which is the only way
on an arm64 host: the tarball holds amd64 programs. `weed` comes from a
released SeaweedFS 4.57 or later, and `nvme` from your distribution's `nvme-cli` package. All four must be on your
`PATH`, also as root. Step 4 also needs the kernel module `nvme-tcp`. The Ubuntu 24.04 cloud images we
tested, arm64 (kernel 6.8.0-147) and amd64 (kernel 6.8.0-155), did not have it, and `nvme connect` failed with
`Failed to write to /dev/nvme-fabrics: Invalid argument`. There, as root, this fixed it:
`apt-get update && apt-get install linux-modules-extra-$(uname -r)`, then `modprobe nvme-tcp`.

**Before you start.** `blockvolume`, `nvme connect`, making the file system and the mount ran as root. The
store's three processes and the volume's process stay in the foreground: give each its own terminal, or put them
in the background. The store's directories `m`, `v` and `f` are relative to the directory you start it in.

**1. The store.** Three SeaweedFS processes. Each stays in the foreground, so each block below goes into its own
terminal, all three started in the same directory. First the master:

```bash
weed master -ip=127.0.0.1 -port=9333 -mdir=m -volumeSizeLimitMB=256 -defaultReplication=000
```

In a second terminal the volume server. Its directory comes first: it ends at once without it (the master and the
filer make theirs).

```bash
mkdir v
weed volume -ip=127.0.0.1 -port=8080 -dir=v -master=127.0.0.1:9333 -max=32
```

In a third terminal the filer:

```bash
weed filer -ip=127.0.0.1 -port=8888 -master=127.0.0.1:9333 -defaultStoreDir=f
```

The block commands take the filer's gRPC address in `--chunk-filer`. Its default is the filer's HTTP port plus
10000 (8888 gives 18888) unless `weed filer -port.grpc` sets another: here `127.0.0.1:18888`. In a fourth
terminal, wait until the filer answers there before the next line. In bash, this ends when it does (1 s to 10.5 s
after the start in three runs):

```bash
until (exec 3<>/dev/tcp/127.0.0.1/18888) 2>/dev/null; do sleep 1; done
```

Set the store's sync rule on the chunk path BEFORE the first create. Under a path whose rule does
not fsync, a create, a claim, a restore and an upload are refused (`store_not_synced`):

```bash
printf 'fs.configure -locationPrefix=/swblock/chunks -fsync=true -apply\nexit\n' | weed shell -master=127.0.0.1:9333 -filer=127.0.0.1:8888
```

Go on only if that line printed the rule: a locations entry with `/swblock/chunks` and fsync true. On an error
such as connection refused the rule is not set: type the line again.

The operations manual's
[store section](docs/operations-manual.md#durability-depends-on-seaweedfs-keeping-acknowledged-writes) is required
reading before real use.

**2. Create the volume.**

```bash
sw-block ops chunk named-create --chunk-filer 127.0.0.1:18888 --chunk-path /swblock/chunks --name N --size-bytes 2147483648
```

It answers `{"outcome":"CREATED","name":N,"id":ID,"state":"detached","gen":1,"size_bytes":2147483648,"block_size":4096,"chunk_bytes":4194304}`,
one JSON line among its log lines. Keep `ID`. The first create on a store that has just started can
take about 10 s (it is the store's first write): 3.1 s, 7.2 s and about 10 s in three runs, 0.05 s in a fourth.

**3. Start it by name.**

```bash
blockvolume --named-volume N --at ID,1 --server-id s1 --replica-id r1 \
  --data-addr 127.0.0.1:6600 --ctrl-addr 127.0.0.1:7600 --status-addr 127.0.0.1:5600 \
  --durable-root DIR --durable-impl walstore-chunk \
  --chunk-filer 127.0.0.1:18888 --chunk-path /swblock/chunks --chunk-collection swblock --chunk-control-endpoint \
  --nvme-listen 127.0.0.1:4600 --nvme-subsysnqn NQN --chunk-snapshot-schedule off
```

It serves when it prints `{"component":"blockvolume","phase":"nvme-listening","nvme_addr":"127.0.0.1:4600","subsys_nqn":NQN}`
(0.3 s in that run). Before it, it prints `incarnation ID,1`: that `1` is the holder's epoch, which step 6 needs.

**4. Attach.** `NQN` must be a name that no connected device has: `nvme list-subsys` must not show it before this
step. If the connect fails, stop here: step 5 would then look at another device with that name.

```bash
nvme connect -t tcp -a 127.0.0.1 -s 4600 -n NQN
```

The address is that of `--nvme-listen`, the name that of `--nvme-subsysnqn`. The connect prints the controller
(in that run `connecting to device: nvme0`, so the block device was `/dev/nvme0n1`), and `nvme list` shows the
device by its model, `SeaweedFS V3 BlockVol`, and its size. Do not take the device's name from that line or from
a guess: on many hosts `nvme0n1` is the boot disk, every Seaweed Block disk has the same model, and a name can
pass to another disk when a connection is lost. Step 5 finds the device by the volume's own NQN.

**5. Write.** Making a file system erases a device, so the device is found by the volume's own NQN and checked
again in the same step that formats it. In bash, as root, set `NQN` to the name you gave `--nvme-subsysnqn` and
`MNT` to an empty directory of yours. First find the device (this block formats nothing; step 11 uses it again):

```bash
DEVS=()
ok=1
for b in /sys/block/nvme*; do
  [[ ${b##*/} =~ ^nvme[0-9]+n[0-9]+$ ]] || continue   # a namespace, not a hidden path device (nvme0c0n1)
  read -r n < "$b/device/subsysnqn" || { echo "STOP: the subsystem of ${b##*/} cannot be read"; ok=0; continue; }
  [ "$n" != "$NQN" ] || DEVS+=("/dev/${b##*/}")
done
DEV=
[ "$ok" = 1 ] && [ -n "$NQN" ] && [ "${#DEVS[@]}" = 1 ] && [ -b "${DEVS[0]}" ] && DEV=${DEVS[0]} && echo "device: $DEV"
```

Go on only after it prints `device:` and no `STOP`: then exactly one namespace has the volume's NQN. Now check
the device and format it, in the same shell. The line formats only when every check passes: the device still has
the NQN, it is a 2 GiB `SeaweedFS V3 BlockVol` disk, it has no holders (device-mapper or md), no partitions and no
mount in this mount namespace (by device number, whatever path it was mounted through), and `wipefs` finds no
signature on it. The `sh -c`
part opens the device first and holds it open while it checks the NQN and the device number again and runs
`wipefs`, `mkfs.ext4` and the mount: an open disk keeps its name and number, so no other disk can take them
meanwhile. Do not reconnect the NQN or attach other disks while the trial runs.

```bash
[ -n "$DEV" ] && [ -d "$MNT" ] && DEVNAME=${DEV#/dev/} && [ -b "$DEV" ] &&
  read -r n < "/sys/block/$DEVNAME/device/subsysnqn" && [ "$n" = "$NQN" ] &&            # still the volume's namespace
  read -r SECTORS < "/sys/block/$DEVNAME/size" && [ "$SECTORS" = 4194304 ] &&           # 2 GiB in 512-byte sectors
  read -r MODEL < "/sys/block/$DEVNAME/device/model" && [ "$MODEL" = 'SeaweedFS V3 BlockVol' ] &&
  HOLDERS=/sys/block/$DEVNAME/holders && [ -d "$HOLDERS" ] && [ -x "$HOLDERS" ] &&      # a searchable holders dir
  HOLDERS=$(ls -A "$HOLDERS") && [ -z "$HOLDERS" ] &&
  E=$(ls -A "/sys/block/$DEVNAME") &&                                                    # no partitions:
  printf '%s\n' "$E" | awk -v n="$DEVNAME" 'index($0, n) == 1 {f=1} END {exit (f ? 1 : 0)}' &&
  read -r MAJMIN < "/sys/block/$DEVNAME/dev" && MI=$(cat /proc/self/mountinfo) &&        # mounts by device number
  printf '%s\n' "$MI" | awk -v m="$MAJMIN" '$3 == m {f=1} END {exit (f ? 1 : 0)}' &&
  FSUUID=$(cat /proc/sys/kernel/random/uuid) && [ -n "$FSUUID" ] &&               # chosen before the format
  sh -c 'exec 3< "$1" && B=$(lsblk -dnr -o MAJ:MIN "$1") && [ "$B" = "$3" ] &&
    read -r n < "/sys/block/${1#/dev/}/device/subsysnqn" && [ "$n" = "$2" ] &&
    read -r M2 < "/sys/block/${1#/dev/}/dev" && [ "$M2" = "$3" ] &&
    SIG=$(wipefs -- "$1") && [ -z "$SIG" ] && mkfs.ext4 -U "$4" "$1" && mount "$1" "$5"' \
    sh "$DEV" "$NQN" "$MAJMIN" "$FSUUID" "$MNT" &&
  echo "formatted and mounted: $DEV on $MNT"
```

Go on only after it prints `formatted and mounted:`. Do not run the line again once `mkfs.ext4` has succeeded:
the check then refuses the disk, which now has a file system. If `mkfs.ext4` succeeded and only the mount failed,
fix the cause, run the first block again, and mount only if `blkid -p -s UUID -o value "$DEV"` prints `$FSUUID`,
the file system this line made: `mount "$DEV" "$MNT"`. Then write a file with `fsync` (the runs used
`dd ... conv=fsync`) and note the file's hash with a hash command of yours.

**6. Checkpoint.**

```bash
sw-block ops chunk cut --volume N --status-addr 127.0.0.1:5600 --at ID,1 --timeout 120s
```

It exits 0 and answers `cutLSN`, `headGen`, `"noop":false` and `stats.uploadedBytes`. The `1` after `ID` is the
HOLDER's epoch as `named-restore-show` prints it (`epoch`; the start line prints it too). It changes at a claim or
a restore; a start again on the same host with the same local data keeps it.

**7. Unmount and disconnect, before the stop.** Unmount the file system; only after the unmount succeeded,
disconnect the device from the host (`nvme disconnect -n NQN`; it took about 5 s in that run and printed
`disconnected 1 controller(s)`). The volume's process closes its NVMe listener
before its final checkpoint: a file system still mounted across the stop can hang on its I/O, and a hash read
from the host's cache would not be a read of the volume.

**8. Stop politely.** Send TERM to the `blockvolume` process and WAIT UNTIL IT HAS ENDED. Its last line, in its
own output and not in the shell that sent the signal, must begin with
`blockvolume: exiting status=0 reason=stop_covered` (it goes on with `cure`, `cause` and `record`): everything it
acknowledged is in the store. Any other exit: do not go on.

**9. Look at the record, after the stop.**

```bash
sw-block ops chunk named-restore-show --name N --chunk-filer 127.0.0.1:18888
```

It answers `{"outcome":"SHOWN","state":"live","gen":G,"history":0,"holder":"s1/r1","epoch":1,"position":P,"root":...}`.
Keep `G`. Look only after the stop: the stop's final checkpoint can move the generation, so a `G` read before it
can be stale.

**10. Start again.** The start line of step 3 with `--at ID,G` from step 9 and the same `--durable-root`, until
it prints `nvme-listening` again. It prints `incarnation ID,1` again: the epoch is kept.

**11. Attach again and read the file back.** The `nvme connect` line of step 4, then find the device again with
the first block of step 5 (its name can differ after a reconnect), mount it WITHOUT making a file system again,
and compare the file's hash with the one of step 5. In that run the hash was equal,
read from a fresh mount after the reconnect. A read-write mount writes to the volume. A read-only mount
(`mount -o ro`) keeps applications from writing; it does not rule out every write to the device (a file system
may still replay its journal).

**To end the trial:** unmount, disconnect as in step 7, stop the volume as in step 8, then stop the store's three
processes.

The `sw-block mini` trial of v1.1.x is on [its page](docs/v1.1/README.md#quick-start).

## How it works

Three kinds of process take part.

| Process | What it does | Where it runs |
|---|---|---|
| `blockvolume` | Serves one named volume to its guest from a log and a data file on local disk, and checkpoints it. | On the guest's host: one process per volume |
| SeaweedFS (`weed master`, `weed volume`, `weed filer`) | Stores the chunks and the records. | Your SeaweedFS cluster, with exactly one filer |
| `sw-block` | The operator's commands: create, checkpoint, detach, publish, start from an image, delete, show. | Wherever you work |

**One volume on one host** ([the figure above](#one-system-four-ideas)). The guest's write goes to the volume's
process, which records it in its log on the local disk. `fsync` completes once the data is synced there. In the
background, logged writes are applied to the data file. Guest `fsync` latency follows that disk's sync latency:
put the volume's local data on low-latency local storage.

**Who holds the volume** ([the figure above](#the-life-cycle)). The record in the store names the volume's
current image and its holder. Every change of it (a claim, a checkpoint, a detach, a restore, a publish, a delete)
is made by conditional writes, so two processes cannot both succeed. No control process and no clock are asked.
ONE THING IS ASKED OF A PERSON: a restore needs the operator's statement that the old host is fenced, and nothing
can check that statement. If it is false, two servers write one volume and the loss has no bound.

**The log.** One file per volume on the host holds a small header, a circular log (64 MiB) and the data file's
blocks. A write is appended to the log; a sync makes it durable; a flusher copies it to its block and later lets
the log's space be used again.

<p align="center">
  <img src="docs/assets/walstore-layout.svg" alt="The volume's file on the host: a 4 KiB superblock, a circular log of 64 MiB by default, and the extent with one slot per block; the superblock's fields; the log as a ring with head and durable tail; the format of one log record; and the path of a write: write, sync, flusher, the log's own checkpoint, reuse, and recovery after a crash." width="100%">
</p>

**Its marks.** Three marks move along the log: what has reached the data file, what is synced, and the newest
write. After a crash everything up to the synced mark survives. In these two figures "checkpoint" is the log's
own mark of what has reached the data file. The checkpoint of this page, the cut, is the dotted mark labelled
"the last checkpoint (cut)": the point a restore returns to.

<p align="center">
  <img src="docs/assets/walstore-lsn-watermarks.svg" alt="The marks on the log, on one line of write positions: up to the log's checkpoint, writes are in the extent; up to the synced mark, they are in the log and fsynced; up to the head, only written. A dotted mark shows the position of the last checkpoint (cut): the point a restore returns to, always a synced position, independent of the log's own checkpoint. Below: after a crash, writes up to the checkpoint and up to the synced mark survive; later ones may be lost." width="100%">
</p>

**A checkpoint.** A checkpoint syncs before it takes its barrier, so it covers every write acknowledged before
that barrier, flushed by the guest or not. That is a promise of the checkpoint; a write's own durability on the
host's disk is another thing and comes with the guest's flush. A record write opens the checkpoint. The changed
4 MiB chunks are uploaded, with the segments that name them and a new root. One write, conditional on the volume's id and generation, makes the record name the new root.
Every root names all the chunks of its image, and a hole reads as zero: there is no chain of parents, so deleting
an old point never breaks a later one. A volume started from an image reads the published image, writes its own
root and segments, and shares the chunks.

<p align="center">
  <img src="docs/assets/block12-a-checkpoint.svg" alt="A checkpoint. The volume's record, under the volume's name, holds the id, the generation, the holder, the current image and the snapshots as entries. Before, it named one immutable root; now it names a new root, which names all populated segments: two shared with the image before and one written now, so the new image shares every unchanged chunk. Each segment names its 4 MiB chunks; one chunk is written by this checkpoint, the others are shared and not uploaded again, and a hole has no chunk and reads as zero. The steps, in this order: one record write begins the checkpoint; the changed chunks, the segments that name them and the new root are uploaded; one write, conditional on the volume's id and generation, publishes the new root; later, a cleaning pass deletes objects of ended checkpoints that no root of the record names. There is no parent chain." width="100%">
</p>

## What you accept

- **The size is fixed at create.** Create thin and larger.
- **A lost host may lose what was acknowledged after the last committed checkpoint.** The timer's 5 minutes is an
  attempt, not a recovery point: a slow or failing upload extends the loss, and while the store is away it grows
  without a bound. The status shows the last committed checkpoint's time.
- **A snapshot of a named volume cannot be read back.** It is a retained point that you can list and
  delete, never a backup and never a point to return to. The point-in-time copy that there is: detach, publish
  an image, start a new volume from the image. **Recommended for named volumes:
  `--chunk-snapshot-schedule=off`** (the default is unchanged). In the first 1.2 build, with the default, a start
  that finds a snapshot due takes it, and a wake with a memory image after a stop and a start is then refused: a
  cold boot. That is a limit of that build: the build after it defers a due automatic take while the volume is as
  it was opened.
- **Every checkpoint uploads whole 4 MiB chunks.** Measured: 12.8 times the bytes written for scattered 4 KiB
  writes; about 1.6 times for a busy agent on a file system (a trace estimate).
- **Exactly one filer**, for the whole life of the deployment, and nothing in front of it that replays requests.
  The store must run SeaweedFS 4.57 or later on every node; `blockvolume` does not check the version. When you
  upgrade a running store, upgrade every SeaweedFS master before any filer: with the filers first, an acknowledged
  chunk can be lost ([prerequisites](docs/operations-manual.md#0-prerequisites), item 2).
- **The store's sync rule is required for named volumes**, at the chunk path and everything under it, from before
  the first volume is created. Without it a power cut of the filer's host can lose a checkpoint or roll back an
  answered switch of a volume's record. See the operations manual's
  [store section](docs/operations-manual.md#durability-depends-on-seaweedfs-keeping-acknowledged-writes).
- **No authorization of initiators, unless you turn it on.** The NVMe/TCP listener and the status listener carry no
  authentication and bind loopback unless you say otherwise. Expose neither beyond the host. With `--attach-rights` and
  `--nvme-login` only the host that was named last gets in, over a storage network too; the data is **not encrypted**, so
  that network must be closed to everybody else
  ([the login](docs/operations-manual.md#a-login-for-hosts-on-a-storage-network)).
- **A full host disk stalls every volume on it.** A volume is thin on the host. `sw-block host` takes a new
  volume only if the full sizes of all its volumes fit; a volume that you start yourself reserves nothing.
  If the disk stays full for some minutes, the guest gets I/O errors and its file system can go read-only (seen once
  with a named volume and ext4, after about 2.5 to 3 minutes, which is not a deadline; the writes that had been
  acknowledged were kept). If a write or sync of the local store failed or may have failed, follow
  [after a local write or sync error](docs/operations-manual.md#after-a-local-write-or-sync-error) first, and do not
  open the volume again in this host boot; that no failure was reported does not clear it. Only when the cause is
  lack of space alone: free space on the host, and mount the guest's file system again if it went read-only.
- **A volume that you start yourself is restarted by nobody.** `sw-block host` starts its volumes again after a reboot
  and after an exit that allows it. Without it your platform starts each volume by name, at boot and after an exit.
- **A deleted name stays taken, and an image cannot be deleted.**

The operations manual has the restore of a named volume whose host is lost, step by step:
[the restore](docs/operations-manual.md#a-named-volume-whose-holder-is-gone-the-restore).

## Status

| | |
|---|---|
| **1.3: the first version of the line** | What is new: [one program per server](#one-program-per-server), a volume that belongs to one host at a time, the login over a storage network, sleep and wake with memory, a save on request. The [notes](docs/releases/v1.3.0.md) have the list and how far each is proven. |
| **Since 1.2** | Named volumes on NVMe/TCP: create, start by name, checkpoint, stop, detach, claim on another host, restore after a lost host, publish an image, start from an image, delete. Scheduled snapshots as retained points (list and delete; not readable). The three ways to sleep a VM, with the pairing rule as the platform's check. |
| **iSCSI** | Present, not validated for named volumes. |
| **Later, not promised** | A reader for snapshots; resize. |
| **On the page of the v1.1.x line** | Volumes started with a `blockmaster`, the replicated preview, the Kubernetes CSI driver, restoring a v1.1.x snapshot into new volumes, the `sw-block mini` trial. |

Tested on linux/amd64. The microVM numbers on this page were measured on linux/arm64. No production SLO, RPO or
RTO is claimed.

A lower loss after a lost host is a direction, not a promise: it would come from sending changes to the store
more often on this same path, not from a second mode.

## Coming from v1.1.x

Block 1.2 and 1.3 are not validated with volumes, records or stores created by a 1.1.x release and promise no upgrade
path from 1.1.x. Keep such volumes and their store on 1.1.x binaries; do not point newer binaries at a 1.1.x store. If a
volume's record has the wrong format or lacks the creation details required for a named volume, starting that volume
by name fails with exit 78 (`named_open_refused`). The record stays unchanged and no volume data is created.

Volumes without a name have their own namespace and start only with the `blockmaster`. A fresh attempt after a
failed cut can upload everything again, for them too; a cut whose outcome is unknown may settle without uploading
again. A large first cut of a big volume can therefore cost its whole upload again per failed attempt. A cut has no
total time limit, only a no-progress window (`sw-block ops chunk cut --timeout`, 60 s by default), so the cure is to
let one cut run, then stop, seal or detach the small tail. Named volumes have their own namespace. The command's
words choose, and there is no fallback from one to the other. The two modes of v1.1.x, the replicated preview and
its figures, iSCSI, the Kubernetes CSI driver and the v1.1.x quick start are on
[the page of the v1.1.x line](docs/v1.1/README.md).

## Documentation

| To | Read |
|---|---|
| Install, upgrade, monitor, read typed errors; restore a named volume | [Operations manual](docs/operations-manual.md) |
| Read the status | [Status schema](docs/status-schema.md) |
| Read the design, its invariants and the formal specifications | [Invariants](docs/design/invariants.md), [core design](docs/design/block-design.md), [TLA+ specifications](docs/spec/README.md) |
| Use the v1.1.x line: modes, the replicated preview, iSCSI, Kubernetes | [The v1.1.x line](docs/v1.1/README.md), [standalone deployment](docs/standalone-deployment.md), [operator guide](docs/operator-guide.md), [volume lifecycle](docs/volume-lifecycle.md) |
| See what each release supports | [Capabilities](docs/releases/capabilities.md), [release notes](docs/releases/README.md) |

## Community and license

Questions and bug reports: [GitHub Issues](https://github.com/seaweedfs/seaweedfs/issues?q=label%3Aseaweed-block) (label `seaweed-block`). To build and test:
`go build ./... && go vet ./... && go test -short ./...` (the unit checks; CI also runs the process-level suite).
Seaweed Block builds on [SeaweedFS](https://github.com/seaweedfs/seaweedfs). License: Apache-2.0.
