# Seaweed Block

[![tag](https://img.shields.io/github/v/tag/seaweedfs/seaweedfs?filter=seaweed-block%2F*&sort=semver&label=release)](docs/releases/README.md)
[![CI](https://github.com/seaweedfs/seaweedfs/actions/workflows/block-test.yml/badge.svg)](https://github.com/seaweedfs/seaweedfs/actions/workflows/block-test.yml)
[![Go](https://img.shields.io/github/go-mod/go-version/seaweedfs/seaweedfs?filename=seaweed-block%2Fgo.mod)](go.mod)
[![License](https://img.shields.io/github/license/seaweedfs/seaweedfs)](LICENSE)
[![Status: Beta](https://img.shields.io/badge/status-beta-orange)](#project-status)

**Local-first block storage for AI agents, VMs and sandboxes, on your SeaweedFS.**

*Run locally. Persist incrementally. Resume anywhere.*

<p align="center">
  <img src="docs/assets/seaweed-block-lifecycle.svg" alt="The Seaweed Block lifecycle in checkpointed mode, with replicated mode below. Run locally: agent VMs on host A write to the host's local disk, where writes and fsync complete with no network round trip. Persist incrementally: checkpoints send only the changed 4 MiB chunks to your SeaweedFS in the background, and named snapshots share the unchanged chunks. Resume anywhere: host B restores a snapshot into a new volume, or takes a volume over in a planned move; it serves at once and fetches chunks on first read. Normal I/O to locally available data stays on the host. Below, smaller and labelled Preview, replicated mode: host A runs the primary and hosts B and C hold replicas; every write is sent to each replica; fsync completes when the primary's local disk has it and the replicas have answered (with sync-quorum, a majority); if the primary is lost, a replica can take over, within the preview's known limits." width="100%">
</p>

Seaweed Block gives a VM, sandbox or container its own disk, served over NVMe/TCP or iSCSI. The disk lives on the
host, so writes and `fsync` complete on local storage, and the parts that changed are saved in the background to
your [SeaweedFS](https://github.com/seaweedfs/seaweedfs) cluster. With those saved copies you can keep named
snapshots, restore a disk into a new volume, and move a disk to another host. A second mode, which copies every
write to replicas on other hosts instead, is a preview.

**Beta:** v1.1.x is a test release. Do not use it for data you cannot lose.

[Why](#why-seaweed-block) · [Use cases](#use-cases) · [Choose a mode](#choose-a-mode) ·
**[Quick start](#quick-start)** · [How it works](#how-it-works) · [Project status](#project-status) ·
[Documentation](#documentation)

## Why Seaweed Block

A block device is what the operating system sees as a raw disk: you format it with ext4 or XFS and mount it. The
guest uses its standard NVMe/TCP or iSCSI client; nothing Seaweed-specific runs inside it.

Disks usually come in two kinds, each with a trade-off. Seaweed Block sits between them:

| | Local disk | Network disk | Seaweed Block |
|---|---|---|---|
| Where writes and `fsync` complete | On the host | Typically on a remote storage service | On the host |
| Network in the read and write path | No | Typically, for every read and write | No, for data on the host. A restored or moved disk fetches each missing piece on its first read |
| If the host is lost | The data is lost with it | The disk typically survives | The disk comes back from its last checkpoint; later writes are lost |
| What leaves the host | Nothing | Typically every write | Only the 4 MiB pieces that changed, at each checkpoint |

A **checkpoint** uploads the 4 MiB pieces of the disk (chunks) that changed since the previous checkpoint, then
records the new disk image in SeaweedFS. A **snapshot** is a checkpoint you keep under a name.

The first use case is agent workspaces: disks that must outlive the sandbox that uses them.

## Use cases

| You want to | What you do |
|---|---|
| Keep an agent's workspace between sessions | Stop the volume (`sw-block volume stop` takes a checkpoint) and start it again later. Repositories, installed dependencies and build caches stay on the disk. |
| Start several sandboxes from one prepared environment | Take a snapshot of a prepared volume and restore it into new writable volumes, up to 4 per snapshot. Each new volume keeps its own changes; the snapshot never changes. |
| Move a workspace to another host | A planned move saves the volume on the old host and hands it over. The new host fetches each chunk on its first read. |
| Survive the loss of a host | An operator's forced move starts the volume on another host from its last checkpoint. |
| Give Kubernetes pods block volumes | Use the CSI driver (alpha). |

Seaweed Block manages disk state, not the whole sandbox. Memory, running processes and network connections belong
to your VM or sandbox runtime. A snapshot is crash-consistent: restoring it is like booting after a power cut, so
the guest's filesystem replays its journal, and data an application had not `fsync`ed may be missing.

## Choose a mode

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/seaweed-block-mode-overview-dark.svg">
  <img src="docs/assets/seaweed-block-mode-overview-light.svg" alt="Seaweed Block in two modes. One blockmaster per cluster issues epochs and leases and decides failover; the sw-block CLI talks to it. Left, checkpointed local block (supported): on a host, the guest writes over NVMe/TCP or iSCSI to blockvolume, which completes write and fsync on its local write-ahead log (later flushed to its extent) and checkpoints the changed 4 MiB chunks to SeaweedFS (master, volume servers and filer) in the background; blockmaster reads the HEAD records from the filer. Right, replicated network block (preview): the guest writes to the primary blockvolume, which sends every write to replica blockvolumes on other hosts; SeaweedFS is not used." width="100%">
</picture>

| | Checkpointed local block | Replicated network block |
|---|---|---|
| Status in v1.1.x | **Supported** within the Beta | **Preview**, with [known limits](#replicated-volumes-preview) |
| Where the data lives | The host's local disk, checkpointed to SeaweedFS | A primary on the guest's host, with replicas on other hosts |
| When `fsync` completes | Once the data is on the host's local disk | `best-effort` (default): it waits for each replica's answer, but completes once the primary's local disk has the data even if every replica fails. `sync-quorum` or `sync-all`: once a quorum or every replica has it |
| What leaves the host | The changed 4 MiB chunks, at each checkpoint | Every write, to the replicas |
| Snapshots, restore, planned moves | Yes | No |
| After a host is lost | An operator's forced move continues from the last checkpoint | With `--cluster-spec` and the lifecycle loop on (`--lifecycle-product-loop-interval`, off by default), blockmaster fails a `sync-quorum` or `sync-all` volume over to a replica when its fencing round decides (with `sync-quorum`, see the [second-failover known issue](#replicated-volumes-preview)); you then start the guest on the new primary's host. `best-effort` is never failed over automatically |
| Needs SeaweedFS | Yes | No |
| Use it for | Agent workspaces, sandboxes and VMs that need portable state | Trying online copies on other hosts, not for data you cannot lose |

The two modes cannot be combined on one volume in v1.1.x.

<a id="quick-start-explained"></a>

## Quick start

This trial runs the checkpointed mode and every service on one disposable Linux host, over loopback. At the end
you have a mounted filesystem, a file on it, and a snapshot in SeaweedFS. It is not a deployment and not for data
you keep. To try the replicated mode (preview), see
[replicated volumes (preview)](docs/operator-guide.md#replicated-volumes-preview) in the operator guide.

**You need:** an x86-64 Linux host; `sudo` (for the module, attach, `mkfs` and mount; `mini` itself runs as your user); `curl`, `tar`, `sha256sum`,
`nvme-cli` and `mkfs.ext4`; two terminals; and 13 free loopback ports (4420, 8888, 9180, 9201-9203, 9333, 9340,
12535, 18888, 19333, 19340, 22535; `--port-shift N` moves them all).

**1. Load the NVMe/TCP module.**

```bash
sudo modprobe nvme_tcp
```

If it says `Module nvme_tcp not found` (Ubuntu cloud kernels), run `sudo apt-get install -y linux-modules-extra-$(uname -r)`.

**2. Download SeaweedFS and Seaweed Block.**

```bash
# SeaweedFS, tested with 4.53: the archive holds the one weed binary
curl -fsSLO https://github.com/seaweedfs/seaweedfs/releases/download/4.53/linux_amd64.tar.gz
tar -xzf linux_amd64.tar.gz

TAG=v1.1.4
curl -fsSLO https://github.com/seaweedfs/seaweedfs/releases/download/seaweed-block/$TAG/sw-block-$TAG-linux-amd64.tar.gz
curl -fsSLO https://github.com/seaweedfs/seaweedfs/releases/download/seaweed-block/$TAG/SHA256SUMS
sha256sum -c --ignore-missing SHA256SUMS && tar -xzf sw-block-$TAG-linux-amd64.tar.gz
./blockvolume --version      # must print the tag's commit
```

**3. Start everything (terminal 1).**

```bash
./sw-block mini --dir ./swb-mini --weed ./weed
```

`mini` runs as your user and stays in the foreground. It starts:
- `weed mini`: a one-process SeaweedFS (master, volume server and filer) on 127.0.0.1, which stores the chunks;
- `blockmaster`: the control plane;
- one `blockvolume`: volume `v1`, 256 MiB, served over NVMe/TCP on 127.0.0.1:4420.

It prints every command before it runs it, and each process logs to `./swb-mini/<name>.log`. It does not attach the
disk: it prints the commands for the next steps (attach, status, snapshot, detach). It takes no scheduled snapshot.

**4. Attach the disk (terminal 2).** Run the `nvme connect` command that `mini` printed, in bash, and only on a
host where the trial's NQN is not connected yet: steps 5 and 7 act on every device of that NQN. With the default flags:

```bash
NQN=nqn.2026-05.io.seaweedfs:v1
ok=1
{ [ -d /sys/class/nvme-subsystem ] && [ -x /sys/class/nvme-subsystem ] && subs=$(ls -A /sys/class/nvme-subsystem); } || { echo "STOP: the NVMe subsystem list cannot be searched or read"; ok=0; }
for s in $subs; do   # names from the listing above; every subsystem record must be readable
  case "$s" in nvme-subsys*) ;; *) continue ;; esac
  read -r n < "/sys/class/nvme-subsystem/$s/subsysnqn" || { echo "STOP: $s cannot be read"; ok=0; continue; }
  [ "$n" != "$NQN" ] || { echo "STOP: $NQN is already connected"; ok=0; }
done
[ "$ok" = 1 ] && sudo nvme connect -t tcp -a 127.0.0.1 -s 4420 -n "$NQN" --ctrl-loss-tmo=180 --reconnect-delay=2 &&
  echo connected
```

If it prints `STOP`, or does not print `connected`, go no further.

The new 256M device has the model `SeaweedFS V3 BlockVol` (for example `nvme0n1`; the name depends on the host).

**5. Make a filesystem and write a file.** `mkfs.ext4` erases the device. On many cloud hosts `nvme0n1` is the
boot disk, and every Seaweed Block disk has the same model, so find the device by the trial's NQN, never by a
guessed name. The commands below format the device only when every check passes: every subsystem record could be
read, exactly one namespace has the NQN, it is a 256 MiB `SeaweedFS V3 BlockVol` disk, `wipefs` finds no signature
on it (no filesystem, partition table or RAID member), and it has no partitions, no holders (device-mapper or md) and
no mount (by device number, whatever path it was mounted through). Each value is read into a variable first, and a
failed read or check stops the line. First identify the device (this block formats nothing, and step 7 reuses it):

```bash
DEVS=()
ok=1
for b in /sys/block/nvme*; do
  [[ ${b##*/} =~ ^nvme[0-9]+n[0-9]+$ ]] || continue   # a namespace, not a hidden path device (nvme0c0n1)
  read -r n < "$b/device/subsysnqn" || { echo "STOP: the subsystem of ${b##*/} cannot be read"; ok=0; continue; }
  [ "$n" != "$NQN" ] || DEVS+=("/dev/${b##*/}")
done
echo "${DEVS[@]}"
DEV=
[ "$ok" = 1 ] && [ "${#DEVS[@]}" = 1 ] && [ -b "${DEVS[0]}" ] && DEV=${DEVS[0]} && echo "device: $DEV"
```

Continue only after it prints `device:` and no `STOP`. Then check the device and format it, in the same shell. The
`sudo sh -c` part opens the device first and holds it open while it checks the NQN and device number again (the
number of the device node it opened, from `lsblk`, as well as sysfs), runs `wipefs`, `mkfs.ext4` and the mount: an
open disk keeps its name and number, so no other disk can take them meanwhile. Do not reconnect the NQN or attach
other disks while the trial runs.

```bash
[ -n "$DEV" ] && N=${DEV#/dev/} && [ -b "$DEV" ] &&
  read -r n < "/sys/block/$N/device/subsysnqn" && [ "$n" = "$NQN" ] &&            # still the trial's namespace
  read -r SECTORS < "/sys/block/$N/size" && [ "$SECTORS" = 524288 ] &&            # 256 MiB in 512-byte sectors
  read -r MODEL < "/sys/block/$N/device/model" && [ "$MODEL" = 'SeaweedFS V3 BlockVol' ] &&
  HOLDERS=/sys/block/$N/holders && [ -d "$HOLDERS" ] && [ -x "$HOLDERS" ] &&      # a searchable holders dir
  HOLDERS=$(ls -A "$HOLDERS") && [ -z "$HOLDERS" ] &&
  E=$(ls -A "/sys/block/$N") &&                                                    # no partitions:
  printf '%s\n' "$E" | awk -v n="$N" 'index($0, n) == 1 {f=1} END {exit (f ? 1 : 0)}' &&
  read -r MAJMIN < "/sys/block/$N/dev" && MI=$(cat /proc/self/mountinfo) &&            # mounts by device number
  printf '%s\n' "$MI" | awk -v m="$MAJMIN" '$3 == m {f=1} END {exit (f ? 1 : 0)}' &&
  FSUUID=$(cat /proc/sys/kernel/random/uuid) && [ -n "$FSUUID" ] &&               # chosen before the format
  sudo mkdir -p /mnt/v1 &&
  sudo sh -c 'exec 3< "$1" && B=$(lsblk -dnr -o MAJ:MIN "$1") && [ "$B" = "$3" ] &&
    read -r n < "/sys/block/${1#/dev/}/device/subsysnqn" && [ "$n" = "$2" ] &&
    read -r M2 < "/sys/block/${1#/dev/}/dev" && [ "$M2" = "$3" ] &&
    SIG=$(wipefs -- "$1") && [ -z "$SIG" ] && mkfs.ext4 -U "$4" "$1" && mount "$1" /mnt/v1' \
    sh "$DEV" "$NQN" "$MAJMIN" "$FSUUID" &&
  echo 'hello from Seaweed Block' | sudo tee /mnt/v1/hello.txt >/dev/null && sudo sync /mnt/v1/hello.txt /mnt/v1 && echo 'hello.txt written'
```

It prints `hello.txt written` only when every check and step passed; otherwise stop here. Do not rerun the line once `mkfs.ext4` succeeded: the check then
refuses the disk, which now has a filesystem. Fix the cause and resume at the first step that failed, without
formatting again. Another disk can take the name meanwhile, so first check, in the same shell, that `DEV` is still
the trial's namespace with the device number the format block checked (`MAJMIN`) and the filesystem it made
(`FSUUID`, which the format block chose and gave to `mkfs.ext4`):

```bash
N=${DEV#/dev/} && read -r n < "/sys/block/$N/device/subsysnqn" && [ "$n" = "$NQN" ] &&
  read -r D < "/sys/block/$N/dev" && [ -n "$MAJMIN" ] && [ "$D" = "$MAJMIN" ] &&
  B=$(lsblk -dnr -o MAJ:MIN "$DEV") && [ "$B" = "$MAJMIN" ] &&                     # the node DEV opens
  U=$(sudo blkid -p -o value -s UUID "$DEV") && [ -n "$FSUUID" ] && [ "$U" = "$FSUUID" ] && echo 'still the trial disk'
```

If it prints nothing, stop. If the mount failed, run `sudo mkdir -p /mnt/v1 && sudo mount "$DEV" /mnt/v1`; if it
had succeeded, do not mount again. Before the write and `sync`, check that `/mnt/v1` is mounted from that disk
(`M=$(findmnt -rno MAJ:MIN /mnt/v1) && [ -n "$M" ] && [ "$M" = "$MAJMIN" ] && echo 'mounted from the trial disk'`);
if it prints nothing, stop. After `sync` the file is on
the host's local disk. It is not in SeaweedFS until the next checkpoint or snapshot.

**6. Take a snapshot.** Run the snapshot command that `mini` printed, then list the snapshots:

```bash
./sw-block ops chunk snapshot --volume v1 --name first --status-addr 127.0.0.1:9203
./sw-block ops chunk snapshots --master 127.0.0.1:9180 --volume v1 --chunk-filer 127.0.0.1:18888
```

The list is a JSON array with one entry per snapshot; it now holds `first`. The snapshot holds what the disk held
when it was taken, `hello.txt` included: the `sync` of step 5 had flushed it.

**7. Stop.** Stop whatever uses `/mnt/v1`, then unmount and detach the disk (else the kernel retries a stopped target
for 3 minutes):

```bash
NQN=nqn.2026-05.io.seaweedfs:v1
nqn_left() {   # prints yes or no; fails when a subsystem record cannot be read
  local s n subs left=no
  { [ -d /sys/class/nvme-subsystem ] && [ -x /sys/class/nvme-subsystem ] && subs=$(ls -A /sys/class/nvme-subsystem); } || { echo "STOP: the NVMe subsystem list cannot be searched or read" >&2; return 1; }
  for s in $subs; do   # names from the listing above; every subsystem record must be readable
    case "$s" in nvme-subsys*) ;; *) continue ;; esac
    read -r n < "/sys/class/nvme-subsystem/$s/subsysnqn" || { echo "STOP: $s cannot be read" >&2; return 1; }
    [ "$n" != "$NQN" ] || left=yes
  done
  echo "$left"
}
nqn_gone() {   # succeeds only when a successful read shows the NQN gone
  local L
  L=$(nqn_left) || return 1
  [ "$L" = no ] || { echo "NOT DETACHED: $NQN is still connected" >&2; return 1; }
}
sudo umount /mnt/v1 && sudo nvme disconnect -n "$NQN" && nqn_gone && echo detached
```

`nvme disconnect` can exit 0 without removing a controller, so `detached` is printed only when a successful read
shows the NQN no longer connected afterwards; `NOT DETACHED` means the read succeeded and the NQN is still
connected, which is a failed disconnect. Press Ctrl-C in terminal 1 only after it prints `detached`. If `umount` fails, read its error (often a process
still using the filesystem) and resolve the cause before running the line again. If `umount` succeeded but the
disconnect failed or printed `NOT DETACHED`, the attachment is unconfirmed. Identify the device again: run step 5's
first block (it formats nothing); it must print `device:` and no `STOP` (otherwise stop and report, below). Then check that
nothing is mounted from the disk: with `DEV` set by that check, this prints
`nothing mounted` only when the disk has no partitions and no holders (such as a device-mapper layer), and the mount
table was read and shows neither `/mnt/v1` nor the device, under any path:

```bash
N=${DEV#/dev/} && m=$(cat "/sys/block/$N/dev") && H=/sys/block/$N/holders && [ -d "$H" ] && [ -x "$H" ] &&
  H=$(ls -A "$H") && [ -z "$H" ] &&
  E=$(ls -A "/sys/block/$N") && printf '%s\n' "$E" | awk -v n="$N" 'index($0, n) == 1 {f=1} END {exit (f ? 1 : 0)}' &&
  MI=$(cat /proc/self/mountinfo) &&
  printf '%s\n' "$MI" | awk -v m="$m" '$5 == "/mnt/v1" || $3 == m {f=1} END {exit (f ? 1 : 0)}' && echo 'nothing mounted'
```

Then fix the cause and run only `sudo nvme disconnect -n "$NQN" && nqn_gone && echo detached`
in the same shell. Never disconnect a disk that is still mounted.

If the disconnect succeeded but the check after it stopped (a subsystem record could not be read), the device may
be gone: do not run the mount check. Resolve the read error and run only `nqn_gone && echo detached` in the same
shell. If it prints `NOT DETACHED`, the disconnect did not finish: handle it as a failed disconnect (above), from
identifying the device again.

**Any state these steps do not cover** (a check that cannot read what it needs, or a controller left without its
namespace): stop, leave the guest and the volume as they are, save the status and logs, and report it. Do not force
a disconnect or a stop.

The data stays in `./swb-mini`. `mini` prints the `--reuse` command that starts the same trial again.

**Next.** A restore into a new volume does not run inside `mini` in v1.1.x, and the trial's snapshot cannot be
restored outside it: `mini` rewrites its cluster spec at every start, so a restore target cannot be added. Restores
run in a [standalone deployment](docs/standalone-deployment.md#restoring-a-snapshot-into-a-new-volume). For services, a
second host and a planned move: [operations manual](docs/operations-manual.md#appendix-b-two-hosts-and-a-planned-move).

## How it works

Four kinds of process take part. Which ones a volume uses depends on its mode (below).

| Process | What it does | Where it runs |
|---|---|---|
| `blockvolume` | Serves one volume to its guest, or holds one replica of it, from a write-ahead log and a data file on local disk. | On the guest's host: one process per volume (and per replica) |
| `blockmaster` | The control plane: which process may serve each volume, placement and failover. | One host per cluster, with its state directory on its own filesystem |
| SeaweedFS (`weed master`, `weed volume`, `weed filer`) | Stores the checkpointed chunks and the records that name each volume's current image. | Your SeaweedFS cluster, with one filer or [several on one store](docs/standalone-deployment.md#several-filers) |
| `sw-block` | The operator CLI: start and stop volumes, checkpoints, snapshots, restore, moves, checks. | Wherever you work |

### Checkpointed mode

```mermaid
flowchart LR
    subgraph H[Guest host]
        G[Guest: VM, sandbox or container] -->|NVMe/TCP or iSCSI| V[blockvolume<br/>one per volume]
        V --> L[(Local disk:<br/>write-ahead log and data file)]
    end
    M[blockmaster<br/>one per cluster] -.->|epochs and leases| V
    V -->|checkpoints: changed 4 MiB chunks| S[(SeaweedFS:<br/>master, volume servers, filer)]
    S -.->|missing chunks, on first read| V
    M -.->|reads each volume's current-image record; needs it to start| S
    C[sw-block CLI] --> M
```

**A write, step by step (checkpointed mode):**
1. The guest's write goes to `blockvolume`, which records it in its **write-ahead log (WAL)**: a log on the local
   disk that is written first, so that after a crash the write can be replayed.
2. `fsync` completes once the data is synced to the local disk. In the background, logged writes are applied to the
   data file. Guest `fsync` latency depends on that disk's sync latency when writes need syncing: put the volume's
   local data on low-latency local storage (NVMe or equivalent). See
   [where to put the durable root](docs/standalone-deployment.md#durable-root-storage).
3. A checkpoint uploads every 4 MiB chunk that changed since the previous one, then records the new image in
   SeaweedFS. Only a confirmed checkpoint counts if the host is lost.
4. Snapshots share the chunks they have in common. A restore makes a new volume from a snapshot. It serves at once
   and fetches each chunk on its first read; there is no background copy.
5. `blockmaster` gives the serving process an **epoch** (a number raised each time the volume gets a new owner) and
   a **lease** (a permission to serve that the process renews every 10 s or less). A process with an older epoch is
   refused, and a process that cannot renew its lease stops serving. This keeps an old owner from writing after the
   volume has moved.

**When checkpoints happen:**

| Trigger | Default |
|---|---|
| On demand: `sw-block ops chunk cut` | When you run it |
| `sw-block volume stop` | Takes one (`--no-cut` skips it). `systemctl stop`, a kill or the loss of the host take none |
| Scheduled snapshot (`--chunk-snapshot-schedule`) | One a day, the newest 7 kept (`daily:7`); off in `mini` |
| Periodic timer (`--chunk-capture-interval`) | Off; when set, at least 5 minutes |

A schedule is an attempt, not a guarantee. A persistent agent should checkpoint at its task boundaries.

### Replicated mode (preview)

Each replica is a `blockvolume` process with its own local copy, on its own host. One replica, the **primary**,
serves the guest and sends every write to the others. SeaweedFS is not used: in a cluster of replicated volumes
only, `blockmaster` can run without `--workspace-rpc` and then opens no filer connection.

```mermaid
flowchart LR
    subgraph A[Guest host]
        G[Guest] -->|NVMe/TCP or iSCSI| P[blockvolume<br/>primary]
        P --> LP[(Local disk)]
    end
    subgraph B[Second host]
        R2[blockvolume<br/>replica] --> L2[(Local disk)]
    end
    subgraph C[Third host]
        R3[blockvolume<br/>replica] --> L3[(Local disk)]
    end
    P -->|every write; fsync barriers| R2
    P -->|every write; fsync barriers| R3
    M[blockmaster<br/>one per cluster] -.->|epochs; promotes a replica after the fencing round| P
    M -.->|epochs; fencing round| R2
    M -.->|epochs; fencing round| R3
```

**A write, step by step (replicated mode):**
1. The guest's write goes to the primary, which records it in its WAL and sends it to each replica. The write
   returns once the primary's WAL has it and it has been sent to each replica (in `sync-quorum`, to a majority);
   in `best-effort` a failed replica does not fail the write. Replicas make it durable at `fsync`.
2. On `fsync`, the primary syncs its local disk and asks every replica to confirm in parallel. When `fsync`
   completes depends on the flush policy (`blockvolume --replication-ack`, below).
3. A degraded replica can catch up while the writes it missed are still in the primary's WAL; past that it needs a
   rebuild, which only the dual-lane recovery mode runs (see
   [replacing a replica](docs/releases/v1.1.4.md#known-issue-replacing-a-replica-replicated-volumes-preview)).
   A rebuild may not finish while the volume takes writes: stop the workload to let it complete. (See the
   [known limits](#replicated-volumes-preview).)
4. `blockmaster` gives the primary an epoch. At a failover it raises the epoch and fences the remaining replicas at
   the new one, so they refuse the old primary's writes. A lease does not stop a primary cut off from `blockmaster`.

| Flush policy | When `fsync` completes | When replicas are missing | Automatic failover |
|---|---|---|---|
| `best-effort` (default) | After every replica has answered, success or failure; it completes once the primary's local disk has the data, even if every replica fails | Writes go on; a replica that missed writes can still show `healthy` | No. Neither blockmaster nor `sw-block ops failover` moves it (`best_effort` acknowledges a write without any replica, so no round can show a survivor holds it); the volume waits for its primary |
| `sync-quorum` | Once the primary and enough replicas for a majority have it (2 of 3 copies with three replicas) | The target answers not ready and the guest's host retries; the write or flush fails with an I/O error only if no majority answers within the host's retry budget (v1.1.3: at once) | Yes, when automatic failover is enabled, enough replicas are successfully fenced, and a highest-ranked fenced replica is ready and covers any known acknowledged log position. See Failover, step by step, for guest recovery. (v1.1.3: [with three replicas, a second failover can lose an acknowledged write](docs/releases/v1.1.4.md#fixed-v113-known-issues)) |
| `sync-all` | Once the primary and every replica have it | Every write is refused while any replica is down | Yes |

**Failover, step by step:**
1. `blockmaster` needs `--cluster-spec`, the lifecycle loop on (`--lifecycle-product-loop-interval`, off by
   default) and `--launcher-replication-ack` equal to the volumes' `--replication-ack`.
2. The primary's heartbeat goes stale (after `--freshness-window`, 30 s by default), or it answers that it is not
   ready. On the loop's next tick, `blockmaster` fences the other replicas at the next epoch and promotes one only
   when enough of them answer. The docs derive about 30 to 35 s with default flags (not measured).
3. The new primary logs `adopted as PRIMARY`, and its `/status?volume=<id>` shows `"AuthorityRole":"primary"`.
4. Stop the guest's workload, then connect the guest to the new primary and let its filesystem recover as after a
   crash. Writes that completed on the old primary after the guest's last flush may be missing on the new one, so
   the guest must not simply continue: do not configure host multipath across a volume's replica targets, and do
   not reconnect the guest to the new primary as the same disk while it keeps running. A planned switchover is not
   affected. After v1.1.3 the CSI driver refuses `--stage2-multipath` and skips `--nvme-reconnect-owner` for
   replicated volumes; v1.1.3 accepts both, so leave them off for replicated volumes there.
5. If too few replicas answer, the volume waits (`fence_round_incomplete`) until enough of them answer:
   `sw-block ops failover` runs the same fencing round and is refused too. That command (power the old node off
   first, then pass `--confirm-old-node-off`; it needs `--failback-runtime-rpc` and an admin certificate) is how an
   operator moves a volume on a static `--topology`; it refuses a `best-effort` volume.
6. Promotion also waits when no eligible replica is ready. If the primary is lost after a catch-up invalidated a
   replica's epoch record but before the catch-up finished, that replica stays not ready (see the
   [known issue](docs/releases/v1.1.4.md#known-issue-a-replica-whose-catch-up-was-cut-short-can-stay-not-ready-replicated-volumes-preview)).

**What the replicated mode does not have:** snapshots, restore, moves, or a copy in SeaweedFS. A replica whose missed
writes are no longer in the primary's WAL can be rebuilt only in dual-lane recovery mode (see
[replacing a replica](docs/releases/v1.1.4.md#known-issue-replacing-a-replica-replicated-volumes-preview)),
and after an unplanned failover the guest must recover as after a crash. A rebuild may not finish while the volume
takes writes: stop the workload to let it complete.

## Performance

Metadata-heavy agent work runs at local-disk speed (time relative to a local disk, timing the operation itself:
npm ci 1.00, git clone 1.02, untar 100,000 files 1.04, cold find and stat 0.97; with the guest's final `syncfs`
included, the first three are 11-23% slower and untar of 5,000 small files is about 2.2x). Median `fsync` latency
and `fsync`-bound work are 1.3 to 1.5 times local. The first four ran on the `walstore` engine, the last two on
`walstore-chunk`. These are lab runs of pre-release builds, not SLOs: [workspace measurements](docs/workspace-measurements.md).

## Project status

Seaweed Block v1.1.x is a **Beta**. "Supported" means the configuration this Beta is built and tested for;
"Preview" has the limits below. Use tagged releases only: `master` is unreleased work.

| Capability | v1.1.x (Beta) |
|---|---|
| Checkpointed local volumes (`walstore-chunk`) | Supported |
| NVMe/TCP and iSCSI | Supported; in a standalone setup the guest runs on the volume's host |
| Checkpoints, named snapshots, restore into a new volume | Supported |
| Planned moves between hosts (operator-run) | Supported |
| Volumes up to 1 TiB | Supported; above 256 GiB only at format level 1 (new clusters start at it; upgraded clusters run `sw-block cluster finalize-format`) and only after every host runs v1.1 |
| Replicated volumes (`replication_factor` above 1) | Preview |
| Kubernetes CSI driver | Alpha ([status](docs/kubernetes-status.md)); in v1.1.x deleting a PVC may leave its volume behind (`delete pending`, the PV stays `Released`), and v1.1.x has no command that removes it ([cleanup](docs/quickstart-kubernetes.md#cleanup)) |
| Remote guests in a standalone setup, authenticated remote NVMe/TCP | Not in v1.1.x |
| Templates, instant fork | Not in v1.1.x |

### Durability (checkpointed mode)

- **Writes since the last confirmed checkpoint are lost if the host is lost.**
- **The default is one snapshot a day.** It is attempted, not guaranteed, and it is not a recovery-point objective.
  Set `--chunk-capture-interval` or checkpoint at task boundaries for a newer recovery point.
- **These guarantees assume SeaweedFS keeps acknowledged writes across a power loss of its own hosts.** The records
  that name each volume's current image need SeaweedFS's fsync rule (or a filer store that persists each write
  before it answers); the chunks need replication across hosts that do not lose power together, or the fsync rule. See
  [durability depends on SeaweedFS](docs/releases/v1.1.2.md#durability-depends-on-seaweedfs-keeping-acknowledged-writes).
- **No production SLO, RPO or RTO is claimed.**

### Limits (checkpointed mode)

- **Size:** at most 1 TiB per volume in v1.1.x. On the host, plan for the full volume size (the store grows as it
  is written) plus a 64 MiB WAL, plus room for temporary copies while a checkpoint runs.
- **Snapshots:** at most 10 named snapshots per volume. One snapshot can be restored into at most 4 new volumes (16
  across a volume's snapshots). A restored volume depends on its source snapshot for its whole life: that snapshot
  and its volume cannot be deleted while it exists, and a snapshot of a restored volume cannot itself be restored.
- **Restore** does not run inside `mini`; use the [standalone setup](docs/standalone-deployment.md).
- **Upload size:** a checkpoint uploads whole 4 MiB chunks, so small writes spread over the disk upload more data
  than was written.
- **SeaweedFS full or down:** guest I/O continues from the local disk, but checkpoints fail and the recovery point
  stops advancing until SeaweedFS is back. `blockmaster` cannot start while its filer is down; if it restarts then,
  volumes stop when their leases run out.
- **One filer, one blockmaster:** the filer is a single point of availability for checkpoints, snapshots and moves,
  unless [several filers share one store](docs/standalone-deployment.md#several-filers) and are reached by a host name
  that resolves to all of them.
  `blockmaster` is a single instance with no high availability; with the default lease, a volume keeps serving for
  about 20 s after its last renewal, then stops I/O and exits; its unit restarts it, and it serves again once
  `blockmaster` is back and its start barrier has passed (at least 50 s after a restart).
- **Testing gaps:** crash tests kill processes; a real power loss of a volume host's disk has not been tested. A
  corrupted record in the middle of the WAL is reported as a warning, not refused; the fix needs the next format.

### Replicated volumes (preview)

From the v1.1.4 [known issues](docs/releases/v1.1.4.md#known-issues) and the
[preview notes](docs/releases/replicated-volumes-preview.md):
- **After an unplanned failover, do not let the guest continue on the new primary.** A write completes once the
  primary's WAL has it and it has been sent to the replicas (sent, not stored), so writes that completed after the
  guest's last flush may be missing on the new primary (with `best-effort`, flushed writes too). Stop the workload
  and recover as after a crash. Do not configure host multipath across a volume's replica targets. Planned
  switchovers are not affected.
- A replica catches up while the writes it missed are still in the primary's log. If it needs a rebuild, the
  default recovery mode keeps it degraded (`legacy_rebuild_refused`). To rebuild it, set `--recovery-mode dual-lane`
  on the primary and its replicas and follow the
  [v1.1.4 replacement procedure](docs/releases/v1.1.4.md#known-issue-replacing-a-replica-replicated-volumes-preview).
  A rebuild may not finish while the volume takes writes: stop the workload to let it complete. Treat replicas
  rebuilt in v1.1.3 as suspect. v1.1.3 refused catch-up at the start, so a replica that fell behind and needed
  recovery had to be rebuilt. The default recovery mode used a copy that could leave a wrong image.
- Under `best-effort`, a dropped connection can leave a replica that missed writes showing healthy. (v1.1.4 fixes a
  separate race in which an earlier health check could mark a replica healthy after it had been degraded or moved
  into recovery or divergence.) "`sync-all` refuses writes while any replica is down."
- "A primary cut off from the block master is not stopped by a lease and may serve stale reads".
- **Do not use replicated volumes for data you cannot lose.**

### Security

- `blockmaster`'s control API uses mutual TLS with roles (viewer, operator, admin, node) and an audit log when it
  starts with `--tls-cert`, `--tls-key`, `--tls-client-ca`, `--role-file` and `--audit-log`. Without them it accepts
  only loopback connections.
- Not authenticated: each volume's status and snapshot HTTP endpoints and its NVMe/TCP target (both on loopback by
  default), the replication channel, and the chunk traffic to SeaweedFS's volume servers (plain HTTP). The filer
  connection uses mutual TLS only when SeaweedFS's gRPC has TLS and sw-block gets `--chunk-tls-cert`,
  `--chunk-tls-key` and `--chunk-ca` ([SeaweedFS gRPC TLS](docs/operations-manual.md#seaweedfs-grpc-tls)); otherwise
  it is plaintext. With SeaweedFS's default security settings, anyone who can reach the filer or the volume servers
  can read or change any volume's chunks, which are stored unencrypted.
- iSCSI off loopback requires CHAP; discovery is not authenticated, and no traffic is encrypted.
- Run every endpoint on a trusted network, out of reach of the workloads in your sandboxes. Details:
  [network trust](docs/releases/v1.1.2.md#network-trust), unchanged in v1.1.4 apart from the [gRPC TLS option](docs/releases/v1.1.4.md#seaweedfs-with-grpc-tls) above.

## Documentation

| To | Read |
|---|---|
| Run the services, restore a snapshot | [Standalone deployment](docs/standalone-deployment.md) |
| Install, upgrade, monitor, read typed errors | [Operations manual](docs/operations-manual.md) |
| Size a host, choose a recovery point, handle host loss | [Operator guide](docs/operator-guide.md) |
| Move, revoke or delete a volume | [Volume lifecycle](docs/volume-lifecycle.md) |
| Try replicated volumes | [Replicated volumes preview](docs/releases/replicated-volumes-preview.md) |
| Run on Kubernetes (alpha) | [Kubernetes quick start](docs/quickstart-kubernetes.md), [Kubernetes status](docs/kubernetes-status.md) |
| Check the numbers | [Workspace measurements](docs/workspace-measurements.md) |
| Read the design and formal specifications | [Agent workspace design](docs/design/agent-workspace-design.md), [core design](docs/design/block-design.md), [TLA+ specifications](docs/spec/README.md) |
| See what each release supports | [Capabilities](docs/releases/capabilities.md), [release notes](docs/releases/README.md) (newest: [v1.1.4](docs/releases/v1.1.4.md)) |

## Community and license

Questions and bug reports: [GitHub Issues](https://github.com/seaweedfs/seaweedfs/issues?q=label%3Aseaweed-block) (label `seaweed-block`). To build and test:
`go build ./... && go vet ./... && go test -short ./...` (the unit checks; CI also runs the process-level suite).
Seaweed Block builds on [SeaweedFS](https://github.com/seaweedfs/seaweedfs). License: Apache-2.0.
