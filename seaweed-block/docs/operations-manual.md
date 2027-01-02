# Operations manual (v1.1.x, standalone walstore-chunk volumes)

This manual takes one host from nothing to a serving volume. It then covers snapshots, restore, stop, delete,
upgrade and monitoring, all with systemd. Every step gives the command to run. Links are for background only; you
should not need them to finish a step. They are relative to the repository's `docs/` directory.

The examples use one host, with everything on loopback. Where an address must change for several hosts, the step
says so. For the Kubernetes alpha line, see the [Kubernetes quick start](quickstart-kubernetes.md).

**Conventions:**

- **Absolute paths under sudo.** Every command run with `sudo` names its binary by absolute path
  (`sudo /usr/local/bin/sw-block ...`). On RHEL and its rebuilds, sudo's `secure_path` does not include
  `/usr/local/bin`, so `sudo sw-block` answers `command not found`. Commands without sudo use the short name.
- **Device names.** `/dev/<device>` stands for a device name you read from `lsblk` on your host. Never copy a device
  name from an example.
- **Addresses.** `<A-IP>` and `<B-IP>` mean the private, mutually reachable addresses of your two hosts, read from
  `ip -br addr` and checked against your network configuration. Replace these markers before running a command or
  writing a file; they are not shell variables. `127.0.0.1` always means the host running that command. The
  two-host procedure and each address's purpose are in [appendix B](#appendix-b-two-hosts-and-a-planned-move).

Contents:

0. [Prerequisites](#0-prerequisites)
1. [Install the binaries and units](#1-install-the-binaries-and-units)
2. [Cluster spec and blockmaster](#2-cluster-spec-and-blockmaster)
3. [Create and attach a volume](#3-create-and-attach-a-volume)
4. [Stop a volume](#4-stop-a-volume)
5. [Snapshots, restore and verification](#5-snapshots-restore-and-verification)
6. [Delete a volume](#6-delete-a-volume)
7. [Upgrade and finalize the v1.1 format](#7-upgrade-and-finalize-the-v11-format)
8. [Isolation: one I/O share per process](#8-isolation-one-io-share-per-process)
9. [Monitoring](#9-monitoring)
10. [Typed errors and what to do](#10-typed-errors-and-what-to-do)
11. [Waits an operator meets](#11-waits-an-operator-meets)
12. [Known limitations](#12-known-limitations)
13. [Remove everything](#13-remove-everything)

Appendix A. [Build from source](#appendix-a-build-from-source)

Appendix B. [Two hosts and a planned move](#appendix-b-two-hosts-and-a-planned-move)

## 0. Prerequisites

This manual has been run end to end on Ubuntu 24.04 and on AlmaLinux 9 with SELinux enforcing. You need Linux with
systemd and root access.

1. **Packages.** You need the guest initiator, synced clocks, git and curl:

   ```sh
   # Ubuntu / Debian
   sudo apt-get update && sudo apt-get install -y nvme-cli chrony git curl xfsprogs jq
   sudo apt-get install -y open-iscsi                       # iSCSI guests only
   # Ubuntu cloud kernels (azure, aws, gcp) ship nvme_tcp in a separate package:
   sudo apt-get install -y linux-modules-extra-$(uname -r)  # if modprobe says "Module nvme_tcp not found"
   # RHEL 9 / AlmaLinux 9 / Rocky 9
   sudo dnf install -y nvme-cli chrony git curl tar
   sudo dnf install -y iscsi-initiator-utils                # iSCSI guests only
   # both (harmless on an iSCSI-only host)
   sudo modprobe nvme_tcp
   echo nvme_tcp | sudo tee /etc/modules-load.d/nvme_tcp.conf   # load it at every boot
   ```

   Lease safety needs bounded clock skew between hosts, and blockmaster's clock must be slewed, never stepped,
   while volumes are served ([clock safety](operator-guide.md#clock-safety-requirement)). Configure chrony to step
   only during its first updates at boot: `makestep 1 3`. Ubuntu ships that. EL9 ships `makestep 1.0 -1` (it may
   step at any time), so change it on RHEL hosts before blockmaster starts:

   ```sh
   grep '^makestep' /etc/chrony.conf /etc/chrony/chrony.conf 2>/dev/null   # want: makestep 1 3
   sudo sed -i 's/^makestep .*/makestep 1 3/' /etc/chrony.conf                # EL9
   sudo systemctl restart chronyd
   ```

   On a cluster that already serves volumes, make this change only while no volume is served: do not restart
   chronyd while leases are live.

2. **A SeaweedFS 4.53 cluster with exactly one filer.** A volume keeps its chunks in SeaweedFS, through the filer's
   gRPC port (18888 by default). You need one master and one filer; a second filer is refused. **Named volumes
   need SeaweedFS 4.57 or later on every node** ([what you accept](../README.md#what-you-accept)):
   for them take that release in the lines below; 4.53 is what volumes started with a `blockmaster` were tested
   with. **When you upgrade a running SeaweedFS cluster, upgrade every master to 4.57 or later before any filer.** A
   filer from 4.58 on takes file ids from the master in batches. When an older master takes over the lead, it can
   hand the same ids out a second time, and a chunk whose upload was acknowledged can then be lost: nothing reports
   it, and it reads normally until SeaweedFS vacuums its volume. No SeaweedFS release up to 4.59 prevents this in
   the filer, so the order is the protection. For a single-host trial, install `weed` and run it as a systemd unit.
   **For named volumes put 4.58 in place of 4.53 in the first two lines. When another server has to reach this store, give
   this host's address in the storage network to `-ip` in place of 127.0.0.1:**

   ```sh
   curl -fsSLO https://github.com/seaweedfs/seaweedfs/releases/download/4.53/linux_amd64.tar.gz
   curl -fsSLO https://github.com/seaweedfs/seaweedfs/releases/download/4.53/linux_amd64.tar.gz.md5
   md5sum linux_amd64.tar.gz; cat linux_amd64.tar.gz.md5          # the two sums must match
   tar -xzf linux_amd64.tar.gz                       # extracts ./weed
   sudo install -m 0755 weed /usr/local/bin/weed
   sudo mkdir -p /data/weed                          # SeaweedFS data: put it on a disk with room for the chunks
   sudo tee /etc/systemd/system/seaweedfs.service >/dev/null <<'EOF'
   [Unit]
   Description=SeaweedFS (single host)
   After=network-online.target
   [Service]
   ExecStart=/usr/local/bin/weed server -dir=/data/weed -ip=127.0.0.1 -filer -volume.max=200 -master.volumeSizeLimitMB=1024
   Restart=on-failure
   [Install]
   WantedBy=multi-user.target
   EOF
   sudo systemctl daemon-reload
   sudo systemctl enable --now seaweedfs
   sleep 10; ss -ltn | grep -c -E ':(9333|8888|18888) '   # 3: master, filer HTTP, filer gRPC (6 with appendix B's -ip=<A-IP>)
   ```

   `linux_amd64.tar.gz` is the plain build; the `_full` and `_large_disk` variants also work. On an arm64 host take
   `linux_arm64.tar.gz` and its `.md5` in all four lines. The filer's gRPC address is then `127.0.0.1:18888`.

3. **A disk for the volume's local data.** Each volume keeps its WAL and local copy under
   `/var/lib/sw-block-volume/<volume>`, its durable root. That is on the root disk by default. Put it on
   low-latency local storage (NVMe or equivalent): keep the path, and mount that disk there or above it. The shipped
   unit uses `ProtectSystem=strict` and grants persistent volume storage under its own `StateDirectory`; changing
   `--durable-root` alone does not grant write access to another disk. Mount the disk before you create the volume:
   a disk mounted over an existing root hides the local data already there. Guest flush latency depends on
   the durable root's sync latency when writes need syncing. Snapshots and cuts that sync the store can also take
   longer on slower storage. See
   [where to put the durable root](standalone-deployment.md#durable-root-storage). To size the
   host, see [size a host](operator-guide.md#size-a-host). If that directory is on its own mount, order each volume
   unit after it: `sudo systemctl edit sw-blockvolume@<volume>` and add `[Unit]` `RequiresMountsFor=<durable-root>`.
   This orders the unit after the mount; it is not a check that the data filesystem is mounted. A workspace-chunk
   volume restarted with a fresh root while live HEAD still names its assigned holder at the same epoch exits 78
   `missing_local_root`.

4. **This manual is for one host.** Everything listens on loopback, and nothing needs a firewall port. Three limits
   apply to any layout:
   - **Guests attach on the volume's own host.** A standalone volume's NVMe/TCP and iSCSI targets bind loopback only;
     a non-loopback `--nvme-listen` is refused. Do not change the guest listeners to a host address.
   - **One host at a time over NVMe/TCP.** While a host is connected to a volume, another host (another NQN or host
     identifier) is refused as busy and can try again. When the same host connects again, the volume ends its old
     connections, waits until the commands they had accepted have ended, and then lets it in. If they do not end within
     5 seconds, the new connection is refused as busy. That limit decides who gets in; it does not promise an answer
     within 5 seconds. NVMe multipath to one volume is not supported: a second path of the same host ends the first.
     This holds for NVMe/TCP only, not for iSCSI or NVMe/RDMA.
     A host that vanished without closing its connection keeps its place until TCP gives it up: on Linux 30 seconds,
     and up to 35 with nothing on the way to it.
     **This rule does not keep out a host that was only cut off.** It can still have its file system mounted. If
     another host was connected in between and has left, the first one gets in when it connects again, and sends its
     unanswered writes over the newer data: its new login looks like any other. Before another host uses the volume,
     unmount the file system on the first one and then run `nvme disconnect` there. If the unmount does not end,
     because its writes wait for the volume, power that host off: its unanswered writes are then lost. Or use
     `--attach-rights`: once the volume is given to another host, the old login of the first one is refused for good.
     A named volume started with `--attach-rights` lets in only the host that was named last. It starts with nobody.
     Give it to a host, and take it from the host before in the same step, with:

     ```
     sw-block ops chunk attach-show --volume n1 --status-addr 127.0.0.1:9203
     sw-block ops chunk attach --volume n1 --status-addr 127.0.0.1:9203 --at <id>,<epoch> --expect <right> --host vm-a
     ```

     `--expect` is the `right` that `attach-show` prints, or `none`. The answer has the `hostNQN` and `hostID` that
     this host logs in with (`nvme connect --hostnqn --hostid`). Keep them: nothing shows them again, and whoever has
     them gets in. They are no password on a network, so everything stays on loopback, unless
     [the login](#a-login-for-hosts-on-a-storage-network) is on. After each start of the
     volume's process the right is over: attach again (but see [the planned restart](#a-planned-restart-while-the-vm-stays)). If the answer was lost, `attach-show` prints the new right:
     attach again with it. `attach_busy` means that a command of the host before has not ended, that another
     attach is at work, or that a detach is at work or its outcome is not known yet. This attach gave the volume to
     nobody, and it can be sent again. The answer does not say who can log in now: `attach-show` does. `attach_record_uncertain` means that the local record cannot
     be trusted: detach the volume and claim it again. `volume_faulted`, and `faulted` as the door in `attach-show`,
     mean that the volume's local store has stopped after a disk error. This process lets no host in any more. Look at
     the disk first. The VM must boot again: writes that it was answered for may be gone.
     The host that lost the volume is refused when it logs in again. Its disk may not end by itself: measured on Linux
     6.8.0-155 (Ubuntu 24.04), it tried again every 10 seconds and its write waited: run `nvme disconnect` on that host.
     On 7.0.0-56 the first refusal ended the disk and its write failed.
     **Sleep with memory.** A VM that sleeps with a memory image can go on over the same volume, as long as the
     volume's process stays, or is restarted [as planned](#a-planned-restart-while-the-vm-stays). When the VM stands still, every write of it has its answer and its memory is copied, send
     `POST /chunk/save` with `{"volumeID":"n1","at":"<id>,<epoch>","right":"<right>"}` to the status address. From the
     answer on nobody writes to the volume, and the old login is refused for good. To wake, send `POST /chunk/attach` with the same
     `volumeID` and `at`, that right as `expect`, the label as `host`, and `"wake":true`; log in with the new `hostNQN` and `hostID`,
     and only then let the memory run. Use an image only if its save was answered, and only once. In every other case
     throw it away and boot over an attach without `wake`: no answer, `right_not_alive` (nothing is saved, the old
     login stays refused), `not_saved`, `right_mismatch`. `attach_busy` from a save means that nothing has changed: the VM may go on, or send
     it again. An error of the disk during a save is `volume_faulted`.
     A save has no time limit for a disk that does not answer: it gives no answer, an attach is refused as busy, and
     a detach and a clean stop wait. Throw the image away. End the volume's process by force, keep it from starting
     again, and check that it is gone. Then treat it as a failed disk: follow
     [the steps for it](#after-a-local-write-or-sync-error). A start in the same host boot is not promised: the guard of
     the volume on this host can refuse it, and the disk may need repair first. If the process does not end, it hangs
     in the kernel: do not try to open this copy. A restore on another host is the last resort: only after this
     host is fenced, and only if you accept that writes after the last checkpoint are given up
     ([the restore](#a-named-volume-whose-holder-is-gone-the-restore)).
   - **blockmaster on another host needs mutual TLS.** blockmaster refuses a non-loopback `SWB_MASTER_LISTEN`
     without it. Set up the certificates and roles first, as
     [appendix B](#appendix-b-two-hosts-and-a-planned-move) shows; changing the address alone does not work. The holders then also reach SeaweedFS (its master, filer and volume servers) over the network.

5. **A program that runs a VM on the volume has to keep what a flush promises.** It stands between the guest and the
   volume. What the guest was told is durable has to be durable on the volume. The usual way: it offers the guest a
   flush and passes it on to the volume's device. A program that answers a write only after the device has synced it
   keeps the promise too. If it does neither, an `fsync` in the guest can return before its data is durable on the
   volume, and a crash can lose it. The volume cannot see this. For discard: if it is not passed on, the [space of files deleted in the
   guest](operator-guide.md#space-of-files-deleted-in-the-guest) does not come back. Look in the documentation of that
   program for how it treats both.

   **With Firecracker** both are off unless you set them, in the `PUT /drives` of the volume, before the VM boots:
   - `"cache_type": "Writeback"`. The default is `Unsafe`
     ([its page](https://github.com/firecracker-microvm/firecracker/blob/main/docs/api_requests/block-caching.md)): the guest is offered no flush, its `fsync` never leaves the VM, and no error
     is seen. In [our measurements](workspace-measurements.md) every guest `fsync` reached the volume's sync, and none
     did in a control with the unsafe cache.
   - `"discard": true`, if the guest is to give space back. It needs Firecracker 1.17.0 or later, the `Sync` IO engine
     ([its page](https://github.com/firecracker-microvm/firecracker/blob/main/docs/api_requests/block-discard.md)), and `--space-back` on the volume.

### A planned restart while the VM stays

To put in a new version, a volume's process can be stopped and started in the same host boot while its VM waits or
sleeps. This needs `--restart-note` beside `--attach-rights`, before the stop and at the start. A volume with rights
that `sw-block host` starts has it.

At a clean stop the process leaves a note beside the volume's lock, in `/run/sw-block/locks`. Every start takes it away, also
one without the flag. If the note fits, the
same host goes on with its old login, or the same save can be woken. A host that is connected with a long enough
`--ctrl-loss-tmo` connects again by itself; its reads and writes wait until then.

Connect with `--ctrl-loss-tmo=180 --reconnect-delay=2`. A planned restart then pauses the VM's disk for about 2 s if the
new process serves within that time, else longer, in steps of 2 s. Without `--reconnect-delay` the kernel waits 10 s
between two tries.

**With `sw-block host`,** as root:

1. Copy the old programs away first, you need them if the new ones do not start. Then put the new ones in place,
   `sw-block` first; what runs goes on with the old ones:
   `install -m 0755 sw-block blockvolume /usr/local/bin/`. `blockvolume` belongs at the path that `host.json` names.
2. `systemctl restart sw-block-host`. The volumes go on without it. Go on when `list` shows them as before.
3. For one volume: a checkpoint first (`agentsync`, or `sw-block ops chunk cut`), so that the last one in the stop is short.
   Then `POST /stop` with its present number. After `at_work` call again with the number that `list` shows, until the answer is `stopped`. **Any other answer is no leave to start:** after `refused` or `not_known` read `list` first. Then
   `POST /start` with the number of that answer as `seen`, and `"again":true`; done is `serving`. Do not detach: that ends the right.
4. `list` shows the same `right` as before, and as `door` `open`, or `saved` for a VM that sleeps: the right went on, and the
   host connects again by itself. With `ended` the VM has to boot: attach again. The reason is in
   `journalctl -u UNIT | grep restart:`, where `UNIT` is `unit` in `list` now: each start has a new one, and the
   old one's log says nothing of this start.
5. Then the next volume.

- **`/run/sw-block/locks` must be on a memory file system and must outlive the process.** On a disk no note is written. A
  container that is replaced loses its own `/run`: mount the host's.
- **Each start says which it is,** in its log: `restart: note taken`, or `restart: no note, the right has ended` and why.
  In the second case the VM has to boot: attach again. No flushed write is lost.
- After a kill, a disk error, a loss of power, a reboot, a restore, a detach, or a change of the disk in between, the right has ended.
- **Restart one volume first,** one whose VM may be booted. If the new version ends before it has taken the note (wrong
  arguments, for example), start the old one: the VM goes on. If it ends after that, the old one serves, but the VM has to boot.
- The restart note is deleted at the next start of the volume here, and by a reboot; removing a copy does not delete it.
  It can hold the secret of a login that has ended. Every attach and every wake draws a new secret, so the old one opens
  nothing. The directory has mode 0700; keep swap off or encrypted.
- **A volume that went back to 1.2 and comes to 1.3 again** is not supported with `--restart-note`: 1.2 does not know the
  note and leaves it there. If it was done all the same, reboot the server before 1.3 starts the volume.
- `restart_note_stuck` as the reason of an exit: the note could not be taken away. Nothing was opened. Look at the
  directory's mode and owner.

### A login for hosts on a storage network

With `--attach-rights --nvme-login`, `--nvme-listen` may be an IP address of the storage network. A host then gets in
only when it shows that it holds the secret of the last attach. NVMe's own login does this (DH-HMAC-CHAP with SHA-256);
the Linux kernel of the host has it, and nothing of sw-block runs there. The secret itself never crosses the network in a
login. `--allow-external-nvme-bind` is refused beside `--attach-rights`.

**This is a condition, not advice: use it only on a storage network that is closed to everybody else.** The data is not
encrypted. Somebody on the network path can read it and, with more effort, change it. The host does not check the
server.

**What the host needs:** a kernel with `CONFIG_NVME_HOST_AUTH` (`CONFIG_NVME_AUTH` in 6.1). A kernel that has it shows a
line here:

```
modprobe nvme_core && grep -w nvme_auth_negotiate /proc/kallsyms
```

`dhchap_secret` among the options in `/dev/nvme-fabrics` is no proof: kernel 6.1 lists it without the login too. A host
without the login cannot connect; it is never let in without it.

The answer of an attach or a wake then has `dhchapSecret` beside `hostNQN` and `hostID`:

```
nvme connect -t tcp -a <address> -s <port> -n <nqn> --hostnqn <hostNQN> --hostid <hostID> --dhchap-secret <dhchapSecret> \
  --ctrl-loss-tmo=180 --reconnect-delay=2
```

- A command line is seen by every user of the host. Where that matters, write the options into `/dev/nvme-fabrics`
  from a program instead.
- The kernel shows the secret in `/sys/class/nvme/nvme<N>/dhchap_secret`, readable for every local user: set that file
  to mode 0400 after the connect, and give no container the host's `/sys`.
- Through `sw-block host`: give `--nvme-login` with `--attach-rights` and `--chunk-control-endpoint` in `args`, and take
  `dhchapSecret` from the answer of its attach or wake.
- The secret is only in that one answer and in the memory of the volume's process. Each attach makes a new one. After a
  start of the process nobody has the right; attach again. [A planned restart](#a-planned-restart-while-the-vm-stays) is
  the exception: the secret is then in the note, for the time between the two processes.
- A host whose right has ended is refused. Kernels before 6.12 try again all the same until `--ctrl-loss-tmo`: run
  `nvme disconnect` there.

A connection has 5 seconds from its start to its login, and at most 32 connections of a volume may be not logged in at
one time; more are closed at once. They never end the session of the real host. Somebody on the network who opens many
can delay a new login of the real host: only the closed network helps against that. The log of the volume says for each
connection that did not get in why, with the number of the right and never with a secret.

### Durability depends on SeaweedFS keeping acknowledged writes

Checkpoints, snapshots, restores, planned and forced moves, and every read of data that a restored or moved volume has
not yet fetched to its new host are only as durable as SeaweedFS keeps acknowledged writes across a power loss of its
own hosts. sw-block does not decide whether a write is synced. The filer's storage rule for the chunk path does: when
the filer's answer to a chunk's assignment says to sync, the client forwards that on the upload (`fsync=true`); it
does not require such an answer. The rule covers both the chunk uploads and the volume's metadata records (HEAD,
roots, segments, lists), which are stored under the same path. A crash of a SeaweedFS process loses nothing that was
acknowledged; a power loss or kernel crash of a volume server or filer host can lose recent chunks or roll a volume's
HEAD back.

Configure SeaweedFS for it, using your `--chunk-path` (default `/swblock/chunks`). The `fs.configure` lines below go
into the prompt that the command `weed shell` opens on the SeaweedFS host:
- Copies on hosts that do not lose power together:
  `fs.configure -locationPrefix=/swblock/chunks -replication=010 -apply` (one more copy on another rack). Choose a
  replication your cluster can place: when it cannot, chunk uploads wait for a volume and every cut fails with
  `cut_stalled`. The rule applies to chunks uploaded after it is set: chunks already written keep the copies they were
  written with, so set it before the first volume is created. When `blockvolume` or `blockmaster` is run directly with
  a non-empty `--chunk-replication`, that value takes precedence over the rule.
- **Required for named volumes (Block 1.2);** for other volumes, one of these two ways. A sync on every write under
  the chunk path: `fs.configure -locationPrefix=/swblock/chunks -fsync -apply`. Volume
  servers then sync each chunk upload, and on SeaweedFS 4.49 and later the filer syncs each metadata record before it
  answers when its store is one of the leveldb stores (the default store is one). This lowers write throughput. With
  another filer store, check that it persists each write before it answers. For a named volume the rule protects
  the bytes of every committed checkpoint and every answered switch of the volume's record, the fence at a move
  included: without it a power cut of the filer's host can roll an acknowledged switch back (measured, below: 10 of
  10 on SeaweedFS 4.56), so a claim or a detach that was answered can be undone behind the holder. The record keeps
  an old holder from publishing, not from serving: fence the old host before a restore.
  For a named volume the sync must be IN EFFECT at the exact chunk path and throughout everything under it, from
  before the first volume is created and without a break. No narrower rule may turn it off: a rule for `names/`
  under the chunk path that explicitly sets `-fsync=false` leaves the uploads synced and the record's switches
  losable (a narrower rule that does not name the sync inherits it from the chunk path's). The rule is
  not retroactive: objects written before it, the manifests of volumes started from an image included, stay as
  they were written.
- Required: a collection of its own for the chunks. Use
  `fs.configure -locationPrefix=/swblock/chunks -collection=swblock -apply`. `sw-block volume start` has no flag for
  it. `blockvolume` and `blockmaster`, when run directly, accept `--chunk-collection`, which takes precedence over the
  rule. On SeaweedFS 4.52 to 4.56, a master restart or failover can hand out a file id a second time. When another
  client's upload with that id fails, its cleanup deletes the stored data without checking it and can remove a
  sw-block chunk. A collection that only sw-block writes to keeps other clients off its volumes. Set it before the
  first volume is created: chunks already written stay in the collection they were written to. `sw-block mini` sets no
  collection, so its chunks go to the filer's default collection. It needs no change: the SeaweedFS it starts listens
  on 127.0.0.1 only, and no other client writes to it unless you point one there.
- Required: write every `-locationPrefix` for sw-block without a trailing slash, as `/swblock/chunks`. sw-block asks
  for chunk space under the path `/swblock/chunks` itself, so a rule written as `/swblock/chunks/` covers the volume's
  records but not its chunk uploads. That holds for the collection, replication and fsync rules alike.
- Never set a store expiry, TTL or lifecycle rule on the volume records' path (`names/` under the chunk path) or any
  ancestor of it, and never restore the store to a point in time before a volume's delete: a deleted volume's record
  is kept for ever and is what keeps its name and id from being used again.

Evidence level: measured for the filer, on SeaweedFS 4.56 with the default filer store. A power loss of the filer host
right after a HEAD update rolled the volume's HEAD back in 10 of 10 cuts without the fsync rule, and lost the
snapshots confirmed in that span. With the rule, HEAD held in 10 of 10. The chunk-upload part is from the code.

### SeaweedFS gRPC TLS

When SeaweedFS's gRPC has TLS on (`[grpc]` in its `security.toml`), each SeaweedFS server with a
`[grpc.<component>]` certificate requires a client certificate signed by `grpc.ca`. Give sw-block one, with its key
and that CA, all three or none. These are SeaweedFS's CA and a certificate it signed, not the files of sw-block's own
mutual TLS toward blockmaster (`--master-tls-*`, `SW_BLOCK_TLS_*`):
- `blockmaster` and `blockvolume`: `--chunk-tls-cert`, `--chunk-tls-key` and `--chunk-ca`, loaded at start. With the
  units they go in `SWB_MASTER_EXTRA_ARGS`, and in a volume's `SWB_VOLUME_EXTRA_ARGS`.
- `sw-block volume start`: the same three flags, as absolute paths without spaces, quotes or backslashes, which it
  writes to the volume's `SWB_VOLUME_EXTRA_ARGS`. `volume restore` and its `--abort` use the source's.
- The commands that read the store directly (`sw-block ops chunk ...`): the same three flags, by default
  `SW_BLOCK_CHUNK_TLS_CERT`, `SW_BLOCK_CHUNK_TLS_KEY` and `SW_BLOCK_CHUNK_TLS_CA`. `sw-block shell` with `-filer`
  (its checks and `log.collect`) reads only the variables. `sudo` drops them unless told to keep them.

Put the files where the service user can read them, outside `/home` and `/root` (the units set `ProtectHome`). A
server that admits clients by name (`allowed_commonNames`, `allowed_wildcard_domain`) must admit the certificate's
CN. Like SeaweedFS's own gRPC clients by default, sw-block verifies the servers' certificate chain against the CA but
not the names in it, since it dials the masters at the addresses the filer reports: any server certificate the CA
signed is accepted. It has no counterpart of `verify_server_host` or `allowed_server_commonNames`. The CA file is read
at start (a changed CA takes a restart); the certificate and key are read at each new connection. The volume servers
stay on plain HTTP; sw-block does not support HTTPS volume servers (`[https.volume]`).

`sw-block host` has no such files in its set-up, and it refuses them as arguments of a call. With a filer whose gRPC
has TLS on it answers a volume's first start with `store_unavailable`. Start the named volumes of such a store by hand,
on a server without `sw-block host`.

### SeaweedFS signing keys

sw-block signs its chunk uploads when SeaweedFS has a write signing key (`jwt.signing.key`, the `key` of
`[jwt.signing]` in `security.toml`): each upload carries the token the filer returns with its assignment. Its direct
chunk deletes are not signed. sw-block deletes a chunk directly in one case only, an upload whose content turns out to
be stored already; with a write key the volume server refuses that delete, and the duplicate copy stays on it,
unreferenced, using space. Chunks that cleaning frees are deleted through the filer and are not affected.

sw-block does not support a read signing key: leave `jwt.signing.read.key` (the `key` of `[jwt.signing.read]`)
unset. With a read key set, volume servers refuse sw-block's chunk reads, so snapshots, restores, moves and `verify`
fail; sw-block does not detect this at startup.

### Erasure coding

sw-block has not been tested with SeaweedFS erasure coding. Keep erasure coding off for the collection that holds
sw-block's chunks (the collection the chunks are written to: the one your collection rule sets, `swblock` in the
example above, or the `--chunk-collection` value of a directly run `blockvolume` or `blockmaster` that sets one). A
SeaweedFS admin server with a maintenance worker erasure-codes full volumes that have had no writes for an hour by
default, on clusters with at least four volume servers. Turn it off in the admin server (job type `erasure_coding`),
or through its API on the admin port (12535 by default) with this script. Save it as `ec-off.sh` and run
`sh ec-off.sh` (it needs `curl` and `jq`): it prints `erasure coding is off`, or stops at the first failed step with a
non-zero exit status.

    set -eu
    A=http://ADMIN-HOST:12535/api/plugin/job-types/erasure_coding/config
    curl -fsS "$A" -o ec.json
    jq -e '.admin_runtime | type == "object"' ec.json >/dev/null
    jq '.admin_runtime.enabled = false' ec.json > ec-off.json
    curl -fsS -X PUT -H 'Content-Type: application/json' --data-binary @ec-off.json "$A" -o /dev/null
    curl -fsS "$A" -o ec-after.json
    jq -e '.admin_runtime.enabled == false' ec-after.json >/dev/null
    echo "erasure coding is off"

or set the job type's `collection_filter` to the collections that may be erasure coded. Turning erasure coding off
stops new erasure-coding jobs. It does not stop a job that is already running, and it does not turn erasure-coded
volumes back into normal volumes, so turn it off before sw-block writes its first chunk. `sw-block mini` runs one
volume server, where SeaweedFS does not erasure code.

Check the master as well. When `master.toml` sets `scripts` under `[master.maintenance]`, the master runs them while
no admin server is connected. The list that `weed scaffold -config=master` writes includes
`ec.encode -fullPercent=95 -quietFor=1h`, which erasure-codes the collection with no name. Remove that line, or give
it a `-collection` that does not match sw-block's chunk collection, then restart the master: it reads the scripts only
at startup. An admin server copies the master's scripts into the saved settings of its `admin_script` job type once,
when it first creates them, and runs them from there. So also remove the same line from the `admin_script` job type's
script in the admin server, or turn that job type off.

## 1. Install the binaries and units

**Plan blockmaster's state storage before starting it.** Keep the holders' local data off blockmaster's state
filesystem. With the shipped unit, the state directory is `/var/lib/sw-block-master`, including the authority
store and any lifecycle store. A different directory on the same filesystem is not enough.

blockmaster checks part of this at start with `--state-fs-check`. It compares the device ids of the authority
store, the lifecycle store and `/`. With `warn` (the default) a store on the root filesystem logs one `WARNING
reason=state_fs_shared` line naming the store, any store it could not check (`not_checked=`) and the cure, and
the start continues; with `refuse` blockmaster exits 78 with that reason before it opens any store, and each
restart refuses again until the store moves; `off` skips the check. It cannot see holders' data sharing a
filesystem other than `/` with the state directory: keep that apart yourself.

In v1.1.2, with the state directory on its own filesystem, blockmaster's start no longer syncs any directory on
the shared filesystem. Run `sync` after creating and mounting the state filesystem. This commits the installer's
mount-point entry on its parent filesystem. A failed device lookup logs a fallback to the full ancestor walk. See
[directory recovery](design/lifecycle-directory-sync.md).

Under one buffered-write load, three starts per case measured shared-filesystem warm/cold medians of
31.3/122.9 seconds, versus 1.6/2.5 seconds on a dedicated state filesystem; the dedicated warm maximum was
13.2 seconds. The warm startup directory-fsync count fell from 30 to 15, with shared root-filesystem directory
fsyncs falling from 30 to 0. These are measurements under that load, not a start-time promise.

**Do not mount an empty filesystem over existing blockmaster state.** It hides the existing stores
beneath the mount, and starting blockmaster there can create a separate state history. For a new install,
install the units (step 2 below), then create and mount the state filesystem and configure its persistent mount
and the unit's mount dependency as migration step 5 shows, all before the first start in
[section 2](#2-cluster-spec-and-blockmaster).
Migrating existing state stops service: volumes fence once blockmaster's downtime outlasts their leases.
To migrate an existing installation:

1. Stop and disable blockmaster with `sudo systemctl disable --now sw-blockmaster`, so a reboot does not start it,
   and keep it stopped throughout the migration. With v1.1.0 volume units on this host, stop those volumes first
   ([section 4](#4-stop-a-volume)) and disable each with `sudo systemctl disable sw-blockvolume@<volume>`: their
   restart or their start at boot starts blockmaster again, and a v1.1.0 `volume stop` leaves the unit enabled.
2. Mount the new filesystem at a temporary location. Copy the entire existing state directory onto it,
   preserving file contents, ownership, permissions and directory structure, including hidden files.
3. Verify the copy against the stopped source, run `sync`, then unmount the temporary location. Retain the original state
   until the migration has been verified; do not initialize an empty replacement store.
4. With the old state directory unmounted, move it aside to an unused backup path outside the mount point.
   If the old state directory is itself a mount point, unmount that filesystem and keep it intact as the backup,
   and remove its persistent mount configuration. The directory it uncovers is not the backup, but it can hold
   older files the mount hid: move it aside as well, to a separate path.
   Create an empty directory at the original state path. Do not leave the old stores under the mount: a missing
   mount at boot must not expose stale state as a usable fallback.
5. Configure the new filesystem's persistent mount, for example in `/etc/fstab`. While blockmaster is still
   stopped, run `sudo systemctl edit sw-blockmaster` and add the following drop-in for the shipped state path:

   ```ini
   [Unit]
   RequiresMountsFor=/var/lib/sw-block-master
   AssertPathIsMountPoint=/var/lib/sw-block-master
   ```

   If the state path differs, change both paths to the actual mount point. Run `sudo systemctl daemon-reload`.
   The dependency orders the service after its mount; the assertion refuses startup if the mount is absent,
   including if its configuration is lost. Keep these protections installed after the migration.
6. Mount the copied filesystem at the configured state directory, verify that it contains the copied authority
   store, the lifecycle store if `--lifecycle-store` is set, and their permissions, and run `sync`.
7. Enable and start blockmaster with `sudo systemctl enable --now sw-blockmaster` and verify that it opens the
   copied stores and reloads the existing records before considering the migration complete.
   If verification fails, stop it with `sudo systemctl disable --now sw-blockmaster`, keep it stopped, and correct
   the mount or copy before retrying. Once it has started, the copied stores can already hold grants issued to
   reconnecting holders: keep them, correct the copy in place, and do not overwrite it from the retained original.
   Once it verifies, start any volumes stopped in step 1 again with `volume start`, which enables their units.
   Remove the moved original, or the old state filesystem, only after this successful startup and state verification.

Under heavy writes on the state filesystem, an `fsync` when blockmaster opens its state directory can wait for the
filesystem journal. In v1.1.2, startup also runs a `syncfs` for each store with changed import records on ext4, XFS,
btrfs or tmpfs (Linux 5.8 or later), which waits for every pending write on that filesystem, including any holders'
data there. Starts took from about 20 seconds to over 150 seconds in our shared-filesystem tests (one start was not
ready after 2 minutes); this is not an upper bound. A volume whose lease expires stops serving until blockmaster is
back; it is then granted again on the same holder, with its data. A forced move during that time can lose writes
after the last published HEAD (see [forced move](volume-lifecycle.md#after-a-crash)). Restart blockmaster at low
write load on the state filesystem, including when the cluster spec has not changed. v1.1.1 still syncs ancestors
through `/`; its [restart known issue](releases/v1.1.1.md#known-issue-blockmaster-restart-can-stall-on-a-busy-filesystem)
retains the earlier isolation guidance.

1. **Get the repository at the release tag, then the binaries.** The repository holds the units in `deploy/`. The
   binaries are `blockmaster`, `blockvolume` and `sw-block`, all three from the same release. `TAG` is the release,
   for example `v1.1.4`. For 1.2 or 1.3, set `TAG` to such a release (its version starts with `v1.2` or `v1.3` on the
   [Releases page](https://github.com/seaweedfs/seaweedfs/releases)); the store must then run SeaweedFS 4.57 or later on
   every node. Download the release tarball and check it:

   ```sh
   TAG=v1.1.4
   git clone --depth 1 --branch seaweed-block/$TAG https://github.com/seaweedfs/seaweedfs && cd seaweedfs/seaweed-block   # git's detached-HEAD note here is expected
   curl -fsSLO https://github.com/seaweedfs/seaweedfs/releases/download/seaweed-block/$TAG/sw-block-$TAG-linux-amd64.tar.gz
   curl -fsSLO https://github.com/seaweedfs/seaweedfs/releases/download/seaweed-block/$TAG/SHA256SUMS
   sha256sum -c --ignore-missing SHA256SUMS     # sw-block-<TAG>-linux-amd64.tar.gz: OK
   tar -xzf sw-block-$TAG-linux-amd64.tar.gz

   ./blockvolume --version      # revision=<commit>
   git rev-parse HEAD           # the same commit
   ```

   Releases from v1.1.2 are in the SeaweedFS repository (tag `seaweed-block/<TAG>`), as above. v1.1.1 and earlier
   are in `https://github.com/seaweedfs/seaweed-block`: clone it with `--branch $TAG` and download from its
   `releases/download/$TAG/`.

   From v1.1.1 the archive is flat (`blockmaster`, `blockvolume` and `sw-block` at its top) and `SHA256SUMS` lists
   only the archive. The binaries themselves are checked by `--version`: each must print the tag's commit, as
   `git rev-parse HEAD` shows it. v1.1.0's archive kept the binaries in a directory: extract it with
   `--strip-components=1`, then `sha256sum -c SHA256SUMS` checks all four files (v1.1.0 is
   ff6b0b1bb481d22ee2abc9206bf1ef19938787f5).

   Releases without a tarball (v1.0.x) take the binaries from the **release image**, which needs Docker or Podman
   (`docker.io` on Ubuntu; `podman podman-docker` on RHEL):

   ```sh
   sudo docker create --name swb-extract ghcr.io/seaweedfs/seaweed-block:$TAG
   for b in blockmaster blockvolume sw-block; do sudo docker cp swb-extract:/usr/local/bin/$b .; done
   sudo docker rm swb-extract
   ```

   To build the binaries from source instead, see [appendix A](#appendix-a-build-from-source).

2. **Install them with the shipped units**, from the same directory:

   ```sh
   sudo useradd --system --no-create-home --shell /usr/sbin/nologin sw-block
   sudo install -m 0755 blockmaster blockvolume sw-block /usr/local/bin/
   sudo install -d -m 0750 -g sw-block /etc/sw-block
   sudo install -m 0640 -g sw-block deploy/config/*.env /etc/sw-block/
   sudo install -m 0644 deploy/systemd/*.service /etc/systemd/system/
   sudo install -m 0644 deploy/systemd/sw-block.tmpfiles.conf /etc/tmpfiles.d/sw-block.conf
   sudo systemd-tmpfiles --create /etc/tmpfiles.d/sw-block.conf    # /run/sw-block/locks; blockvolume needs it
   sudo systemctl daemon-reload
   ```

   The units run `/usr/local/bin/blockmaster` and `/usr/local/bin/blockvolume`, so keep that path. Use
   `install`, not `mv`: with SELinux, a file moved from a home directory keeps its home label and systemd may refuse
   to run it.

   blockvolume's volume locks are always in `/run/sw-block/locks` under the units. Only `sw-block mini`, a one-user
   trial, keeps them under its own `--dir`; blockvolume refuses that override under systemd.

Do **not** enable `sw-blockvolume.service`. It is the single-volume example for the `--topology` setup, which cannot
serve a walstore-chunk volume. This manual runs each volume as the template unit `sw-blockvolume@<volume>.service`,
which `sw-block volume start` creates (section 3). `sw-blockmaster.service` is enabled in section 2.

**Upgrade order** (for later upgrades too, see section 7): the `sw-block` CLI first, then `blockmaster`, then each
`blockvolume`. A CLI works with holders of its own version and of one version older. An older CLI against a newer
holder is not supported. (The v1.0.2 notes' "CLI last" applied to upgrades within v1.0.x.)

**Authentication.** For production, set up mutual TLS for the control API ([authenticate the control
API](operator-guide.md#authenticate-the-control-api)). The examples here run on loopback without it.

**Network trust.** blockmaster's control API authenticates callers with mutual TLS and authorizes them by role
(viewer, operator, admin, node) when `--tls-cert`, `--tls-key`, `--tls-client-ca`, `--role-file` and `--audit-log`
are all set. The audit log records volume create and delete, failback, workspace binding registration, placement, move and
revoke, format finalize and host retirement before they run, and refuses such a call when it cannot record it; other
calls by people are recorded after they run, as far as the log allows. Without these flags blockmaster accepts only loopback connections. Nothing else is encrypted except SeaweedFS's gRPC when it has TLS on, and only
the iSCSI target authenticates its clients:
- the volume host's status and chunk control HTTP endpoints have no authentication and listen on loopback unless
  `--allow-external-status-bind` is set, which a volume host that authenticates to blockmaster (`--master-tls-cert`)
  refuses;
- the replication channel between replicas (replicated volumes, preview) has no authentication;
- sw-block reaches the SeaweedFS filer and masters over gRPC, with mutual TLS only when SeaweedFS's gRPC has TLS on
  ([SeaweedFS gRPC TLS](#seaweedfs-grpc-tls)), and the volume servers over plain HTTP: anyone who can reach SeaweedFS
  past its own checks can read or change any volume's metadata and chunks, which are stored unencrypted;
- the NVMe/TCP target listens on loopback unless `--allow-external-nvme-bind` is set. At a network address too it has no
  authentication unless `--nvme-login` is set: a named volume can ask for
  [a login](#a-login-for-hosts-on-a-storage-network) and then listen on the network;
- the iSCSI target listens off loopback only with `--allow-external-iscsi-bind`, which requires CHAP
  (`--iscsi-chap-username`, `--iscsi-chap-secret`) for normal sessions; discovery sessions are not authenticated, so
  any initiator that reaches the port can list the target name and portal; on loopback CHAP is optional; its traffic
  is not encrypted.

Run these on a trusted network only, and keep blockmaster's key files, role file and audit log readable only by its
service user.

## 2. Cluster spec and blockmaster

blockmaster needs two things: a cluster spec and a lifecycle store. The cluster spec lists the nodes, and each volume
with its size and home placement. A volume's record comes from the cluster spec: no command creates a volume.

1. **Write `/etc/sw-block/cluster-spec.yaml`** (as root, for example `sudoedit /etc/sw-block/cluster-spec.yaml`, or
   `sudo tee /etc/sw-block/cluster-spec.yaml >/dev/null <<'EOF'` ... `EOF`). Later sections edit the same file
   the same way:

   ```yaml
   nodes:
     - server_id: s1
       data_addr: 127.0.0.1:9201      # this node's own data address (volume start's --data-addr); several hosts: never loopback
       ctrl_addr: 127.0.0.1:9202
   volumes:
     - id: v1
       size_bytes: 4294967296         # 4 GiB; volume start's --size must equal it
       replication_factor: 1
       placements:
         - server_id: s1
           replica_id: r1
   ```

   ```sh
   sudo chgrp sw-block /etc/sw-block/cluster-spec.yaml && sudo chmod 0640 /etc/sw-block/cluster-spec.yaml
   ```

2. **Replace all four of these lines in `/etc/sw-block/blockmaster.env`.** The shipped file sets the first and third lines
   differently, so replace them rather than adding new ones. The shipped unit turns these lines into flags.
   `--topology` and `--cluster-spec` together stop blockmaster, so the topology line must be empty:

   ```sh
   SWB_MASTER_TOPOLOGY=
   SWB_MASTER_EXPECTED_SLOTS=1
   SWB_MASTER_WORKSPACE_RPC=true
   SWB_MASTER_EXTRA_ARGS=--cluster-spec /etc/sw-block/cluster-spec.yaml --lifecycle-store /var/lib/sw-block-master/lifecycle --chunk-filer 127.0.0.1:18888 --chunk-path /swblock/chunks
   ```

   For example:

   ```sh
   sudo sed -i -e 's|^SWB_MASTER_TOPOLOGY=.*|SWB_MASTER_TOPOLOGY=|' \
     -e 's|^SWB_MASTER_EXPECTED_SLOTS=.*|SWB_MASTER_EXPECTED_SLOTS=1|' \
     -e 's|^SWB_MASTER_WORKSPACE_RPC=.*|SWB_MASTER_WORKSPACE_RPC=true|' \
     -e 's|^SWB_MASTER_EXTRA_ARGS=.*|SWB_MASTER_EXTRA_ARGS=--cluster-spec /etc/sw-block/cluster-spec.yaml --lifecycle-store /var/lib/sw-block-master/lifecycle --chunk-filer 127.0.0.1:18888 --chunk-path /swblock/chunks|' \
     /etc/sw-block/blockmaster.env
   sudo grep -E '^SWB_MASTER_(TOPOLOGY|EXPECTED_SLOTS|WORKSPACE_RPC|EXTRA_ARGS)=' /etc/sw-block/blockmaster.env
   ```

   The lifecycle store must be under `/var/lib/sw-block-master`, the unit's state directory. Any other path is
   read-only under the unit, and blockmaster then restarts in a loop with `read-only file system`.

3. **Start it and check:**

   ```sh
   sudo systemctl enable --now sw-blockmaster
   sudo journalctl -u sw-blockmaster -n 20 --no-pager   # "new cluster: format level 1 (no prior authority state ...)"
   sw-block cluster format-level --master 127.0.0.1:9180               # format level 1
   sw-block ops workspace show --master 127.0.0.1:9180 --volume v1    # exit 0
   ```

   blockmaster may need some seconds after its start: while the last two commands answer `connection refused` (exit 1
   and exit 75), repeat them.

blockmaster reads the cluster spec only when it starts. After editing the spec, run
`sudo systemctl restart sw-blockmaster`. A restart that outlasts the running volumes' leases makes them fence;
follow the state-storage and low-write-load guidance in section 1 before restarting.

**The restart budget.** Running volumes keep serving through a blockmaster restart only if blockmaster serves again
before their leases run out. With the default settings, a holder may serve until 20 s after the start of its last
successful renewal (the 30 s lease less half the 20 s clock-skew bound), and it schedules the next renewal after a
third of the time left when the reply arrives. A renewal's round trip, up to its 2 s timeout, comes off that time,
so when blockmaster stops on a finalized cluster (format level 1, section 7), a holder whose renewals were
succeeding until then has between about 12 s (13.3 s when renewals answer at once) and 20 s left. On a cluster not
yet finalized (format level 0) a renewal is also capped at the persisted lease horizon, so a holder can have less. A
holder whose renewals were already failing, because blockmaster was unhealthy before it stopped, can have less too.
While blockmaster is away, the holder retries its renewal each time after a third of the time it has left (at least
50 ms apart), and its link reconnects up to about 2.4 s after blockmaster serves again (its reconnect back-off is
capped at 2 s, plus jitter). The first retry after that starts with at least two thirds of the time left at the
reconnect and renews only if its round trip ends before the lease does. So at format level 1 a restart that serves
again within about 9 s interrupts no holder that was renewing normally when blockmaster answers renewals at once
after it serves again. When its answers take up to the 2 s timeout, the budget is about 4.5 s: a renewal that starts
while the link is still connecting waits for the connection with its 2 s deadline running, so it can use up its
whole timeout before the next retry starts. After 20 s every running volume has fenced. At format level 0 a holder
can have less time left, so these budgets can be shorter. This assumes blockmaster accepts connections promptly once
it serves again: a connection attempt that stalls instead of being refused can take up to 5 s more (the link's
minimum connect timeout), which shortens the budget to about 4 s when blockmaster answers at once and leaves no safe
restart time when its answers take up to 2 s. A connection that goes silent instead of closing, because the network
drops its packets or because blockmaster moved to another host behind the same address, is given up after about 5 s
(up to about 15 s when the volume had nothing under way to blockmaster but its open streams) and then made again in
the same way. A fenced volume stops I/O, its holder exits 75 and is started again by
its unit 5 s later, and it serves again with its data once blockmaster renews its lease. At format level 1 that is
at once if the renewal arrives before the volume's lease deadline on blockmaster (30 s after it loads its state at
startup, later if it renewed the lease since), otherwise at the re-grant barrier: that deadline plus the 20 s
clock-skew bound, 50 s after the load for a lease not renewed since. On a cluster not yet finalized after an upgrade
(format level 0), a renewal of a live lease is granted up to the persisted lease horizon and is not delayed for it;
an expired lease waits for the re-grant barrier, which also waits for the persisted lease horizon plus the
clock-skew bound, so its recovery can take longer than these figures.

The time to serve again grows with the number of volumes in the cluster spec and with the write load on the
filesystem that holds blockmaster's state directory. Measured restarts to serving on test hosts:

| Version | State filesystem | Volumes in the cluster spec | Restart to serving |
|---|---|---|---|
| v1.1.1 | quiet (no extra write load) | 33 | 7.2 s |
| v1.1.1 | quiet (no extra write load) | 999 | 44.6 s (every running volume fenced) |
| v1.1.2 | quiet (no extra write load) | 999 | 5.9 s |
| v1.1.2 | dedicated, under the buffered-write load of section 1 | not recorded | warm 1.6 s, cold 2.5 s (medians; warm maximum 13.2 s) |
| v1.1.2 | shared, under the same load | not recorded | warm 31.3 s, cold 122.9 s (medians) |

The budget holds only with the state directory on its own filesystem: on a shared filesystem under write load, a
restart outlasts every lease. These are measurements, not a promise. Keep the state directory on its own filesystem
(section 1), restart at low write load on it, and with many volumes in the spec restart in a maintenance window.

blockmaster must run under systemd or an equivalent restart supervisor. A node, placement
or volume lifecycle record write or recovery-directory sync failure attempts one `ERROR` naming the store,
record and error, ending with `exiting so the supervisor restarts from durable state`,
and exits with status 74 (durability unknown). The best-effort log reason
`lifecycle_persist_failed` identifies a lifecycle fault; status 74 alone does not,
because authority-store faults use the same status. Termination is armed before logging and occurs within one second even if the log writer or its lock is blocked; a blocked sink may lose that diagnostic. It does not remain alive with a failed store. The shipped
`sw-blockmaster.service` has `Restart=on-failure` and `RestartSec=5s`; restart reloads
complete records through the recovery barriers before serving again.

Deletion-reservation and workspace-binding write failures do not exit: the request returns
the error and blockmaster keeps serving. A deletion reservation whose write outcome is unknown
keeps a new exclusion in memory. A workspace-binding rename or directory-sync failure leaves
the binding store uncertain, and every later binding operation fails with `restart required`
until `sudo systemctl restart sw-blockmaster`.

## 3. Create and attach a volume

1. **Add the volume to the cluster spec** with its `size_bytes` (edit it as root, as in section 2), and restart
   blockmaster. Check it with
   `sw-block ops workspace show --master 127.0.0.1:9180 --volume <volume>` (exit 0). (For a restore target, which has
   no `size_bytes`, the same command exits 1 with `workspace move requires an existing RF1 volume` until the restore.
   That is expected.)
2. **Start it.** It needs root, and `--size` must equal the spec's `size_bytes`:

   ```sh
   sudo /usr/local/bin/sw-block volume start v1 --server-id s1 --replica-id r1 \
     --data-addr 127.0.0.1:9201 --ctrl-addr 127.0.0.1:9202 --status-addr 127.0.0.1:9203 \
     --size 4GiB --nvme-listen 127.0.0.1:4420 --chunk-filer 127.0.0.1:18888
   ```

   For an **iSCSI** guest, add `--iscsi-listen 127.0.0.1:3260 --iqn iqn.2026-12.io.seaweedfs:v1`.
   `--nvme-listen` stays required: the volume serves both protocols. With SELinux enforcing, `iscsid` may connect
   only to ports labeled `iscsi_port_t` (3260 by default). For any other iSCSI port, label it **before discovery**:

   ```sh
   sudo dnf install -y policycoreutils-python-utils
   sudo semanage port -a -t iscsi_port_t -p tcp <port>
   ```

   The command does four things:
   - writes `/etc/sw-block/volumes/v1.env`;
   - starts `sw-blockvolume@v1.service`;
   - waits until the volume is Healthy (2 minutes by default);
   - prints the attach command. (Its hints say `sudo sw-block ...`; on RHEL, use `sudo /usr/local/bin/sw-block ...`.)

   Running it again with the same flags answers `unchanged`. Different flags are refused
   (`exists with other settings ... pass --replace`).

3. **Attach the guest**, only when this volume has no session or connection yet (the later steps act on every
   device of its NQN or IQN). For NVMe/TCP, in bash, with the command the start printed:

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

   Continue only after it prints `connected`. Every Seaweed Block disk has the model `SeaweedFS V3 BlockVol`, so
   find this volume's device by its NQN, not by size, model or order: use the namespace loop of the
   [Kubernetes alpha manual](operations-v1.md#csi-node-records) (CSI Node Records, step 2) with `nqn.2026-05.io.seaweedfs:v1`.
   It must print exactly one device and no `STOP`; otherwise stop here. Set `DEV` to the device it printed (for
   example `DEV=/dev/nvme1n1`); section 4's retry check reads it.

   For iSCSI, in bash (`iscsiadm -m session` exits 21 when there is no session):

   ```bash
   IQN=iqn.2026-12.io.seaweedfs:v1
   S=$(sudo iscsiadm -m session 2>&1); rc=$?
   if [ "$rc" = 21 ] || { [ "$rc" = 0 ] && printf '%s\n' "$S" | awk -v t="$IQN" 'NF < 4 {bad=1} $4 == t {f=1} END {exit (bad ? 2 : f ? 1 : 0)}'; }; then
     sudo iscsiadm -m discovery -t sendtargets -p 127.0.0.1:3260 &&
       sudo iscsiadm -m node -T "$IQN" -p 127.0.0.1:3260 --login && echo 'logged in'
   else
     echo "STOP: $IQN already has a session, or the session list cannot be read or parsed: $S"
   fi
   ```

   Continue only after it prints `logged in`. The device is the one named by this IQN, portal and LUN, even when it
   is the only disk the login added; vendor, size or order do not identify it:

   ```bash
   P="/dev/disk/by-path/ip-127.0.0.1:3260-iscsi-$IQN-lun-0"
   [ -L "$P" ] && DEV=$(readlink -f -- "$P") && [ -b "$DEV" ] && echo "$DEV"   # for example /dev/sdc
   ```

   If it prints nothing, stop here.

   - **iscsid and the initiator name.** `iscsid` starts on first use, and it creates `/etc/iscsi/initiatorname.iscsi`
     then. You don't need to enable or configure either. Hosts that were cloned from one image can have the same name:
     give each host its own. They can also use the same session ID (ISID), and a login to a volume ends the session
     that the same name and ISID have there.
   - **Boot.** Discovery records the target with `node.startup = automatic`, so the initiator logs in again at boot,
     possibly before the volume serves. To log in yourself once the volume serves, set it to manual:
     `sudo iscsiadm -m node -T iqn.2026-12.io.seaweedfs:v1 -p 127.0.0.1:3260 --op update -n node.startup -v manual`.
   - **Telling volumes apart.** With several volumes attached, find each device by its name instead of by order.
     For iSCSI, run `ls -l /dev/disk/by-path/ | grep <iqn>` (for example `...:3261-iscsi-iqn...:v2-lun-0 -> ../../sdc`).
     For NVMe/TCP, run `sudo nvme list-subsys`, which shows each NQN with its controller.

4. **Make a filesystem and mount it.** Run `mkfs` only the first time, and only on the device step 3 found: it
   erases the volume. Mount only after it succeeded:

   ```sh
   sudo mkfs.xfs /dev/<device> && sudo mkdir -p /mnt/v1 && sudo mount /dev/<device> /mnt/v1   # or mkfs.ext4
   ```

Sizes and start time:

- **Size limit.** New volumes can be up to 1 TiB (1,099,511,627,776 bytes) once the cluster is at format level 1.
  New clusters start there; an upgraded cluster gets there with the finalize (section 7).
- **Large volumes before the finalize.** A volume above 256 GiB in the cluster spec is **not registered**.
  blockmaster logs `size_requires_format_level_1 ... finalize the v1.1 format` and keeps running without it. Check
  blockmaster's log after adding a large volume. (`sw-block ops volume create` answers the same refusal with exit 78.)
- **Start time.** It grows with size:
  - attach takes about 1.4 ms per GiB (about 4 s at 1 TiB);
  - a restart after a kill takes about 1.5 ms per GiB (about 2.1 s at 1 TiB).

  Both are inside the 30 s startup window.
- **`--recover-timeout`** (default 30 s) is a no-progress window, not a total deadline. Each completed recovery step
  renews it, and it pauses while the volume waits for blockmaster. A full window without progress reports
  `recovery_stalled` (section 10).
- **Startup probe timeout.** Exit 75 with `startup_probe_timeout` means the filer did not complete the startup HEAD probe in time; check the filer is reachable and has free capacity (assign errors); the unit relaunches. In our tests on weed 4.52 and 4.56, after about 17 minutes of create load on a full store (two 1 MB volumes, about 100 creates/s), the filer metadata stalled, so deletes through the filer timed out too. The timing depends on the load. Recover by adding capacity (a volume server or a larger `-max`), not by deleting. A timeout is not a `remote_full` answer.
- **One live process per volume per host.** A host lock keeps a second process for the same volume out. The
  assignment and the lease keep two hosts apart.

## 4. Stop a volume

Stop the workload using `/mnt/v1` first. Each line runs the next command only when the one before it succeeded:

```bash
# NVMe/TCP guest, in bash; nvme disconnect can exit 0 without removing a controller, so the stop
# runs only when the NQN is no longer connected afterwards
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
sudo umount /mnt/v1 && sudo nvme disconnect -n "$NQN" && nqn_gone &&
  sudo /usr/local/bin/sw-block volume stop v1
```

```sh
# iSCSI guest
sudo umount /mnt/v1 && sudo iscsiadm -m node -T iqn.2026-12.io.seaweedfs:v1 -p 127.0.0.1:3260 --logout &&
  sudo /usr/local/bin/sw-block volume stop v1
```

If `umount` fails, read its error (often a process still using the filesystem) and resolve the cause before
rerunning the line. If a later command fails, do not rerun the whole line.

If the disconnect or logout failed (for NVMe, also when it printed `NOT DETACHED`: a successful read shows the NQN
still connected), the attachment is unconfirmed. Identify the device again with section 3's device step (never a
value left from another volume); it must print exactly one device and no `STOP`, otherwise stop and report
(below). Before retrying, check that nothing is mounted from the disk: with `DEV` set in this shell by that step,
this prints `nothing mounted` only when the mount
table was read and shows neither `/mnt/v1` nor the device, under any path, and the disk has no partitions and no
holders (such as a device-mapper layer). Retry only after it prints
`nothing mounted`; on any other output, stop:

```bash
N=${DEV#/dev/} && m=$(cat "/sys/block/$N/dev") && H=/sys/block/$N/holders && [ -d "$H" ] && [ -x "$H" ] &&
  H=$(ls -A "$H") && [ -z "$H" ] &&
  E=$(ls -A "/sys/block/$N") && printf '%s\n' "$E" | awk -v n="$N" 'index($0, n) == 1 {f=1} END {exit (f ? 1 : 0)}' &&
  MI=$(cat /proc/self/mountinfo) &&
  printf '%s\n' "$MI" | awk -v m="$m" '$5 == "/mnt/v1" || $3 == m {f=1} END {exit (f ? 1 : 0)}' && echo 'nothing mounted'
```

Then fix the cause and run only the disconnect or logout, then the stop (for NVMe, in the same shell:
`sudo nvme disconnect -n "$NQN" && nqn_gone && sudo /usr/local/bin/sw-block volume stop v1`).
If the disconnect succeeded but `nqn_left` then stopped (a subsystem record could not be read), the device may be
gone: do not run the mount check. Resolve the read error and run only
`nqn_gone && sudo /usr/local/bin/sw-block volume stop v1`. If it prints `NOT DETACHED`, the disconnect did not
finish: handle it as a failed disconnect, from identifying the device again.

If only `volume stop` failed (the line runs it only after the unmount and the disconnect or logout succeeded), the
device may already be gone, so this check does not apply. Do not reattach the volume to check it. Read the stop's
error (for example a guest still connected from another host, exit 2 below), resolve it and run only the
`volume stop` again.

**Any state these steps do not cover** (a check that cannot read what it needs, or a controller left without its
namespace): stop, leave the guest and the volume as they are, save the status and logs, and report it. Do not force
a disconnect or a stop.

Never disconnect or log out a guest whose filesystem is still mounted. The stop counts only the guests connected when it runs, so a guest
disconnected with its filesystem still mounted is not counted.

While a guest is connected, the stop refuses with exit 2 (`guests: 1 guest connection(s) ... disconnect them
first`). Otherwise it:

1. takes a cut, so the object store has every write up to now;
2. stops the unit;
3. ends with `recovery point in the object store: the cut at <time>` (exit 0).

A stop prints its mode. With this host's live binding, it performs a clean release and retains that binding; `sudo /usr/local/bin/sw-block volume start v1 ...` with the same flags obtains epoch+1 through a same-host clean move before enabling the unit. No admin preparation is needed between stop and start. A direct unit restart cannot reuse the released old epoch (exit 79). A lost-answer rerun uses the master's visible grant without resending the move. Without a binding for this host, stop uses the v1.1.0 path (cut, unit stop, no revoke), and start uses the existing line after checking the master-reported owner. START reads the master's current-holder fact, never infers ownership from prepared bindings. An unknown/inconsistent owner or a volume served elsewhere is refused without force advice. A revoked bound line without its recorded ACK is refused with exit 2; only a proven local owner gets an explicit force-move command and the warning that it may lose writes after the last published HEAD. Start never forces automatically. During a CLI-first upgrade, a successful reply from the preceding master version omits the current-holder, never-published and owner-unreadable markers. Start and stop use the legacy path then: cut and unit stop without a new revoke, and start on the existing authority path. A new master sets owner-unreadable when it cannot prove the current owner; automatic start/release refuse, while repair and read-only queries keep the full status. An operator who independently knows the correct host must select any forced move's `--target-host`; START does not select it. See [ownership observation](design/volume-start-ownership.md).

A successful `volume stop` disables the unit so it stays stopped across reboot. `volume start` enables it again. If disabling fails after the unit stops, stop returns an error and asks for a rerun.

Running the stop again on a stopped volume answers `not running (inactive): nothing to cut or stop` (exit 0). When
you know no guest uses the volume (for example, a killed VM), add `--force`.

**blockmaster and the holders on one host.** A holder that loses blockmaster for about 20 s loses its lease. It
exits 75 and systemd restarts it 5 s later. From v1.1.1 the volume unit orders after blockmaster without starting it,
so a blockmaster stopped on purpose stays stopped. A v1.1.0 unit `Wants=` blockmaster, so that restart starts a
stopped blockmaster again: on v1.1.0, to keep blockmaster down for maintenance, stop the volumes on that host first.

## 5. Snapshots, restore and verification

**Take a snapshot.** Snapshots are crash-consistent; there is no guest freeze.

```sh
sw-block ops chunk snapshot --volume v1 --name snapA --status-addr 127.0.0.1:9203 --request-id snapA-1
sw-block ops chunk snapshots --volume v1 --master 127.0.0.1:9180 --chunk-filer 127.0.0.1:18888
```

`sudo /usr/local/bin/sw-block volume backup v1 --name bk1` takes the same kind of snapshot through the volume's unit.

- **Scheduled snapshots.** Holders take them by default, so a `sched-...` snapshot also appears.
- **`chunkCount`.** v1.1.0 does not fill this field of the answer; it is always 0. v1.1.1 omits the field. To count
  a volume's chunks, run verify (below).
- **Repeating a request.** The same name with a new request id is refused (`snapshot_exists`, exit 1). The same
  request id replays the first answer.

**Restore a snapshot into a new volume.** The source keeps serving. Use the two steps below.
(`volume backup` also prints a one-command `sw-block volume restore`. That command needs blockmaster's lifecycle
product loop, which this setup does not run.)

1. **Add the target to the cluster spec without `size_bytes`** (edit it as root, as in section 2), then restart
   blockmaster. An entry with
   `size_bytes` creates an empty volume, and the restore is then refused with `target_exists`. A target missing from
   the spec is refused with `not_admitted`.

   ```yaml
     - id: v2
       replication_factor: 1
       placements:
         - server_id: s1
           replica_id: r1
   ```

   Add a target only when you are about to restore into it. In v1.1.0, an entry removed again before any restore
   leaves its placement behind (section 6).

2. **Restore, then start the new volume with the source's size.** On the same host it needs its own ports:

   ```sh
   sw-block ops chunk restore --master 127.0.0.1:9180 --source v1 --snapshot snapA --target v2 \
     --chunk-filer 127.0.0.1:18888 --request-id restore-v2
   sudo /usr/local/bin/sw-block volume start v2 --server-id s1 --replica-id r1 \
     --data-addr 127.0.0.1:9211 --ctrl-addr 127.0.0.1:9212 --status-addr 127.0.0.1:9213 \
     --size 4GiB --nvme-listen 127.0.0.1:4421 --chunk-filer 127.0.0.1:18888
   ```

   For iSCSI, add `--iscsi-listen 127.0.0.1:3261 --iqn iqn.2026-12.io.seaweedfs:v2`.

3. **Attach it** as in section 3, but do **not** run `mkfs`: the data is the snapshot's.
   - **XFS next to its source.** The restored filesystem has its source's UUID, so mount it with
     `sudo mount -o nouuid /dev/<device> /mnt/v2`.
   - **SELinux and iSCSI.** Label the new port (3261 here) before discovery, as in section 3:
     `sudo semanage port -a -t iscsi_port_t -p tcp 3261`.

**Verify a store** read-only:

```sh
sw-block ops chunk verify --master 127.0.0.1:9180 --volume v1 --chunk-filer 127.0.0.1:18888 --orphans
sw-block ops chunk verify --master 127.0.0.1:9180 --volume v1 --chunk-filer 127.0.0.1:18888 --depth data --timeout 10m
```

- **Exit codes:** 0 complete and clean; 3 complete with findings; 1 incomplete operational/unknown answer; 2 usage or server argument refusal; 4 unproven integrity readout; 5 authentication rejection; 75 unsent/retryable remote failure; 78 local credential/configuration failure. An incomplete scan never exits 3. A failed walk may discard earlier findings and may return no partial `verify` result. A failed final HEAD confirmation instead returns the ordinary incomplete result, possibly without a `code` field; it exits 1 even when that confirmation failed with an authentication error. Inspect the output shape and rerun verification after resolving the failure.
- **`--depth data`** needs `--timeout`.
- **`--timeout` and `--deadline`.** `--timeout` is a no-progress window: each completed read renews it.
  `--deadline` optionally bounds the whole pass.
- **ORPHAN findings.** `--orphans` can exit 3 with `ORPHAN` findings ("no reachable root names it") on a healthy
  volume. These are objects of superseded cuts that the next cleaning pass removes (hourly by default). They are a
  report only: no action is needed.

**Space.** A deleted snapshot is cleaned at the next maintenance pass (`--chunk-maintenance-interval`, default 1 h).
The disk space returns when SeaweedFS vacuums its volumes. Never run SeaweedFS `volume.fsck` with its delete flags on a
cluster holding chunk volumes.

**Delete a snapshot.** Give each delete its own request id:

```sh
sw-block ops chunk snapshot-delete --master 127.0.0.1:9180 --volume v1 --chunk-filer 127.0.0.1:18888 \
  --name snapA --request-id delete-snapA-1
```

A snapshot that a restored volume depends on cannot be deleted until that volume is deleted (section 6): the delete
answers `snapshot_has_dependents` (exit 1, not retryable). Delete the dependent volume, then run the same command,
with the same request id, again.

One snapshot delete per volume at a time: a second delete answers `layout_busy` (`layout: another transaction is
open`, retryable, exit 1) until the first one's cleaning pass (up to `--chunk-maintenance-interval`, 1 h). Keep retrying it with the same request id.

**Delete a named volume's snapshot.** Both the list and the delete below go to the holder's `/chunk/` routes. They are
off by default: start the holder with `--status-addr` and `--chunk-control-endpoint`, on loopback (the routes carry no
authentication). Without the second flag the list answers 404. The holder lists a named volume's snapshots. Each
entry's `headGen` is the value that `--gen` takes:

```sh
curl -s "http://STATUS_ADDR/chunk/snapshots?volume=NAME"
```

The answer looks like this (the names and numbers are an example):

```json
{"volumeID":"n1","snapshots":[{"class":"scheduled","name":"sched-20261223T175330Z","headGen":4,"state":"active", ...}],"next":""}
```

Pass that entry's `name` and `headGen`, and the incarnation from the holder's start line (`incarnation ID,EPOCH`):

```sh
sw-block ops chunk snapshot-delete --volume NAME --name SNAP --gen HEADGEN \
  --status-addr STATUS_ADDR --at ID,EPOCH
```

The answer is `{"volumeID":"NAME","name":"SNAP","state":"deleted"}` with exit 0. The list then no longer shows the
snapshot.

The schedule takes no snapshot on a volume that has had no write since it opened. To get one at once (with
`--chunk-control-endpoint`), ask the schedule for an attempt:

```sh
curl -s -H 'Content-Type: application/json' \
  -d '{"volumeID":"NAME","at":"ID,EPOCH"}' http://STATUS_ADDR/chunk/schedule/now
```

It answers `queued`. That promises no snapshot, so read the list for the result.

## 6. Delete a volume

A deleted name is never created again. To delete the restored volume `v2`:

1. **Unmount and disconnect its guest** (section 4). The volume must be serving: if you stopped it, start it again
   with the same flags first (a stopped volume answers `remote_unavailable` here, and retrying does not help). Then
   seal the volume. The answer prints its `headEpoch` (E) and
   `sealed HEAD generation: G`:

   ```sh
   sw-block ops chunk detach --plain --volume v2 --status-addr 127.0.0.1:9213 --timeout 120s
   ```

   You may repeat the command while the same holder runs: an ended detach does not hold up the next one, and once
   the volume is sealed the repeat publishes nothing and answers the seal from a fresh read. Retryable `cut_busy`
   (`detach_in_progress`) means that a detach is running now; it names that detach's `cutID`. Reason `handles_full`
   means that the holder still keeps the answers of 64 ended detaches, each for its own `--timeout` plus 5 s: try
   again later. Either refusal changes nothing, and busy alone does not prove a seal.

2. **Revoke its lease and wait for the holder's acknowledgement.** Do not stop the holder yourself: it acknowledges
   and exits 0 on its own. Repeat `show` until it prints `recorded ACK: r1@E HEAD generation G`, with
   `lease state: revoking` (or `expired`, about 20 s later). Then disable the unit so that it does not start at boot:

   ```sh
   sw-block ops workspace revoke --master 127.0.0.1:9180 --volume v2 --replica r1 --epoch E --sealed-gen G
   sw-block ops workspace show --master 127.0.0.1:9180 --volume v2
   sudo systemctl disable sw-blockvolume@v2
   ```

3. **Delete it** once its lease horizon has passed (about 60 s):

   ```sh
   sw-block ops chunk volume-delete --master 127.0.0.1:9180 --volume v2 --chunk-filer 127.0.0.1:18888 \
     --request-id delete-v2
   ```

   - It answers `{"volume":"v2-<id8>","state":"deleted"}`.
   - Before the horizon it answers `not_admitted ... live until <time>` and deletes nothing. Read the answer's
     `retryable` field:
     - **`retryable: true`, exit 75:** nothing serves the volume, and only the old lease has to run out. Either
       blockmaster saw the holder stop cleanly and has not admitted the delete yet, or the delete is admitted and its
       final lease barrier has not passed. Run the same command, with the same request id, after that time.
     - **`retryable: false`, exit 1, "stop the volume first":** blockmaster refused to admit the delete because a
       serving holder still holds the lease. Do steps 1 and 2 first, then run the same command again.
   - `remote_unavailable` also exits 75: blockmaster or the filer was not reached, or no object was removed for
     `--timeout` (120 s by default). Part of the volume may already be deleted. Run the same command, with the same
     request id, when they answer.
   - The delete removes the volume's data and snapshots. A small tombstone stays (`HEAD`, `VOLUME` and empty
     directories under `/swblock/chunks/v2-<id8>/`). Do not remove it. In v1.1.x a deleted volume's id is not
     reusable: create the replacement under a new name. Name reuse is not in v1.2 either: a deleted name stays taken.
   - In v1.1.0, blockmaster keeps the deleted volume's authority record. After step 4, cluster status stays
     `degraded` for it (`observed_replicas_below_desired`), and `ops workspace show --volume v2` answers
     `workspace: volume is being deleted`, and `cluster.check` keeps failing the deleted volume's holder checks
     (`host.heartbeat`, `volume.lease`, `volume.frontend` and others). All of this is expected, and it does not
     affect other volumes.
   - From v1.1.1, the deleted volume reads `deleting` (reason `deletion_reserved`, `delete committed; awaiting
     metadata retirement`), and the cluster stays `ok`. The deleted volume's holder checks print `deleting ... no
     serving checks apply`. `cluster.check` can still exit 1 or 3 for the other volumes' cleaning check, and exits
     3 when no volume is left (section 9). `ops workspace show --volume v2` still answers `workspace: volume is
     being deleted`.
   - After step 4, blockmaster retries metadata retirement once its restart lease floor has passed, even with the
     lifecycle product loop disabled. With the default lease settings this is about 50 seconds after restart. The
     volume then disappears from status and no longer blocks `cluster retire-host`, and `ops workspace show
     --volume v2` answers `workspace move requires an existing RF1 volume` (exit 1): the name is no longer known.
     Skipped retirement work is logged with its reason. A `reason=not_reserved` line names a volume that was not
     deleted, and is normal for every running volume.
   - From v1.1.3, blockmaster logs one `blockmaster: delete step=` line after each durable step of the delete
     (`reservation_recorded`, `reservation_committed`, `volume_retired`), with `volume`, `request_id`, `epoch`,
     `state` and `at`. The lines are diagnostics, written only after a confirmed durable write; a retry after a
     write whose outcome was unknown can leave a step's line out, and the deletion reservation store is the record.
     A missing step line is not evidence that the step did not happen: read the store or the command's typed answer,
     never count these lines. The retired line follows the removals' writes, not their durability. The store is the
     truth: after a power loss the records may return, and the retirement worker re-drives them (it re-checks the
     committed reservation under workspaceMu, spec_retirement.go:183-190). For a missing `volume_retired` line, use the retirement checks above (the volume gone
     from status, and `ops workspace show` no longer knowing the name): the committed reservation stays after
     retirement, and the delete's `"state":"deleted"` answer comes before it.

   **Before step 4, if the volume was restored from a snapshot:** check that its source snapshot no longer lists it,
   and release it if it does (section 11, "After deleting a restored volume"). Once blockmaster retires the volume
   after step 4, nothing can release it, and the source snapshot stays undeletable.

4. **Remove the volume from the cluster spec** (edit it as root, as in section 2), restart blockmaster, and remove the
   settings file on the host that runs the volume now. On a host the volume moved away from (appendix B step 7), the
   file is already gone. If it was the last volume, leave the `volumes:` key with no entries (`volumes: []`).

   First, on that host, remove the volume's local data. The delete removes the volume from SeaweedFS only: its
   holder's directory `<durable root>/v2-<id8>` stays on the host, about the volume's size. Remove exactly the
   directory the delete's answer names (`"volume":"v2-<id8>"`), and only while the unit is not running. Set
   `expected_mount` to the mount point configured for the durable filesystem at setup (section 0, step 3). Use `/`
   only if you configured the volume to use the root filesystem (the default of section 0, step 3, and
   [not the recommended place](standalone-deployment.md#durable-root-storage)).

   ```sh
   expected_mount='<configured mount point>'
   state=$(systemctl is-active sw-blockvolume@v2)
   case "$state" in
     inactive|failed)
       root=$(sudo systemd-run --quiet --wait --pipe --collect --uid=sw-block --gid=sw-block \
         --property=EnvironmentFile=/etc/sw-block/volumes/v2.env /usr/bin/printenv SWB_DURABLE_ROOT) &&
       test -n "$root" && root=$(sudo realpath -e -- "$root") && sudo test -d "$root" &&
       case "$root" in *[[:space:]\\]*) false ;; esac &&   # mount targets are compared as plain text
       mounted_at=$(sudo findmnt --noheadings --list --output TARGET --target "$root") &&
       test "$mounted_at" = "$expected_mount" &&
       dir="${root%/}/v2-<id8>" &&   # a root of / gives /v2-<id8>, not //v2-<id8>
       mounts=$(sudo findmnt --noheadings --list --output TARGET) &&
       printf '%s\n' "$mounts" | awk -v d="$dir" '$0 == d || index($0, d "/") == 1 {f=1} END {exit (f ? 1 : 0)}' &&
       {
         if sudo test -d "$dir" && sudo test ! -L "$dir"; then
           test "$(sudo findmnt --noheadings --list --output TARGET --target "$dir")" = "$expected_mount" &&
           sudo rm -rf --one-file-system -- "$dir"
         else
           sudo test ! -e "$dir" && sudo test ! -L "$dir"
         fi
       } && sudo rm /etc/sw-block/volumes/v2.env ||
       echo "cleanup incomplete: check the expected mount, the data directory and /etc/sw-block/volumes/v2.env" ;;
     *) echo "unit is $state: nothing removed" ;;
   esac
   ```

   The transient unit reads `SWB_DURABLE_ROOT` with the same `EnvironmentFile` quoting rules as the holder. The
   snippet resolves the durable root to its canonical path (a root with whitespace or a backslash is refused, since
   mount targets are compared as text), checks that the root and the directory itself are on the expected mount, and
   that nothing is mounted at or under the directory (`rm --one-file-system` does not skip a mount at the directory
   it is given), before removing anything. Each check passes only on a successful positive answer: if the mount list
   cannot be read or a check fails to run, it removes nothing. If the filesystem is
   missing, mount it and rerun. If removing the settings file fails after the directory is gone, fix the cause and
   rerun. With the expected filesystem mounted, the snippet skips the absent directory and retries the settings file.

   Never remove a directory the answer did not name: another volume's directory beside it is live data.
   `ops workspace show` answers `volume is being deleted` for `v2` until blockmaster retires the volume (step 3;
   never in v1.1.0); that does not stop this removal.

5. **(v1.1.0 only) Remove the leftover list pages** (section 12). From v1.1.1 the delete removes them itself. On
   v1.1.0 this step is needed only if a snapshot of the volume was deleted; otherwise there is nothing to remove,
   and the command answers the same way (HTTP 204). The `v2-<id8>`
   value is the directory from the delete's answer:

   ```sh
   curl -X DELETE 'http://127.0.0.1:8888/swblock/chunks/v2-<id8>/lists/?recursive=true'
   ```

**Back out a restore target you never restored into.** In v1.1.0 you cannot remove such an entry cleanly. If you
remove it from the spec, blockmaster keeps its placement: cluster status stays `degraded` for it, and
`volume-delete` answers `volume_not_found`. Leave the entry in the spec, or restore into it.

### A volume started from an image: a start that broke off, and its delete

`sw-block ops chunk named-start-from --name NEW --image IMAGE --chunk-filer FILER` computes the new volume's id from the
image's id and the name.

- **The start broke off, or its answer did not arrive.** Run the same command again. It goes on with the files the
  first try wrote. `CREATED` means that this run made the volume. `EXISTS` means that the name holds a volume started
  from this image: it may be the one your first try made, and somebody may have used it. Both exit 0. If you need a
  volume that nobody has used, take a new name.
- **After its delete.** A request of a broken-off start can reach the store late and leave small files of the deleted
  volume. They cost space and no data. Run the same `named-delete` again: it removes them.
- **Never remove the record of a deleted volume by hand.** A volume started under the same name from the same image
  would have the old volume's id, and a late request of the old delete could remove its files.

## 7. Upgrade and finalize the v1.1 format

**Upgrade to 1.3 from v1.2.2 only.** If you run v1.2.0 or v1.2.1, go to v1.2.2 first, and make there the checkpoint that
its notes ask for (What is fixed). The last save and the detach of this upgrade must be made by v1.2.2: the older
programs can leave a write out of them and still report success, and after the detach 1.3 does not read the old disk:
such a write is out of reach. The steps are in the
[notes of 1.3](releases/v1.3.0.md#upgrade-from-v122-one-way). What follows here is for v1.0.x and v1.1.x.

This section starts from a v1.0.2 cluster installed as in sections 1 and 2 with `TAG=v1.0.2`. Two differences apply
to v1.0.x:

- **No tarball.** v1.0.x releases have no tarball and no `SHA256SUMS`, so take the binaries from the release image
  (or build them, appendix A), as in section 1. The image needs Docker: `sudo apt-get install -y docker.io`
  (Ubuntu) or `sudo dnf install -y podman podman-docker` (RHEL). To check them, `./blockvolume --version` must print the same commit
  as `git rev-parse HEAD` in the tag's clone (v1.0.2 is `2a91bfee...`).
- **No format-level checks.** Section 2's format-level checks do not exist on v1.0.x: skip the `journalctl` line and
  `sw-block cluster format-level`. `sw-block ops workspace show` works.

Get the new release as in section 1, step 1, **in a new, empty directory** (the v1.0.2 clone already has the name
`seaweed-block`), and run the commands below from that fresh clone. After the upgrade, the cluster keeps
writing the v1.0 format until you finalize. Until then you can go back.

1. **The CLI first.** Install the new `sw-block`:

   ```sh
   sudo install -m 0755 sw-block /usr/local/bin/
   ```

   It works against the old blockmaster and holders, with two exceptions: `sw-block cluster format-level` and
   `finalize-format` answer `Unimplemented` (exit 1) until blockmaster is v1.1.

2. **The units.** Install the new tag's unit files, but not its `.env` files: those hold your settings. (The v1.1
   template unit adds `MemoryMax=2G`.)

   ```sh
   sudo install -m 0644 deploy/systemd/*.service /etc/systemd/system/
   sudo systemctl daemon-reload
   ```

3. **blockmaster.** Install the new binary, restart, and check the level:

   ```sh
   sudo install -m 0755 blockmaster /usr/local/bin/
   sudo systemctl restart sw-blockmaster
   sw-block cluster format-level --master 127.0.0.1:9180      # format level 0
   ```

   Volumes keep serving only if the restart completes before their leases expire; otherwise they fence.
   Follow the [state-storage and low-write-load restart guidance](#1-install-the-binaries-and-units), including
   during upgrades.

4. **Each holder.** Install the new binary once per host, then restart each volume on that host:

   ```sh
   sudo install -m 0755 blockvolume /usr/local/bin/
   sudo systemctl restart sw-blockvolume@<volume>
   ```

   A connected guest can stay connected: the volume serves again in about a second, and guest I/O resumes about 2-3 s
   after the restart (the connect's `--reconnect-delay=2`), with its data.

   **Going back** before the finalize: reinstall the v1.0.x binaries in reverse order (each holder, then
   blockmaster), restarting each the same way. The v1.1 CLI can stay.

5. **Finalize** once every holder runs v1.1.

   **Hard rule: from the end of the upgrade until `sw-block cluster finalize-format` completes, no v1.0.x volume process
   may run on any host, and none may start.**

   Check it on **every host itself**. blockmaster's view cannot show it, so do not rely on it.

   `blockvolume --version` prints the build's revision, not a release number:
   `blockvolume revision=<commit> modified=<true|false|unknown>`. Compare every line with the line the v1.1.x binary
   you installed on that host prints.

   ```sh
   # 0. The reference line: the v1.1.x blockvolume binary you installed on this host.
   /usr/local/bin/blockvolume --version
   # 1. Every RUNNING volume process: /proc/<pid>/exe runs the image that process is running,
   #    even if an upgrade has since replaced the file on disk.
   for pid in $(pgrep -x blockvolume); do printf '%s ' "$pid"; sudo /proc/"$pid"/exe --version; done
   # 2. The binary each unit would start on a restart: every unit, loaded or not and under any name, that
   #    mentions blockvolume. That covers a copy of the shipped unit (such as archive-volume.service), an
   #    instance enabled by a link, and an instance-only override (such as
   #    sw-blockvolume@v1.service.d/override.conf); an enabled but stopped unit is not loaded, so the unit
   #    paths are searched as well as the loaded list. systemctl cat <unit> shows the unit with its drop-ins.
   units=$( { for p in $(systemd-analyze unit-paths); do grep -RlE blockvolume "$p" 2>/dev/null; done |
                sed -n 's#.*/\([^/]*\.service\)\(\.d/[^/]*\)\{0,1\}$#\1#p'
              systemctl list-units --all --type=service --no-legend --plain | cut -d' ' -f1 |
                while read -r u; do systemctl cat "$u" 2>/dev/null | grep -q blockvolume && echo "$u"; done
            } | sort -u)
   #    Every non-empty ExecStart, ExecStartPre, ExecStartPost and ExecReload value of every selected unit is
   #    checked, including values a later drop-in overrides (systemd allows blanks around "="; an empty value
   #    only resets that list). Only a binary
   #    named exactly blockvolume is run, with --version. Anything else (a renamed binary, a wrapper such as env
   #    or /bin/sh -c, a site script, no binary) is never run: its line says "NOT a blockvolume binary", which is
   #    not the reference line, so the rule below stops on it until you have confirmed that unit by hand.
   for u in $units; do
     systemctl cat "$u" |
       sed -n 's/^[[:blank:]]*Exec\(Start\|StartPre\|StartPost\|Reload\)[[:blank:]]*=[[:blank:]]*//p' |
       while IFS= read -r v; do
         [ -n "$v" ] || continue
         b=$(printf '%s\n' "$v" | sed 's/^[-@+!:]*//; s/[[:blank:]].*//')
         if [ "${b##*/}" = blockvolume ]; then
           printf '%s %s ' "$u" "$b"; "$b" --version </dev/null
         else
           printf '%s %s NOT a blockvolume binary: confirm by hand\n' "$u" "${b:-<no-binary>}"
         fi
       done
   done
   ```

   Every line of steps 1 and 2 must end with exactly the reference line (after the pid, or the unit and path), with
   `modified=false`. A line with another
   revision, `modified=true` or `modified=unknown`, an error, or no output means that the process or unit cannot be
   shown to run v1.1.x: stop that volume (or fix that unit) and upgrade it before the finalize. Do not roll any host
   back while the finalize runs.

   Steps 1 and 2 are helpers, not the rule. They find units by the text `blockvolume`, so a unit or script that
   starts a renamed binary without naming it is not found. **Confirm that no other unit or script on this host
   starts a v1.0.x volume binary** before the finalize.

   **Also:** wait at least 30 seconds after the last start or restart of any volume process before running the
   finalize. In that time a running process normally reports its read level, and the finalize refuses while the latest
   report for a volume shows an older level, so the wait usually catches a process that was missed. A report can be
   delayed without bound (see "What remains"), so the wait does not replace the hard rule.

   **What remains (stated, not closed in v1.1.2):**
   - The finalize judges each serving volume by the last heartbeat report blockmaster received for that volume.
   - A report delayed in the network or inside blockmaster can arrive after a newer process's report and stand in for
     it. No wait bounds that delay. The delayed report can come from a process that has since stopped, including an
     old one.
   - What keeps the finalize safe in that case is which process can still serve: with no v1.0.x process running or
     able to start, every process that can serve a volume reads the v1.1 format, whatever report blockmaster received
     last.
   - A later release (planned with v1.2) carries the process identity on every lease renewal and at the finalize,
     which removes this rule.

   Then:

   ```sh
   sw-block cluster finalize-format --master 127.0.0.1:9180 --json
   ```

   - **Refused** (exit 2, `FORMAT_HOSTS_TOO_OLD`) while a holder still runs v1.0.x. That holder reports format
     level 0 and is named in `hosts` (for example `"reported":"volume v1 reads level 0"`). Upgrade it, or move its
     volume, and run the finalize again.
   - A process with a possibly-live lease must have reported reading level 1. No report or an old report from a
     serving process refuses the finalize and names its host and volume. A clean release or an ended lease does not
     block. The finalize judges each volume by the last report blockmaster received (see "What remains"). A volume
     moved to a new host is not served there until the new process starts, reports, and obtains a checked renewal
     reply.
   - **`listed`** names other hosts the master cannot confirm but that do not block the finalize: an unserved
     placement with no report, a host with no work or report, a stale report at any level, or a fresh level-0 report
     from a process that holds no volume.
   - **Persistence fault.** If the attestation replacement may have landed, blockmaster retains the admission
     intent and exits 74 so its supervisor restarts from disk. Run it under a restarting supervisor.
     ERROR delivery is best effort if logging is blocked; termination remains bounded. Inspect `format-level`
     after recovery before retrying. A failure before replacement leaves level 0 and can be retried.
   - **Exit codes:** **0** finalized or already finalized; **2** typed precondition or server argument refusal; **75** proven unsent remote failure; **3** unknown answer (read the current level before retrying); **5** authentication rejection; **78** local credential/configuration failure; **4** unproven integrity readout; **1** local usage error (a missing, unknown or extra argument), other definite failure, or caller cancellation/deadline before send. An unknown answer does not prove the level unchanged.
     After a persistence fault the recovered level may be 0 or 1.
   - **JSON only.** The typed codes (`FORMAT_HOSTS_TOO_OLD`, and `HOST_HOLDS_WORK` below) appear only with `--json`.
     Plain output says `refused`.

6. **The holders take the finalized level.** A v1.1.1 holder adopts it at its next lease renewal, with no restart:
   its `/status` shows `"FormatLevel":1` and its cuts and snapshots follow. A v1.1.0 holder keeps the level it
   attached at until it restarts (`sudo systemctl restart sw-blockvolume@<volume>`): its `/status` shows
   `"FormatLevel":0`, its cuts fail with `format_level_below_head_version`, and snapshots answer
   `no_progress ... snapshot stalled`. After the restart, the same snapshot request id settles within about a minute.

7. **Retire** a host that holds nothing and will not come back:

   ```sh
   sw-block cluster retire-host --server <id> --confirm <id> --master 127.0.0.1:9180 --json
   ```

   It is refused while the host holds a volume (`HOST_HOLDS_WORK`, each volume named). Right after a blockmaster
   restart, it can also name a volume on that host that is already deleted. blockmaster cannot yet prove the volume's
   last lease has ended, so it waits for its restart floor: the lease's 30 s grant plus the configured clock skew
   (`--workspace-max-clock-skew`, 20 s by default), so about 50 s with defaults. Run the same command again after
   that.

The finalize is **one-way**. Afterwards, never start a v1.0.x binary in the cluster, including to roll back: roll
back only to v1.1.x. Old binaries refuse the new format, except in one case:

- **A v1.0.x blockmaster** on the store restarts in a loop, with `corrupt record: envelope version 2 unsupported` and
  `json: cannot unmarshal number into Go value of type master.attestedStores`.
- **A v1.0.x holder with its local store** exits 1 on every start, with `storage: invalid superblock: neither
  descriptor slot is valid (... reserved byte 306 is nonzero ...)`.
- **A v1.0.x holder without a local store** gets no volume and exits 75 (`assignment_timeout`), except when it
  replaces the holder of a volume on the same server: then blockmaster can grant or renew it that volume's lease on
  the previous process's report, although it cannot read the finalized format, and this can happen again after its
  first heartbeat. This is the case the rule above prevents.
- **Cluster status** shows `binary_too_old` for either holder (section 9).

The refusals above do not mean damage: do not rebuild anything. Install v1.1 again. A holder that restarted in a
loop has hit its unit's start limit, so clear it before you restart:

```sh
sudo systemctl reset-failed sw-blockvolume@<volume>
sudo systemctl restart sw-blockvolume@<volume>
```

## 8. Isolation: one I/O share per process

Give each volume process, blockmaster and SeaweedFS their own I/O share. Each systemd unit is already its own cgroup,
but the shipped units set no I/O limit. Setting a property enables the `io` controller. Use a write bandwidth cap on
the disk that holds each process's data. Read the disk from the mount, and never copy a device name:

```sh
VDISK=$(findmnt -no SOURCE -T /var/lib/sw-block-volume/v1)   # v1's own durable root (its --durable-root)
MDISK=$(findmnt -no SOURCE -T /var/lib/sw-block-master)
WDISK=$(findmnt -no SOURCE -T /data/weed)
sudo systemctl set-property sw-blockvolume@v1 "IOWriteBandwidthMax=$VDISK 400M"
sudo systemctl set-property sw-blockmaster "IOWriteBandwidthMax=$MDISK 100M"
sudo systemctl set-property seaweedfs "IOWriteBandwidthMax=$WDISK 400M"
systemctl show -p IOWriteBandwidthMax sw-blockvolume@v1 sw-blockmaster seaweedfs
```

- **When it applies.** The settings apply at once to running units and persist across restarts.
- **One cap per instance.** Set it for each new volume (`sw-blockvolume@v2`, ...).
- **A device that does not exist** is accepted silently and caps nothing. Check the `show` output.
- **`IOWeight=` alone** gives no isolation on a default host. With the `none` I/O scheduler (the default for NVMe and
  SSDs), weights are not enforced unless BFQ or blk-iocost is configured.

Why each process needs its own share:

- **Per volume.** One cap shared by several volume processes is one queue. One volume's writeback burst can hold
  another volume's sync past its 30 s startup window, and that volume then reports `recovery_stalled`. Only the WAL
  fence's zero writes bypass the page cache, and only on Linux with aligned bytes, where the filesystem accepts
  O_DIRECT. Every other write goes through the page cache, and even direct writes wait in their cgroup's queue.
- **blockmaster.** blockmaster writes two things durably before it answers: a volume's first lease grant and a
  primary's store attestation. On a master starved of I/O, those writes outlast the holder's 2 s request, and the
  volume serves nothing until they complete. At format level 1, lease renewals do not write.
- **The filer.** Cuts, snapshots and moves go through it.

## 9. Monitoring

**One check command for a start-up failure.** Run it on the volume's host, with the server id, the filer and that
volume's status address:

```sh
sw-block shell -master 127.0.0.1:9180 -filer 127.0.0.1:18888 -server-id s1 -status-addr 127.0.0.1:9203 \
  -c "cluster.check"
```

Each `FAIL` names its section in [Troubleshooting](troubleshooting.md). On a healthy single host in v1.1.0 it still
exits 1, because of the known FAILs listed below. In v1.1.1, until each holder's first cleaning pass, it exits 1
or 3 (`volume.cleaning` below).

- **Missing flags.** Without `-server-id` (it defaults to the hostname) and `-status-addr`, the holder's checks print
  `not checked here`. Without `-filer`, the filer check prints `not checked here`.
- **One volume per run.** `-status-addr` takes one volume's address. On a host with several volumes, run the command
  once per volume and read that volume's lines: the other volumes' holder checks fail with `/status returned HTTP
  404`.
- **A stopped volume** fails its holder checks (`host.heartbeat`, `volume.lease`, `volume.frontend`,
  `volume.chunkstore`, `volume.cut`, `versions.equal`, and others). Some of the printed cures do not apply. Cluster
  status shows the cluster `blocked` or `degraded` until the volume runs again. A volume deleted in v1.1.0 stays
  `degraded` (section 6). From v1.1.1, a deleted volume reads `deleting`, its checks print `no serving checks apply`,
  and the cluster stays `ok` (section 6, step 3).
- **`volume.cleaning`** after a holder start, in v1.1.0 and v1.1.1, until that holder completes its first cleaning
  pass. The first pass is scheduled `--chunk-maintenance-interval` (1 h by default) after the start; that is the
  nominal schedule, not a deadline, and a pass can take longer or end with an error. Until it completes the
  check reads either way:
  - **FAIL** `no cleaning pass completed since start` while no pass is running: `cluster.check` exits 1;
  - **not checked here** `cleaning in progress since ...` while the first pass runs: with no other FAIL,
    `cluster.check` exits 3.

  A failed pass reads FAIL `last cleaning pass: <error>`, and that one is a fault.
- **No volume left:** every holder check prints `not checked here ... no selected volume evidence`, and
  `cluster.check` exits 3. Only the per-volume checks were skipped: the master and filer checks still run, and a
  real FAIL among them still makes it exit 1.

These FAILs do not mean a fault in v1.1.0:

- **`master.lifecycle`** fails with `workspace move requires an existing RF1 volume` on a correct cluster-spec setup.
  Its printed cure (`blockmaster runs without --lifecycle-store`) does not apply. Check the setup with
  `sw-block ops workspace show --master 127.0.0.1:9180 --volume v1` (exit 0) instead.
- **The holder checks of a deleted volume** keep failing (section 6, step 3).

**Cluster status.** `sw-block shell -master 127.0.0.1:9180 -c "cluster.status -o json"` prints every volume and node,
with its conditions.

- A volume whose holder runs an old binary has a condition with reason `binary_too_old`. It names the server and the
  format level that server reported.
- A node's `last_heartbeat_at` can show blockmaster's last start rather than the latest heartbeat.

**Holder status** comes from the `--status-addr` listener, which is loopback only. Every route needs `?volume=<id>`;
without it the answer is HTTP 400 `missing volume query param`. Every field is in the
[status schema](status-schema.md).

| Route | What it shows |
|---|---|
| `curl -s '127.0.0.1:9203/status?volume=v1'` | health and `FormatLevel`; `NotReadyReason`, `MasterWait` and `RecoveryWait` only while the volume is not ready |
| `curl -s '127.0.0.1:9203/status/recovery-progress?volume=v1'` | `CounterProgressAt`, `LastProgress`, `Stalled`, `AwaitingAuthority`, `FenceBytes`, `ReplayRecords` |
| `curl -s '127.0.0.1:9203/status/durable?volume=v1'` | `CheckpointPersistence` with the reclaim progress (`ReclaimedBytes`, `FlusherPhase`, `LastExtentWrite`) and the fence counters (`FenceZeroed`, `FenceSkips`) |
| `curl -s '127.0.0.1:9203/status/peers?volume=v1'` | replication |

- **`CounterProgressAt`** is the time of the last completed WAL replay record or synced fence slice, and nothing else.
  **`LastProgress`** is the last progress of any recovery phase. An unchanged `CounterProgressAt` alone does not mean
  a stall.
- **`/status/recovery`** exists only on a holder started with recovery enabled. On a standalone holder it answers 404.

**Logs:** `journalctl -u sw-blockmaster` and `journalctl -u sw-blockvolume@<volume>`
([logs and verbosity](operator-guide.md#logs-and-verbosity)).

### What is not yet in the store

Two fields of `GET /status/durable?volume=NAME` say it, both under `Volumes[].Chunk.Stats`:

- `UnprotectedBytes`: the bytes written after the point at which the last successful checkpoint fixed its contents.
  A block written twice is counted twice.
- `UnprotectedSinceNs`: the time of that point, not the time the checkpoint finished. 0 means unknown.

Neither is the size of the next upload. `LastCutFailure`, when present, describes the latest failed checkpoint since
the last one that succeeded. Do not read `DirtyChunks` for this: it can read 0 after a failed checkpoint although a
later one uploads again, a known fault. Measured once: after a checkpoint failed on a full store the status showed
`DirtyChunks` 0 while `UnprotectedBytes` was 6,472,994,816 and `UnprotectedSinceNs` was ten minutes old; the
successful checkpoint after adding capacity and restarting uploaded 4,294,967,296 bytes.

### How often a checkpoint is due

`--chunk-capture-interval` is set for each volume. Three usual values:

| Interval | A checkpoint is due | First one due after a start | Next one due after a failed attempt that sent data, or found no room on the host's disk |
|---|---|---|---|
| `5m` | 5 minutes after the last one ended | within 5 minutes | after 5 minutes |
| `1h` | 1 hour after the last one ended | within 5 minutes | after 10, 20, 40, then every 60 minutes |
| `24h` | 24 hours after the last one ended | within 5 minutes | after 10, 20, 40, then every 60 minutes |

A failed attempt keeps nothing of what it sent, so the waits grow. Any checkpoint that succeeds sets them back to 10
minutes. The timer and the scheduled snapshots of a volume share them.

With the timer enabled, the first timer checkpoint becomes due within min(interval, 5 minutes). With the interval 0
the timer is off.

A restore from the store cannot recover writes beyond its last committed checkpoint; local Flush/FUA durability is
separate. The interval is when a checkpoint is due. It can take longer when the server is busy, its disk is full or the store does not answer; then the unsaved time grows without a
limit. After a restart of a server with many volumes their first checkpoints wait for each other.

- **Before a planned move** of a volume with a long interval, make a checkpoint by command first
  (`sw-block ops chunk cut`).
- **Set an alarm** on how long writes have been unsaved: see the next section.

### How long writes may stay unsaved: the limit and the alarm

`--unsaved-limit L` says how long writes may stay unsaved before the volume raises an alarm. The smallest value is
10 minutes. The interval follows from it: L less the smaller of L/2 and 10 minutes, so that one failed checkpoint has
time for a second try. Give either the limit or `--chunk-capture-interval`. If only the interval T is given, or
nothing, the limit is T and the smaller of T and 10 minutes: 10 minutes for a volume with the default interval. With
the timer off there is no limit and no alarm.

`/status` has it as `unsaved`:

| `state` | Meaning | `alarm` |
|---|---|---|
| `saved` | nothing is unsaved now | false |
| `within` | unsaved for no longer than the limit | false |
| `over` | unsaved for longer than the limit; `reason` has the last failed checkpoint and its time | true |
| `not_known` | the process was started with unsaved writes and does not know how old they are | true when that has lasted for the limit |

`seconds` is the time since the last moment known at which nothing was unsaved, so it is never too small. With
`not_known` it is the time since the volume was opened, and the writes can be older. The limit is an alarm and no
promise: when the store does not answer, the time goes on.

**With one program per server** (`sw-block host`), read `unsaved` in its `GET /list` or `GET /metrics` instead. It asks
each volume's process every 10 seconds and keeps the last moment at which nothing was unsaved when the process ends, so
a process that dies again and again raises the alarm too. `bound` says how good `seconds` is: `at_most`, or `not_known`
when no such moment is known. An answer can be up to 30 seconds old. After a restore or a
new claim the time begins anew with the first answer of the process that serves the new copy; a call that was refused
changes nothing.

A volume that you stopped, and whose last exit record says that all was saved, has the state `stopped` and no alarm;
`reason` has what the record says and since when. It is not called `saved`: a process that was killed writes no record,
and the one before it is still there. The answer of the stop call, and the volume's record in the store, tell what was
saved. After any other end, and when a volume shall run and has no process, the time goes on. A volume that starts after
a long stop can be `not_known` with the alarm until its process answers for the first time.

| Metric | Value |
|---|---|
| `swblock_unsaved_seconds{volume}` | the seconds; no line when they are not known |
| `swblock_unsaved_alarm{volume}` | 1 with the alarm |
| `swblock_unsaved_state{volume,state}` | 1 for the state that the volume is in, 0 for the four others |

A process, or this program together with its volumes, that is started again and again begins `not_known` at 0 each time
and does not raise its own alarm. **So let your monitoring raise one, by its own clock, when a volume was neither
`saved` nor `within` nor `stopped` for longer than L, or when there was no answer for that long.**

### Room in the store

A checkpoint of a volume that is being overwritten fast can send the same chunk more than once, and one checkpoint
has no limit on the total it sends. Allow the store more than one full copy of such a volume, plus what failed
uploads leave. This is advice, not a guarantee of size. What a failed attempt left can stay until a later cleaning
pass that succeeds after the attempt's session has ended, not necessarily the next pass.

When the store is full, a serving volume can go on locally. Check `Chunk.Stats.LastCutFailure.Code` (`remote_full`;
see [What is not yet in the store](#what-is-not-yet-in-the-store)) and add capacity. The timer tries again where it
is on (every 5 minutes by default); a checkpoint started by hand does not: start it again.

**Alarm well before the store is full, and add capacity then.** In current SeaweedFS releases a filer whose cluster
stays full stops answering creates, renames and deletes after about a quarter of an hour
([#14809](https://github.com/seaweedfs/seaweedfs/pull/14809)). Deleting files does not make room any more at that
point. Checkpoints, starts and deletes of volumes wait, and the data on the hosts' disks goes on growing.

### Room on the host

A full host disk stalls every volume on it. If it stays full for some minutes, the guest gets I/O errors and its
file system can go read-only (seen once with a named volume and ext4, after about 2.5 to 3 minutes, which is not a
deadline; the writes that had been acknowledged were kept).

If a write or sync of the local store failed or may have failed, follow
[after a local write or sync error](#after-a-local-write-or-sync-error) first, and do not open the volume again in
this host boot. That no failure was reported does not clear it: guest I/O errors are a warning sign of that case
too, and a failure while serving can come without an `io_error` status. On v1.2.1 a full disk can also end in
`LocalWrites.State` `failed`, which does not clear when there is room again: then follow
[after a local write or sync error](#after-a-local-write-or-sync-error). 1.3 tries the
write of the map again, so a guest that writes only over its own places goes on when there is room; a real error of a
write or a sync is still a fault. Only when the cause is lack of space alone:
free space on the host, and mount the guest's file system again if it went read-only.

**File system of the data directory.** Use XFS. On ext4, any write or sync error of the disk under it, also one that
only another file met, counts for every volume on that file system. Before you restart a volume or the host, follow
[after a local write or sync error](#after-a-local-write-or-sync-error) for all of them together. First check whether
any of them may have reopened in the same host boot: if so, or if you are unsure, do not restart the host, and do what
that section says for this case. Otherwise do steps 1 to 4 for every volume, then restart the host once (step 5), then
do steps 6 and 7 for each volume.

## 10. Typed errors and what to do

**A local write or sync failure overrides every restart advice in this section, exit 75 included.** If a write or
sync of the volume's local store has failed, or may have: stop every automatic retry, do not reopen the volume in
the same host boot, and follow [After a local write or sync error](#after-a-local-write-or-sync-error). If the
volume was already reopened in that boot, or you are unsure, isolate it and report first.

Volume status (`/status?volume=<id>`, heartbeats, cluster status):

| What you see | Meaning | What to do |
|---|---|---|
| `NotReadyReason: lease_not_held`, `MasterWait.Reason: unreachable` | The holder cannot reach blockmaster, so it has no lease and serves nothing. Until its lease expires (about 15-20 s after its last renewal) the old process still reports `Healthy: true`. Then it exits 75 and systemd restarts it 5 s later: the status page is gone for those seconds, the restarted process shows these fields, and the guest reconnects by itself. | Start or reach blockmaster. The volume serves again by itself. |
| `RecoveryWait: awaiting_authority` (recovery-progress `AwaitingAuthority: true`) | Recovery finished, and the volume waits for blockmaster's assignment. The startup window is paused. | As above. |
| `recovery_stalled` | No recovery step completed for a whole startup window. | Look for disk starvation (section 8). The volume serves no I/O and continues once the disk serves it. |
| `binary_too_old` | The holder's binary reads an older format than the cluster's, so it gets no assignment. | Upgrade that host to v1.1 (section 7). |
| `wal_corrupt` | The local WAL failed an integrity check. | Do not delete the store. Collect logs and status, and report it. |
| `io_error` | While starting, the volume could not open or recover its local store: a path or permission error, or a disk error. The process stays up and serves no I/O; its log names the error. | Correct any path or permission problem. Restart the unit during the same host boot only if you can establish that the failure came before any store I/O, that this store has had no write or sync failure during this boot, and that no such failure from an earlier boot is unresolved. A log line that names a path does not show that, and neither does a kernel log without errors. If all of that holds, restart it, for example `sudo systemctl restart sw-blockvolume@v1.service` for volume `v1` (a start does nothing while the process is up). Otherwise do not restart the volume: follow [after a local write or sync error](#after-a-local-write-or-sync-error). |
| `missing_local_root` (exit 78, v1.1.3; before, 75 `assignment_timeout`) | HEAD names this holder at its own epoch, but its local root is empty: a wrong or unmounted data directory, or lost data. | Check the mount and the data directory, then start the unit again. Only if the data is gone, run the forced move: it records the lost range. |
| `disk_refused` (exit 78) | `--disk-root` does not show the disk that `--disk-permit` names, the permit is missing or another one, or the volume's directory holds a link, a mount or a file that others may write. The detail says which. The record was not written by this start. | Mount the right disk, or correct what the detail names, then start again. Do not restore before you know which disk is there. |
| `disk_unknown` (exit 75) | The mark, the permit or the volume's directory could not be read, or somebody else holds the permit. | Look for disk errors, then start again. |
| `store_format_newer`, `head_newer_version` (exit 78) | A later version wrote the store or HEAD. | Run the later version. The unit does not restart after a final exit. |
| `head_fenced` (exit 78) | The volume's HEAD is no longer the one this process published: another process took the volume over, or the filer lost acknowledged HEAD updates (for example, its host lost power without the fsync rule). | Check that no other process serves the volume, then restart it. After a filer loss, the restart publishes its local data again if HEAD still names this process's claim. Snapshots confirmed after the filer's last durable point may be gone, and later generation numbers repeat earlier ones, so take a new snapshot and do not compare by generation across the restart. If the restart is refused with "local root is from an earlier claim", the directory may still hold acknowledged writes that the volume lacks, for example after a forced move, or after the filer host lost power or crashed and rolled back past this host's claim. Whatever the cause, keep the directory, moved aside under a new name, and report it. Delete it only after you have confirmed that it holds no acknowledged writes that the volume lacks; verifying the volume alone does not show that. |
| `opening_stopped` (exit 75) | This process's opening write (its claim or restart) was refused or its answer is unknown, so it stopped without serving. | A volume with a unit: nothing to do, the unit starts it again, and the next process opens by its own write. A named volume: `sw-block host` starts it again; without that program your platform starts it again by name, and spaces and bounds its own attempts. If it repeats, check the store and the record (section 8). |
| `store_not_synced` (exit 78) | The store's rule for the path of a named volume's record does not fsync, so this start did not claim the volume: a power cut of the store could take the claim back. This try sent nothing. | Set the rule: `weed shell`, `fs.configure -locationPrefix=PATH -fsync=true -apply` with the volumes' path, and take away a narrower rule that turns it off. Then start the volume again. |
| `store_sync_unknown` (exit 75) | The store did not say within 5 s whether it syncs the record of a named volume that this start had to claim. This try sent nothing. | Nothing to do if the store comes back: the next start asks again. On SeaweedFS 4.57 a full store cannot answer: add capacity, or use 4.58 or later. |
| `named_record_absent` (exit 75) | A named volume's process started again on this host (its local copy is here) read its record ABSENT: an unknown, not a refusal. Nothing was created, seeded or claimed. | `sw-block host` starts the volume again; without that program your platform starts it again by name, and spaces and bounds its own attempts. Nothing else to do if the store comes back: the next start reads again, and the last exit names the last read. A first opening (no local copy) with an absent record is `named_open_refused` instead.
| `binding_lost` (exit 75) | A named volume's process lost its binding while it ran (a store answer refused its write, or the record was taken). | `sw-block host` starts the volume again; without that program your platform starts it again by name, and spaces and bounds its own attempts. The opening serves only where the record still names this host and copy and the local copy is not behind, else it ends with `opening_refused`. If it repeats, read the last exit's reason (section 8).
| `stop_not_committed`, `stop_outcome_unknown` (exit 75) | A named volume's polite stop (TERM): its final cut has 20 s from the signal and did not commit everything it acknowledged (not committed), or its answer is unknown. A successful Flush covers prior writes; successful FUA covers that write. | Start it again by name on this disk, unless a write or sync of its local store has failed or may have: a polite stop after such a failure can end this way too, and then nothing is started in this host boot ([After a local write or sync error](#after-a-local-write-or-sync-error)). Never discard the disk after an exit that is not 0. With much unpublished data, cut first (`sw-block ops chunk cut`), then stop. What is not yet in the store: see [What is not yet in the store](#what-is-not-yet-in-the-store). |
| `opening_refused` (exit 78) | A named volume's opening is refused for good: the record is not at the version this start names, or it names another copy of this host (a replaced disk, or a copy made while the data disk was not mounted: [look for it first](#a-named-volume-on-its-own-data-disk-is-the-disk-mounted)). | The unit does not restart it. Start it again with the version the record holds now (a fresh authorization); a record naming another host or another copy means the volume is held there: leave it there, or pause it where it is held and start it with the paused version. **Another holder alone never justifies a restore**: a restore is only for a holder that is gone and fenced ("A named volume whose holder is gone: the restore", below). A root that IS the record's copy under another host name is told so and is started by name as the record's host; a published image never opens. |

Holder process exits from v1.1.3 also attempt a [last-exit JSON record](holder-exit-record.md) in the resolved state directory, with the same fields on the unit's final journal line. It is best effort within one second, never fsynced, and never used by startup; a missing or stale record gives no reason for the current invocation.

`sw-block` commands. The JSON answer carries a typed `code` or `reason`. ordinary definite `ops chunk` refusals exit 1; server argument refusals exit 2, authentication rejections 5, and local credential/configuration failures 78. A possibly admitted unknown answer exits 3, except incomplete verify uses 1 so it cannot be mistaken for completed findings; retryable unknown answers from `ops volume create` and `ops volume resolve` retain exit 75 under their documented same-operation rules. These two commands also retain exit 78 for server argument (`InvalidArgument`) and authentication/authorization (`PermissionDenied` or `Unauthenticated`, including certificate rejection) refusals, instead of the general exits 2 and 5. Local argument parsing still exits 2. See the [full compatibility table](releases/v1.1.2.md#full-exit-code-inventory).

| Code or reason | Seen from | Meaning | What to do |
|---|---|---|---|
| `FORMAT_HOSTS_TOO_OLD` (exit 2, `--json`) | finalize | A holder of a volume reports an older format. | Upgrade or move each host in `hosts`. |
| `HOST_HOLDS_WORK` (exit 2, `--json`) | retire-host | The host still holds the volumes named. | Move or delete them first. |
| `BINARY_TOO_OLD` | move preview | The move target runs an older binary. | Upgrade the target, or choose another. |
| `SIZE_REQUIRES_FORMAT_LEVEL_1` (exit 78) | `ops volume create` | A volume above 256 GiB before the finalize. | Finalize (section 7), or use a smaller volume. (From the cluster spec, this is a blockmaster log line, section 3.) |
| `LIFECYCLE_STORE_NOT_CONFIGURED` (exit 78 from `ops volume create`) | `ops volume create` (stderr token `reason=<code>`); `ops chunk restore` (JSON `reason`) | blockmaster runs without `--lifecycle-store`. | Start blockmaster with `--lifecycle-store` (section 3). |
| `VOLUME_ID_RESERVED` (exit 78 from `ops volume create`) | `ops volume create` (stderr token `reason=<code>`); `ops chunk restore` (JSON `reason`) | A delete holds the name, or the volume was deleted: a deleted id is never reused. | Use a new name. |
| `REPLICATED_NEEDS_PRODUCT_LOOP` | the CreateVolume RPC's gRPC error detail (`ErrorInfo` reason), for a volume with more than one replica | `--lifecycle-product-loop-interval` is 0: only that loop binds and promotes a replicated volume. | Set the interval (for example `100ms`) and restart blockmaster. |
| `REPLICATION_FACTOR_MISMATCH` | the CreateVolume RPC's gRPC error detail (`ErrorInfo` reason), for a volume with more than one replica | Its replica count differs from blockmaster's `--expected-slots-per-volume`: one replicated factor per cluster. | Create it with the cluster's replica count. |
| `RESTORE_SOURCE_NOT_READY` | `ops chunk restore` (JSON `reason`) | The restore's source volume is unknown, or its store is not created yet (not store-ready). | Retry after the source is store-ready. |
| `RESTORE_REPLICATED_UNSUPPORTED` | `ops chunk restore` (JSON `reason`) | The source or the target has more than one replica: restore supports single-replica volumes only. | Restore from, and into, a single-replica volume. |
| `bad_request` naming the unexpected arguments (exit 2, from 1.2) | every `ops chunk` command | A word that is not a flag was given. Before 1.2 the flags after such a word were dropped in silence and the command ran without them (for example on the default `--chunk-path`, or a detach without `--frozen`). Now nothing is read or sent. | Remove the word, or quote the value it belongs to. |
| `deadline_exceeded` (retryable) | verify and others | The window or deadline passed: a verify pass stopped without progress. | Retry. If it repeats, look for a slow filer or a starved disk. |
| `remote_unavailable` (retryable) | holder calls; from v1.1.1 every `ops chunk` command that contacts a filer or master | Proven unsent failure, or a definite server answer that permits retry: exit 75. A possibly admitted failure is `outcome_unknown`, exit 3 (incomplete verify: 1); a non-retryable typed `remote_unavailable` exits 1. | Restore connectivity. For an unknown answer, replay the original request id or poll/read the original operation; never start another non-idempotent operation. |
| `internal` | `ops chunk` commands with `--chunk-filer` | v1.1.0 only: also what an unreachable filer gives, and `ops chunk verify` and `ops chunk snapshot-delete` instead answer `bad_request: ... needs exactly one filer ... connection refused` (exit 2) after 30-60 s. From v1.1.1 these are `remote_unavailable`. | Check the filer address and that the filer runs, then retry. |
| `not_admitted` | restore | The target is not in the cluster spec. The printed cure (`--lifecycle-product-loop-interval`) does not apply to this setup. | Add the target without `size_bytes` and restart blockmaster (section 5). |
| `not_admitted ... live until <time>` | volume-delete | The volume's lease horizon has not passed. The answer's `retryable` field says which case applies: `true` (exit 75) means nothing serves the volume and only the old lease has to run out, before or after the delete is admitted; `false` (exit 1, "stop the volume first") means a serving holder still holds the lease, so the delete was not admitted. | `true`: repeat with the same request id after that time. `false`: stop the holder (section 6, steps 1 and 2), then repeat (section 6). |
| `outcome_unknown` (retryable, exit 3; v1.1.2) | snapshot admission; non-plain detach | `HTTP 409 body is unusable`: the answer was cut off, unreadable, malformed or too large to relay. HTTP 409 alone cannot establish non-admission or that nothing was applied. | Snapshot: keep the same request id and original parameters, including absolute expiry; see below. Non-plain detach has no request id or handle: keep the writer stopped and inspect the original holder's HEAD/logs for a confirmed seal or abort; unresolved evidence requires investigation. |
| `unsupported_api_version` (non-retryable, exit 3) | initial cut or plain-detach observer reply | A readable malformed or unsupported-version answer does not establish the operation's outcome. | If a handle was already printed, query that handle. Without one, cut can be repeated for a later durable point (not proof of the original cut); for detach, keep the writer stopped and establish the original seal or abort from HEAD/logs before proceeding. |
| `remote_full` | cuts, snapshots | The chunk store has no space, including when the cut also exhausts its progress window. | Add capacity, then retry. What is not yet in the store: see [What is not yet in the store](#what-is-not-yet-in-the-store). |
| `cut_stalled` | cuts | The progress window expired without a full-store cause. The window is `--timeout` for a checkpoint started by hand (60 s by default), and 5 minutes for one that the holder starts. It is the holder's own answer; a command that lost sight of the holder says `outcome_unknown`. A full store is reported as `remote_full` instead. | Check store reachability and progress; for a full store, follow `remote_full` above. |
| `queue_full` | cuts, snapshots | Reclamation work must drain before another producer publishes. | Retry later. |
| `format_level_below_head_version` | cuts, in the holder log | The holder still runs at the format level it attached at, from before the finalize. | A v1.1.1 holder adopts the finalized level at its next lease renewal; restart a v1.1.0 holder (section 7). |
| `no_progress` (retryable) | snapshot, snapshot-delete | The operation has not settled: a snapshot stalled (for example right after a finalize, section 7), or a snapshot delete's work did not finish in this call. Retrying a snapshot with the same request id settles it, which can take several minutes. | For snapshot, keep retrying with the same id. For snapshot-delete, every run prints its own line `chunkstore: metadata change guard:`, and the first run also prints `snapshot-delete NAME@G request id ...`. Repeat it with the same request id and `--gen G` only if all of these hold: the volume's holder reports `metadata_guard` `filer_chunk_condition` in its `/status/chunk`, and so did every holder process of this volume since the first run; no run of this delete came from a v1.1.1 `sw-block`; every run so far printed `filer_chunk_condition` (SeaweedFS 4.41 or later). Otherwise, or as soon as a run prints `page_reread_only` or no such line, do not repeat it by hand: a resume can stop the volume's snapshot deletes and cleaning (see the snapshot delete known issue in the [v1.1.2 notes](releases/v1.1.2.md)). Without `--gen` a repeat whose original receipt has retired resolves NAME again and can delete a newer snapshot of the same name. |
| `snapshot_has_dependents` (exit 1) | snapshot-delete | A restored volume depends on the snapshot. Not retryable: retrying does not help until that volume is deleted. | Delete the dependent volume first (section 6), then run the same command with the same request id; or keep the snapshot. |
| `layout_busy` (retryable, exit 1) | snapshot-delete | `layout: another transaction is open`: an earlier snapshot delete on the same volume waits for its cleaning pass, which can take up to `--chunk-maintenance-interval` (1 h). | An earlier delete of this volume is waiting for its cleaning pass. Wait for that pass, then follow the `no_progress` row above: repeat with the same id only under its conditions. If `layout_busy` persists after a cleaning pass, the volume may have the stuck record described in the snapshot delete known issue in the [v1.1.2 notes](releases/v1.1.2.md); repeating does not clear it. |
| `delete_intent_stuck` (exit 1) | snapshot-delete | `layout: the published delete intent's page is gone: intent NAME@GEN, page HASH`: an earlier snapshot delete published its cleaning record, and SeaweedFS no longer has that record's page. This is the stuck record of the snapshot delete known issue in the [v1.1.2 notes](releases/v1.1.2.md). Not retryable. | Do not repeat the delete: repeating does not clear it. Take no destructive step: do not delete, move or edit the volume's metadata or objects by hand. The volume's snapshot deletes and cleaning stay blocked until the record is repaired; its data and other snapshots stay readable. |
| `outcome_unknown` | various | The request may or may not have taken effect. | See below. |
| `snapshot_exists`, `snapshot_limit` | snapshot | The name is taken, or there are too many snapshots. | Use another name, or delete old snapshots. |
| `snapshot_not_found` | restore | No snapshot has that name. (To see it, you need a target in the spec; there is no need to provoke it.) | Check `ops chunk snapshots`. |
| `not_found` (v1.1.0), `snapshot_not_found` (v1.1.1) | snapshot-delete | No snapshot has that name. | Nothing to delete. |
| `snapshot_deleting` | snapshot, restore | The snapshot is being deleted. | Wait for the delete. |
| `target_exists` | restore | The target already exists: an entry with `size_bytes`, or another restore request's target. | Use a new target name (a deleted name is never created again). |
| `volume_not_found` | volume-delete | No volume has that name. | Check the name. (A spec entry backed out before a restore, section 6.) |
| `geometry_mismatch`, `not_chunk_volume`, `invalid_name` | restore, snapshot | The target or the name does not fit. | Correct the command. |
| guests refusal (exit 2) | `volume stop` | A guest is still connected. | Unmount, disconnect (NVMe or iSCSI), and stop again (section 4). |
| `exists with other settings` and `pass --replace` (exit 1) | `volume start` | The volume's settings file has other flags. | Use the same flags. To change them, stop the volume first (section 4), then start it with `--replace`. |

**After an unknown outcome.**

- **Commands with `--request-id`** (`ops chunk snapshot`, `snapshot-delete`, `restore`, `volume-delete`,
  `ops workspace move` with or without `--clean`, and `ops workspace force-move`): repeat the command with the same
  request id and unchanged original parameters until it answers (for snapshot expiry, see below). The answer settles what happened. This can take several minutes. Exception: repeat an interrupted `snapshot-delete` only under the conditions in the `no_progress` row, and always
  with `--gen G` from the first run's `snapshot-delete NAME@G` line. Otherwise do not repeat it by hand.
- **Snapshots with `--expires`:** the first run prints the absolute expiry it fixed, with the request id
  (`request id R: this attempt's absolute expiry is N`). Re-running that relative duration computes a new absolute
  `expiresAtNs` (its own printed value is that attempt's, not the original's), so the holder
  refuses the same request id as a changed request (`operation_conflict`, exit 1), and the command names the replay to
  run. For a replay, replace `--expires` with `--expires-at-ns N`, using the first run's printed value and all the other original
  parameters. If it was not recorded, read the holder's snapshot list
  (`GET http://STATUS_ADDR/chunk/snapshots?volume=VOLUME&prefix=NAME`): the entry named NAME whose `operationID` is the request id
  carries that request's `expiresAtNs`. Or use `ops chunk show --master MASTER --volume VOLUME --chunk-filer FILER
  --chunk-path CHUNK_PATH` to read the named entry under `head.Snapshots`; only when its `Meta.Operation.id` matches the
  original request id may you take its `Meta.ExpiresNs` as that request's expiry. If the matching published entry is
  absent and the absolute value was not saved, do not invent one or repeat `--expires`: preserve the request id and
  diagnostics for investigation. A missing list entry does not prove non-admission. For future commands that may need
  replay, choose and record `--expires-at-ns` before the first attempt.
- **Non-plain detach** has no request id or handle. Keep the writer stopped and the original holder running while
  inspecting its HEAD and logs for a confirmed seal or abort. Do not interpret a new detach's answer as the original
  outcome; if neither outcome can be established, preserve diagnostics for investigation. After one that timed out,
  disconnect the guest before you try again, also if the volume serves again.
- **`ops chunk cut`** has no request id. Repeat the cut: a later cut gives a later durable point. It does not tell you
  whether the earlier cut committed; for that, check the volume's snapshots and its last cut in status.
- **`volume stop`**: run the same `sudo /usr/local/bin/sw-block volume stop <volume>` again. Before its cut succeeds
  the unit keeps running. A stop that printed `not released` or `release not confirmed` has stopped the unit; running it again reads
  blockmaster's lease record and gives the final answer (released, moved, or the lease ended without a release).

Exit codes differ per command, and each command's `--help` states them. Most commands use:

- **0** done;
- **1** failed;
- **2** usage or refused;
- **75** transient (retry);
- **78** final (do not retry).

### A named volume on a data disk of its own

A data disk that is not mounted looks like an empty one, and a volume's process would create the volume in the empty
place. Two flags prevent that: `--disk-root PATH --disk-permit FILE,NUMBER`. `PATH` is the disk's mount point;
`--durable-root` lies at or below it; make that directory on the disk before the first start.

- On the disk, `PATH/sw-block-disk.json`: `{"format":1,"id":"ID","server":"NAME","serial":"SERIAL","number":"NUMBER"}`.
- On another disk of the server, the permit `FILE`: `{"format":1,"id":"ID","serial":"SERIAL","number":"NUMBER"}`.
  Mark and permit have the same number: a new one in both each time you give the disk to a server. All these values are
  strings.
- Both files belong to root or to the user of the process, group and others may not write to them, and neither is longer
  than 64 KiB. Otherwise the process refuses them.
- Keep the permit in a directory that only the one who gives and takes disks may change. The process does not check that
  directory, and the permit's own mode does not stop somebody else from putting another file in its place. Whoever
  writes, replaces or removes a permit holds the exclusive lock on it first.

The process starts only if id, serial and number of the two files agree and the number is the one given. It locks the permit
(shared) until it ends: take the exclusive lock before you remove the permit and unmount the disk. That is a step for this server only: it takes
nothing away from another server. Never write an old number again. The flags need Linux 5.8.
Mount the disk with `nosuid,nodev`. In a unit with `ProtectSystem=strict`, name `PATH` in `ReadWritePaths=`, not only a
directory below it: that directory can become a mount of its own, and the process refuses one.
Also put `RequiresMountsFor=PATH` in the unit and the disk in `/etc/fstab`, so that a slow mount is waited for.

`PATH` must be the root of a mounted file system: a directory on another disk, a bind mount of a directory, and a
btrfs subvolume are refused. **The process does not know which device it is:** another mounted disk with a copy of the
mark, or a cloned disk, passes. Compare the serial of the device with the permit's before you start the volume.

**The volume's directory belongs to its process.** While it runs, change nothing in it and mount nothing below it: the
process looks at its files once, at the start, and refuses links, mounts and anything that group or others may write.
The same holds for each directory from `PATH` down to it, and each belongs to root or to the user of the process. Never
rename, move or replace one of them while a volume below it starts or runs, also not as root: the process cannot see it.
Its log says once under which `/proc/self/fd/N` it holds that directory; later messages can name files that way.

If the disk goes away while the process starts, the record can name this volume's copy although the start failed. The
copy is whole on its disk: mount the disk and start again. **Do not restore because a disk is not there:** a restore
goes back to the last checkpoint.

### A named volume on its own data disk: is the disk mounted?

A data disk that is not mounted looks like an empty one. With `--disk-root` and `--disk-permit` (the section before)
the process checks the disk and refuses the start with `disk_refused` when it is not there. Without them the product
does not check it: it makes a missing durable root itself.

- **A paused (detached) volume started then is created on the system disk**, under the mount point, and serves. Its
  new writes are there. When the data disk is mounted later, it hides them.
- **A live volume started then is refused** (`named_open_refused`, exit 78): there is no local copy to be seen.

So, without the two flags, in the unit your platform writes for a volume whose durable root is on its own disk, wait
for the mount and check it, and list the disk in `/etc/fstab` (the first line only waits for mounts the system knows).
For a disk mounted at `/data`:

```ini
[Unit]
RequiresMountsFor=/data

[Service]
ExecStartPre=/usr/bin/mountpoint -q /data
```

**A start says that there is no local copy, or that this is not the record's copy: look before you restore.**

1. Stop the volume's unit and keep it from starting again, also after a reboot, until you are done. Check that its
   process is gone.
2. Show the record: `sw-block ops chunk named-restore-show --name NAME --chunk-filer FILER`. It writes nothing. Note
   `id`, `holder` and `copy_id`. The copy is a directory named `id` below the durable root of that holder.
3. Compare this host with it: is this the holder's host, is the `--durable-root` the one the volume always had, is
   its disk mounted, and is it the right disk (`findmnt /data`, `lsblk -f`)?
4. Look under the mount point as well: a copy is there if the volume was started while the disk was not mounted.
   Unmount the disk for this only after you have stopped everything else that uses it, other volumes included, and
   only when it can be unmounted normally: never by force and never with `umount -l`.

**A copy you did not find is not proved lost.** Another disk, another durable root, or a disk that was moved to
another machine leaves all these places empty while the copy is intact. Restore only when you have confirmed in
another way that the disk or the host is lost, or that the copy has a known local fault, and the holder is fenced
(next section).

If you find it, start the volume by name on it, with the same `--durable-root`: the record's copy starts and another
one is refused. A copy under the mount point holds the newest writes. To bring it back to the data disk, start it
there, pause it (`sw-block ops chunk detach`), which answers with the paused version `ID,GEN`, stop its unit, mount
the data disk, and start the volume by name with `--at ID,GEN` of that answer on a fresh `--durable-root`.

### One program per server starts the named volumes

`sw-block host` takes data disks, starts and stops the named volumes of one server, and lists them. After a reboot the
volumes that should run come back by themselves. It needs Linux 5.8, systemd and root; the volumes run as an
unprivileged user, each in a unit of its own that is no file.

1. Install `sw-block.tmpfiles.conf` (section 1), and in `/etc/tmpfiles.d/sw-block.conf` give `locks` and `guard` to the
   user of the volumes. **Only the boot makes `/run/sw-block/guard`**, except here, before the first volume runs: a
   guard in it says that a volume did not close its local store, and an empty place made anew says that all did. The
   same holds for `/run/sw-block/host`, the notes of the program itself, which stays root's. If one is gone, reboot; do
   not run `systemd-tmpfiles --create` for it.
2. Write `/etc/sw-block/host.json`, owned by root, mode 0600:

   ```json
   {"format":1,"server":"s1","user":"sw-block","blockvolume":"/usr/local/bin/blockvolume",
    "chunk_filer":"FILER:18888","chunk_path":"/swblock/chunks","listen":"127.0.0.1","ports":[21000,21999]}
   ```

   `chunk_filer` is the filer's gRPC address. `chunk_path` is the path that has the store's sync rule
   ([the store](#durability-depends-on-seaweedfs-keeping-acknowledged-writes)); with another path than this one, give it as
   `--chunk-path` to every `sw-block ops chunk` command too. Do not change it when there are volumes. `listen` is the address at which hosts find the volumes; one that is not
   loopback opens NVMe/TCP to that network, without any authentication unless `--nvme-login` is set. Each volume keeps four ports of the range.
   `reserve_bytes` may be there too: the room of each data disk that no new volume takes. Without it the reserve is 5 GiB
   and 3 percent of the disk. It holds what is written beside the volumes' own files, among it the side file of a save.
3. Make each data disk ready. **This erases the device:** check its name with `lsblk -f` first.

   ```sh
   DEV=/dev/<the data disk>
   sudo mkfs.xfs "$DEV"
   sudo mkdir -p /srv/d1
   echo "UUID=$(sudo blkid -s UUID -o value "$DEV") /srv/d1 xfs nosuid,nodev 0 2" | sudo tee -a /etc/fstab
   sudo systemctl daemon-reload && sudo mount /srv/d1 && findmnt /srv/d1
   ```

   If a service prepares the data disk at boot, write `nofail,x-systemd.requires=THAT.service` there. Without `nofail`
   systemd can drop `systemd-tmpfiles-setup` to break the cycle, and then no volume starts (`guard_unknown`).
4. Install the unit and start it, now and at every boot:

   ```sh
   sudo install -m 0644 deploy/systemd/sw-block-host.service /etc/systemd/system/
   sudo systemctl daemon-reload && sudo systemctl enable --now sw-block-host
   ```

**From then on no named volume is started by hand on this server:** `blockvolume` refuses it (exit 78,
`started_by_hand`). Do not move `host.json` away to get around that: the volume would run beside a wish that says
something else. Never start `blockvolume --wish` by hand either: the process relies on the program for what it cannot see,
such as whether the disk's permit is safe.

**Make a template on a server on which `sw-block host` does not run:** start its volume by hand, write it, detach it and
publish it. The program has no call for that. New volumes from a published template can then be made and started on every
server.

The door is HTTP with JSON on `/run/sw-block/host.sock`, for root only: `curl --unix-socket /run/sw-block/host.sock
http://host/list`.

| Call | Body | Answer when done |
|---|---|---|
| `POST /take-disk` | `{"path":"/srv/d1","id":"d1"}` | `taken`, with `holder`: the id, a colon, and 16 characters of a number drawn for this disk. New volumes on the disk have this holder's name in their records, so two servers whose disks have the same id are told apart. A volume keeps the name it was created with. The disk is mounted and empty. Use XFS. Whether every failed sync of a directory is noticed was not settled for ext4. A disk that tells no serial needs `"no_serial":true`; then a copy of the disk is not found out |
| `POST /start`, the first one | `{"volume":"ID","seen":0,"disk":"d1","name":"NAME","at":1,"args":[...]}` | `serving`, with `address`. `at` is the generation of the volume's record |
| `POST /start`, later | `{"volume":"ID","seen":N,"again":true}` | `serving`. It only starts the copy that is here |
| `POST /start`, a restore | `{"volume":"ID","seen":N,"disk":"d1","name":"NAME","args":[...],"restore":{"at":7,"history":2,"from":"HOLDER","fenced":"off"}}` | `serving`. For a volume whose server is gone. `N` is its number in the `list` of this server, 0 only if it is not in it. See below |
| `POST /stop` | `{"volume":"ID","seen":N}` | `stopped`: no process of it is left. `covered` is `yes` if the process that this call ended saved everything in the store before its end, else `not known`, and `detail` says why: it was killed, its last save failed (an earlier one can still have had everything), it ended for another cause, none was there, or the disk did not give its record within 5 s. **Read the volume's record before you go on**: a claim or a restore that was on its way can still land |
| `POST /attach` | `{"volume":"ID","seen":N,"expect":"RIGHT","host":"LABEL"}` | `attached`, with `right`, `hostNQN`, `hostID`, `address`. See below |
| `POST /save` | `{"volume":"ID","seen":N,"right":"RIGHT"}` | `saved`, with `right` |
| `POST /wake` | `{"volume":"ID","seen":N,"right":"RIGHT","host":"LABEL"}` | `woken`, as `attached` |
| `POST /agentsync` | `{"volume":"ID","seen":N,"right":"RIGHT"}` | `in_store`, with `position`: everything that was written before the call is in the object store. See "The agent asks for a save" below |
| `POST /release-hold` | `{"volume":"ID","hold":"HOLD","sentence":"WHAT WAS FOUND AND DONE"}` | `released`: the volume may be opened again. See "A volume whose disk failed" |
| `POST /drop-copy` | `{"volume":"ID","copy":"COPY","give_up":true}` | `dropped`: the copy of a stopped volume is taken away. See "An old copy". With `volume` alone, for a volume that was deleted: `removed`. See "After a volume was deleted" |
| `GET /list` | | all disks, each with its `holder`, and all volumes, as last seen, each with `unsaved` and with `status_address`, the address of its process on this server. It waits for nothing. `"held":true`: the volume's disk failed, or nobody can say; `hold` is the mark of that fault, for `release-hold` |
| `GET /metrics` | | how long writes have been unsaved, for each volume, as text for Prometheus |

`seen` is the volume's number as you have seen it last, 0 if there is none. `list` shows it as `n`, and so does each answer that knows it. Each change makes the next number, and a call
with another number is refused, so a call that comes twice or late does nothing: read `list` and decide again.

**One volume, from its create to its disk on a host.** As root on the server. `FILER`, the names, the size and the port are
examples; `ID`, `GEN` and `N` are words for what the answers say. Go on to the next command only after the answer that is named.

1. The disk, once for each. The answer is `taken`:

   ```sh
   curl -sS --unix-socket /run/sw-block/host.sock http://host/take-disk -d '{"path":"/srv/d1","id":"d1"}'
   ```

2. The volume. The answer is `CREATED`, with `id` (`ID` below) and `gen` (`GEN` below). `EXISTS` means that a volume of
   this name and size is there already, perhaps somebody's: do not start it, take another name.

   ```sh
   sw-block ops chunk named-create --name n1 --size-bytes 10737418240 --chunk-filer FILER:18888
   ```

3. Its start on this disk. The answer is `serving`, with the volume's number `n` (`N` below):

   ```sh
   curl -sS --unix-socket /run/sw-block/host.sock http://host/start -d '{"volume":"ID","seen":0,"disk":"d1","name":"n1","at":GEN,"args":["--nvme-subsysnqn","nqn.2026-12.example:n1","--attach-rights","--nvme-login","--chunk-control-endpoint"]}'
   ```

4. The attach. The answer is `attached`, with the address and the login. It has the secret of the login: do not keep it in a
   log.

   ```sh
   curl -sS --unix-socket /run/sw-block/host.sock http://host/attach -d '{"volume":"ID","seen":N,"expect":"none","host":"vm-a"}'
   ```

After any other answer, or none, read `list` and go on by the tables below.

`expect` is `none` for the first attach of a copy, later the `right` that `list` shows. Then connect the host with
[the line for the login](#a-login-for-hosts-on-a-storage-network): `address` is `IP:PORT`, `-a` takes the first part and `-s`
the second. How the device is found by its NQN: the first block in step 5 of the
[quick start](../README.md#quick-start). The second block there formats only a disk of 2 GiB, the size of that trial.

| Status | `outcome` | What it means |
|---|---|---|
| 200 | `serving`, `stopped`, `taken`, `released`, `dropped`, `removed`, `attached`, `saved`, `woken`, `in_store` | done |
| 202 | `at_work` | it goes on; read `list`, or call again with the present number |
| 400 | `refused` | the call is not understood |
| 409 | `refused` | nothing was changed; `reason` says why, and the number is the old one |
| 409 | `down` | the wish stands with its new number and the process has ended; `reason` says why |
| 503 | `not_known` | the new wish is seen and perhaps not safe on the disk. No number is told, no unit is started or stopped. The program goes on trying; read `list` until it shows a number, and call again with that one |
| 409 | `not_done` | attach, save, wake: the volume's process said no; `reason` is its code. After a save that is not done the right can have ended. Send the same call again only if `"again":true` is there. For `agentsync` see "The agent asks for a save" below |
| 503 | `not_known` with `attach_not_answered`, `save_not_answered`, `wake_not_answered`, `agentsync_not_answered` | the process did not answer, or not in a form that the program knows. Nothing is sent again |

**Attach, save, wake and agentsync** need a volume with `--attach-rights` and `--chunk-control-endpoint`. The program passes them to
the volume's own process, once, and keeps nothing of the answer. What they mean is said at
"Sleep with memory" and at the attach of a named volume.

- **Only an answered save may be woken.** `list` shows `right` and `door` of a volume that serves, as last seen. That is
  for the eye: `saved` there is no answer to a save.
- **An answer that was lost:** throw the memory image away. Read `list`, attach with the `right` it shows as `expect`, and boot.
- The program waits 30 s for the process. Before that a call waits for its turn behind other calls for the same volume, so
  wait longer than 30 s for its answer. A `stop` waits in the same way, and has no promised end while the kernel holds the
  volume's process: it answers `at_work`.
- A process that was restarted, other than [as planned](#a-planned-restart-while-the-vm-stays), knows the right, and it has ended: a save answers `right_not_alive`, a wake `not_saved`, and
  an attach with that right is done. The VM boots.
- **While the disk does not answer a sync or a write,** these calls still reach the process. `/status` does not answer then.
  That means not known, not down: do not end a process for that alone. If the program itself was started meanwhile, `list` shows
  the volume as `starting`, without its door, until the disk answers. The program also needs the wish on that disk: if it cannot
  be made safe, the answer is `not_known` with `wish_not_safe`, and nothing was sent.
- `hostNQN` and `hostID`, and `dhchapSecret` of a volume with `--nvme-login`, are what the host logs in with. They stand in
  this one answer; do not log it. If it was lost, attach again: nothing shows them a second time.

**A restore** takes a volume whose server is gone from its last checkpoint. Everything that was acknowledged after that
checkpoint is given up. Read [the restore](#a-named-volume-whose-holder-is-gone-the-restore) first; it says when a restore
is right and what is lost. Then, in this order:

1. Read the record: `sw-block ops chunk named-restore-show`. `at` is its generation, `history` its history, `from` its holder.
2. **After that** read that the old server is switched off, and that nothing starts it again. It stays off until the restore
   has landed. `"fenced":"off"` is your word for it; the program does not look. No other word is taken here.
3. Send the call, on a server whose disk has no copy of the volume from before.

- **`serving` says that the copy on this disk serves,** and not that this call restored it: the record shows that, with a
  history one higher than you gave and this disk as its holder.
- **There is no way to call a restore back.** Once it was sent it can land later, also after `stop` was answered. Then the
  volume belongs to this disk and nothing serves: `again` starts it. Go forward, or read the record again before you decide.
- After `at_work`, or when the program or the server went down meanwhile: send the same call with the present number. It goes
  on in the same copy. The program never restores by itself.
- After `not_at_restore`, `refused` or `down`: begin at 1, also because an earlier restore can still land. Never change a number by hand.

**All volumes of a lost server.** `take-disk` and `list` tell each disk's whole name (`holder`, for example
`d1:7f3a91c2e05b4d66`). Write down for each server which names it has, and for each volume its id and the arguments of its
start: no record knows them. When a server is lost:

```
# on the target, the server of disk d7
curl -sS --unix-socket /run/sw-block/host.sock http://host/list > target.json
sw-block ops chunk recover-plan --chunk-filer FILER:18888 --holder d1:7f3a91c2e05b4d66 [--holder ...] \
  --to-disk d7 --target-list target.json --volumes volumes.json --names-from-take-disk --out plan.json
# NOW read that the server is switched off, and that nothing starts it again
sw-block ops chunk recover-plan --from plan.json --checked-off > calls.json
```

`calls.json` has to hold calls: an answer without calls is no plan. Send them **one at a time**, as root on the target:

1. Look at `list`: its `server` is the `server` of `calls.json`. If not, you are on another server: send nothing here.

   ```sh
   curl -sS --unix-socket /run/sw-block/host.sock http://host/list | jq .server
   jq '.server, (.calls | length)' calls.json
   ```

2. Send one call. The first is `[0]`, the next `[1]`:

   ```sh
   jq -c '.calls[0]' calls.json > call.json && cat call.json
   ```

   Its `disk` is a disk of this server, `here` in `list`, and the one that you want. Then:

   ```sh
   curl -sS --unix-socket /run/sw-block/host.sock http://host/start -d @call.json
   ```

3. Read the answer. After `serving` read the record of the volume, by the `name` in the call:

   ```sh
   sw-block ops chunk named-restore-show --name NAME --chunk-filer FILER:18888
   ```

   Its `holder` is this disk (the disk's `holder` in `list`, with `/r1` behind it), and its `history` is one higher than
   in the call. **Only that says that the restore has landed.** Then send the next call.

After anything else, or no answer, stop, and do not send the next one. It is no restore that has landed: the old server stays
off.

- `at_work`, `not_known`, or no answer: the restore can still land. Read `list` until it shows the volume's number and state.
  If it does not serve, send the same call with that number as `seen`, as said at "A restore" above. When it serves, read
  the record as in 3.
- `not_at_restore` or `another_number`: the plan is old. Throw it away and begin again with the list, the plan, and the
  reading that the server is off.
- it serves, but the record does not show this restore, or could not be read: find out why before anything else is sent.
- any other `refused`, or `down`: `reason` says why; nothing else is sent before that is settled. For the volumes that are left make
  a new plan.

About the files and the commands:

- `volumes.json` is `[{"id":"VOLUME ID","args":["--nvme-subsysnqn","..."]}, ...]`, in the order in which the volumes shall
  come back. The arguments go with the id, not with the name.
- `target.json` says which number each volume has on the target. A volume that was there before and left it has one, and its
  call names it. Every disk in the list has to be `here`, or there is no plan: a disk that was not read can hide a volume.
  A volume that is `not_known` there has no call (`on_target`): after a start of `sw-block host` wait some seconds and take
  the list again.
- The first command reads the records and writes the plan. It fails if something has no call: `no_args` (not in
  `volumes.json`), `on_target` (the target has the volume on another disk, or has not let it go: take that disk or another
  server), `old_name` (held under an id without a number, which can be another server's), `not_read`, `not_there` (no
  volume has the name that you gave). The plan holds the others all the same. Restore those by their own names, each after
  you have found out on which server its copy is.
- The second command prints the bodies for `/start` and does not read the store. If a volume was opened after the plan was
  made, its call answers `not_at_restore`, and `another_number` if something changed for it on the target. Then throw the
  plan away and begin again, with the list and the reading of the server too.
- `--names-from-take-disk` is your word that nobody has typed a name of this form into `--server-id`. A program before 1.3
  takes any. Without it you get a list and no calls.
- On the agent hosts: end the old VMs that wait for the dead disk, and disconnect their devices. Only then attach on the
  target and boot. Do this for each volume that is back. A volume that is not back is your choice: its VM may still have in
  memory what the store lacks. Leave it until you give the volume up, then end the VM and disconnect.
- The server stays off until the last restore has landed. Landed means that the record names the new server. After the last
  call read it once for all of them: `sw-block ops chunk named-list` shows the target's disk as holder of each volume. Only
  then may the old server be switched on.
- The old server comes back: never drop the copy of a volume that is not back. It may be the only one that is left. 1.3 has
  no command that makes a volume from it.
- If the run breaks off, a new plan does not show what is restored already. Read `list` on each target: a volume that shall
  run and does not serve is started there with `again`.

**The agent asks for a save: `agentsync`.** For the moment before something that cannot be taken back (a mail, an order),
and for the end of a task. First `sync` in the guest, and stop there if it fails: what is only in the guest's memory is
not in the volume. Then the platform sends the call with the volume's present `right`.

| Answer | What it means |
|---|---|
| `in_store` | everything that the volume was given before the call is in the object store, in the saved state with this `position` or a later one. A restore on another server has it |
| `not_done`, `not_in_store` | this save failed; `detail` says why. Nothing is known to be missing on this disk |
| `not_done`, `stopping` | the volume is being stopped; the answer of the stop, `covered`, says what is in the store |
| `not_known` | no answer that the program knows. It says neither yes nor no |

- After every answer but `in_store` the same call can be sent again. Nothing is kept of a call; one whose answer was lost
  is sent again too. If nothing was written since, it only reads the record.
- **There is no time limit that makes an answer.** With a store that is away the call waits for as long as the save tries.
  Close the connection when you have waited enough; that says nothing about the store.
- Many calls at once for one volume share a save: at most one runs and one waits. A call never counts a save that ran
  before it came.
- These saves stand in the server's queue with those of the timers (`--host-limit-dir`), and none goes before the other. When
  all places are taken the call waits. When that directory cannot be used the answer is `not_done`, `not_in_store`.
- The volume goes on serving, and the right stays as it is: this is not `save`, which ends the right for a sleep.
- It is about files. Running programs and memory are not in it. And if the server is lost between the mail and the note
  that it was sent, only the mail system knows.

**The arguments that a call may give**, in `args`. Every other one is refused by its name; ports, addresses, paths and the
holder's name are the program's.

`--nvme-subsysnqn` (needed), `--nvme-ns`, `--nvme-max-h2c-data-length`, `--attach-rights`, `--nvme-login`, `--space-back`,
`--host-io-timeout`, `--wal-hold-timeout`, `--chunk-control-endpoint`, `--chunk-snapshot-schedule`,
`--chunk-capture-interval`, `--unsaved-limit`, `--chunk-cut-distance-bytes`, `--chunk-maintenance-interval`, `--chunk-maintenance-gc`,
`--chunk-upload-concurrency`, `--chunk-hydration-workers`, `--chunk-hydration-queue-depth`, `--log-level`.

**What the program does by itself.** It starts a volume that should run and whose record is live with the copy that is
here, and begins none while 8 others are younger than 60 s and do not serve yet; a slower one goes on beside them. A
`start` call does not wait for that. It tries again after 5 s to 60 s when a process ended with 75. After every other end the volume stays down in this
boot, and `list` gives the `reason`:

| `reason` | What to do |
|---|---|
| `needs_new_start_call` | its first start was lost, or the volume is held elsewhere: read the record, then call `start` with `at`, or with the same `restore` again |
| `not_at_restore` | the volume's record is not what the restore named: somebody was first, or a number was wrong. This call is not tried again. **An earlier restore that was sent can still land;** then the record names this disk, and `again` starts the volume. The wish here still says run and another server may hold the volume: `stop` it here, or read the record and that the old server is off again and send a new restore |
| `old_copy_here` | the disk has a copy of this volume that has served before. It is never used for a new start. `stop` the volume; if the copy does not go by itself, see "An old copy". Or take another server |
| `held` | its disk failed. It stays closed, also after a reboot, until a person calls `release-hold`. See below |
| `hold_unknown` | `/var/lib/sw-block/holds` is not there or cannot be read, so nothing is started. If it is lost, so are the holds that were in it, and no program makes it again. Look at every disk of this server and at the kernel's log first. If they are good, make the directory and start `sw-block-host` again; if one is not, restore its volumes elsewhere |
| `unclean_end` | its process was killed, or did not close clean, or a `release-hold` did not come to its end: it stays closed here until the server is rebooted |
| `guard_unknown` | `/run/sw-block/guard` is not there or cannot be read, so nothing is started; or `/run/sw-block/host` is not there or is not root's, so no disk is taken and no new volume is started. The `detail` says which. Install `sw-block.tmpfiles.conf` and reboot. Do not make the place by hand: what was in it is then forgotten |
| `ended_unasked` | somebody stopped its unit by hand: `start` again |
| `no_copy_here` | the disk has no copy. Do not restore before you know why |
| `no_wish`, `wish_unknown` | a copy without a wish, or a wish that cannot be read: left alone; nothing is written over it |
| `port_taken` | another program has a port of the volume, or this server does not have its address now (`detail` says which); the volume does not change its address |
| `disk_not_here`, `disk_not_known`, `serial_differs` | the disk is not mounted, is another one, or cannot be read. Mount the right one; the volumes on it then come back. If `list` says that the taking of the disk did not come to its end, reboot the server: the disk is not used, and no other one is taken, before that |

- **A new volume needs room for all of its size.** It is taken only if the sizes of all volumes that have a wish on the disk,
  its own, 64 MiB more for each, and the reserve fit into the disk's file system (without the blocks that only root may
  take). How much is free at the moment does not matter: guests write later. A stopped volume counts, and so does one that is
  down. The size is read in the volume's record, for 10 s at most, so the store has to answer when a volume is new here.
  A volume that has a wish here is not asked for room again, its size is counted already; every other condition of a
  start stays. A wish that says `gone` counts nothing: that volume asks for room again like a new one. `gone` in `list`
  is also the sign that the room of a removed copy is free. Nothing is written when the answer is `refused` with one of
  these:

  | `reason` | What to do |
  |---|---|
  | `no_room` | the sum does not fit; both numbers are in `detail`. A volume that is new on this server: take another server or another disk. A volume that is `gone` here comes back only on its own disk (`on_another_disk`): take another server, or free room on this disk first |
  | `at_work` | it is not known yet that a removed copy is gone for good. Send the same call again later |
  | `store_unavailable` | the record was not read. Send the same call again when the store answers |
  | `no_record`, `another_volume` | the store has no record of this name, or it is of another volume: `name` or `volume` in the call is wrong |
  | `not_at_version` | the record is not detached at the generation `at`: the volume is held by another server, was used meanwhile, is deleted, or is published as an image. `detail` shows it. Read the record again before you decide |
  | `not_at_restore` | the record is not what `restore` names; `detail` shows it. An earlier restore can still land. Read the record, and that the old server is off again, and send a new restore |
  | `size_unknown` | the wish of the volume in `detail` has no size, it is from before this rule. That volume runs; the disk takes no new one while its copy is here |

  These answers come before anything is written. The record can still change after this look and before the volume's
  process looks itself. Then the process refuses, `list` says `needs_new_start_call` or `not_at_restore`, and the wish
  stays and is counted with its full size, although there may be no copy. That does not go away by itself, and
  `drop-copy` does not take it (`copy_not_known`). If the volume is to run here, read its record and send a new start;
  after it was detached and stopped here, its copy goes and its room is free again. A stop that leaves the record live
  keeps the copy. **Deleting the volume does not free that room:** if it is deleted before it ever served here, its place
  in `list`, its full size and its ports stay taken, and no command of this version takes them back. So do not delete a
  volume while a start of it has no answer. If its first start ended without serving, start it here until it serves,
  detach it, stop it, wait until `list` says `gone`, and delete it then.

**A volume whose disk failed.** When a write or sync of a volume's own files fails, the process stops all answers, writes
that down in `/var/lib/sw-block/holds`, gives the guest an error and ends (exit 74, `disk_fault_held`). If it cannot be
written down within 10 s, the connections are broken and the process ends with 75, `not_clean`; the volume then stays closed
until the server is rebooted. A disk that works again after such an error can have lost writes that it had taken. So:

1. Look at the disk and its log. Decide whether the copy here is still the one to go on with, or restore onto a good disk.
2. If the copy here is to go on: `release-hold`, with the `hold` that `list` shows and a sentence that says what was
   found and done, which goes into the program's log. It is refused while a process of the volume is there
   (`a_process_runs`), without a hold (`not_held`), or if the volume has met another fault since (`another_hold`): look at
   that one too. After `hold_unknown` reboot the server and read `list` again. If no answer came, call again: `not_held`
   says that the hold is gone; if its `detail` names a guard, reboot the server and read `list` again.
3. Reboot the server. In the boot of the fault the volume stays closed as `unclean_end`.

**An old copy.** A copy that has served never claims again, so after a detach it is only room that is taken. When a volume is
stopped, the program reads its record once. If the record says that exactly this copy was detached, all of its writes are in
the store, and the program deletes the copy by itself; the volume can then start here again, and fetches what it reads.
While that goes on, a start is refused with `at_work`. When it is over, `list` shows the volume as `gone` with the next
number and without ports, and still with its disk: what comes late fits no number, and the volume starts here again only
on that disk (`on_another_disk`), with a first start, not with `again`. If the disk is lost, start it on another server. In
every other case the copy stays. `list` shows its id (`copy`), the bytes it takes (`copy_bytes`) and why it stays
(`copy_stays`):

| `copy_stays` begins with | What to do |
|---|---|
| `copy_needed` | it was killed, or the volume was restored or deleted elsewhere: this copy may have writes that are nowhere else. If you do not want them, call `drop-copy` with this `copy` and `"give_up":true`. They are then lost for good |
| `copy_named` | the volume's record names this copy: it is the volume. It is not dropped, whatever the call says. Start it here, or restore the volume elsewhere first |
| `copy_never_used` | it has never served, and a claim or a restore for it may still be on its way. It stays. The copy is small, but the volume keeps its full size in the room of the disk, and its ports, also after it was deleted |
| `copy_not_known` | the copy cannot be read, so nobody can say which one it is, or none is there, which does not prove that none was used. It stays, and so does the volume's number |
| `record_not_known` | the store does not answer, or has no such record: the first is asked again |
| `copy_not_removed`, `in_use` | the reason is in the text; the program tries again when that can help |

`drop-copy` is refused with `in_use` while the volume is wanted to run here or a process of it is there, and with
`another_copy` if the copy that is there is not the one you named. Without `give_up` it only asks the record again. It takes
the hold of a volume away if that is about this disk, because the copy that it was about is gone; the guard of this boot stays,
so after a kill the volume starts here after a reboot and not before. The files are deleted after the answer, one copy
after the other. Until they are gone the disk takes no new volume (`at_work`). A program that starts goes on with
what it finds. Do not delete a copy by hand.

**After a volume was deleted.** A volume that is `gone` keeps its place in `list` until it is deleted in the store. Then call
`drop-copy` with `{"volume":"ID"}` and no copy. The program reads the record: if it says deleted, the volume leaves the list
and the answer is `removed`. With `not_deleted` or `record_not_known` nothing was changed. With `not_known` the disk did
not say that it is safe: call again until the answer is `removed`, or `refused` with `no_wish`: then nothing is left.

- **A new volume needs every wish.** Ports are chosen from the wishes of all volumes on all disks. While one cannot be read,
  or a disk that was taken is not here, no NEW volume is started; the others go on. A disk that does not answer for 10 s
  is `not known` in `list`, and a new volume is then refused with `disk_not_known` and its name.
- **A volume with a wish on two disks** (`wish_unknown`, both are named): nothing is started or stopped for it. Unmount
  neither; find out which one is the copy before anything is removed.
- **A full disk:** volumes come back after a reboot, but a stop needs a new wish and is refused with `wish_not_written`
  until there is room.
- **Wishes, marks and permits are the program's.** Do not write or remove `PATH/wish`, `PATH/sw-block-disk.json` or
  `/var/lib/sw-block/disks`, and nothing in `/var/lib/sw-block/holds`. There is no call yet to give a disk up.
- `take-disk` refuses a mark without a permit (`mark_without_permit`): a taking that was cut off, or a disk with the
  volumes of another server. The answer shows the server and the volumes found. This version cannot take such a disk
  back. Only if NO volume is found on it may the file system be made anew.
- At its start the program first looks at everything and does what is due; its door opens after that, at the latest
  after 10 s. If the program is not there, the volumes that run go on, and one that ends stays down.

### A named volume whose holder is gone: the restore

Use this only when the holder's host or its disk is lost, or its local copy has a known fault. **If the host and its
local copy are intact, start the volume by name there instead:** it restarts on its own copy and nothing is given up.
A copy that seems to be missing may only be out of sight, and not finding it proves nothing: check that first
([is the disk mounted?](#a-named-volume-on-its-own-data-disk-is-the-disk-mounted)).

1. **Fence the old holder first.** Either its machine is powered off and stays off, or you have checked that its
   process has exited and it is kept from restarting (`off`); or its links to the guests and to the store are both cut
   and stay cut until its process has exited and is kept from restarting (`links`). A stop request or a suspended
   process is not an exit, and a service manager can start an exited process again. **With `links`
   the process does not end by itself, with or without the checkpoint timer:** it cannot read the record, so it does
   not learn that it lost the volume, and it keeps serving its own copy. You may restore while both links are cut.
   But before you bring back either link, stop and disable the volume's unit on the old host, or power the machine off
   and keep it off, and check that the process is gone. The product cannot check any of this. If the statement is false, or a link comes back
   too early, there are two writers and the loss has no bound.
2. Show the record: `sw-block ops chunk named-restore-show --name NAME --chunk-filer FILER`. It writes nothing. It
   prints the record, what a restore gives up, and the exact restore arguments. A restore serves the image protected
   at the record's position: **all acknowledged writes of the old holder after that position may be lost; no bound
   is promised.** The stamp printed for the current root was set by the holder that uploaded it, from its own clock,
   before its commit: it is an indication of when the image last changed, not a measurement, and decides nothing.
3. On the new host check that the disk of the durable root is mounted. Then start the volume's process on a
   **fresh `--durable-root`** with the arguments shown:
   `--named-volume NAME --restore ID,GENERATION,HISTORY --restore-from OLD_HOST --restore-fenced off|links` (never
   together with `--at`). Without the fence statement it is refused before anything is read. The start line and the
   last-exit record of every exit print these arguments, the statement among them.
4. **Cold boot the guest.** After a restore no memory image of the guest is valid.
5. If the start ends with `opening_stopped`, start it again with the same arguments **on the same
   `--durable-root`**: that start decides from the record. **The same root is a rule for the operator; the product
   cannot always enforce it.** If the first write landed, a fresh root is refused for good: **go back to the first
   root and start it again there**; it continues the restore. Step 7 is only for a first root that is confirmed
   lost.
   If the first write did not land, the record is unchanged and a fresh root's restore can still be accepted, as
   another copy, while the first root's write may still be on its way: only one of the two lands, but you no
   longer know which root holds the volume until you read the record. Use the same root. The unit
   may keep the restore arguments: a later restart on the same root continues on its own copy. Its start line then
   shows the record's position as it is by then; what the restore gave up is everything the old holder acknowledged
   after the position **shown before the restore** (step 2): keep that output.
6. **Do not start the volume from the old holder's directory again, on any host.** This is a rule for the operator:
   the product refuses a copy it can tell has served, not every old copy. If the old host comes back while another
   holder has the volume, its start is refused for good (`opening_refused`) and it is told what the record shows.
   Keep the directory and do not delete it by hand. On a server with `sw-block host`, "An old copy" says how it is removed.
7. **Last resort, a second restore.** Only if a restore's write landed, its process never served, and its root is
   **confirmed lost** (the record names the new host and a copy that no longer exists): while that root survives,
   retry on it (step 5). Fence that host the same way, show the record
   again, and restore once more from a fresh root with what the record shows now. This path is covered by tests,
   not by the checked model, which checks one restore per run.

### A memory image and its volume: the pairing rule

A platform that puts a VM to sleep keeps the guest's memory image; the product holds none. The pairing rule says when
that image may be used again with its volume: **the guest's view of the disk equals the disk at the moment the guest
is given it.** The rule is the platform's. The product does not enforce it. Anything the table below does not allow is
a **cold boot**. Every check is made BEFORE the guest gets the device.

**For a volume that keeps running, the label takes the head position from the status after the device path is
closed, never the position in the record, which can lag behind a guest write.**

**The pause, in this order:**

1. Only when the volume's process will be kept running: BEFORE the freeze, record the serving process and its own
   opening (the rows "the same process as before the freeze" and "the record is this process's own opening").
2. The guest is frozen from inside, and the memory image is taken.
3. The hypervisor closes the device; the host's device is synced; only then the host's initiator disconnects.
4. A polite stop or a detach, confirmed by its answer; or the volume's process is left running.
5. The record is read. After a detach it must be detached and match the detach's seal: the id and the generation of
   the `sealed` field of the detach's answer.
6. The label is written, as one line, from the places the table names. No label, no resume.

In every one of the four ways, every other writer is excluded from BEFORE the freeze until the device is handed to
the vCPUs.

**The resume, in this order:** connect first, on a NEW connection, never the old path (the host's cache is part of the
disk); the full check after the connect and before the device is handed to the hypervisor; the memory image is
loaded; the same full check AGAIN on the verified new device, before the vCPUs run. Every other writer is excluded
throughout. A term that cannot be read is false.

**The terms, and where each is read.** Four places:

- `SHOW`: the answer of `sw-block ops chunk named-restore-show --name NAME --chunk-filer FILER`.
- `STATUS`: the answer of `GET /status/durable?volume=NAME` of the volume's process.
- `START-FROM`: the answer of `sw-block ops chunk named-start-from --name NEW --image IMAGE --chunk-filer FILER`.
- `LOG`: the volume process's own log, a record-write line at level INFO:
  `layout: HEAD write level=INFO ... volume_id=ID gen=A->B head_write=CAUSE ... epoch=N holder="..." claim="..."`.
  Only a line at level INFO is an acknowledged write. A write whose outcome is unknown is logged too, at level WARN:
  it is evidence of nothing.

A read counts only under these conditions, and a read that does not count makes its terms false:

- `SHOW` of the volume being paired: its `outcome` is SHOWN. Its `state` is live for the label after a polite stop
  and at every resume, and detached, matching the detach's seal, for the label after a detach. Its numbers are
  present, and `id`, `holder`, `copy_id` and `root` are present and not empty. The label's own holder and copy must
  be known, also when a claim is to replace them.
- For a clone, both `SHOW` answers must name the requested objects. The separate source image `SHOW` must be SHOWN,
  published, with nonempty id and root; the live/holder/copy checks do not apply to that image.
- `STATUS`: it counts one volume and lists one (`VolumeCount` 1, one entry in `Volumes`), and both its outer and its
  inner `VolumeID` are the name that was asked for.

"Label" in a cell is the value the label took, from the same place unless the cell says otherwise. The label of a
volume started from an image is the SOURCE volume's label, written before the publish.

| Term | The volume kept running | A polite stop, then a start on the same copy | A detach, then a claim | Started from an image |
|---|---|---|---|---|
| image hash | the platform's own hash of the image files, at the label and again at the resume: equal | the same | the same | the same |
| id | `SHOW`: `id`, equal to the label's, which is the id of the process's own opening | `SHOW`: `id`, equal to the label's | `SHOW`: `id`, equal to the label's | NOT COMPARED: a new volume; see "new id" |
| generation | NOT COMPARED: the holder's own checkpoints move it | `SHOW`: `gen`, exactly the label's plus one | `SHOW`: `gen`, exactly the label's plus one | NOT COMPARED: a new record; see "first opening" |
| history | `SHOW`: `history`, equal to the label's | `SHOW`: `history`, equal to the label's | `SHOW`: `history`, equal to the label's | NOT COMPARED: a new record |
| root | NOT COMPARED: the holder's own checkpoints change it | `SHOW`: `root`, equal to the label's | `SHOW`: `root`, equal to the label's | NOT COMPARED here; see "birth" |
| holder and copy | NOT COMPARED under this name; see "epoch, holder and copy" | `SHOW`: `holder` and `copy_id`, both equal to the label's | `SHOW`: `holder` is the intended claimant, and `copy_id` is the copy its claim took and is not the label's. That copy is read from the claimant's `LOG`: exactly one line with `head_write=claim` for this id, from the sealed generation to the next, by the intended holder, with a `claim` that is not empty | NOT COMPARED: a new record |
| attached, unfenced, frontier known | `STATUS`: `Volumes[].Chunk.Attached` true, `Volumes[].Chunk.Fenced` false, `Volumes[].FrontierKnown` true | the same | the same | the same, of the new volume |
| position | NOT COMPARED: see "head position" | `STATUS`: `Volumes[].HeadLSN` and `Volumes[].Chunk.RemoteLSN`, both equal to the label's `position` from `SHOW` | the same | `STATUS` of the new volume: both equal to the label's `position` |
| connection | the host's own listing of its initiator's devices: the guest's connection is a new one, and none from before the label is alive | the same | the same | the same |
| same process | `STATUS`: `ProcessID`, with the operating system's pid and start time of that process: all three equal to the label's | NOT COMPARED: a new process | NOT COMPARED: a new process | NOT COMPARED: a new process |
| epoch, holder and copy | `SHOW`: `state` live, and `epoch`, `holder`, `copy_id` equal to the label's | NOT COMPARED: see "generation" and "holder and copy" | NOT COMPARED: see "generation" and "holder and copy" | NOT COMPARED: a new record |
| head position | `STATUS`: `Volumes[].HeadLSN`, equal to the label's, which was read from `STATUS` after the device path was closed | NOT COMPARED: see "position" | NOT COMPARED: see "position" | NOT COMPARED: see "position" |
| the same process as before the freeze (at the label) | `STATUS`: `ProcessID`, with the operating system's pid and start time: all three equal to those recorded before the freeze | NOT COMPARED: the process has stopped | NOT COMPARED: the process has stopped | NOT COMPARED: the label is the source's |
| the record is this process's own opening (at the label) | `SHOW`: `state` live, and `id`, `epoch`, `holder`, `copy_id` equal to those of the process's own opening, which was read before the freeze from its `LOG`: the line with `head_write=claim`, `start-restart` or `recover` | NOT COMPARED: the label is the record as the stop left it | NOT COMPARED: the label is the record as the detach left it | NOT COMPARED: the label is the source's |
| nothing missing (at the label) | the image's hash, `STATUS` and `SHOW` were all read | NOT COMPARED as a term: a missing label is refused before any term | the same | the same |
| new id | NOT COMPARED: the same volume | NOT COMPARED: the same volume | NOT COMPARED: the same volume | `SHOW` of the new volume: `id`, equal to `START-FROM`'s `id` and not the label's |
| birth | NOT COMPARED: the same volume | NOT COMPARED: the same volume | NOT COMPARED: the same volume | `START-FROM`: `image_id`, equal to the label's id. `SHOW` of the image, by the image's name: `id` equal to the label's, `state` published, `root` equal to the label's |
| size and block size | NOT COMPARED: the same volume keeps them | NOT COMPARED: the same volume keeps them | NOT COMPARED: the same volume keeps them | `START-FROM`: `size_bytes` and `block_size`, equal to the label's |
| first opening | NOT COMPARED: no opening since the label | NOT COMPARED: see "generation" | NOT COMPARED: see "generation" | `START-FROM`: `outcome` CREATED, `state` detached, `gen` 1. `SHOW` of the new volume: `state` live, `gen` 2 |

The worked example is in this module, `internal/testutil/vmpair`: `pair.go` decides after a stop or a detach,
`kept_label.go` and `kept.go` make the label and decide for a volume kept running, `clone.go` decides for a volume
started from an image.

**Three limits.** No command prints all the terms.

- Size and block size are shown only at a volume's birth, in the answer of `named-create` or `named-start-from`
  (`size_bytes`, `block_size`): keep them then for the label. `named-images` shows them for a published image.
  `named-list` shows the size of every named volume.
  `SHOW` and `STATUS` show neither.
- The copy a claim took, and the opening of a process that is kept running, are shown only by the `LOG` line. No
  command answer and no status field carries them. The start line prints the incarnation and the epoch, not the copy.
- Two live guests started from one published image share a guest identity. That is the platform's matter.

**Always a cold boot:**

- after a restore, though the content would match;
- after an unclean end, or for a guest that was not frozen from inside;
- after a stop and a start on the same local copy, when that start found a scheduled snapshot due and took it: the
  generation and the root moved, so the check refuses. With `--chunk-snapshot-schedule=off`, recommended for named
  volumes, no take is due.

**Why before access.** Leaving out one term can corrupt the guest with no detector firing afterwards. In controls,
with the second read left out, a foreign block went unseen by the file-system check and by the file hashes; with the
position left out, the damage showed only as a file-system error, the file hashes equal. A foreign write between the
pause and the label would be taken into the label and pass both checks against a stale memory image; one after the
last check makes memory and disk disagree; nothing detects either. Keeping other writers out is the platform's: the
connect counters of `GET /status/nvme` show a connect only after the fact, and the target keeps no list of allowed
hosts. No check after the fact replaces the checks before the guest's first I/O.

### After a local write or sync error

A write or sync of the volume's local store can fail while the volume runs or while it starts. Warning signs include
write errors on the volume's disk in the kernel log, guest I/O errors on the volume, and `io_error` in the volume
status. A write or sync failure while serving may occur without an `io_error` status: on a volume with one copy, or on a
primary that no other replica can replace, that reason is set only when a start fails. While the volume serves, `LocalWrites.State` in `GET /status/durable` reads `failed`, with the error in
`LocalWrites.Cause`. `disk_full` there is not this case: the volume tries again, and it clears when a flush has written its blocks.
On v1.2.1 a full disk can also end in `failed`. 1.3 tries the write of the map again, so a guest that writes only over its own
places goes on when there is room; a real error of a write or a sync is still a fault.

**Do not restart the volume during the same host boot**, even if the disk looks healthy again. A failed metadata
update may still look current in the host cache. If the store is reopened during the same host boot, recovery can
trust that update and overwrite the last confirmed copy. A host crash during that recovery can leave only an older
valid metadata record or no valid record at all. We found this scenario in a model. In a test with an injected sync
error and constructed crash images, recovery selected older metadata and both previously synced blocks were intact.
We have not reproduced the failure sequence with a real device error and host crash.

**If the volume may have reopened in the same host boot as the error, or you are unsure, stop here,** even if the
host later crashed or rebooted. Do not restart the host or volume to retry. Stop application I/O, prevent automatic
restart of the volume (step 1 below), keep it out of service, save the logs, and report the error and the restart
history first.

Otherwise:

1. Stop the unit and block every start of it: `sudo systemctl mask --now sw-blockvolume@<volume>`. The shipped unit
   starts a crashed volume again by itself after 5 seconds. Under a pod, a container or another service, do the same there.
2. Check that `systemctl show -p LoadState,ActiveState,MainPID sw-blockvolume@<volume>` shows `masked`, `inactive` or
   `failed`, and `MainPID=0`. Then check the restart history again: the volume can have started between your first
   check and step 1. If it reopened in this host boot, or you are unsure, stop here: keep it masked, do not restart
   the host, and report as above.
3. Stop application I/O.
4. Save the logs, and investigate the storage fault. Keep the volume out of service until the fault is resolved.
5. As a precaution, restart the host before reopening the volume (a full reboot; resuming from suspend does not
   count). The unit stays masked.
6. Start the volume only to verify its data: `sudo systemctl unmask sw-blockvolume@<volume>`,
   `sudo systemctl disable sw-blockvolume@<volume>`, `sudo systemctl start sw-blockvolume@<volume>`.
7. When the data is right, let it start at boot again: `sudo systemctl enable sw-blockvolume@<volume>`. Then return it
   to service.

**What a restart in the same boot can hide.** After such a restart the volume can return an older value for a write
whose flush failed or was never asked for. The status and the log of the new process do not say so:
`LocalWrites.State` reads `ok` again. A flush that is answered with success after the restart does not cover the
unflushed writes from before it. We saw this in tests with an injected disk error, when the host no longer had the
acknowledged but unflushed write in its cache. In these tests no write was lost that a successful flush had covered
before the error. They did not include a power loss.

**A named volume that you start yourself.** (For one that `sw-block host` starts, see "A volume whose disk failed" in
[its section](#one-program-per-server-starts-the-named-volumes).) After a failed write or sync of its local store the process does not exit. It stays up and
refuses writes and flushes, and the guest sees I/O errors; reads can still succeed. Its status can still read
`Operational`, so watch `LocalWrites.State` (`failed`) and the guest's errors. Nothing refuses a reopen of such a volume
in the same host boot, and no unit is shipped for it, so the rule above is yours to keep: stop the guest, and start
nothing for this volume in this boot (if your platform restarts volumes, take this one out of its restart loop).
Then either reboot the host and start the volume by name, or restore it by name from its last cut onto a fresh
directory ([the restore](#a-named-volume-whose-holder-is-gone-the-restore) has the steps and says what a restore
gives up). If the volume was already reopened in this boot, or you are unsure, isolate it and report first, as
above.

**A replica of a `sync-quorum` or `sync-all` volume.** One that is not the primary, or a primary that the others can replace (below), reports
`io_error` while it runs, and `NotReadyReason` in its status names the error. The process stays up, but it serves nothing and cannot become the
primary. If it was the primary, blockmaster makes another replica the primary, as after the loss of its host. The guest does not move by itself:
recover it as [after an unplanned failover](operator-guide.md#replicated-volumes-preview). The rule above is for this replica: do not start it again in the same host boot.
With three copies and `sync-quorum` the volume takes writes with the other two. With two copies, or `sync-all`, it takes none without this
replica, whichever role it had; reads go on.

A primary steps down only when its peers can replace it and take writes without it: both are healthy in `/status/peers`, with three copies and
`sync-quorum`. Until then it stays the primary, like the only copy of a volume: its reads go on, each write fails, and `LocalWrites.State` reads
`failed`. With two copies, or `sync-all`, it always stays: every write needs this replica, so none would be acknowledged on another one either. A
replica that was away and lacks writes does not catch up from a primary in this state. Copy the data off while the reads go on.

## 11. Waits an operator meets

These waits and limits in v1.1.x look like a failure but are not. None of them loses data. Each entry says what you
see and what to do.

### Before a volume delete: the lease horizon

`ops chunk volume-delete` waits until the volume's last lease can no longer be live: its expiry plus
`--workspace-max-clock-skew` (default `20s`). With default flags that is at most about 65 seconds after the holder
stopped.

**What you see:** the delete answers `not_admitted` with `live until <T>`, and deletes nothing. The `retryable` field
says which case applies:

- `retryable: false`, exit 1, `stop the volume first`: blockmaster did not admit the delete, and nothing was
  persisted. If the holder still serves, stop it first (section 6, steps 1 and 2). If you already stopped it with a
  signal, this is the same wait: keep it stopped.
- `retryable: true`, exit 75: nothing serves the volume, and only the old lease has to run out. Either blockmaster
  saw the holder stop cleanly and has not admitted the delete yet, or the delete is admitted and its final lease
  barrier has not passed.

**What you do:** keep the holder stopped, and disable its unit so it cannot restart: a restarted holder renews the
lease and moves `<T>` later. Do not start or move the volume while you wait. At or after `<T>`, run the same command
with the same `--request-id`, and repeat it until it answers `"state":"deleted"`. The full procedure, including a
holder stopped by a signal, is in [volume lifecycle](volume-lifecycle.md).

### After a holder restart: cleaning waits for the first cut

**This section is not about a named volume.** A named volume has no such wait. With maintenance enabled (the
default; `--chunk-maintenance-interval 0` turns it off), after every start, also after a crash or a stop by a
signal, its first cleaning pass is due within 30 seconds of the moment the volume's opening is complete, and then
every `--chunk-maintenance-interval`. Due is when the pass may start, not when it has finished, and a pass may fail.
What a pass can free is what was garbage in the record when the pass read it. The objects of a snapshot that
retention retires in a pass are not freed by that pass: they become eligible at the next pass that lists the store
successfully, which is not a promise that they are freed then.

For a volume that is not named: when a holder restarts with changes it had not published yet (after a crash, or a stop by a signal), its first
cleaning pass waits for the volume's first cut attempt, or one `--chunk-maintenance-interval` (default 1 h),
whichever comes first. Until then the space of deleted snapshots is not reclaimed. With the default
`--chunk-capture-interval 0` no cut runs on its own, so that is one interval after every such restart.

**What you see:** a snapshot delete completes, but its space is not reclaimed. The holder logs
`durable: maintenance volume=<volume>: waiting for first cut attempt (startup interval remaining <duration>)`. A
second snapshot delete on the same volume answers `layout_busy` until that pass (section 10).

**What you do:** while the holder logs that line, run a cut on the volume, for example
`sw-block ops chunk cut --volume v1 --status-addr 127.0.0.1:9203`. A cut that publishes, finds nothing to publish,
fails or aborts ends the wait, and the pending cleaning pass runs. A snapshot deleted before the restart starts no
pass, so a cut does not reclaim its space; the next scheduled pass does, but none runs with
`--chunk-maintenance-interval 0` (no pass at all), and a pass cleans nothing with `--chunk-maintenance-gc=false`. A
cut that is refused (for example while the
volume reconciles) does not end it; the pass then runs when the interval ends. Or wait for the interval.

### After deleting a restored volume: its source snapshot keeps the dependent

Deleting a restored volume releases it from its source snapshot only when the volume still names some of the
source's chunks. A volume restored from an empty snapshot, or one whose every block was overwritten, names none, so
its delete does not release it.

**What you see:** the volume delete answers `"state":"deleted"`, but `ops chunk snapshot-delete` of the source
snapshot keeps answering `snapshot_has_dependents` (exit 1). Right after the delete, `ops chunk snapshots --volume
v1 --master 127.0.0.1:9180 --chunk-filer 127.0.0.1:18888` still lists the deleted volume as `v2-<id8>` under the
source snapshot's `dependents`.

**What you do:** check this right after the volume delete, and release the deleted volume from its source before
you remove it from the cluster spec (section 6, step 4). From v1.1.1, after that step's restart, once its lease
floor has passed (about 50 seconds with the default lease settings), blockmaster retires the volume and no longer
knows its name, and the release answers `volume_not_found`:

```sh
sw-block ops chunk release --master 127.0.0.1:9180 --source v1 --target v2 --chunk-filer 127.0.0.1:18888
```

It answers `"state":"released"`. Then run the snapshot delete again with the same request id.

Once blockmaster has retired the volume, no `sw-block` command can release it: `release` and `volume-delete` both
look the name up at blockmaster. Until then (`ops workspace show --volume v2` still answers `volume is being
deleted`) the release still works. Adding the name back to the spec does not help: blockmaster gives the new volume a
new layout id, and `release` then acts on the new volume, not on the old dependent. The source snapshot stays
undeletable and keeps its chunks.

This step is needed until the volume delete also releases the source named in the volume's master record; once it
does, the step is needed only with a blockmaster older than that change.

### Before a restore: at most 4 restore targets per snapshot

A snapshot keeps at most 4 restore targets, and all snapshots of one volume together at most 16. A target counts
until it is released from its source.

**What you see:** the next `ops chunk restore` from that snapshot answers:

```text
outcome_unknown: rpc error: code = Unavailable desc = create volume: created, store not ready; retry: layout store not ready: layout: snapshot has the most restore targets: snapshot "snapA" has 4; delete a restore target, or make it independent (release it), first; recover the same operation by its replay key or poll its existing handle; do not start another operation
```

With 16 targets across the volume's snapshots, the middle reads `the volume's snapshots have 16` instead.

**What you do:** if the snapshot has 4 targets, free one from that snapshot. If the volume has 16 targets across
its snapshots, free one from any snapshot of that volume. Then run the same restore again with the same
`--request-id`. To free a target:

- delete it (section 11, "Before a volume delete"), then release it from its source, before you remove it from the
  cluster spec (section 6, step 4). Once blockmaster retires it (from v1.1.1), no command can release it (see
  "After deleting a restored volume"):

  ```sh
  sw-block ops chunk release --master 127.0.0.1:9180 --source v1 --target v2 --chunk-filer 127.0.0.1:18888
  ```

  It answers `"state":"released"`.
- or, for a target you keep, release it once it no longer names any of the source's chunks (every block it reads
  from the source has been copied into its own chunks). Until then the release answers `target_live` and changes
  nothing.

The refused restore has already created its target in blockmaster (`created, store not ready`), but the target is
not yet a restore target of the snapshot: it does not count toward the limit (`ops chunk snapshots` still lists the
other 4), and `ops workspace show` for it answers `workspace: created, store not ready`. Run the same restore with
the same `--request-id` once a target is free; it then answers with the target's directory as usual. If you no longer
want that restore, `volume-delete` cannot remove the target (it answers `volume_not_found`: its storage was never
created); leave it, as for a restore target you never restored into (section 6).

### After a blockmaster restart: holders keep serving if it answers in time

A holder renews its volume's lease with blockmaster. Between renewals it sleeps a third of the time its lease has
left, at least 50 ms and at most 10 s, and it does the same after a renewal that failed. It stops serving (fences)
when the lease runs out without a successful renewal: with the default settings, 20 s after the start of its last
successful renewal. So blockmaster must serve again and answer before then. The budget, and what changes it, is
"The restart budget" in section 2.

**What you see:** while blockmaster is away, holders log failed renewals and keep serving. Once it serves again,
each holder renews at its next wake. Until a volume's holder has renewed, `ops workspace show` reports
blockmaster's own lease deadline for it, set when blockmaster loaded its state (that time plus the 30 s lease), not
the deadline the holder works to.

**What you do:** nothing, if blockmaster serves again within the budget. A holder that fenced exits 75 and its unit
starts it again 5 s later (section 2).

## 12. Known limitations

As released in v1.1.0 ([release notes](https://github.com/seaweedfs/seaweed-block/releases/tag/v1.1.0)); the items
marked "v1.1.0 only" are lifted in v1.1.1 ([v1.1.1 notes](releases/v1.1.1.md)):

- **Long manual cuts (v1.1.0 only).** A manual cut whose upload runs longer than about five minutes ends
  `cut_aborted`. The chunks it uploaded are kept: repeat the cut, which reuses them, or give it a longer `--timeout`.
  In v1.1.1 a cut runs while it makes progress, and ends `cut_stalled` only after its no-progress window.
- **Stopping right after a fill.** Stopping a large volume soon after it was filled can answer that the cut's outcome
  is unknown, with the unit left running. Run the same `sudo /usr/local/bin/sw-block volume stop` again.
- **Cleaning near 1 TiB (v1.1.0 only).** On volumes near 1 TiB, a cleaning pass may not finish. In v1.1.1 a pass runs
  while it advances and ends `no_progress` only after a minute without progress.
- **List pages after a volume delete (v1.1.0 only).** The snapshot-delete list pages under the deleted volume's
  directory (`lists/`) may remain: up to about 21 MB per deleted snapshot of a fully written 1 TiB volume. Nothing
  reads them, so they are data-safe, and `verify --orphans` does not list them. Remove them as in section 6, step 5.
  In v1.1.1 the delete removes them, and the layout verifier reports pages left by earlier deletes.
- **CLI first.** The manual cut API changes in v1.1.1. Use the newest `sw-block` CLI, and upgrade it first
  (section 1).
- **After the finalize (v1.1.0 holders only)**, restart each holder; a v1.1.1 holder adopts the finalized level at its
  next lease renewal (section 7).
- **Backing out an unused restore target** leaves its placement behind (section 6).
- **`cluster.check` FAILs** that are not faults (section 9).

In every v1.1.x:

- **Volume size** is at most 1 TiB, and start time grows with size (section 3).
- **One snapshot delete** stages at most 16,777,216 objects: the snapshot's root, one segment per 10,000 chunks, and
  its chunks. Every supported volume size fits: a 1 TiB volume stages 262,172.
- **The first restart right after a large fill** can take seconds longer than later restarts, while the kernel writes
  back the fill.
- **A planned move under steady synchronous writes** can hold the guest's writes at its end. In our test they were held
  for about 40 ms, with no error to the guest. The worst case is not measured.
- **Two chart settings not together (Kubernetes).** Do not set `network.rejectLoopbackPublishTargets` and
  `compat.launcherRejectLoopbackFlag` both to true: blockmaster then gets a flag it does not know and does not start.
  Leave the second one false, as it is by default.
- **One filer per chunk store.** It is a single point of availability for cuts, snapshots and moves.
- **SeaweedFS rack or data center outage (SeaweedFS releases up to 4.56).** When a SeaweedFS data center or rack is down
  and the chunk replication cannot be placed, SeaweedFS does not refuse the upload; each upload waits until it times out.

  - **Guest I/O** continues.
  - **Checkpoints and snapshots** cannot complete:
    - a cut answers `cut_stalled` (retryable) after its progress window;
    - a snapshot reports `no_progress`; repeat it with the same `--request-id` after recovery (if it used
      `--expires`, follow **Snapshots with `--expires`** under "After an unknown outcome" in section 10: a repeated
      `--expires` computes a new expiry, which the holder refuses as a changed request);
    - nothing partial is published.
  - **A restore** answers `outcome_unknown` and leaves its target pending; resume it with the same request ID after
    recovery.
  - **A plain detach** stops guest I/O while its final cut runs, then answers `cut_stalled` with the text
    `detach outcome unknown; I/O stays stopped`, or `outcome_unknown` when the command's observation window or
    its `--deadline` ends first. Either answer says the outcome was open and I/O stopped when it was given; the
    command's window runs on its own clock, so by then the host may already have settled the detach and resumed
    serving. Read the settlement log line below before acting.
    - The volume host settles the detach, with one of three outcomes:
      - It proves that nothing was published, resumes serving and logs
        `durable: detach of volume=V aborted, nothing published; serving resumed`. This is a log-confirmed abort, as in
        [Recover an unknown plain detach](volume-lifecycle.md#recover-an-unknown-plain-detach). After the outage,
        repeat steps 1 and 2 and detach again.
      - It finds that the detach was published and logs `durable: unknown stop of volume=V resolved: detached`; it
        reports no seal. Check the sealed HEAD with `ops chunk show` and continue the hand-over as that section
        describes.
      - It finds another holder's or a newer HEAD and logs `durable: unknown stop of volume=V resolved: fenced`. It
        stops retrying and does not resume serving. This does not tell whether the original detach was published
        before the HEAD changed. Keep the writer stopped and investigate who owns the HEAD before any hand-over.
    - While it logs `durable: unknown stop of volume=V waiting for filer: ...` (for example, because the filer is
      also unreachable), keep the writer stopped and leave the volume host running. It keeps retrying the settlement
      until the filer answers with one of the outcomes above.
    - If no settlement line appears (the holder can also complete the detach itself after the command gave up), follow
      [Recover an unknown plain detach](volume-lifecycle.md#recover-an-unknown-plain-detach): query the original cut
      handle if the command printed a cut id, and check the HEAD with `ops chunk show` against the holder, epoch and
      HEAD claim saved before the detach.

  Do not start plain detaches or restores during the outage. SeaweedFS releases that carry degraded volume growth
  complete these operations with fewer copies, but only for a placement of three or more copies and only while the
  surviving servers fit one of its smaller placements: at least two copies, each on its own server, in no more data
  centers than the placement asks for. So a two-copy placement such as `010` (section 0) still stalls while its second
  rack is down, and so does `011` on two racks when the rack with two of its servers is down and one server remains,
  or when the survivors are one server in each of two data centers.
- **Fewer copies during a SeaweedFS topology outage** (from the first SeaweedFS release that grows degraded volumes
  (#13178; not in 4.56 or earlier)). While a data center, rack or server is down, SeaweedFS can
  grow a volume with fewer copies than `--chunk-replication` asks for (at least 2, each on its own surviving server, so
  only a placement of three or more copies, such as `200` or `011`, has a fallback), so checkpoints taken then hold
  fewer copies until `volume.fix.replication -apply` runs: after `lock` in `weed shell`, or from the default admin
  script job when `weed admin` runs with a worker. Without `-apply` the command only lists these volumes as under
  replicated. A placement that fails for lack of free volume slots still fails. After `-apply`, run the command again
  without `-apply`: a volume it still lists is still under replicated (with no free slot, `-apply` prints `no progress
  made on N under replicated volumes` and stops); add capacity, then run `-apply` again.
- **Uploads can keep going to a volume server that is down** (seen once, in a test with SeaweedFS 4.58). A rack's
  volume server was stopped just after SeaweedFS had grown new volumes on it. For the test's whole limit of 6 minutes
  the master kept naming that server for new chunks, and every upload failed. What in SeaweedFS causes it is not
  proven, and nothing seen puts a limit on how long it can last.
  - **What you see:** the holder logs a WARN `cuts failing: code=cut_stalled` (no upload of the cut succeeded
    within its progress window: 5 minutes, or the `--timeout` of a checkpoint started by hand, 60 s by default) or `code=remote_unavailable`. Its cause names `connection refused` (or a
    timeout) at one volume server's address, although the filer answers and other volume servers are up. It logs one WARN per unbroken run of failures with the same code, and `Repeats` counts that run. On
    `/status/durable`, `Chunk.Stats.LastCutFailure` holds `Repeats` and names the same address, and `UnprotectedBytes`
    beside it grows with every guest write. An upload that happens to go to another volume can still succeed, so
    checkpoints may fail only some of the time.
  - **What is safe:** guest I/O goes on, while there is local space for it. What a completed flush (or a FUA write)
    covers stays in the local data of this host, also after a crash of the host; a plain write that was answered since
    the last flush can be lost by one, as on any disk with a volatile cache. The last committed checkpoint stays
    valid. A read of data that is not local yet (a volume started from an image, or restored) still needs the store,
    so it can wait or fail.
  - **What is at risk:** everything acknowledged after the last committed checkpoint exists on this host only. While
    checkpoints fail, that loss window grows without a bound: a lost host or disk loses all of it.
  - **What to do:** keep the volume's host and its disk running. Do not stop, detach, move or restore the volume: a
    stop's final checkpoint fails in the same way. Bring the named volume server back at the same address. If it
    cannot come back, look in `weed shell` with `volume.list` for volumes that still show it; restarting the SeaweedFS
    master makes it build that list again from the servers that report to it. Neither step was tested for this fault.
  - **How to tell that it is over for a volume:** once the server is back, note the volume's `HeadLSN` while
    `Chunk.RemoteLSN` is still behind it. If no cut comes on its own (`--chunk-capture-interval` is 0, the default for a
    volume that is not named; no snapshot schedule runs; and less than `--chunk-cut-distance-bytes` was written since
    the last checkpoint, or that is 0), run one, since the writes stay local until a checkpoint commits:
    `sw-block ops chunk cut --volume NAME --status-addr STATUS_ADDR`, plus `--at ID,EPOCH` from the holder's start line
    for a named volume. That needs a holder started with `--status-addr` and `--chunk-control-endpoint`; without them
    this manual cut is not available. When `Chunk.RemoteLSN` has reached the noted number, a committed checkpoint covers
    everything written up to then. Do not go by `LastCutNs` or by `LastCutFailure` being gone: a checkpoint with nothing
    new to upload changes both. One successful upload does not show that SeaweedFS places every new chunk well, so watch
    several checkpoints, and every volume.
- **No guest freeze.** Snapshots are crash-consistent only.
- **Shared I/O caps** can starve a volume or blockmaster (section 8).
- **The finalize is one-way** (section 7).
- **Unauthenticated chunk control endpoint.** Keep `--chunk-control-endpoint` on loopback.
- **Cleaning is on by default.** Space returns only after the next maintenance pass and a SeaweedFS vacuum.

## 13. Remove everything

**Only for the dedicated single-host installation this manual built**: its own `seaweedfs` unit with data in
`/data/weed`, and blockmaster and every volume on this one host. It deletes every volume's data, blockmaster's state
and that SeaweedFS data, and nothing can be recovered. Do not use it as written on several hosts: for appendix B's
two hosts, follow the host-by-host order there. Where SeaweedFS was already running before this manual, skip step
3's SeaweedFS lines; that SeaweedFS and its data stay.

1. **Stop every volume** (each guest unmounted and disconnected first, section 4). Each stop must end with
   `recovery point in the object store: ...` or `nothing to cut or stop` (exit 0). If a stop refuses, fix the cause it
   names and run it again; do not go on. `disable` alone does not stop a running holder. Skip volumes you deleted
   in section 6: their stop answers `settings: ... no such file or directory` (exit 2), and that is expected.

   ```sh
   sudo /usr/local/bin/sw-block volume stop v1
   ```

   Where `sw-block host` runs, stop its volumes through it: `GET /list` names them, and each `POST /stop` must answer
   `stopped`. Where `covered` is not `yes`, the last writes may be on this server alone, and step 3 deletes nothing of
   the data disks (`/srv/d1`), so keep those until you know. Then end the program. The volumes are units of their own,
   and ending the program first would leave them running:

   ```sh
   curl -sS --unix-socket /run/sw-block/host.sock http://host/stop -d '{"volume":"ID","seen":N}'
   sudo systemctl disable --now sw-block-host
   ```

   For iSCSI guests, also remove the node record that discovery saved for each target this manual logged in to,
   including volumes deleted in section 6 (their logout in section 6 kept the record, and it logs in again at boot).
   Name each target and its portal, so no other target's record is touched:

   ```sh
   sudo iscsiadm -m node -T iqn.2026-12.io.seaweedfs:v1 -p 127.0.0.1:3260 -o delete
   sudo iscsiadm -m node -T iqn.2026-12.io.seaweedfs:v2 -p 127.0.0.1:3261 -o delete
   ```

2. **Stop blockmaster, and check that nothing of it runs.** The check must exit 0 and print `nothing runs`. If
   `systemctl` itself fails, or any unit is listed, do not go on:

   ```sh
   sudo systemctl disable --now sw-blockmaster
   units=$(systemctl list-units 'sw-block*.service' --state=active,activating,deactivating --no-legend) &&
     { test -z "$units" && echo "nothing runs" || echo "still running: $units"; }
   ```

   If you set the I/O caps of section 8, take them back now, with one name for each volume you capped. This also
   removes every other drop-in of these units, and `/etc/systemd/system.control/` keeps nothing of them. For a
   SeaweedFS that you keep, `sudo systemctl set-property seaweedfs IOWriteBandwidthMax=` clears only the cap:

   ```sh
   sudo systemctl revert sw-blockmaster sw-blockvolume@v1
   ```

3. **Remove sw-block.** The removal runs only after the same check succeeds in the same command. A failed query
   removes nothing. If section 1 put blockmaster's state on its own filesystem, empty and unmount it first, then
   delete its persistent mount configuration (its `/etc/fstab` line): `rm -rf` cannot remove a mount point, so
   the removal below would stop there. Unmount anything else mounted below these directories first, bind mounts
   included. `-xdev` and `--one-file-system` stop only at another filesystem: a bind mount from the same
   filesystem looks like a plain directory to them, and its source's contents would be deleted. Both commands
   below print nested mounts and remove nothing while one remains; `findmnt` lists the mounts, under their resolved
   paths. The commands decode the raw output's hex escapes once before comparing each directory's `realpath`;
   encoded line breaks refuse removal because the comparison is line-based. The final removal checks every directory
   it deletes, and also refuses mounts at those directories themselves. The empty-and-unmount step intentionally
   allows blockmaster's state mount itself so it can empty and unmount that filesystem first.

   ```sh
   units=$(systemctl list-units 'sw-block*.service' --state=active,activating,deactivating --no-legend) &&
     test -z "$units" && mounts=$(findmnt -rno TARGET) &&
     printf '%s\n' "$mounts" | awk '/\\x0[aAdD]/ { bad = 1 } END { exit bad }' &&
     roots=$(realpath -m /var/lib/sw-block-volume /var/lib/sw-block-master /etc/sw-block) &&
     /usr/bin/printf '%b\n' "$mounts" | R="$roots" awk 'BEGIN { n = split(ENVIRON["R"], d, "\n") }
       { for (i = 1; i <= n; i++) if (index($0, d[i] "/") == 1) { print; f = 1 } } END { exit f }' &&
     mountpoint -q /var/lib/sw-block-master &&
     sudo find /var/lib/sw-block-master -xdev -mindepth 1 -delete && sudo umount /var/lib/sw-block-master
   ```

   Then remove everything else:

   ```sh
   units=$(systemctl list-units 'sw-block*.service' --state=active,activating,deactivating --no-legend) &&
     test -z "$units" && mounts=$(findmnt -rno TARGET) &&
     printf '%s\n' "$mounts" | awk '/\\x0[aAdD]/ { bad = 1 } END { exit bad }' &&
     roots=$(realpath -m /var/lib/sw-block-volume /var/lib/sw-block-master /etc/sw-block /run/sw-block \
       /etc/systemd/system/sw-blockvolume@*.service.d /etc/systemd/system/sw-blockmaster.service.d) &&
     /usr/bin/printf '%b\n' "$mounts" | R="$roots" awk 'BEGIN { n = split(ENVIRON["R"], d, "\n") }
       { for (i = 1; i <= n; i++) if ($0 == d[i] || index($0, d[i] "/") == 1) { print; f = 1 } } END { exit f }' &&
     sudo rm -rf --one-file-system /var/lib/sw-block-volume /var/lib/sw-block-master /etc/sw-block &&
     sudo rm -f /etc/systemd/system/sw-blockmaster.service /etc/systemd/system/sw-blockvolume.service \
       /etc/systemd/system/sw-blockvolume@.service /etc/systemd/system/sw-blockvolume-ublk.service \
       /etc/systemd/system/sw-block-host.service \
       /etc/tmpfiles.d/sw-block.conf /usr/local/bin/blockmaster /usr/local/bin/blockvolume /usr/local/bin/sw-block &&
     sudo rm -rf /etc/systemd/system/sw-blockvolume@*.service.d /etc/systemd/system/sw-blockmaster.service.d /run/sw-block/locks &&
     sudo systemctl daemon-reload && sudo userdel sw-block
   sudo rmdir /mnt/v1 /mnt/v2 2>/dev/null || true   # the guest mount points (section 5's restore target too), if empty
   ```

   `/run/sw-block/guard` stays until the server is rebooted: it says which volumes did not close their local store, and
   a data disk outlives this removal. Do not remove it and install again in the same boot.

   With SELinux, remove the iSCSI port label that sections 3 and 5 added, and only that one: 3261 here, and any
   other port you labeled for this installation. Do not remove 3260 (the policy's own label) or a label that existed
   before this manual (`sudo semanage port -l | grep iscsi_port_t` shows them):

   ```sh
   sudo semanage port -d -t iscsi_port_t -p tcp 3261
   ```

   The SeaweedFS that section 0 created for this installation, and only that one:

   ```sh
   sudo systemctl disable --now seaweedfs &&
     state=$(systemctl show -p ActiveState --value seaweedfs) && test "$state" = inactive &&
     sudo systemctl revert seaweedfs &&           # section 8's I/O cap, if you set it
     sudo rm -rf /data/weed && sudo rm -f /etc/systemd/system/seaweedfs.service /usr/local/bin/weed &&
     sudo systemctl daemon-reload
   sudo rmdir /data 2>/dev/null || true         # if section 0 created it and it is now empty
   ```

## Appendix A. Build from source

Build in a clone of its own, in another directory: from section 1, step 1, run only the lines `TAG=` and `git clone`.
The lines after them download the release's files into the clone. git does not ignore these files, and a build beside
them says `modified=true`.

The Go version depends on the release you cloned, so read it from that clone's `go.mod`. The `go` line is the oldest
Go that builds it. Use the version that the `toolchain` line names; if there is no such line, use a release that is
not older than the `go` line.

| Release | `go` line | `toolchain` line |
|---|---|---|
| 1.2 and 1.3 | `go 1.26.0` | `go1.27.5` |
| v1.1.2 to v1.1.4 | `go 1.25.0` | none |

Take that Linux archive from https://go.dev/dl/ and check its sha256 against the one that page lists.

```sh
grep -E '^(go|toolchain) ' go.mod                    # the table's line for your release
GOVER=1.27.5                                         # that of 1.2 and 1.3; for another release, the version chosen above
ARCH=amd64                                           # arm64 on an arm64 host
GOTGZ="$HOME/go$GOVER.linux-$ARCH.tar.gz"            # not in the clone: a new file there makes the build modified=true
curl -fsSL -o "$GOTGZ" https://go.dev/dl/go$GOVER.linux-$ARCH.tar.gz
sha256sum "$GOTGZ"                                   # must equal the sha256 shown on https://go.dev/dl/
mkdir -p "$HOME/go$GOVER" && tar -C "$HOME/go$GOVER" -xzf "$GOTGZ"   # leaves any other Go alone
export PATH="$HOME/go$GOVER/go/bin:$PATH"            # this Go first
go version                                           # must print go$GOVER
for b in blockmaster blockvolume sw-block; do go build -o $b ./cmd/$b; done
./blockvolume --version                              # revision=<the tag's commit> modified=false
```

Then install them as in section 1, step 2.

## Appendix B. Two hosts and a planned move

This is the two-host variant of sections 0–5. A runs blockmaster, SeaweedFS and the initial holder (`s1`); B is
the move target (`s2`). Both use the same release and chunk store. The guest runs on A while A holds the volume,
then on B after the move. This procedure moves the block volume; it does not migrate a running guest application
or VM. Stop the application before unmounting and start it on B after checking its files.

### Addresses and certificates, before starting services

Install section 0's guest packages and section 1's binaries, user and units on **both** hosts. Install SeaweedFS
and run blockmaster only on A. Choose the private addresses before issuing certificates:

| Marker or address | Where it comes from and where to use it |
|---|---|
| `<A-IP>:9180` | A's private interface; blockmaster listen address and every CLI/holder's `--master` |
| `<A-IP>:18888` | SeaweedFS filer gRPC on A; every `--chunk-filer` |
| `<A-IP>:9201`, `<A-IP>:9202` | s1's data/control addresses, in the spec and A's holder settings |
| `<B-IP>:9201`, `<B-IP>:9202` | s2's data/control addresses, in the spec, move command and B's holder settings |
| `127.0.0.1:9203` | Holder status/chunk control, read on A before the move and on B afterwards |
| `127.0.0.1:4420` | Guest NVMe/TCP on the current holder's host; never replace it with a node address |

Use unused ports if these are occupied, changing every matching setting. Allow the control and SeaweedFS traffic
between the private hosts. SeaweedFS also advertises its master and volume-server addresses: both hosts must reach
those advertised addresses, not just the filer. In section 0's SeaweedFS unit, replace `-ip=127.0.0.1` with
`-ip=<A-IP>` before starting it. The example uses master 9333, filer HTTP 8888, filer gRPC 18888 and volume HTTP 8080;
confirm the actual listeners with `ss -ltn`. SeaweedFS traffic is not protected by blockmaster's mTLS: keep it on
the trusted private network.

Issue the certificates: a CA, a master certificate whose SAN includes `<A-IP>`, node certificates with CN `s1` and
`s2`, and a separate operator certificate on each host (CN `ops-a` and `ops-b`). Generate each private key on its
owning host and send only its CSR to the CA. Keep the CA signing key off the service hosts.

```sh
# on the CA machine, once
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 3650 \
  -subj "/CN=sw-block CA" -keyout ca.key -out ca.crt

# on the owning host, one key and CSR per certificate:
#   A: master (CN blockmaster), node (CN s1), operator (CN ops-a); B: node (CN s2), operator (CN ops-b)
openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj "/CN=s1" -keyout node.key -out node.csr

# on the CA machine, sign each CSR (the master's with its address in the SAN)
openssl x509 -req -in node.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 825 -out node.crt
openssl x509 -req -in master.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 825 \
  -extfile <(printf "subjectAltName=IP:<A-IP>") -out master.crt
```

A's role file (`/etc/sw-block/tls/roles`) has one line per client certificate, `sha256:<fingerprint> <role> <id>`,
where the id equals the certificate's CN: `node s1`, `node s2`, `admin ops-a` and `admin ops-b`. For each signed
client certificate, for example s1's signed `node.crt`:

```sh
echo "sha256:$(openssl x509 -in node.crt -outform DER | sha256sum | cut -d' ' -f1) node s1" >> roles
```

Background: [authenticate the control API](operator-guide.md#authenticate-the-control-api).

Install the CA certificate, that host's node certificate/key and operator certificate/key under
`/etc/sw-block/tls/` as `ca.crt`, `node.crt`, `node.key`, `operator.crt`, `operator.key`. A additionally needs
`master.crt`, `master.key` and `roles`. Use root-owned files, group `sw-block`, mode 0640 for service keys and
mode 0750 for the directory. Keep the operator key readable only by its operator (root in the examples below).
The commands below run in a root shell (`sudo -i` first). Run every `sw-block` command there **without** `sudo`,
including the ones sections 4, 6 and 12 print with `sudo /usr/local/bin/sw-block ...`: `sudo` resets the
environment even from root, so the command loses the `SW_BLOCK_TLS_*` credentials and cannot reach blockmaster
(`release not confirmed ... error reading server preface: EOF`). On each host, export the operator credentials before
CLI calls:

```sh
export SW_BLOCK_TLS_CERT=/etc/sw-block/tls/operator.crt
export SW_BLOCK_TLS_KEY=/etc/sw-block/tls/operator.key
export SW_BLOCK_TLS_CA=/etc/sw-block/tls/ca.crt
```

An ordinary user's exported variables are not automatically passed through `sudo`.

Each time a CA file is loaded, every PEM block it skips logs one line: `CA bundle "PATH": skipped block N:
reason=CLASS`, with N counted from 1 and CLASS `x509_parse_error` (the block does not parse as a certificate),
`not_certificate` (another PEM type) or `pem_headers` (a certificate block with PEM headers). The line carries no
content from the block. Fix or remove block N before relying on that root, for example during CA rotation. The other
loadable roots stay in use; a bundle with no loadable certificate is refused as local credentials (exit 78).

On A, section 2's spec must list **both** nodes, with data/control addresses from the table above. Keep v1's
4 GiB geometry and initial placement `s1/r1`. In `/etc/sw-block/blockmaster.env`, keep section 2's topology,
expected-slots and workspace settings, and replace the following two lines (literal addresses, no markers):

```sh
SWB_MASTER_LISTEN=<A-IP>:9180
SWB_MASTER_EXTRA_ARGS=--cluster-spec /etc/sw-block/cluster-spec.yaml --lifecycle-store /var/lib/sw-block-master/lifecycle --chunk-filer <A-IP>:18888 --chunk-path /swblock/chunks --tls-cert /etc/sw-block/tls/master.crt --tls-key /etc/sw-block/tls/master.key --tls-client-ca /etc/sw-block/tls/ca.crt --role-file /etc/sw-block/tls/roles --audit-log /var/lib/sw-block-master/audit.log
```

Then start blockmaster as in section 2. Check `cluster format-level` and `ops workspace show` with
`--master <A-IP>:9180`. A non-loopback listen without the complete mTLS configuration is refused.

### Start the holder and guest on A

`volume start` writes the instance settings but has no flags for the holder's mTLS credentials. Before its first
start, on **both** hosts add those flags to a per-instance systemd override. The root shell from `sudo -i`
starts in root's home, so this block reads the installed template by its absolute path. It copies the shipped
`ExecStart` unchanged except for appending the three TLS flags. The settings file's `--layout-id` and other extra
arguments remain in use:

```sh
mkdir -p /etc/systemd/system/sw-blockvolume@v1.service.d
test "$(grep -c '^  \$SWB_VOLUME_EXTRA_ARGS$' /etc/systemd/system/sw-blockvolume@.service)" = 1 &&
  { printf '[Service]\nExecStart=\n';
    sed -n '/^ExecStart=/,/^  \$SWB_VOLUME_EXTRA_ARGS$/p' /etc/systemd/system/sw-blockvolume@.service |
      sed 's|^  \$SWB_VOLUME_EXTRA_ARGS$|  $SWB_VOLUME_EXTRA_ARGS --master-tls-cert /etc/sw-block/tls/node.crt --master-tls-key /etc/sw-block/tls/node.key --master-ca /etc/sw-block/tls/ca.crt|';
  } > /etc/systemd/system/sw-blockvolume@v1.service.d/master-tls.conf
systemctl daemon-reload
```

The `test` must succeed; if it does not, inspect the shipped unit instead of starting with an empty override.
Keep this override aligned with the shipped `ExecStart` when upgrading the unit.

On **A**, start v1 using section 3, with these explicit network addresses:

```sh
/usr/local/bin/sw-block volume start v1 --master <A-IP>:9180 --server-id s1 --replica-id r1 \
  --data-addr <A-IP>:9201 --ctrl-addr <A-IP>:9202 --status-addr 127.0.0.1:9203 \
  --size 4GiB --nvme-listen 127.0.0.1:4420 --chunk-filer <A-IP>:18888
```

Wait for Healthy, then attach the guest on **A** using section 3's loopback `nvme connect`, discover the device,
make its filesystem once and mount it. Write your test files; save their `sha256sum` output outside the volume
and copy that manifest to B. Take a snapshot as in section 5 on A. Commands needing the master/filer use
`--master <A-IP>:9180 --chunk-filer <A-IP>:18888`; commands using `--status-addr` run on the current holder's host.

### Planned move A → B, with the guest following

Prepare B's certificates, override, binary and guest packages **before** moving. B must have no stale local copy
of v1; do not copy A's WAL or settings file to B. Do not use `volume stop` between sealing and the revocation ACK.

1. **On A**, check the files against the saved manifest and stop their writer. Then unmount and disconnect, the
   disconnect only after the unmount succeeded:
   in bash, with `NQN`, `nqn_left` and `nqn_gone` defined as in section 4:
   `umount /mnt/v1 && nvme disconnect -n "$NQN" && nqn_gone && echo detached`. Continue
   only after it prints `detached` (the disconnect can exit 0 without removing a controller). If the unmount
   succeeded but the disconnect did not (or printed `NOT DETACHED`), the attachment is unconfirmed: identify the
   device again with section 3's device step (exactly one device, no `STOP`; otherwise stop as below), run section
   4's mount check with that `DEV` (it must print `nothing mounted`), fix the cause and run only
   `nvme disconnect -n "$NQN" && nqn_gone && echo detached`. If the disconnect succeeded but
   `nqn_left` stopped on a record it could not read, do not run the mount check: resolve the read error and run
   only `nqn_gone && echo detached`. If it prints `NOT DETACHED`, handle it as a failed disconnect (from identifying
   the device again).
   In any state these steps do not cover (a check that cannot read what it needs, or a controller left without its
   namespace), stop: leave the guest, the volume and the holder as they are, save the status and logs, and report
   it; do not force a disconnect, and do not continue the move. Leave the holder running.
2. **On A**, read the current replica `R` and epoch `E`, then seal. Copy the returned sealed HEAD generation `G`:

   ```sh
   sw-block ops workspace show --master <A-IP>:9180 --volume v1
   sw-block ops chunk detach --plain --volume v1 --status-addr 127.0.0.1:9203 --timeout 120s
   ```

   Continue only after detach exits 0. `R`, `E` and `G` below are the values you just read, not literal arguments.
3. **On A**, revoke and repeat show until its recorded ACK matches **all three** values:

   ```sh
   sw-block ops workspace revoke --master <A-IP>:9180 --volume v1 --replica R --epoch E --sealed-gen G
   sw-block ops workspace show --master <A-IP>:9180 --volume v1
   ```

   Require `recorded ACK: R@E HEAD generation G`. The holder exits 0 by itself; a signal stop skips the ACK.
   Check `systemctl is-active sw-blockvolume@v1` reports inactive, then `systemctl disable sw-blockvolume@v1`
   on A so it does not start there at boot. Leave A's settings file and local store in place for now: step 7
   removes them once B serves the volume.
4. **On A**, move authority, keeping one request id for all retries:

   ```sh
   sw-block ops workspace move --clean --master <A-IP>:9180 --volume v1 --replica R --epoch E \
     --target-host s2 --target-data <B-IP>:9201 --target-ctrl <B-IP>:9202 --request-id move-v1-1
   ```

   An unknown outcome is settled by the same command and request id. Do not start B until the move is issued.
5. **On B**, start the holder immediately (within the new epoch's 30-second lease):

   ```sh
   /usr/local/bin/sw-block volume start v1 --master <A-IP>:9180 --server-id s2 --replica-id r1 \
     --data-addr <B-IP>:9201 --ctrl-addr <B-IP>:9202 --status-addr 127.0.0.1:9203 \
     --size 4GiB --nvme-listen 127.0.0.1:4420 --chunk-filer <A-IP>:18888
   ```

   If that lease has already expired, the holder waits for the re-grant barrier. For this new format-level-1
   cluster, the barrier is the master's grant deadline plus configured clock skew: with defaults and no renewal
   or master restart, 30 + 20 = 50 seconds after the move. A later renewal or master restart changes the relevant
   deadline or restart floor. Follow the holder's typed re-grant retry/barrier answer; keep the same move request
   id and target holder instead of issuing another move. The older format-level-0 horizon calculation in the
   lifecycle page is not the rule for this level-1 cluster.
6. **On B**, require Healthy and check `ops workspace show --master <A-IP>:9180 --volume v1`: holder `r1` at
   the new epoch and the issued `move-v1-1`. Connect NVMe using section 3's **loopback** command, discover B's
   device and mount the existing filesystem at `/mnt/v1`. **Do not run mkfs again.** Check the copied SHA-256
   manifest against the mounted files before restarting their writer. A no longer has a connected guest.
7. **On A**, only after step 6 passed, remove A's retired copy so it cannot start an old copy later. The holder's
   directory is the layout child `<durable root>/v1-<id8>`, where `<id8>` is the first 8 hex digits of the
   `--layout-id` in A's settings file. Read both from that file before removing it, and remove exactly that
   directory, with the checks of section 6, step 4: the settings must hold exactly one `--layout-id` with a full
   32-hex-digit id, and nothing may be mounted at or under the directory. Set `expected_mount` as there:

   ```sh
   expected_mount='<configured mount point>'
   if [ "$(systemctl is-active sw-blockvolume@v1)" = inactive ] && [ "$(systemctl is-enabled sw-blockvolume@v1)" = disabled ]; then
     env=$(systemd-run --quiet --wait --pipe --collect --uid=sw-block --gid=sw-block \
       --property=EnvironmentFile=/etc/sw-block/volumes/v1.env /usr/bin/printenv SWB_DURABLE_ROOT SWB_VOLUME_EXTRA_ARGS) &&
     root=$(printf '%s\n' "$env" | sed -n 1p) &&
     id=$(printf '%s\n' "$env" | sed -n 2p | awk '{for (i = 1; i <= NF; i++) if ($i == "--layout-id") {n++; v = $(i + 1)}}
       END {if (n == 1 && length(v) == 32 && v !~ /[^0-9a-f]/) print v}') &&
     test -n "$root" && test -n "$id" && root=$(realpath -e -- "$root") && test -d "$root" &&
     case "$root" in *[[:space:]\\]*) false ;; esac &&   # mount targets are compared as plain text
     test "$(findmnt --noheadings --list --output TARGET --target "$root")" = "$expected_mount" &&
     dir="${root%/}/v1-$(printf %.8s "$id")" &&   # a root of / gives /v1-..., not //v1-...
     mounts=$(findmnt --noheadings --list --output TARGET) &&
     printf '%s\n' "$mounts" | awk -v d="$dir" '$0 == d || index($0, d "/") == 1 {f=1} END {exit (f ? 1 : 0)}' &&
     {
       if test -d "$dir" && test ! -L "$dir"; then
         test "$(findmnt --noheadings --list --output TARGET --target "$dir")" = "$expected_mount" &&
         rm -rf --one-file-system -- "$dir"
       else test ! -e "$dir" && test ! -L "$dir"; fi
     } && rm /etc/sw-block/volumes/v1.env && echo 'retired copy removed' ||
     echo 'cleanup incomplete: check the expected mount, the layout id, the directory and the settings file'
   else
     echo 'the unit on A is not inactive and disabled: nothing removed'
   fi
   ```

   Never remove the durable root itself or a directory beside `v1-<id8>`: another volume's directory there is live
   data.

For iSCSI, use section 4's logout on A and section 3's loopback discovery/login on B instead of NVMe disconnect
and connect. The same seal, ACK and move sequence applies. Stop, snapshots and holder-status commands now run on B;
the master and filer remain on A. Keep the same volume size, replica id and chunk path throughout.

**Teardown on two hosts**, in the root shell, with its `sw-block` commands run without `sudo` (as above):

1. **On B, while blockmaster on A still runs:** unmount and disconnect the guest. Then run section 13 step 1
   (`sw-block volume stop v1`), which releases the lease through blockmaster on A, and steps 2 and 3, without the
   SeaweedFS block.
2. **On A:** skip section 13 step 1 for `v1`. The move made it B's: A's instance was revoked, its unit is inactive
   and disabled, and its settings file is gone, so `volume stop v1` would answer `settings: ... no such file or
   directory` (exit 2). Check that no holder runs on A (section 13 step 2's check must print `nothing runs`). Then run
   section 13 step 2, and step 3 with the SeaweedFS block.

Section 13's removal also removes the per-instance TLS override (`/etc/systemd/system/sw-blockvolume@*.service.d`).
Remove `/etc/sw-block/tls` with `/etc/sw-block`, and keep the CA key where it is.
