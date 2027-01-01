# Standalone deployment (systemd)

**Use this when:** you run `blockmaster` and `blockvolume` directly on a Linux
host, outside Kubernetes, for example as a local disk for VMs or for agent
workspace disks.

**Source of truth:** the flag definitions in `cmd/blockmaster/main.go`
(`parseFlags`), `cmd/blockvolume/main.go` (`parseFlags`) and
`cmd/blockvolume/chunk_remote.go` (`validateChunkFlags`). If this page and
`--help` disagree, `--help` wins.

For a first, read-only try without services, see
[first volume (read-only check)](#first-volume-read-only-check). For a write
test, see [write test (scratch host only)](#write-test-scratch-host-only).

## Upgrade order

Upgrade the `sw-block` CLI first: it works with holders of its own version and one older, not the reverse. Then
upgrade `blockmaster`, then `blockvolume`. Assignments and workspace
lease requests require the assigned server id. A new volume against an older
pre-release master stays not serving until the master is upgraded; an older
volume must also be upgraded to gain the assignment guard. Do not use endpoint
matching as a compatibility fallback. See [holder identity and upgrades](releases/holder-identity.md).

From v1.0.0 to v1.0.1, follow [Upgrade from v1.0.0 to v1.0.1](upgrade-v1.0.1.md).
## Get the matching files

The unit and settings files must come from the same commit as your
binaries. Always pin a full commit id (or a release tag once one exists),
never a branch name such as `main`. Run every command on this page from the
`seaweed-block` directory of that checkout:

```bash
git clone https://github.com/seaweedfs/seaweedfs && cd seaweedfs/seaweed-block
git checkout <commit>   # the commit your binaries come from
```

That is the SeaweedFS repository, which holds Seaweed Block from v1.1.2. For
binaries from v1.1.1 or earlier (a commit of the standalone repository), use
`git clone https://github.com/seaweedfs/seaweed-block && cd seaweed-block`
instead, and `https://raw.githubusercontent.com/seaweedfs/seaweed-block/<full-commit-id>/`
for the downloads below.

`<commit>` is the commit in your image tag (`sha-<commit>`) or the one you
built. Without git, download the same paths from
`https://raw.githubusercontent.com/seaweedfs/seaweedfs/<full-commit-id>/seaweed-block/`
into a directory with the same layout (`deploy/config/`, `deploy/systemd/`)
and run from there, with the binaries in that directory too. If your image's
commit has no `deploy/` directory (images published before these files were
added), do not mix revisions: build the binaries from your checkout instead
(Install, option 2).

## Files

| File | Install as | Purpose |
|---|---|---|
| [`deploy/config/blockmaster.env`](../deploy/config/blockmaster.env) | `/etc/sw-block/blockmaster.env` | blockmaster settings, commented |
| [`deploy/config/blockvolume.env`](../deploy/config/blockvolume.env) | `/etc/sw-block/blockvolume.env` | blockvolume settings, commented |
| [`deploy/config/blockvolume-ublk.env`](../deploy/config/blockvolume-ublk.env) | `/etc/sw-block/blockvolume-ublk.env` | Overrides for the root ublk variant |
| [`deploy/config/topology.yaml`](../deploy/config/topology.yaml) | `/etc/sw-block/topology.yaml` | One volume, one replica slot |
| [`deploy/systemd/sw-blockmaster.service`](../deploy/systemd/sw-blockmaster.service) | `/etc/systemd/system/` | blockmaster, as `sw-block`; state in `/var/lib/sw-block-master` |
| [`deploy/systemd/sw-blockvolume.service`](../deploy/systemd/sw-blockvolume.service) | `/etc/systemd/system/` | One blockvolume over NVMe/TCP or iSCSI, as `sw-block`; state in `/var/lib/sw-block-volume` |
| [`deploy/systemd/sw-blockvolume-ublk.service`](../deploy/systemd/sw-blockvolume-ublk.service) | `/etc/systemd/system/` | The same volume over ublk, as root; state in `/var/lib/sw-block-volume-ublk` |
| [`deploy/systemd/sw-block.tmpfiles.conf`](../deploy/systemd/sw-block.tmpfiles.conf) | `/etc/tmpfiles.d/sw-block.conf` | `/run/sw-block/locks`, the host volume locks; the units cannot create it and blockvolume refuses to start without it ([one process per volume](releases/one-process-per-volume.md)) |

Each unit has its own `StateDirectory=`, so the root ublk unit can never take
ownership of blockmaster's or the unprivileged volume's files. Run either
`sw-blockvolume` or `sw-blockvolume-ublk`, not both (they conflict).

> **Not a data migration.** The two volume units use different durable roots
> (`/var/lib/sw-block-volume/volumes` and `/var/lib/sw-block-volume-ublk/volumes`).
> Switching from one unit to the other does not move or reopen the existing
> volume: the other unit creates a new, empty volume. Keep using the unit
> that created a volume. Do not point both units at one directory or chown one
> unit's state for the other.

```bash
sudo useradd --system --no-create-home --shell /usr/sbin/nologin sw-block
sudo install -m 0755 blockmaster blockvolume sw-block /usr/local/bin/
sudo install -d -m 0750 -g sw-block /etc/sw-block
sudo install -m 0640 -g sw-block deploy/config/*.env deploy/config/topology.yaml /etc/sw-block/
sudo install -m 0644 deploy/systemd/*.service /etc/systemd/system/
sudo install -m 0644 deploy/systemd/sw-block.tmpfiles.conf /etc/tmpfiles.d/sw-block.conf
sudo systemd-tmpfiles --create /etc/tmpfiles.d/sw-block.conf
sudo systemctl daemon-reload
sudo systemctl enable --now sw-blockmaster sw-blockvolume
journalctl -u sw-blockvolume -f    # wait for "adopted as PRIMARY" (see the required setup below)
```

The binaries take command-line flags. The `SWB_*` variables are read only by
the example units, which turn them into flags. blockvolume itself reads only
`SW_BLOCK_ISCSI_CHAP_USERNAME` and `SW_BLOCK_ISCSI_CHAP_SECRET`.

All shipped blockvolume units restart failed processes after 5 seconds, except
exit 78 (superseded/deleted) and exit 79 (a revocation ACK is already recorded);
these are no-restart outcomes, and the final log line names the reason. Exit 75 retries
through the ordinary lease and HEAD-claim gates.
`StartLimitIntervalSec=600` and `StartLimitBurst=10` in `[Unit]` allow at most
10 starts in a 10-minute window; another start in that window is refused and
the unit enters `failed` (`start-limit-hit`). This bounds retries on a host
that no longer holds the volume. Each retry cycle is the assignment wait
(default 30 seconds) plus `RestartSec=5s`, so the retries reach the limit in
about 6 minutes, inside 600 seconds. Raising the assignment wait above about
55 seconds prevents this window from filling; raise `StartLimitIntervalSec`
with it to retain the bound. After correcting the assignment or disabling
the obsolete unit, an operator can use `systemctl reset-failed <unit>` and
`systemctl start <unit>` to resume attempts. An ACKed planned stop exits 0
and is not automatically restarted.

## Required setup: make the volume known to blockmaster

blockmaster gives a blockvolume an assignment only for a volume and replica
slot it already knows. It does not learn volumes from heartbeats. Without an
assignment, blockvolume starts, opens its storage and its listeners, and
serves no I/O.

Outside Kubernetes, a volume becomes known through the accepted-topology file.
Do these steps before you start blockvolume:

1. **Write the topology file.** One entry per volume, one slot per replica;
   `volume_id`, `replica_id` and `server_id` are required. This is
   [`deploy/config/topology.yaml`](../deploy/config/topology.yaml):

   ```yaml
   volumes:
     - volume_id: v1
       slots:
         - replica_id: r1
           server_id: s1
   ```

2. **Start blockmaster with the file and the matching slot count.**
   `--expected-slots-per-volume` must equal the number of slots of each
   volume: `1` here (the default is `3`).

   ```bash
   blockmaster --authority-store /var/lib/sw-block-master/authority --listen 127.0.0.1:9180 \
     --topology /etc/sw-block/topology.yaml --expected-slots-per-volume 1
   ```

   In `blockmaster.env` these are `SWB_MASTER_TOPOLOGY` and
   `SWB_MASTER_EXPECTED_SLOTS`. blockmaster reads the file only at start:
   after you change it, run `sudo systemctl restart sw-blockmaster`.

   **A replicated cluster** (volumes with `replication_factor` above 1, in a
   `--cluster-spec`) needs two flags that are off by default:
   - `--lifecycle-product-loop-interval 100ms` (the shipped chart's value):
     a replicated volume gets its primary from this loop. With the default
     `0` the loop is off:
     - blockmaster refuses to start when its cluster spec lists a replicated
       volume (`cluster spec volume v1 has replication factor 3 but
       --lifecycle-product-loop-interval is 0 (off): ...`);
     - creating a replicated volume is refused (`create volume: v1 has
       replication factor 3 but --lifecycle-product-loop-interval is 0
       (off): ...`).
     - a volume created at run time (`CreateVolume`) and not placed in the
       cluster spec is served only with the loop on; the shipped Kubernetes
       stacks set it. A refusal at create is planned for a later release.
   - `--failback-runtime-rpc`: the operator's failover (`sw-block ops
     failover`, below) calls it. Without it there is no manual failover.

   The failover needs an admin client certificate, so this blockmaster runs
   with authentication: the four mutual-TLS flags and `--audit-log`, which is
   required with them (see
   [Authenticate the control API](operator-guide.md#authenticate-the-control-api)).
   The single-replica start above needs none of these.

   Set `--launcher-replication-ack` to the same mode as every replicated
   volume's blockvolume `--replication-ack`; the examples use `sync-quorum`.
   Both default to `best-effort`, which acknowledges a write with no replica
   (see Failover below). blockmaster refuses to start with any other value
   (`--launcher-replication-ack="x" invalid; want best-effort, sync-quorum,
   or sync-all`). Change the profile (blockmaster's
   `--launcher-replication-ack` and every replicated volume's
   `--replication-ack`) only with the replicated volumes stopped: a primary
   whose line is assigned under another profile than its own does not serve
   and logs `ack profile mismatch: this volume runs --replication-ack X, its
   replicated line is assigned under Y; restart it with the master's profile`.
   The order: stop every replicated volume, change both flags, restart
   blockmaster, then start the volumes.

   ```bash
   blockmaster --authority-store /var/lib/sw-block-master/authority \
     --lifecycle-store /var/lib/sw-block-master/lifecycle \
     --cluster-spec /etc/sw-block/cluster-spec.yaml --expected-slots-per-volume 3 \
     --lifecycle-product-loop-interval 100ms --failback-runtime-rpc \
     --launcher-replication-ack sync-quorum \
     --tls-cert /etc/sw-block/tls/master.crt --tls-key /etc/sw-block/tls/master.key \
     --tls-client-ca /etc/sw-block/tls/ca.crt --role-file /etc/sw-block/tls/roles \
     --audit-log /var/lib/sw-block-master/audit.log \
     --listen 192.0.2.10:9180
   ```

   **Replicated volumes in this release** are a preview: under a writing guest
   a replica that misses writes is caught up only while the primary's log
   still holds them (past that, the default recovery mode refuses the rebuild;
   see the
   [replacement procedure](releases/v1.1.4.md#known-issue-replacing-a-replica-replicated-volumes-preview)), a durability
   shortfall becomes an I/O error once the host's retries run out, and
   `sync-all` refuses writes while a replica it counts is down (see
   [replicated volumes (preview)](operator-guide.md#replicated-volumes-preview)).
   - **One replicated factor per cluster.** `--expected-slots-per-volume` is one
     number for the whole cluster, and blockmaster decides only replicated
     volumes of that factor.
     - Under `--cluster-spec`, a replicated volume of another factor is
       refused: at start when the cluster spec lists it (`cluster spec volume
       v1 has replication factor 2 but --expected-slots-per-volume is 3: ...`),
       and at its create (`create volume: v1 has replication factor 2, but
       this master decides replicated volumes of 3 replicas ...`).
     - Single-replica volumes can share a `--cluster-spec` cluster with
       3-replica volumes (`--expected-slots-per-volume 3`); 2-replica and
       3-replica volumes cannot share one.
     - A static `--topology` holds one factor only, and is not checked at
       start: one volume with another slot count stops assignment for all of
       them, and shows only as a controller error on every tick.
   - **Failover.** Under `--cluster-spec` with the lifecycle loop on,
     blockmaster replaces a lost primary of a `sync-quorum` or `sync-all`
     volume by itself.
     - A primary whose heartbeat is stale (its host is off, or blockmaster
       cannot reach it), or that answers that it is not ready, is replaced
       through a fencing round. blockmaster fences the other replicas at the
       next epoch and promotes one only when enough of them answer. With
       `--replication-ack` `sync-quorum` or `sync-all`, the new primary holds
       every write that a successful flush (`fsync`) covered on the old one.
       The disk reports a write cache, so a write that completed after the
       last flush may be missing: recover the guest as after a crash (see the
       [operator guide](operator-guide.md#replicated-volumes-preview)). Over
       NVMe/TCP with native multipath, a flush in flight when the target
       stops can report success without being durable: there, count the writes
       since the last flush that ended before the interruption as possibly
       lost too, and check or restore them before the workload resumes. With
       default flags the new primary is assigned about 30 to 35 s after the
       old host is lost: its heartbeat counts as stale after
       `--freshness-window` (30 s), then the
       probe round and the fencing round wait at most 2 s each, on the
       lifecycle loop's next tick. The guest's I/O waits for that time plus
       its own reconnect to the new primary.
     - Do not count on the new primary to hold every flushed write. In v1.1.4
       and v1.2.x a former primary could come back with old blocks and serve
       them later; v1.3.0 repairs that, and we have not run the repair
       ([known issue](releases/replicated-volumes-preview.md#known-issue-up-to-v12x-a-failover-could-lose-flushed-writes)).
     - With `best-effort` (the default of `--replication-ack`) a write is
       acknowledged after the primary's own sync, with no replica, so
       blockmaster does not replace a lost primary by itself: the volume
       waits and is shown as `best_effort_no_automatic_failover`, and
       `sw-block ops failover` refuses it. For a replicated volume that
       has to fail over, set `--replication-ack` to `sync-quorum` (or
       `sync-all`), and read the same known issue first.
     - A volume whose replicas answer with no profile, or with another one
       than blockmaster's `--launcher-replication-ack`, is not replaced by
       itself either: it waits and is shown as `ack_profile_mismatch`, and
       the round names each answer (`master sync_quorum, answers
       r2=best_effort`).
     - A primary whose heartbeat is fresh but that does not answer the probe
       is unknown, not failed: it is not replaced by itself. Nor is a
       restarted primary inside its start grace.
     - When the round cannot decide (too few replicas answer), the volume
       waits and is shown as `fence_round_incomplete` until enough replicas
       answer. The operator's failover runs the same round, so it is refused
       too while they stay silent. Enough answers do not end the wait by
       themselves: a ready replica must hold the highest fenced end;
       otherwise the volume waits and is shown as `highest_end_not_ready`.
     - On a static `--topology` nothing is replaced by itself: the operator's
       failover is the only way.
     - The operator's failover needs blockmaster started with
       `--failback-runtime-rpc` and an admin client certificate
       (`SW_BLOCK_TLS_CERT`, `SW_BLOCK_TLS_KEY`, `SW_BLOCK_TLS_CA`). If its
       fencing round is refused, run the command again.
       `sw-block ops failover -h` describes the round and its exit codes.
   - **Reads during a partition.** An old primary cut off from blockmaster
     but still reachable by its clients can serve reads of its old data until
     the partition ends. With `sync-quorum` or `sync-all` its writes are
     refused, because the replicas it replicates to are fenced at the new
     epoch; with `best-effort` nothing fences it, so it keeps accepting them,
     and blockmaster does not replace it. With `sync-quorum` or `sync-all` the
     same holds after the operator's failover. Power the old node off or cut it
     from its clients to end this window.

3. **Start blockvolume with the identity of one slot.** `--volume-id`,
   `--replica-id` and `--server-id` (`SWB_VOLUME_ID`, `SWB_REPLICA_ID`,
   `SWB_SERVER_ID`) must equal one slot of the file: `v1`, `r1`, `s1` here.

**Check before starting blockvolume.** Without a usable topology, blockmaster
logs this line at start; if `journalctl -u sw-blockmaster` shows it, redo
steps 1 and 2:

```
blockmaster: WARNING: --topology not supplied or empty; controller will not mint assignments until topology is provided
```

A file that cannot be read or parsed stops blockmaster with
`blockmaster: topology: ...`.

**Check after.** blockvolume logs `blockvolume: volume v1 adopted as PRIMARY
at r1@<epoch>`, and its status shows a positive `Epoch`, `"Healthy":true` and
`"AuthorityRole":"primary"`:

```bash
journalctl -u sw-blockvolume | grep 'adopted as PRIMARY'
curl -s 'http://127.0.0.1:9203/status?volume=v1'; echo
```

`nvme-listening` alone does not prove this: blockvolume starts its NVMe/TCP
listener before it has an assignment. Without one, the status shows
`"Epoch":0`, `"Healthy":false` and `"AuthorityRole":"unknown"`.

| What you see | Missing step |
|---|---|
| blockvolume logs `blockvolume: subscribe stream: rpc error: code = Unknown desc = subscribe: volume "v1" not in accepted topology`, again every few seconds | blockmaster has no topology, or `v1` is not in it (steps 1, 2) |
| `walstore-chunk` only: `durable: chunk layer for volume=v1 waits for master authority (up to 30s): projection lacks healthy=false epoch=0`, and 30 s later `durable: chunk authority wait for volume=v1 ended after ...: assignment unavailable, not serving (projection lacks healthy=false epoch=0)` | The same. This wait runs once per start: after the fix, restart blockvolume too |
| No error in either log, and `"Epoch":0` stays | `--expected-slots-per-volume` differs from the slot count (step 2), or `--server-id` or `--replica-id` differ from the slot (step 3) |
| blockmaster logs `authority: rejected ask ...: workspace publication: no lifecycle VolumeRecord for v1; register it (CreateVolume) before publishing` | blockmaster runs with `--lifecycle-store`: a topology slot is then not enough, the volume also needs a volume record (below) |

**Workspace lease volumes (`--workspace-lease`).** The flag is required for every
`--durable-impl=walstore-chunk` volume. Blockvolume refuses to start without it:
unleased holders can both acknowledge writes, and an old holder can lose
acknowledged writes after a forced move. Plain walstore volumes do not require
this flag. Besides the steps above,
blockmaster needs `--workspace-rpc`, `--chunk-filer` (and blockvolume's
`--chunk-path`, when not the default) and `--lifecycle-store`, and the volume needs a single-replica volume record in
that store. To create and place an RF1 volume online on an already registered
host, use:

```bash
sw-block ops volume create --master 127.0.0.1:9180 --size-bytes 268435456 \
  --protocol nvme --transport tcp --server-id s1 --replica-id r1 \
  --data-addr 192.0.2.10:9201 --ctrl-addr 192.0.2.10:9202 v1
```

This creates the volume's ready store, prepares its per-volume endpoints and
records placement. Its JSON `status: "placement_recorded"` does not mean the
target is serving: resolve its layout id below, then configure and start
blockvolume as described above. Host registration is a prerequisite; this
command does not register a host. Use the same TLS environment as `ops chunk`.
Invalid arguments exit 2, a definite refusal exits 78, and an unknown outcome
or a store not yet ready exits 75 when the answer is retryable. A typed non-retryable `outcome_unknown` exits 3. Earlier steps may already be recorded;
retry with the identical name, size, protocol, host, replica and endpoints.
If that retry reports `volume already assigned; use move` (exit 78), the
master has already assigned the volume: inspect `ops workspace show` and
follow its state. The command does not overwrite that assignment.
The command does not roll back partial work. Its default deadline is 10 seconds
for all three RPCs (`--timeout` changes only the wait).

The default is NVMe/TCP. The whole command requires an **ADMIN** identity;
all three RPCs are strict audited writes.

For a volume absent from the master's static topology, start blockmaster with
`--lifecycle-product-loop-interval 100ms` (or another positive interval).
Otherwise the first create is refused with exit 78 and `FailedPrecondition`,
naming that flag as the cure, before any volume record or store is created.
First placement has the same admission for an existing volume without an intent. A statically listed
RF1 volume can use its static observation controller with the loop off.
Turning the loop off later does not stop volumes already assigned; identical
create and placement retries keep their existing result and conflict rules.

New volumes are limited to **1 TiB** (1099511627776 bytes). A larger create
is refused with exit 78; its diagnostic includes `volume too large` and
`exceeds the maximum of 1099511627776 bytes`. No binding or placement follows.

To abandon the volume after creation or binding, delete the volume that never
served:

```bash
sw-block ops chunk volume-delete --master MASTER --volume v1 \
  --chunk-filer FILER --request-id abandon-v1
```

Keep that request id for retries. Completion removes the volume's store and
master placement/binding records, releasing both prepared endpoint
reservations. Do not remove master files by hand. If placement already resulted
in a lease, obey the printed `live until` horizon; if the holder served, follow
the seal/revoke/ACK steps in [Delete a volume](volume-lifecycle.md#delete-a-volume).
The deleted name cannot be reused in this release.

Check with `sw-block ops workspace show --master 127.0.0.1:9180
--volume v1`; it names the first missing piece: `workspace RPC disabled`,
`lifecycle store unavailable`, or `workspace move requires an existing RF1
volume`. A move target must also be a registered node, or the move is refused
with `move target node "s2" is not registered`.

### Resolve the LOCAL volume's layout id

Before starting a standalone `walstore-chunk` blockvolume for an existing
volume, ask the same master for its layout id:

```bash
sw-block ops volume resolve --master 127.0.0.1:9180 v1
```

The command prints only the full 32-hex-digit id and a newline. Pass that
value as `blockvolume --layout-id <printed-id>` along with `--volume-id v1`
and the other startup flags. For the example systemd units, add
`--layout-id <printed-id>` to `SWB_VOLUME_EXTRA_ARGS` in
`/etc/sw-block/blockvolume.env` before starting the service. Resolve each
volume separately; do not mint an id or copy another volume's value.

This is a read-only query of the master's volume record, using the same
TLS and token environment settings as `ops chunk`. For a replicated installation
using mutual TLS, set all three file paths: `SW_BLOCK_TLS_CERT` (client
certificate), `SW_BLOCK_TLS_KEY` (client private key) and `SW_BLOCK_TLS_CA`
(CA that verifies the master). A missing volume, an
invalid identity or an unreachable master prints no id. Exit 75 means the
master answer is unavailable or unknown: retry the query. Exit 78 means a
definite refusal (including not found or an invalid identity): correct it
before starting blockvolume. Invalid command arguments return 2. The query does not create a
volume or prove frontend readiness.

## blockmaster settings

| Variable | Flag | Default | Meaning |
|---|---|---|---|
| `SWB_MASTER_AUTHORITY_STORE` | `--authority-store` | required | Durable authority store: assignments, epochs, leases |
| `SWB_MASTER_LISTEN` | `--listen` | `127.0.0.1:0` | gRPC address; unauthenticated, keep it on loopback or a trusted network |
| `SWB_MASTER_TOPOLOGY` | `--topology` | empty (no assignments minted: no volume serves) | Accepted-topology YAML: volumes and replica slots; required outside Kubernetes, read only at start |
| `SWB_MASTER_EXPECTED_SLOTS` | `--expected-slots-per-volume` | `3` | Replica slots per volume; `1` for a single replica |
| `SWB_MASTER_FRESHNESS_WINDOW` | `--freshness-window` | `30s` | How long a heartbeat stays fresh |
| `SWB_MASTER_PENDING_GRACE` | `--pending-grace` | `1s` | Startup grace before a missing observation is unsupported |
| `SWB_MASTER_WORKSPACE_RPC` | `--workspace-rpc` | `false` | Workspace lease, revocation and move RPCs; HEAD is read through the layout catalog (`--chunk-filer`, `--chunk-path`, and for SeaweedFS gRPC TLS `--chunk-tls-cert`, `--chunk-tls-key`, `--chunk-ca`, in `SWB_MASTER_EXTRA_ARGS`) |
| `SWB_MASTER_WORKSPACE_MAX_CLOCK_SKEW` | `--workspace-max-clock-skew` | `20s` | Clock-skew bound for workspace leases and forced moves; must be >10.1s and <60s so half-skew exceeds the configured fence-exit budget, assuming normal scheduling |
| `SWB_MASTER_EXTRA_ARGS` | any | empty | Other flags; the Kubernetes `--launcher-*` and `--lifecycle-*` flags are set by the Helm chart |

## blockvolume settings

| Variable | Flag | Default | Meaning |
|---|---|---|---|
| `SWB_MASTER_ADDR` | `--master` | required | blockmaster gRPC address |
| `SWB_SERVER_ID`, `SWB_VOLUME_ID`, `SWB_REPLICA_ID` | `--server-id`, `--volume-id`, `--replica-id` | required | Must match a topology slot |
| `SWB_DATA_ADDR`, `SWB_CTRL_ADDR` | `--data-addr`, `--ctrl-addr` | required | Data-path and control-path addresses |
| `SWB_STATUS_ADDR` | `--status-addr` | empty (off) | Status HTTP endpoint; loopback only, unauthenticated |
| `SWB_HEARTBEAT_INTERVAL` | `--heartbeat-interval` | `2s` | Heartbeat interval |
| `SWB_RECOVER_TIMEOUT` | `--recover-timeout` | `30s` | Time without completed recovery work before reporting `recovery_stalled` (paused while awaiting master authority) |
| `SWB_DURABLE_ROOT` | `--durable-root` | empty (in memory, not durable) | Storage directory; writable by the service user |
| `SWB_DURABLE_IMPL` | `--durable-impl` | empty (auto) | Auto creates new volumes as `walstore`, opens existing ones with their on-disk format, and refuses a `walstore-chunk` root; so does every explicit value other than `walstore-chunk` (a chunk root holds data that may live only in the remote HEAD: open it with `--durable-impl=walstore-chunk` and its remote configuration). Explicit: `walstore`, `walstore-chunk` (checkpointed mode). The removed experimental engines (`smartwal`, `parallel-walstore`) are refused. The examples set `walstore`. |
| `SWB_DURABLE_BLOCKS` | `--durable-blocks` | `2048` | Blocks of the volume. An existing `walstore` volume that has fewer is made larger at the start (see "Make a volume larger" below); one that has more keeps its size |
| `SWB_DURABLE_BLOCKSIZE` | `--durable-blocksize` | `4096` | Block size on first create |
| `SWB_NVME_LISTEN` | `--nvme-listen` | empty (off) | NVMe/TCP target; loopback only, no authentication |
| `SWB_NVME_SUBSYSNQN` | `--nvme-subsysnqn` | empty | Subsystem NQN; required with `--nvme-listen` |
| `SWB_NVME_NS` | `--nvme-ns` | `1` | Namespace id |
| `SWB_NVME_MAX_H2C_DATA_LENGTH` | `--nvme-max-h2c-data-length` | `0` (target default) | MaxH2CDataLength in bytes |
| `SWB_UBLK_DEVICE` | `--ublk-device` | `-1` (off) | Serve as `/dev/ublkbN`; needs root and `ublk_drv` |
| `SWB_UBLK_QUEUES` | `--ublk-queues` | `0` (1 queue) | ublk hardware queues |
| `SWB_UBLK_QUEUE_DEPTH` | `--ublk-queue-depth` | `0` (64) | In-flight requests per queue |
| `SWB_ISCSI_LISTEN` | `--iscsi-listen` | empty (off) | iSCSI target; loopback only |
| `SWB_ISCSI_IQN` | `--iscsi-iqn` | empty | Target IQN; required with `--iscsi-listen` |
| `SWB_ISCSI_PORTAL_ADDR` | `--iscsi-portal-addr` | bound address | Advertised TargetAddress |
| `SWB_ISCSI_LUN` | `--iscsi-lun` | `0` | LUN id |
| `SWB_ISCSI_DATAOUT_TIMEOUT` | `--iscsi-dataout-timeout` | `0` (target default) | R2T/Data-Out wait bound |
| `SW_BLOCK_ISCSI_CHAP_USERNAME`, `SW_BLOCK_ISCSI_CHAP_SECRET` | `--iscsi-chap-username`, `--iscsi-chap-secret` | empty | Target-side CHAP; requires `--iscsi-listen` |
| `SWB_REPLICATION_ACK` | `--replication-ack` | `best-effort` | `best-effort`, `sync-quorum` or `sync-all` |
| `SWB_WAL_RETENTION_LSNS` | `--wal-retention-lsns` | `0` | walstore: WAL kept past the checkpoint for catch-up |
| `SWB_RECOVERY_MODE` | `--recovery-mode` | `legacy` | `dual-lane` rebuilds a replica that fell behind the primary's WAL; `legacy` refuses that rebuild and the replica stays degraded (`legacy_rebuild_refused`). Set `dual-lane` on the primary and on its replicas: a dual-lane replica also listens on its data port + 1, which the primary must reach. Only the sending primary refuses: a replica still accepts a legacy rebuild from a primary not yet upgraded, so upgrade primaries first. Until both ends run `dual-lane`, a lagging replica stays degraded: a `legacy` primary refuses the rebuild, and a `dual-lane` primary cannot reach a replica that does not listen on port + 1 |
| `SWB_DEGRADED_PROBE_INTERVAL` | `--degraded-probe-interval` | `0` (off) | Degraded-peer probe interval |
| `SWB_DEGRADED_PROBE_COOLDOWN_BASE` / `_CAP` | `--degraded-probe-cooldown-base` / `-cap` | `5s` / `60s` | Per-peer probe backoff |
| `SWB_CHUNK_FILER` | `--chunk-filer` | empty | SeaweedFS filer gRPC address; required with `walstore-chunk` |
| `SWB_CHUNK_PATH` | `--chunk-path` | `/swblock/chunks` | Filer directory, one directory per volume |
| `SWB_CHUNK_COLLECTION`, `SWB_CHUNK_REPLICATION` | `--chunk-collection`, `--chunk-replication` | empty (filer default) | Placement of chunk needles |
| `SWB_CHUNK_CAPTURE_INTERVAL` | `--chunk-capture-interval` | `0` (no timer) | Automatic cut interval, e.g. `15m`. With the timer enabled, the first timer cut after a start becomes due within min(interval, 5 minutes) |
| `SWB_CHUNK_SNAPSHOT_SCHEDULE` | `--chunk-snapshot-schedule` | `daily:7` | Scheduled named snapshots: `daily:N` or `weekly:N` (one per period on a stable per-volume grid, the newest N kept), or `off` |
| `SWB_CHUNK_UPLOAD_CONCURRENCY` | `--chunk-upload-concurrency` | `8` | Parallel chunk uploads (1..64) |
| `SWB_CHUNK_CONTROL_ENDPOINT` | `--chunk-control-endpoint` | `false` | `/chunk/*` routes on the status listener |
| `SWB_WORKSPACE_LEASE` | `--workspace-lease` | `false` | Required for walstore-chunk: require a master lease; fail closed without one |
| `SWB_VOLUME_EXTRA_ARGS` | any | empty | Other flags (Kubernetes gate and source-gated flags; SeaweedFS gRPC TLS: `--chunk-tls-cert`, `--chunk-tls-key`, `--chunk-ca`) |

The `--chunk-*` and `--workspace-lease` flags are refused unless
`--durable-impl=walstore-chunk`; leave them at their defaults otherwise.

`--chunk-filer` must name the only filer of its filer group. At startup
blockvolume asks that filer for its masters, then requires every configured
master to answer and name the same leader. Only that leader's list decides:
it must contain exactly the configured filer, and the selected master must
confirm its leadership again after listing. A follower's empty list is
not evidence for or against admission. A leader listing another filer or
several refuses at once. Missing master answers, disagreement about the
leader, or an empty leader list retry every second within 60 s, then refuse.
The check does not detect a second filer started within about 15 seconds
before the volume, or at any time after it starts, because the leader's
registration list can lag: do not add filers to the group while volumes run.
SeaweedFS 4.53 provides the typed `GetMasterConfiguration.leader` report
(verified against that release's protocol and implementation); other versions
are not qualified here, and a master lacking the report is refused at the bound.

## Notes

- The control plane, the status endpoint and the NVMe/TCP target have no
  authentication. Keep them on loopback or a trusted network.
- A volume's block size is fixed when it is created. More `SWB_DURABLE_BLOCKS`
  make an existing `walstore` volume larger (see "Make a volume larger" below);
  fewer have no effect on it.
- <a id="durable-root-storage"></a>**Put the durable root (`SWB_DURABLE_ROOT`, `--durable-root`), which holds the WAL, on low-latency local storage (NVMe or equivalent).** Guest flush latency depends on the durable root's sync latency when writes need syncing. Snapshots and cuts that sync the store can also take longer on slower storage.
  - **Why:** the root holds the volume's WAL. blockvolume acknowledges a flush that covers unsynced writes only after a sync there that covers them has completed. A flush that finds every write already synced may be answered without a new one.
  - **Attach shows it too:** attaching or taking over a volume runs synchronous writes on the root (the store open and recovery, then the HEAD claim's local seed: an fsync and a checkpoint publish).
    - **Measured on one host,** with its root on another disk (not NVMe), in half of the attaches: that fsync took 158-171 ms and the checkpoint publish 0.5-1.0 s.
    - **On an NVMe root,** and in that disk's other attaches: the fsync took 50-75 microseconds and the publish 2-3 milliseconds.
    - **Cause:** not yet established.
  - **Check the device:** `lsblk -d -o NAME,ROTA,TRAN,MODEL`, and the line blockvolume logs at start, `storage: WAL/extent sync=... file=... reason=...`, whose reason names the root's device.
  - **Nothing checks it for you, and the defaults do not choose a disk:** blockvolume does not check the disk's latency or media type. The shipped units and `sw-block volume start` put the root under `/var/lib/sw-block-volume`, and the ublk unit (`sw-blockvolume-ublk.service`) under `/var/lib/sw-block-volume-ublk`. The units use `ProtectSystem=strict` and grant persistent volume storage under their own `StateDirectory`; changing the durable root alone does not grant write access to another disk. Keep the path and mount the disk there or above it, before the volume is created: a disk mounted over an existing root hides the local data already there. With the Helm chart the root inside the pod is under `blockmaster.durableRoot`, `/var/lib/sw-block` by default. With the chart's default values, the node directory behind it is `/var/lib/sw-block/k8s/volumes`; for other values see [where volume data lives](../charts/seaweed-block/README.md#where-volume-data-lives). All these defaults are on the host's root disk unless another filesystem is mounted there.
- **The device lookups work with native NVMe multipath on or off** (`nvme_core.multipath`; `Y` is the Ubuntu
  default). The lookup below, and the CSI node plugin's, ask each `/sys/block/nvmeXnY` for its subsystem
  (`device/subsysnqn`), which is there in both modes. With multipath off the namespace is not listed under
  `/sys/class/nvme-subsystem/nvme-subsysN/`, so do not look for it there. To see the mode:
  `cat /sys/module/nvme_core/parameters/multipath`. With multipath off, connect one path only: each further path
  is another block device of the same disk. The CSI node plugin refuses a volume published with several portals on
  such a node before it connects anything, and one that shows more than one device. Under a mount it adds or
  replaces no path there: a volume whose published portal changes, or whose path is lost, must be unstaged and
  staged again. It attempts to load `nvme_core` when the module is absent, leaves the mode unknown when that
  fails, and treats a kernel that does not show the parameter as one without native multipath. It also stages no
  NVMe volume on a node while any NVMe namespace or controller there cannot be read in sysfs (each stage waits
  30 s and names the entry). The other steps of this page were measured with multipath on.
- **A partition longer than `--ctrl-loss-tmo` less about 50 s (about 130 s with the 180 s in the commands on this
  page) removes the disk from the guest:** the holder serves again about 50 s after the link is back, and by then
  the host has given up on the controller and the namespace's device has gone. A longer value, or
  `--ctrl-loss-tmo=-1` (retry without end), keeps the device, and its I/O blocks until the holder serves again
  ([host connect settings](operator-guide.md#host-connect-settings)). The setting retries the configured address
  only; after a move the guest must connect to the new host.
- ublk needs root. Use `sw-blockvolume-ublk.service` instead of editing the
  unprivileged unit, and load `ublk_drv` at boot
  (`echo ublk_drv | sudo tee /etc/modules-load.d/ublk.conf`).

## Quick start: sw-block mini

One command starts a single-host setup on loopback, the way `weed mini` does for SeaweedFS:

```bash
sw-block mini --dir ./swb-mini          # blockmaster and blockvolume next to sw-block; weed from PATH or --weed
```

- **With a `weed` binary** (`--weed PATH`, or on PATH), mini starts `weed mini` and runs volume `v1` as `walstore-chunk`, with the chunk control endpoint on. This is the supported configuration: snapshots of `v1` work at once. A restore into a new volume is not possible inside a `mini` trial yet; use the standalone setup ([Restoring a snapshot into a new volume](#restoring-a-snapshot-into-a-new-volume)).
- **Without `weed`,** it runs `walstore` and says so in its first lines: no snapshots, not the supported configuration.
- **Visibility:** it prints every command before it runs it, and each process logs to `<dir>/<name>.log`.
- **It does not connect the volume.** It never runs `sudo` or `nvme connect`; it prints the connect command, the status URL and the next commands (snapshot, checks).
- **Stopping:** Ctrl-C stops everything it started, the last started first. So does any of its processes exiting.
  - If you connected v1, unmount it and run `sudo nvme disconnect -n <nqn>` **before** stopping mini. Otherwise a mounted filesystem sits on a stopped target while the kernel retries for 3 minutes. mini prints this with the connect command and again when it stops.
  - The data stays in `--dir`; `sw-block mini --dir <dir> --reuse` (printed at stop, quoted for the shell) starts it again, with that run's size, ports, mode and NQN (recorded in `<dir>/mini.json`; a flag that differs is refused).
- **It is a trial setup:** one host, loopback, no authentication.
- **No root:** blockvolume's volume lock is in `<dir>/locks` (`--volume-lock-dir-test-only`, a hidden override that blockvolume refuses under systemd), so mini starts as any user without the tmpfiles.d entry. Every command it prints names sw-block and weed by their absolute paths.
- **Snapshots:** mini runs `v1` with `--chunk-snapshot-schedule off` and prints the command that takes one; the units' daily schedule is not part of a trial.
- **A failed start** stops what it started and prints the `--reuse` command that starts again on the same `--dir` (or remove the directory and start fresh).
- **Refusals:** it refuses a `--dir` that already exists, unless you pass `--reuse` to start again on it, and refuses a port that is already in use. `--port-shift N` moves every port by N, for a host where a default port is taken.
- **Size:** `--size` sets v1's size (default `256MiB`). Volumes above the release maximum are refused by blockmaster as usual.

mini uses the commands of the sections below; the steps there remain the way to run each piece yourself.

## Volume start and stop (systemd)

`sw-block volume start` and `sw-block volume stop` run one volume as an instance of the template unit `sw-blockvolume@<volume>.service` (`deploy/systemd/sw-blockvolume@.service`). Each is one command for the whole job; each prints every step before it runs it and stops at the first step that answers otherwise than expected, saying how to go on. Both need root (`sudo`): they write under `/etc/sw-block` and run `systemctl`.

**`sudo sw-block volume start <volume> --server-id S --replica-id R --data-addr A --ctrl-addr A --status-addr 127.0.0.1:P --size 1GiB --nvme-listen A [--chunk-filer F [--chunk-tls-cert C --chunk-tls-key K --chunk-ca CA]]`**
- It starts an **existing volume**: one already in blockmaster's cluster spec. Creating a volume from this command comes later; until then, for a new volume add it to the cluster spec and restart blockmaster (see "Required setup" above), then run `volume start`.
- It writes `/etc/sw-block/volumes/<volume>.env` (the keys of `deploy/config/blockvolume.env`), resolves the volume's layout id at `--master` (with `--chunk-filer`: walstore-chunk), runs `systemctl enable --now`, waits until `/status` reports the volume Healthy (`--wait`, default 2m), and prints the connect command.
- The unit's volume id is its instance name; the local data goes to `/var/lib/sw-block-volume/<volume>` unless `--durable-root` says otherwise.
- Before starting a walstore-chunk unit, it reads blockmaster's current-holder fact, resolved from the authority line and committed placement. A successful reply from the preceding master version omits the current-holder, never-published and owner-unreadable markers; start and stop then use the legacy path, with no new revoke or move, preserving CLI-first upgrades. A new master reports an unreadable owner explicitly while preserving the full query status; automatic start/release still refuse. START never guesses ownership from bindings. Bindings reserve targets; they do not prove ownership. An unknown/inconsistent current holder or a volume served elsewhere is refused without force advice. With this host's binding, a clean release (ACK for this server/replica at the current epoch) issues a same-host clean move to epoch+1 using the retained binding, with no admin step. Its request id comes from the volume and released epoch; a lost-answer rerun starts directly once the issued grant is visible. A revoked bound line without that ACK is refused with exit 2, even after expiry; only a proven local owner gets the exact `ops workspace force-move ... --confirm-forced` command and possible-loss warning. Start never forces automatically. Without this host's binding, start follows the existing-line path after checking the master-reported owner, including an unrevoked first-grant line with no move or ACK.
- The same command again is safe. Other settings over an existing file are refused unless `--replace`, and `--replace` is refused while the unit runs.
- With `--iscsi-listen` on a port other than 3260, label the port for SELinux on each initiator host that logs in (EL9, enforcing): `sudo semanage port -a -t iscsi_port_t -p tcp <port>` (`semanage` is in `policycoreutils-python-utils`). Without it, `iscsiadm` discovery or login fails and the audit log shows an AVC denial for `iscsid` on that port. 3260 is labelled already. Each volume has its own iSCSI port, so label each one.
- The unit is ordered after `sw-blockmaster.service` when both run on the host, but does not start it: a master you stopped stays stopped when a volume starts or restarts.

**`sudo sw-block volume stop <volume> [--force] [--no-cut] [--timeout 2m]`**
1. **Guests.** It refuses while a guest is connected (`/status/guests`: NVMe/TCP hosts and iSCSI sessions), unless `--force`. This protects a connected guest from I/O errors; it is not a completeness guarantee. A host that vanished (a killed VM, a partitioned host) still counts until its TCP connection closes: when you know nothing uses the volume, `--force` stops it. ublk and NVMe/RDMA guests are not counted.
2. **Cut.** It takes a cut (walstore-chunk). When the cut fails or its outcome is unknown, it refuses and stops nothing: the local data is safe on this host, and the message gives the age of the object store's recovery point (from the holder's last cut; "age unknown (since restart)" after a restart). Running the same command again starts a fresh attempt, which can upload everything again after a failed cut; a cut whose outcome is unknown may settle without uploading again. A cut has no total time limit, only its progress window. `--no-cut` stops without a cut. The time in the closing line is taken before the cut's request, so the cut covers every write before it.
3. **Release mode.** It reads the master's bindings and prints the selected mode. If this host has no live binding for the volume, it uses the v1.1.0 path: cut, unit stop, no revoke. With this host's binding, it revokes the running holder's own epoch and waits, bounded by one lease, for the recorded clean release. The ACK retains the binding for the next same-host epoch+1 start; no admin preparation is needed. Only the recorded ACK reads `released`, never the unit's exit status. A moved volume prints `not released`; an unreadable record/status, refused or unanswered revoke, or missing ACK prints `release not confirmed`; either way the unit stops and exits 1. A stopped unit's rerun only reads the record. A revoked bound line without an ACK is refused by start; unknown or elsewhere ownership never receives force advice.
4. **Unit.** It runs `systemctl stop`. Only an `inactive` or `failed` unit is "nothing to stop". A unit in a transitional state (`activating`, `deactivating`, `reloading`) may still have a live holder, so the guest read and the cut stay; if the holder is down they refuse, and `--force --no-cut` stops the unit. It then disables the unit, including an already inactive unit, so stop persists across reboot. A direct restart of a cleanly released epoch is refused by the holder (exit 79). Use `volume start` with the same flags to obtain the clean epoch+1 grant before starting it again.

Its output ends with what it promises, and only that:

```text
recovery point in the object store: the cut at <time>; the unit is stopped, and a write acknowledged after the cut (only from a guest that connected after the check) is on this host's disk only
```

The line is printed after the unit stopped, so it speaks of the writes between the cut and the stop: with no guest counted at the check, only a guest that connected after it can have made one. A stop that went on with a guest connected or uncounted (`--force`) says so in the same place, and a `--no-cut` stop names the last confirmed cut instead.

The commands print their own hints with the absolute path `/usr/local/bin/sw-block`: `sudo` on EL9 resets `PATH` to its `secure_path`, which has no `/usr/local/bin`, so a bare `sudo sw-block` is not found there. Run the commands of this page the same way on such a host.

A walstore volume (no `--chunk-filer`) has no object store; its stop says so. `sw-block mini` stays a foreground trial with its own children; a mini and a unit cannot both serve one volume on a host (the host volume lock, and the store's lock on its root).

### Volume backup and restore

Both are whole-job commands over existing calls, for walstore-chunk volumes started with `volume start`. Neither keeps state of its own: every request id is derived from the command's arguments and every step checks before it acts. A command interrupted anywhere, a host power loss included, is finished by running it again unchanged. Every failure message names the exact command to run next.

**`sudo sw-block volume backup <volume> --name S`** takes a named snapshot of the running volume through its holder (the call `ops chunk snapshot` makes). `--name` is required: the operator's name is what a re-run resumes (a name the command chose itself would be lost with its terminal). The snapshot carries the label `sw-block-backup` with the request's id. The holder answers an existing name with the snapshot already there, so the same command with the same `--name` finds its own snapshot and never takes a second one. A snapshot of that name that this command did not take (another backup's, or one from `ops chunk snapshot` or the schedule) is refused as `snapshot_name_taken`. An answer missing the HEAD generation, cut LSN or time is an unknown outcome, and the message names the same command. The output names the snapshot's HEAD generation, cut LSN and time, and the restore command for it.

**`sudo sw-block volume restore <volume> --snapshot S --as <new> --replica-id R --data-addr A --ctrl-addr A --status-addr 127.0.0.1:P --nvme-listen A`** restores the snapshot into a new volume on this host:
1. **Restore.** It runs the master's restore create (the call `ops chunk restore` makes), with the request id derived from `<new>`, the source and the snapshot. The master journals the operation, so a re-run of the same request completes it, and a request with another id for the same name is refused (`target_exists`).
2. **Place.** It records the new volume's binding and placement on this host (the calls `ops volume create` makes). This step runs only after the master confirms the new volume store-ready. Once the volume's authority line is published (even before any lease is granted on it), the master refuses any placement, an identical one included. So the step first reads the published line (`QueryVolumeStatus`) and the bindings (`QueryWorkspace`):
   - a line for this replica, with this server's binding, is this restore's placement, and the step is done (a re-run after a finished restore);
   - a line for anything else refuses, naming the abort.
   - A placement refused because the line was published in between is read again: this exact placement counts as done, anything else refuses.
3. **Start.** It runs `volume start`'s steps for `<new>`, with the source's master, server id and chunk filer and the restored size.

The source is never touched, and `<new>` must be a new name. Refusals keep their typed codes (`snapshot_not_found`, `target_exists`, `restore_source_not_own`).

**`sudo sw-block volume restore <volume> --snapshot S --as <new> --abort`** is the way back from a restore, finished or not:
1. Before anything changes, it checks that `<new>` is this restore's target, both at the master and on this host:
   - The source, snapshot and request id the master recorded must be this command's. Another restore's target, a plain volume, or a record with no restore tuple (a blockmaster before v1.0.1 does not report it) is refused with nothing changed.
   - This host's `<new>` settings must name `<new>`, the source's master and the record's layout id. Settings that name anything else belong to another installation; a running unit without settings cannot be confirmed. Either is refused with nothing changed. Missing settings with a stopped unit is an abort already past its settings step.
2. It stops and disables `<new>`'s unit.
3. It removes `<new>`'s settings.
4. It deletes `<new>`. A `<new>` with a HEAD goes through `ops chunk volume-delete`; one that never got its first HEAD goes through `ops chunk release`, which tombstones it.
5. It releases the source snapshot's dependent, only after `<new>` can no longer serve.

`volume restore` and `--abort` need a v1.0.1 blockmaster, which reports a restore target's restore tuple.

An abort is a delete, so `<new>`'s name is never created again; restore under another name. Aborting a `<new>` that never got its first HEAD changes only the layout (the tombstone). The master keeps the restore's not-ready record of `<new>`, which is never placed or served, and the abort says so. If the master never recorded `<new>` (the restore was refused before it wrote anything), there is nothing to undo and the abort says so. An interrupted abort is finished by running it again.

### Make a volume larger

A `walstore` volume gets larger when it is started with more blocks than it has. It cannot be made smaller, and a `walstore-chunk` volume keeps the size of its creation.

1. Set `SWB_DURABLE_BLOCKS` to the new number of blocks. The disk needs room for the whole volume and its WAL, as at a create.
2. Restart the unit. Its log says `volume v1 is larger: 131072 blocks, it had 65536`, or `volume v1 stays at 65536 blocks` with the reason; the volume is then served at the size it has.
3. The host has to read the new size. An NVMe/TCP host does so when it reconnects. For iSCSI run `sudo iscsiadm -m session -R`.
4. Make the file system larger: `sudo xfs_growfs <mount point>`, or `sudo resize2fs <device>` for ext4.

**Replicated volumes.** With `--replication-ack` `sync-quorum` or `sync-all` a volume keeps its size at a start: a replica takes no write above its own size, so a primary that is larger would stop the volume. With `best-effort`, stop the units of all replicas, set the same number of blocks for each, and start them together. Each replica decides on its own, and one without the room stays at its size: before the application writes again, look in the log of every replica for `is larger`, or for `has the 131072 blocks it was started with` when it already had them. A replica that has another size than the primary is not rebuilt.

**Cluster spec.** Leave the volume's `size_bytes` as it is. blockmaster does not start with another size than the one it has recorded.

**Limits.** 1 TiB, as for a new volume. A power loss at the moment when a volume gets larger can leave a store that only this release or a later one opens; its next start completes it.

## First volume (read-only check)

Start one local volume, attach it over NVMe/TCP on loopback, and look at the
device and its status. This walkthrough does not format or write the attached
device; it only creates local backing files, a topology file and logs under
`./swb`. For a write test, see
[write test (scratch host only)](#write-test-scratch-host-only).

Needs Linux, bash, `nvme-cli`, `ss` (iproute2), `lsblk`, `curl`, `sudo`, and
the binaries from the [quick start's download](v1.1/README.md#quick-start-explained) in the current directory.
Paste the blocks into one bash shell. A failed check returns an error instead
of exiting your shell.

This trial runs `blockvolume` as your own user. The service's volume lock
directory (`/run/sw-block/locks`) belongs to the `sw-block` user with mode
0700, so an ordinary user cannot use it; do not change its permissions. Like
`sw-block mini`, the trial keeps its volume lock in a private directory of its
own (`--volume-lock-dir-test-only ./locks`, which `blockvolume` creates; refused
under systemd). That lock does not see a unit's or another mini's lock, so it
does not keep them out: run the trial only on a host where no
`sw-blockvolume@v1` unit, mini or other process serves volume `v1`.

Start from a new, empty directory: the block below fails if `swb` exists or
cannot be set up, and `swb_start` then refuses to run.

```bash
NQN=nqn.2026-05.io.seaweedfs:v1
SWB_SETUP=
sudo modprobe nvme_tcp &&
  mkdir swb && mkdir swb/master swb/vol && cd swb &&
  printf 'volumes:\n  - volume_id: v1\n    slots:\n      - replica_id: r1\n        server_id: s1\n' > topology.yaml &&
  SWB_SETUP=1 ||
  { echo "STOP: swb exists or could not be set up"; false; }

swb_alive() { [ -n "$1" ] && kill -0 "$1" 2>/dev/null; }
swb_owns()  { ss -ltnpH "sport = :$1" | grep -q "pid=$2,"; }   # port $1 held by pid $2
swb_nqn() {   # prints connected or absent; fails when a subsystem record cannot be read
  local s n subs st=absent
  { [ -d /sys/class/nvme-subsystem ] && [ -x /sys/class/nvme-subsystem ] && subs=$(ls -A /sys/class/nvme-subsystem); } || { echo "STOP: the NVMe subsystem list cannot be searched or read" >&2; return 1; }
  for s in $subs; do   # names from the listing above; every subsystem record must be readable
    case "$s" in nvme-subsys*) ;; *) continue ;; esac
    read -r n < "/sys/class/nvme-subsystem/$s/subsysnqn" || { echo "STOP: $s cannot be read" >&2; return 1; }
    [ "$n" != "$NQN" ] || st=connected
  done
  echo "$st"
}
swb_stop() {   # idempotent: undoes only what swb_start did; safe to run again
  local p st
  if [ -n "$SWB_OWN_NQN" ]; then
    st=$(swb_nqn) || { echo "cannot tell whether $NQN is connected: nothing stopped"; return 1; }
    if [ "$st" = connected ]; then
      sudo nvme disconnect -n "$NQN" >/dev/null && st=$(swb_nqn) && [ "$st" = absent ] ||
        { echo "nvme disconnect failed: $NQN may still be connected; nothing stopped"; return 1; }
    fi
  fi
  for p in $VPID $MPID; do swb_alive "$p" && kill "$p"; done
  [ -n "$VPID$MPID" ] && wait $VPID $MPID 2>/dev/null
  for p in $VPID $MPID; do
    swb_alive "$p" && { echo "process $p still runs: run swb_stop again"; return 1; }
  done
  SWB_OWN_NQN= VPID= MPID=
  echo stopped
}
swb_start() {
  [ "$SWB_SETUP" = 1 ] || { echo "refusing: the setup block did not succeed"; return 1; }
  [ -z "$VPID$MPID" ] || { echo "refusing: run swb_stop first"; return 1; }
  local st
  st=$(swb_nqn) || { echo "refusing: cannot tell whether $NQN is connected"; return 1; }
  [ "$st" = absent ] || { echo "refusing: $NQN is already connected"; return 1; }
  SWB_OWN_NQN=1   # from here on, a connection with this NQN is this run's
  ../blockmaster --authority-store ./master --listen 127.0.0.1:9180 \
    --topology ./topology.yaml --expected-slots-per-volume 1 > master.log 2>&1 &
  MPID=$!
  # A 256 MiB volume (65,536 blocks of 4 KiB) on walstore, NVMe/TCP on loopback.
  ../blockvolume --master 127.0.0.1:9180 --server-id s1 --volume-id v1 --replica-id r1 \
    --data-addr 127.0.0.1:9201 --ctrl-addr 127.0.0.1:9202 --status-addr 127.0.0.1:9203 \
    --durable-root ./vol --durable-impl walstore --durable-blocks 65536 \
    --nvme-listen 127.0.0.1:4420 --nvme-subsysnqn "$NQN" \
    --volume-lock-dir-test-only ./locks > volume.log 2>&1 &
  VPID=$!
  # Ready within 30 s: both processes alive, port 9180 held by our blockmaster
  # and port 4420 by our blockvolume.
  local i
  for i in $(seq 30); do
    swb_alive "$MPID" && swb_alive "$VPID" || break
    swb_owns 9180 "$MPID" && swb_owns 4420 "$VPID" && break
    sleep 1
  done
  swb_alive "$MPID" && swb_alive "$VPID" && swb_owns 9180 "$MPID" && swb_owns 4420 "$VPID" ||
    { echo "startup failed"; tail -n 20 master.log volume.log; swb_stop; return 1; }
  # --ctrl-loss-tmo/--reconnect-delay: operator-guide.md, Host connect settings
  sudo nvme connect -t tcp -a 127.0.0.1 -s 4420 -n "$NQN" --ctrl-loss-tmo=180 --reconnect-delay=2 ||
    { echo "nvme connect failed"; swb_stop; return 1; }
}
swb_show() {   # read-only: the namespace under our NQN, then the volume status
  local b found=
  for b in /sys/block/nvme*n*; do
    [[ ${b##*/} =~ ^nvme[0-9]+n[0-9]+$ ]] || continue   # a namespace, not a hidden path device (nvme0c0n1)
    [ "$(cat "$b/device/subsysnqn" 2>/dev/null)" = "$NQN" ] && [ -b "/dev/${b##*/}" ] || continue
    ls -l "/dev/${b##*/}"; lsblk "/dev/${b##*/}"; found=1
  done
  [ -n "$found" ] || echo "no namespace for $NQN yet"
  curl -s 'http://127.0.0.1:9203/status?volume=v1'; echo
}
```

Start, look, stop:

```bash
swb_start && sleep 2 && swb_show
swb_stop
```

`lsblk` shows a 256M disk. The status JSON shows `VolumeID`, `Epoch`,
`Healthy` and `AuthorityRole` (`primary`).

If you interrupt a step (Ctrl-C) or one fails midway, run `swb_stop` again.
It disconnects the NQN only if this run connected it, and stops only the two
recorded processes that are still alive, so repeating it is safe. If the shell
itself was closed, the recorded PIDs and the record of whether this run
connected the NQN are gone. Continue only if you can confirm that the NQN
connection and both processes belong to this trial and that nothing uses the
device (no mount); a matching NQN or `pgrep` line alone does not show that.
If unsure, stop, leave everything running, and report it.
Disconnect first, as `swb_stop` does: in a new bash shell, set `NQN=nqn.2026-05.io.seaweedfs:v1` and define
`swb_nqn` again from the block above. If `swb_nqn` prints `connected`, run
`sudo nvme disconnect -n "$NQN"`. Continue only when `swb_nqn` then prints
`absent`; otherwise stop and leave both processes running. Then find the
processes with `pgrep -af 'blockvolume --master 127.0.0.1:9180'` and
`pgrep -af 'blockmaster --authority-store ./master'`, and stop them.

For a same-host device without NVMe/TCP, use ublk instead (needs root and the
`ublk_drv` kernel module). In `swb_start`: refuse if `/dev/ublkb0` already
exists; run `sudo -v`, then start `blockvolume` with `sudo` and
`--ublk-device 0` in place of the `--nvme-*` flags; treat it as ready when
`sudo kill -0 $VPID` succeeds and `/dev/ublkb0` exists. Show it with `ls -l`
and `lsblk`, and stop it with `sudo kill $VPID`, since it runs as root.

## Write test (scratch host only)

> **Warning:** this formats a block device. Run it only on a scratch host or
> VM that has no data you need and no other Seaweed Block NVMe target
> connected.

Use the self-checking script from a checkout, in its `seaweed-block` directory,
instead of typing destructive commands by hand:

```bash
SW_BLOCK_DURABLE_IMPL=walstore bash scripts/run-nvme-os-smoke.sh "$PWD"
```

`scripts/run-nvme-os-smoke.sh` runs under `set -euo pipefail`, so any failed
step stops it. It starts `blockvolume` as the calling user with the service's
lock directory, so run it as a user that can write `/run/sw-block/locks`
(provisioned by the shipped tmpfiles entry for the `sw-block` user), on a host
where nothing else serves its volume. In order, it:

- builds `blockmaster` and `blockvolume` into its work directory
  (`SW_BLOCK_NVME_WORK_DIR`, default `/tmp/sw-block-nvme-os`), unless binaries
  are already in `SW_BLOCK_BIN_DIR`;
- removes its own previous run state under that directory, kills processes
  started from its own bin directory, and disconnects its own NQN
  (`SW_BLOCK_NVME_NQN`, default `nqn.2026-05.io.seaweedfs:os-smoke-v1`);
- starts blockmaster and one blockvolume on free loopback ports with a
  256 MiB volume (65,536 blocks of 4 KiB), and waits (bounded) for each to be
  ready;
- for each iteration (`SW_BLOCK_NVME_ITERATIONS`, default 1): `nvme connect`;
  finds the device of its NQN in `nvme list-subsys -o json` (it falls back to
  a model-name match in `nvme list` only when `python3` or that output is
  missing); runs `mkfs.ext4 -F` on it and mounts it; writes a random 4 KiB
  file, syncs, reads it back and checks its SHA-256; optionally runs `dd` or
  `fio` (`SW_BLOCK_NVME_STRESS`); unmounts and disconnects;
- fails if the subsystem is still present after the last disconnect, then
  prints `PASS` and the artifact directory. An exit trap unmounts,
  disconnects and stops the processes.

The script's default engine is `SW_BLOCK_DURABLE_IMPL=walstore`, the engine
used by the Kubernetes chart and the workspace path. There is no equivalent script for ublk yet.

## Planned workspace hand-over

Setup, expected output of each step, return to the same host, crash recovery
and symptoms: [volume lifecycle](volume-lifecycle.md).

For an RF1 chunk volume with a workspace lease, inspect the current logical
holder with `sw-block ops workspace show --master MASTER --volume V`. Copy the
replica and epoch exactly. The view prints the master's current-holder fact, lease state, recorded
revocation ACK (including its HEAD generation), move records and bindings. It
does not infer a physical holder from the binding list; a binding is not proof
of a current assignment. Reported validity is a snapshot, not permission to
serve I/O.
`expired` means the master reported no positive **host validity** at query
time; it is not a claim that the master's forced-move horizon has passed.
Only the master admits a move.

Perform a clean hand-over in this order:

1. Stop the application/writer and prevent new I/O to the old attachment.
2. Seal the idle volume while its lease still permits publication:

   ```bash
   sw-block ops chunk detach --plain --volume V --status-addr OLD_STATUS --timeout 120s >seal.json
   ```

   The seal's final cut stops before `--timeout` ends: 4 s before it, or a
   quarter of it for a timeout under 16 s. It keeps that reserve to settle
   what happened, so a seal that runs out still answers within the timeout,
   aborted (nothing published, the volume serves again) or unknown.
   Busy admission refuses the operation. Do not proceed on any failure or
   unknown outcome. A fresh attempt after a failed seal can upload its tail
   again; an unknown outcome may settle without uploading again. For a large
   volume, cut first (`sw-block ops chunk cut`: no total time limit, only its
   progress window), then seal the small tail. Never use a revoke with
   `--without-seal`, which abandons the writes not yet published.
   JSON remains on stdout; a successful command also prints
   `sealed HEAD generation: G` on its own stderr line, taken from the same
   JSON `headGen` field on stdout. Copy the positive `G`.
3. Request revocation using that seal and the identity from `show`:

   ```bash
   sw-block ops workspace revoke --master MASTER --volume V --replica R --epoch E --sealed-gen G
   ```

   Seal **before** revocation: revoking first can prevent the old host from
   publishing the final image and leave only a lossy forced move. The CLI
   requires exactly one of `--sealed-gen G` or `--without-seal`. The former is
   your statement, not a storage check. The latter explicitly abandons the
   unpublished tail and does not promise that a clean move is possible.
4. Run `ops workspace show --master MASTER --volume V` until the **recorded
   ACK** names the same replica `R`, epoch `E` and HEAD generation `G`.
   A successful `revoke` reply alone is not that ACK.
5. Ask for the clean authority move:

   ```bash
   sw-block ops workspace move --clean --master MASTER --volume V --replica R --epoch E \
     --target-host NEW_HOST --target-data DATA_ADDR --target-ctrl CTRL_ADDR --request-id MOVE_ID
   ```

   Use registered target endpoints. The master checks the seal and matching
   ACK. The target may be the source host once sealed. A command refuses rather than bypassing a missing
   seal, ACK or current identity. On an **unknown outcome**, rerun with the
   **SAME `--request-id MOVE_ID`**; never use a new id to guess whether it ran.
6. Start `blockvolume` on the target separately with the granted replica and
   new epoch and the normal workspace-lease options. The move command only
   transfers authority; it does not start the target or reconnect clients.

Workspace commands exit 0 on success, 1 on an ordinary definite refusal or caller cancellation/deadline before send, 2 on local usage/confirmation or a server argument refusal, 3 on an unknown outcome, 4 on an unproven readout, 5 on authentication rejection, 75 on proven unsent remote failure, and 78 on local credential/configuration failure. Plain
detach keeps the chunk CLI's existing JSON error and exit policy. Neither CLI
retries or polls automatically.

## Snapshots, restore and space (walstore-chunk)

**Recovery point.**
- **A stopped volume** keeps everything it acknowledged, on its host.
- **If the host is lost,** the volume is restored from its last cut. With the defaults (periodic capture off, one scheduled snapshot a day), that cut is at most one day old.
- **For a newer recovery point,** cut more often (`--chunk-capture-interval`, at least 5 minutes), or take a snapshot right before risky work.

**Consistency.** A snapshot is crash-consistent:
- it holds every write the volume acknowledged up to the cut;
- that holds while the holder keeps running from the request to the cut. A write can be acknowledged before it is
  durable. If the holder crashes before the write is flushed, the recovered volume and a snapshot completed by
  retrying with the same request ID may omit that write. When the snapshot must hold a particular write, flush it
  first. A flush that succeeds after the write and before the snapshot request, with the same holder serving
  throughout, makes the write durable on local storage. If that storage is lost, recovery uses the last published
  cut. Writes that cut did not include may be missing from the recovered volume and a snapshot completed by retrying
  the request;
- a guest file system restored from it replays its journal;
- data an application had not fsynced may be missing.

The commands below use these placeholders:
- `FILER` is the SeaweedFS filer gRPC address (`--chunk-filer`).
- `MASTER` is the blockmaster address the blockvolumes use.
- `WEED_MASTER` is the SeaweedFS master HTTP address.
- `STATUS` is a blockvolume's status address (its `--status-addr`, with `--chunk-control-endpoint` set).

**About the control endpoint.** `--chunk-control-endpoint` carries destructive operations (cut, snapshot, snapshot delete, detach, restore) on the status listener.
- **Binding:** that listener binds loopback addresses only, unless `--allow-external-status-bind` is set; that flag is refused together with `--master-tls-cert`.
- **No authentication:** nothing authenticates it in this release. Keep it on loopback, or behind your own access control.

### Scheduled snapshots

- **Schedule:** with the default `--chunk-snapshot-schedule=daily:7`, each attached volume takes one named snapshot (`sched-<UTC time>`) per 24 h. On attach, HEAD's newest scheduled snapshot seeds the last success and the next due time (the first per-volume grid slot after its creation time); an overdue snapshot or a volume without scheduled history is due immediately. After the immediate first attempt, slots stay spread by a deterministic per-volume offset on a grid anchored at the Unix epoch, independent of boot time. Restarting does not reset that age, shift the grid or postpone a missed attempt. A scheduled creation time ahead of this host's clock is treated as now, so it cannot push the next attempt beyond one period. A recent manual snapshot does not reset the scheduled clock. After seeding, the running worker uses monotonic time; persisted creation times rely on the hosts' wall clocks being synchronized.
- **Retention:** keeps the newest 7 scheduled snapshots. It counts only the scheduled class, so other snapshots are not affected.
- **Deleting by hand:** scheduled snapshots are safe to delete with `snapshot-delete` like any other.
- **Restoring volumes:** a volume still restoring is skipped, and the skip is counted.
- **Status:** `GET STATUS/status/durable?volume=<id>` shows the schedule under `Chunk.ScheduledSnapshot`: `lastOkNs`, `nextDueNs`, `lastFailure`, `skipped` and `snapshot_overdue`.

```bash
sw-block ops chunk snapshots --master MASTER --volume v1 --chunk-filer FILER          # list
sw-block ops chunk snapshot --volume v1 --name before-upgrade --status-addr STATUS   # take one now
```

The list is a JSON array, one entry per published snapshot in name order: `[{"name":"sched-20261120T031204Z","root":"<64 hex>"}]`, with `"dependents":["v2-<id8>"]` on a snapshot that restore targets depend on.

### Deleting snapshots and getting space back

Space comes back in two steps. Neither is immediate.

1. **The holder's cleaning deletes the chunks.**
   - Cleaning runs only on the volume server that holds the volume, in its maintenance pass: right after each snapshot delete through that server, and every `--chunk-maintenance-interval` (hourly by default). It is on by default; `--chunk-maintenance-gc=false` turns it off. There is no operator command.
   - A pass removes the volume's own chunks that no root in HEAD names: not the current image, not a snapshot. A chunk that a restore target still names stays, because the source's snapshot keeps it while the target depends on it.
   - A deleted snapshot's unshared chunks are therefore removed by the first pass after the delete. A pass waits while a snapshot is being taken (it is tried again shortly), a cut cancels a pass in progress, and a server that no longer holds the volume removes nothing. A snapshot deleted with `sw-block ops chunk` (not through the holder) is cleaned at the next periodic pass.

   ```bash
   sw-block ops chunk snapshot-delete --master MASTER --volume v1 --name sched-20261120T031204Z --chunk-filer FILER
   # the holder's next maintenance pass removes the chunks only it named;
   # each pass logs "maintenance volume=... removed=N"
   ```
2. **SeaweedFS vacuum compacts the volume files.** Reclaimed chunks are deleted needles.
   - SeaweedFS counts them at once in `DeletedByteCount`.
   - The disk space returns only when SeaweedFS vacuums those volumes, which runs asynchronously.

   To check the count, and to ask for a vacuum now:

   ```bash
   curl http://WEED_MASTER/vol/status                               # DeletedByteCount per volume
   curl "http://WEED_MASTER/vol/vacuum?garbageThreshold=0.01"      # compact volumes with more than 1% garbage
   # or, in weed shell:  volume.list   and   volume.vacuum -garbageThreshold 0.01
   ```


### Cut retries and cleaning after a dirty start

After a failed attempt that sent objects, automatic cuts and scheduled snapshots
wait 10, then 20, 40 and 60 minutes, never longer than the cut interval (5 minutes when no interval is set);
any cut that succeeds sets the wait back to 10 minutes.
An automatic cut that found no room on the local disk waits as long. An attempt
that sent nothing for another reason keeps the ordinary doubling backoff. A
scheduled snapshot that fails again and again always keeps that backoff too, and
the longer of the two waits counts: it can reach an hour. The per-attempt deadline is unchanged; retry
progress is in-process, and a restart recovers objects by their content names.

When the layer starts dirty, its first cleaning pass waits for the first cut
attempt that reached the store (periodic, scheduled or requested) to return, or for one
maintenance interval from startup, whichever comes first. This also applies when
periodic cuts are disabled; it does not enable them. Refused cuts do not end this
wait because they did not reach the store. Clean starts are unchanged. After three consecutive failed background
attempts without staging progress, the holder drops its reusable staging session
and kicks cleaning. Capture refusals, restoring-snapshot skips and host-slot refusals do not count:
no store attempt ran. Progress or a successful cut resets the count. K counts
attempts, not elapsed time: the first two zero-progress waits are 1 and 2 seconds
for automatic cuts, or 1 and 2 minutes for scheduled snapshots, plus the time spent
in each attempt. Discard permits cleaning to remove unreferenced uploads; the next
cut reuses only content-named chunks that cleaning left behind. A running cut,
a newer completed cut or staging counter, and an unresolved commit prevent that
discard. The kernel's session exclusion and conditional removal remain authoritative.

### Read-only store verification

Resolve a volume's logical name through blockmaster and check its production
store directory (`<name>-<id8>`):

```sh
sw-block ops chunk verify --master MASTER --volume v1 --chunk-filer FILER --orphans
sw-block ops chunk verify --master MASTER --volume v1 --chunk-filer FILER --depth data --timeout 10m --orphans
```

`--timeout` is a no-progress window, not a bound on the pass: the pass fails only after that long without completing
an object read, so a large volume with many snapshots is not cut off while it is still progressing. `--deadline`
optionally bounds the whole pass.

The JSON field `MasterIdentityChecked` states whether the full VOLUME id was checked against the master. Offline directory inspection reports `false`. A name without `--master` that has no VOLUME in the supplied directory is an argument error, with no store finding.


For offline inspection, omit `--master` and give the explicit store directory
as `--volume v1-01234567`. No name scan or legacy name-only path is used. The
directory must match its VOLUME name/id. With `--master`, the full resolved id
must also match VOLUME; the eight-character directory suffix is not an identity
check. Source and restore-target chunks are checked in their owners' canonical
directories using each reference's full owner id.

The default `--depth bindings` (also named `meta`) checks each distinct chunk's
filer entry and its declared size against its owner's VOLUME geometry (including
the final partial chunk), then checks the backing needle's existence and size
using HTTP HEAD without downloading its body. A missing needle behind a present
entry is MISSING. A successful replica is sufficient; when none succeeds,
an operational failure makes the pass incomplete rather than proving absence. This does
not detect same-size content damage; use `--depth data` for the hash check.
SeaweedFS 4.53 reads only metadata for ordinary uncompressed 4 MiB needles on
HEAD, but may read small needles internally. Roots and segments are still
read and decoded, and shared immutable objects are checked once per pass.
Inline filer entries are checked directly from the content returned by the
lookup; they have no backing needle and require no needle HEAD.

Verify is read-only. Its exits are 0 complete and clean; 3 complete with findings; 1 incomplete operational/unknown answer; 2 usage or server argument refusal; 4 unproven integrity readout; 5 authentication rejection; 75 unsent/retryable remote failure; 78 local credential/configuration failure. An incomplete scan never exits 3. A failed walk may discard earlier findings and may return no partial `verify` result. A failed final HEAD confirmation instead returns the ordinary incomplete result, possibly without a `code` field; it exits 1 even when that confirmation failed with an authentication error. Inspect the output shape and rerun verification after resolving the failure. `--depth data`
checks chunk hashes and requires an explicit timeout. `--orphans` only reports;
it never deletes anything. Verify checks every named snapshot in turn, without
pacing; it has no flag to choose snapshots or to set a pace, and a command that
passes one is refused (exit 2), even with its default value.

`MISSING` and `ORPHAN` findings require matching nonzero generations on the
HEAD read before the walk and the confirmation read after it. Live dependent
HEADs used for orphan reachability are confirmed too. A changed, absent,
unreadable or generation-less HEAD makes the pass incomplete (exit 1, including an unreadable final HEAD confirmation), with
those findings suppressed; retry against a stable volume. HEAD generation advances
on every cut, snapshot and cleaning pass, so MISSING/ORPHAN verification may never
complete on a served volume; run it on a stopped volume or between cuts, snapshots
and cleaning passes. This is an observation window, not a lock against later writes. Master connections use the same TLS environment as
the other `sw-block ops` commands.


### SeaweedFS maintenance commands that destroy chunk volumes

A walstore-chunk volume keeps its data in SeaweedFS as needles that **no file's chunk list names**: the volume's
own records in the filer point at them. SeaweedFS tools that decide what is referenced from file chunk lists
therefore see every chunk of every volume and snapshot as unreferenced.

- **Never run `volume.fsck` with `-reallyDeleteFromVolume`** (alone or with `-forcePurging`) on a SeaweedFS
  cluster that stores walstore-chunk volumes. It deletes the needles it considers orphaned, once they are older
  than `-cutoffTimeAgo` (5 hours by default): that is the volumes' data, including every snapshot. There is no undo.
- **Never run `volume.fsck -findMissingChunksInFiler` with `-reallyDeleteFilerEntries` or
  `-reallyDeleteFromVolume`** on such a cluster either.
- `volume.fsck` **without** those flags only reports. Its orphan list will contain the chunk needles; that is
  expected and is not a fault.
- **Give chunk data its own collection** (`--chunk-collection`, `SWB_CHUNK_COLLECTION`) so it is easy to keep
  cluster maintenance away from it. Do not put a TTL on that collection and do not delete it: both remove needles
  without regard to what refers to them.
- `filer.sync`, `filer.backup` and `filer.replicate` copy file chunk lists. They do **not** copy a walstore-chunk
  volume: the copied records would point at needles that do not exist on the target.
- Space is returned only by the two steps above (the holder's cleaning, then a SeaweedFS vacuum). `volume.vacuum`
  is safe: it compacts needles that were already deleted.

### Fork and template retirement

Fork is not supported in this release; the command is removed. Restore from a snapshot instead (below).

Retiring the source of a template is not supported in this release either: a restore target depends on its source snapshot for its whole life (see [Lifetime](#lifetime-of-a-restore-target)), so the source snapshot, and therefore its volume, cannot be deleted while any target exists.

### Restoring a snapshot into a new volume

A restore makes a new volume from a snapshot. The new volume reads every chunk it has not made local from the source's snapshot, so the snapshot stays in use for as long as the new volume exists.

1. **Add the target to blockmaster's cluster spec as placement only.** A restore needs blockmaster's lifecycle store, so blockmaster runs with `--cluster-spec` (see [the volume record](volume-lifecycle.md#setup)). Add the target (for example `v2`) with its id, replication factor and placement, and **no `size_bytes`**:

   ```yaml
   volumes:
     - id: v2                   # a new name: never used, never deleted
       replication_factor: 1
       placements:
         - server_id: s2
           replica_id: r1
   ```

   Restart blockmaster to read it (it reads the cluster spec only at start). Volumes already serving keep serving through a short restart: each holder renews every 10 s or less and may serve until 20 s after its last renewal (the 30 s lease less half the 20 s clock-skew margin, with defaults), so a blockmaster that answers again within 10 s interrupts nothing (`TestPhase0BaselineMasterKilledAndRestartedUnderWrites`: killed and back after 5 s, no guest write fails). A longer restart is fail-closed: a holder whose lease ends stops I/O, exits 75 (`reason=lease_expired`), is started again by the unit and waits, and serves again once blockmaster is back and its barrier has passed, at least 50 s after the restart (`TestPhase0BaselineMasterDown60sOneVolume`, `TestUnitSurvivesTenMinuteMasterOutage`). Add restore targets ahead of time, several at once, to restart less often.

   An entry without `size_bytes` creates no volume record; the restore creates it, with the snapshot's geometry. An entry with `size_bytes` creates an ordinary empty volume, and the restore into it is then refused with `target_exists` (`v2 already exists as a volume (for example a cluster-spec entry with size_bytes, which creates it empty)`). An entry missing altogether is refused with `not_admitted` (`volume "v2" is not in the static topology and the lifecycle product loop is off`): add the entry without `size_bytes` and restart blockmaster.
2. **Create the restore:**

   ```bash
   sw-block ops chunk restore --master MASTER --source v1 --snapshot sched-20261120T031204Z --target v2      --chunk-filer FILER --request-id restore-v2
   ```

   This creates `v2` from the snapshot and prints one JSON document. It is idempotent by `--request-id` (a generated id is printed when you omit it); reuse it to retry an uncertain result. `--master` is required: it resolves each volume's layout id.

   While a large restore is being created, do not move or detach other volumes; a move that fails then is retried after the restore completes.

   The JSON `target` is the store directory, `"target":"v2-<id8>"`, where `<id8>` is the first eight hex digits of v2's layout id. The public volume name remains `v2`: keep using `--volume v2`, `--source v2`, `blockvolume --volume-id v2` and status queries with `volume=v2`. The directory printed in the result is not a replacement name for those arguments. Resolve v2's full layout id through the master for `blockvolume --layout-id` as described [above](#resolve-the-local-volumes-layout-id).
3. **Start v2's blockvolume** with the normal standalone command, its own volume id, endpoints and local root, the source's geometry (`--durable-blocks` and `--durable-blocksize`, for example `65536` and `4096`), and the same chunk settings as the source (`--chunk-filer`, `--chunk-path`, `--chunk-control-endpoint`). v2 serves at once. A start with other geometry flags is refused with `geometry_mismatch` and exits 78, creating no local store; the refusal names the record's values.
4. **Reads fill v2.** A block in a chunk that v2 does not hold yet is read from the source's snapshot; the read waits for that chunk, which is then kept locally. There is no background copy: a chunk that is never read stays in the source's snapshot.
   - Progress is the volume's count of chunks still absent: `Chunk.Stats.AbsentChunks` in `GET http://STATUS_OF_V2/status/durable?volume=v2` (0 means every chunk is local).
   - That progress is written to v2's local store when v2 is written to, or at its next checkpoint; a volume that has only been read takes none. After any restart of v2's blockvolume before then, clean or not, the chunks it made local are absent again and are fetched again from the source's snapshot on their next read. No data is lost: the source's snapshot still holds them.
   - To make every chunk local, read the whole device once (for example with `dd` to `/dev/null`).
   - **A restored volume takes no scheduled snapshot until its whole device has been read once**: while any chunk is absent, each scheduled snapshot is skipped and counted as `restoring`.
   - A manual snapshot (`ops chunk snapshot`) is taken in that state too. It names the source's chunks for every chunk v2 has not made local, so, like any snapshot of v2, it cannot be restored (below).

#### Lifetime of a restore target

- **v2 never becomes independent of the source snapshot**, not even after its whole device has been read: the
  snapshot stays pinned while v2 exists and counts toward the source's limit of 10 snapshots, and the source volume
  cannot be deleted before v2. Making a restored volume independent is planned for a later release.
- **The source snapshot cannot be deleted** while v2 exists: `ops chunk snapshot-delete` is refused with `snapshot_has_dependents`. Delete v2 first (see [Delete a volume](volume-lifecycle.md#delete-a-volume)); the snapshot can be deleted after that.
- **A snapshot of v2 cannot be restored:** it names the source's chunks. The restore exits 1 with `"code":"restore_source_not_own"` (from the master's typed reason, not its text) and a message ending in `snapshot names another volume's chunks: "<snapshot>"`. The refused restore changes nothing: the target name stays free, and a restore from the source's own snapshot may use it.
- **v2's own writes stay in v2:** the source's snapshot never changes.
- **Deleting v2 releases the source snapshot:** `ops chunk volume-delete` of v2 removes it from the snapshot's dependents.
- **`ops chunk release` is a repair step, not part of this procedure.** `sw-block ops chunk release --master MASTER --source v1 --target v2 --chunk-filer FILER` removes a restore target from its source snapshot's dependents. It works only when the target no longer names the source's chunks (it was deleted), or when the target never got its first HEAD (an interrupted restore). In the second case it first tombstones the target's name, so that name can never be created. A live target is refused with `target_live`.



### Comparing master and holder revisions

`ClusterEvidenceService.GetClusterStatus.product_revision` and the holder's local `GET /status?volume=<name>` field `Version` both report component-independent buildinfo provenance as `<revision> modified=<true/false/unknown>`. The modified flag is appended so clean and modified source trees do not compare equal. Compare these values to check for different source revisions; the holder field is read on its host through the existing loopback status endpoint. Neither value is carried in `HeartbeatReport`. An absent value or `unknown` revision/modified field means provenance is unavailable: even matching unknown values do not establish equal builds. Matching provenance does not prove byte-identical binaries, and two dirty trees can differ despite matching revision/modified fields; the daemon's `--version` reports these same fields with its component name. These fields are diagnostic and do not affect readiness, leases or admissions.

### Resuming cleaning passes

A holder's cleaning removes unreferenced roots first, then segments, then chunk
objects. Current and every snapshot root remain reachable; a restore dependent
prevents its source snapshot from being deleted, including by retention.
The holder's maintenance loop probes HEAD every 30 seconds and asks for an early
pass when a previously observed snapshot name disappears, including after a
master-resolved snapshot delete. There is no notification channel or lease-loop
work. A busy runtime or an open cut session/cleaning skips the probe without a
HEAD read. When idle this adds one HEAD read per volume per 30 seconds (about
7 reads/s for 200 volumes), plus a baseline read when maintenance starts. The
200-volume and AG1b (thousands of volumes per host) qualification rows measure
this added read rate per host against filer capacity; above 1% the probe design
must be revisited. A failed or absent HEAD
read never means the snapshot set is empty. Space returns over several bounded
passes as the cleaning cursor advances; a probe does not bypass an active cut.
Each object is marked conditionally on its planned tag and deleted conditionally
on that mark. An object reused by a successor defeats those late writes.

The bounded pass retains in-process segment and chunk shard/name progress. Each
new session starts at the first root before resuming that progress: a snapshot
may have been deleted since the previous session. It wraps to the beginning
after the last shard. Restarting the process resets the cursor. Every new pass re-reads tags and
HEAD; the cursor carries no authority. Tag reads run with bounded concurrency,
and a shard's reachable set is resolved once against that session's initial
root set. Snapshot deletes keep that conservative superset until the session
ends; an unexpected newly named root stops the pass for a fresh plan. Planned/removed counts include metadata;
root and segment removals are also counted separately.

### Request a scheduled snapshot now

With `--chunk-control-endpoint`, a volume whose daily/weekly schedule is enabled
accepts a local request to make an attempt now:

```sh
curl --fail -H 'Content-Type: application/json' \
  -d '{"volumeID":"v1"}' http://127.0.0.1:9181/chunk/schedule/now
```

The reply is HTTP 200 with `{"volumeID":"v1","state":"queued","message":"..."}`: it
confirms that an attempt is queued and promises no snapshot. Read the snapshot
list (or the scheduled-snapshot status) for the result: a scheduled snapshot is
named by the second of its attempt, and the scheduler picks that time when it
takes the queued attempt (possibly a second later than the request), so an
attempt in the second of an existing scheduled snapshot is that snapshot's
retry and makes nothing. A caller that needs every
acknowledged write covered by the record does not get that from this request;
for a named volume it gets it from a stop whose exit status is 0 (the final cut
was confirmed) or from a detach whose answer carries the seal. This runs
the existing scheduler's capture, admission, retry and retention steps. It does
not enable an off schedule or change the subsequent daily/weekly slots. An off
or stopped schedule returns `schedule_not_running`. The route shares the other
chunk control routes' opt-in and loopback-only restrictions.


### Conditional HEAD startup check

Blockmaster and blockvolume catalog startup first checks the single-filer
configuration, then probes conditional HEAD updates in a random
`.startup-head-probe-<id>` directory under the configured chunk path. A fresh
inline HEAD at generation 1 must reject an update expecting generation 2 and
remain unchanged. An accepted wrong-generation update, an ambiguous answer or a
changed probe refuses startup. Only the filer's definite failed-condition answer
qualifies; a missing-entry answer does not prove the condition was checked.
A cleanup failure logs the leftover path and does
not refuse a start whose probe succeeded. No volume HEAD or chunk payload is touched. The random identity labels only this
probe's HEAD and directory; it is never registered as a lifecycle volume or
written into a VOLUME entry. The identity-mint guard explicitly classifies this
isolated capability check; actual volume identities still come from lifecycle
create.

The exchange is bounded by 10 seconds plus up to 5 seconds for non-recursive
cleanup, in addition to the single-filer census. The service account needs
create/read/list/update/delete permission under the chunk path. A failed or lost
create answer may leave the named probe directory for inspection; the error
names it. A daemon killed before cleanup can also leave a
`.startup-head-probe-<id>` directory; these disposable probe directories are safe
to delete. After the next catalog start proves conditional support and admits
its caller, a background task lists exact reserved probe names. If any exist,
it waits the existing 10-second exchange plus 5-second cleanup window before
removing only the observed HEAD entries and empty directories, non-recursively.
The wait, listing and removals do not delay catalog readiness. Newly listed
names with anything other than 32 lower-case nonzero hex digits after the prefix
are not probes; real volume directories end in a separate `-<8 hex>` suffix.
Each sweep RPC has a 5-second bound; a failed sweep logs a warning and a later
start retries. Closing the filer client cancels and joins this background task.
An undeletable leftover cannot add a sweep delay to later starts. This is an
admission check, not an ongoing fence against later filer
configuration changes.
