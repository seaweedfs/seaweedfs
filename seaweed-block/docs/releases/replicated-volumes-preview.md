# Replicated volumes in v1.x: a preview

Replicated volumes (`replication_factor` above 1, standalone and Kubernetes RF3) ship in v1.0 and v1.1.x as a preview. The
single-replica volume is the supported configuration. In the acknowledging modes (`sync-quorum`, `sync-all`),
acknowledged writes read back intact in every run behind this note; a later run on v1.2.2,
reported to us, lost some ([known issue](#known-issue-up-to-v12x-a-failover-could-lose-flushed-writes)). A volume in the default `best-effort` is not
failed over automatically, and `sw-block ops failover` refuses it: blockmaster holds the volume until its primary
returns.
v1.x has two designs: the single-replica volume with the object store (`walstore-chunk`: snapshots, restore,
moves, object-store copy), and replicated volumes on local stores, which have none of those (`walstore-chunk`
refuses replication at start and on any assignment with replica slots). The limits are about availability under a
writing guest:

1. **A replica that misses writes is not caught up by itself.** Under steady writes the primary retains only a few
   log entries beyond its checkpoint; a replica that falls behind (restarted, or fenced by a failover) needs a
   rebuild, and a rebuild onto its retained data is refused in v1. It stays degraded until the operator removes that
   volume's own files from its data directory (in a data directory that holds this volume only: see the operator guide) and re-adds it, after confirming from the primary's status which server it is; never on the
   primary's host (not a tested procedure in this preview; an interrupted re-add needs another wipe).
   `--wal-retention-lsns` does not help in this release. On Kubernetes there is no remedy in this preview.
2. **A durability shortfall reaches the guest as an I/O error once the host stops retrying.** When the required
   replicas cannot acknowledge (`sync-quorum`: a quorum, `sync-all`: all), the target answers the write or flush not
   ready, and the host retries it for its retry budget; if the replicas stay away, the I/O fails (`EIO`). Through
   v1.1.3 the write failed at once. With three replicas and `sync-quorum`, one left-out replica plus one more fault
   loses the quorum; one failover can be enough.
3. **`sync-all` refuses writes while a replica that the primary counts is down.** A replica that was already down when
   this primary took over may not be counted (by the code, not tried).
4. **No path failover.** A guest on one target has no replica path to switch to. When an NVMe/TCP target returns a
   stale-primary completion, it sets Do Not Retry. After failover, restart the guest on the
   new primary. No path failover in a standalone setup or the default Kubernetes install. From v1.1.4 the CSI driver, the chart and `sw-block ops generate-helm-values` refuse host multipath and
   the mounted NVMe reconnect for replicated volumes ([capabilities](capabilities.md)); planned mounted moves return
   in v1.2.
5. **Under `best-effort`, a replica can fall behind while it shows `healthy`.** A `best-effort` write waits for no
   replica, so a replica whose connection dropped can keep showing `healthy` while it misses writes. `sync-quorum`
   waits for a majority. For what a failover can lose, see the [known issue](#known-issue-up-to-v12x-a-failover-could-lose-flushed-writes).
6. **An operator failover can be undone by an automatic rebalance.** With `sync-all`, or `sync-quorum` and two
   replicas, a rebalance blockmaster decided just before `sw-block ops failover` can still be applied after it and move
   the primary again. For what a failover can lose, see the
   [known issue](#known-issue-up-to-v12x-a-failover-could-lose-flushed-writes). After a failover, read the line with
   `sw-block ops volumes --master-api <addr> -o json`, and if the primary moved, repeat the failover against it. A
   read shows the line at that moment only: blockmaster applies the queued rebalance when its assignment queue reaches
   it, not at a fixed time, so the primary can still move after any read, and the guest is then started again on the
   new primary (item 4). Fixed in v1.1.2: blockmaster refuses a queued rebalance or failover when the volume's line
   moved after it was decided.
7. **An unplanned failover can lose writes the guest saw complete.** Writes that completed after the last flush are
   at risk: under `best_effort` always, under the sync modes a small window. Do not configure host multipath across a
   volume's replica targets, and after an unplanned failover do not reconnect the guest to the promoted replica as the
   same disk: stop the guest or workload, then reattach and let the filesystem recover as after a crash. Planned moves
   are unaffected. A host-built NVMe/RDMA session that stays connected reopens the promoted replica's backend within
   about 5 s and continues without an error to the guest; disconnect it after an unplanned failover as well. The CSI
   driver does not disconnect it for you: a fresh stage of a replicated volume fails with `FailedPrecondition` while
   the node holds a session or path for the volume to another replica, until you stop what uses it and run
   `nvme disconnect -n <NQN>` or `iscsiadm -m node -T <IQN> --logout`. A stage retry on a volume that is already
   mounted checks the target it was staged with, not the new published address, so it can succeed on the old path. On upgrade, a volume whose context has no `replicationFactor` is treated
   as replicated and refused multipath.

### Known issue up to v1.2.x: a failover could lose flushed writes

In v1.1.4 and v1.2.x, a former primary can come back as `healthy` after a failover while it still holds old blocks of
its own, with `sync-quorum` and with `sync-all`. If it becomes primary again, the volume can return other data than the
guest had flushed and read. The status does not show it. It was reported with two replicas and `sync-quorum` on v1.2.2;
the rest is read from the code. v1.3.0 repairs it (#15043): the primary asks for the replica's history before it lets it
catch up. We have not run the repair ourselves. With the default recovery mode such a replica is not rebuilt, it stays
degraded. Do not create volumes with a replication factor above 1.

Two more faults are open, in v1.2.2 and in v1.3.0. An acknowledged write can be lost at a failover (#15064). A primary
that restarts can lose flushed writes at the next failover (#15071).

### Known issue (added after release): a replicated volume may not fail over after a replica rebuild

Applies to replicated volumes (Preview) with three replicas and the `sync-quorum` acknowledgement.

After a heavy write burst, the primary can rebuild a replica that fell behind. On v1.1.3 that replica then stays
not ready. If the primary is lost afterwards, the volume does not fail over automatically, and v1.1.3 has no
supported command that brings it back: `sw-block ops failover` is refused in this state, and removing and
re-adding the rebuilt replica or restarting the old primary does not restore a primary.

In the runs behind this note, no acknowledged write was lost: the surviving ready replica held the volume's data up
to the old primary's end. This is not guaranteed: `sync-quorum` acknowledges a write once the primary and one other
replica hold it, not necessarily the survivor, and a survivor that was itself rebuilt while the volume was in use
can hold a wrong image (see the v1.1.3 known issue [a rebuild in the default recovery mode can leave a replica with
a wrong image](v1.1.3.md#known-issue-a-rebuild-in-the-default-recovery-mode-can-leave-a-replica-with-a-wrong-image-replicated-volumes-preview)).

What to do on v1.1.3:
- Do not rely on automatic failover for replicated volumes with three replicas and the `sync-quorum`
  acknowledgement, or keep a recent copy of the data outside the volume.
- If a volume is in this state, keep every node's data directory unchanged (in particular, do not wipe the ready
  survivor), and report it.

### Known issue (added after release): after an unplanned failover, recover the guest as after a crash

After an unplanned failover, writes the guest saw complete after its last flush may be missing on the promoted
replica. Do not let the guest keep running on it as the same disk: stop the workload, reattach, and let the filesystem
recover as after a crash. Do not configure host multipath across a volume's replica targets. Planned switchovers are
not affected.

**Planned for a later release.** Supported replicated volumes are planned for a later release; v1.1.x keeps every replicated
configuration a preview. Replicated volumes are a preview: a primary cut off from the block master is not stopped
by a lease and may serve stale reads to a guest still connected to it; do not use replicated volumes for data you
cannot lose.

**Carrying over.** No change to the store format is planned for the release that lifts the preview, so a replicated
volume created under it is expected to carry over without re-creating it. That release's design is still under
review, so this is a plan, not a guarantee.

What to do: see [replicated volumes (preview)](../operator-guide.md#replicated-volumes-preview) in the operator guide.
