# Volume lifecycle (walstore-chunk workspace volumes)

**Use this when:** you run a single-copy `walstore-chunk` volume with
`--workspace-lease` on the [standalone deployment](standalone-deployment.md),
and you need to stop it, hand it to another host or back to the same host, or
recover it after a crash.

**Source of truth:** the flags in `cmd/blockmaster/main.go` and
`cmd/blockvolume/main.go`, and the commands in `cmd/sw-block/workspace*.go`
and `cmd/sw-block/chunk*.go`. If this page and `--help` disagree, `--help` wins.

Snapshots, retention and restore are in
[Snapshots, restore and space](standalone-deployment.md#snapshots-restore-and-space-walstore-chunk).

## Words used on this page

- **Holder:** the one `blockvolume` process allowed to serve the volume. It is
  named by the logical replica id and an **epoch**, for example `r1@3`. Every
  move gives a higher epoch.
- **Lease:** blockmaster's permission for the holder to serve, 30 seconds
  (fixed), renewed by the holder every few seconds. Without a valid lease the
  holder serves no I/O and takes no cut.
- **Cut:** one upload of the changed data to the object store, ending with a
  new **HEAD** (the volume's root record in the object store, one per volume,
  with a generation number that grows with every change).
- **Seal:** the final cut of a volume that takes no more writes. The sealed
  HEAD has `State: "detached"` and names the holder, epoch, claim id and position.
- **ACK:** the old holder's acknowledgement, recorded by blockmaster, that it
  stopped and read the sealed HEAD at generation G.

## The three records, and what each proves

In the HEAD commands below, `CHUNK_PATH` is the volume's configured
`--chunk-path` (`SWB_CHUNK_PATH` with the example unit). Use that same path
for the pre-detach record and recovery; do not assume `/swblock/chunks`.

| Record | How to read it | What it proves |
|---|---|---|
| The lease | `sw-block ops workspace show --master MASTER --volume v1`: `replica:`, `epoch:`, `lease state:`, `holder: r1@E` | Which holder blockmaster lets serve. `granted`, `revoking` or `expired` is the host validity at query time, not permission to move |
| HEAD | `sw-block ops chunk show --master MASTER --volume v1 --chunk-filer FILER --chunk-path CHUNK_PATH`: `head.Gen`, `head.Epoch`, `head.Holder`, `head.ClaimID`, `head.Position`, `head.State`, `head.Current` | The committed image through `Position`. `State` `detached` names the holder's stopped image; there is no separate `detachedBy` field |
| The ACK | the same `show`: `recorded ACK: r1@E HEAD generation G` | The old holder drained and closed after reading the sealed HEAD G. A clean move needs it |

`ops chunk show` prints JSON with `volume` and `head` objects. The HEAD view
uses the field spellings above (capitalized); it is not the on-store HEAD
encoding. A live HEAD has `State: ""`; a stopped HEAD has `State: "detached"`.
`Position` is the committed write position, `ClaimID` identifies the claim,
and `Current` names the committed root (null before an image is committed).
`Gen` is the current record generation, not the holder's identity.

`MASTER` is blockmaster's `--listen` address, `FILER` the SeaweedFS filer gRPC
address (`--chunk-filer`), `STATUS` a blockvolume's `--status-addr` (with
`--chunk-control-endpoint`; it answers on loopback only, so run `ops chunk
detach` on the volume's own host).

## Setup

First do [Required setup: make the volume known to blockmaster](standalone-deployment.md#required-setup-make-the-volume-known-to-blockmaster).
For a workspace volume that can change host, this page adds three things.

**1. Which setup you have.** Run
`sw-block ops workspace show --master MASTER --volume v1`:

| Answer | Setup | What this page offers |
|---|---|---|
| exit 0, `volume: v1 (query snapshot, ...)` | cluster spec with a lifecycle store and workspace RPCs | everything below |
| exit 1, ends with `workspace RPC disabled` or `lifecycle store unavailable` | `--topology` only | **nothing on this page.** The volume never gets a lease and never serves. Starting walstore-chunk without `--workspace-lease` is refused; it is not an alternative deployment mode. |
| exit 1, ends with `workspace move requires an existing RF1 volume` | lifecycle store without a volume record | fix the cluster spec below |

**2. The volume record comes from the cluster spec.** There is no command that
creates it. A volume in `--cluster-spec` with `size_bytes` above 0 is
registered when blockmaster starts; its `placements` say where it starts.
List every host the volume may move to under `nodes`, with addresses on that
host. Example for one host (`/etc/sw-block/cluster-spec.yaml`):

```yaml
nodes:
  - server_id: s1
    data_addr: 127.0.0.1:9201
    ctrl_addr: 127.0.0.1:9202
volumes:
  - id: v1
    size_bytes: 268435456      # 65536 blocks x 4096 bytes, as on blockvolume
    replication_factor: 1
    placements:
      - server_id: s1
        replica_id: r1
```

A restore target is the one exception: list it with `id`,
`replication_factor` and `placements` only, **without `size_bytes`**. Such an
entry places the volume but creates no record; `sw-block ops chunk restore`
creates the record, with the source snapshot's geometry. With `size_bytes` the
entry creates an ordinary empty volume, and the restore into it is refused
with `target_exists`. Use a new name: a name that was ever deleted is never
created again. blockmaster reads the cluster spec only at start, so adding the
target means restarting it: see [what that does to serving volumes](standalone-deployment.md#restoring-a-snapshot-into-a-new-volume).

```yaml
  - id: v2                     # restore target: no size_bytes
    replication_factor: 1
    placements:
      - server_id: s2
        replica_id: r1
```

In a multi-host cluster, register each node by the address it connects to
blockmaster from, never loopback. One server id names one host: a volume host whose
server id is registered on `127.0.0.1` is refused with `server id s1 is registered on
host 127.0.0.1 but connects from <address>: register the node by the address it
connects from (not loopback) in the cluster spec`. The loopback
addresses above fit only when blockmaster and blockvolume run on the same machine.

**3. blockmaster flags.** `--cluster-spec` replaces `--topology` (setting both
stops blockmaster). blockmaster reads HEAD through the layout catalog: `--chunk-filer`
is the filer gRPC address and `--chunk-path` is blockvolume's:

```bash
blockmaster --authority-store /var/lib/sw-block-master/authority \
  --lifecycle-store /var/lib/sw-block-master/lifecycle \
  --cluster-spec /etc/sw-block/cluster-spec.yaml --expected-slots-per-volume 1 \
  --listen 127.0.0.1:9180 --workspace-rpc \
  --chunk-filer FILER_GRPC --chunk-path /swblock/chunks
```

This page's volumes have one replica. A volume with `replication_factor`
above 1 also needs `--lifecycle-product-loop-interval 100ms` (the shipped
chart's value; the default `0` turns the loop off and such a volume never gets
a primary): see [the replicated start](standalone-deployment.md).

With the example units: `SWB_MASTER_TOPOLOGY=` (empty), `SWB_MASTER_EXPECTED_SLOTS=1`,
`SWB_MASTER_WORKSPACE_RPC=true`, and `--lifecycle-store`, `--cluster-spec`,
`--chunk-filer` and `--chunk-path` in `SWB_MASTER_EXTRA_ARGS`. blockmaster
reads the file only at start.

blockvolume runs with its identity from the spec (`--server-id s1 --volume-id v1
--replica-id r1`) and:

```bash
--durable-impl walstore-chunk --durable-root /var/lib/sw-block-volume/volumes \
--durable-blocks 65536 --durable-blocksize 4096 --chunk-filer FILER \
--chunk-path /swblock/chunks --chunk-control-endpoint --workspace-lease
```

**Check:** blockvolume logs `blockvolume: volume v1 adopted as PRIMARY at r1@E`,
and `ops workspace show` prints `lease state: granted` and `holder: r1@E`.

## Rule: one live process per volume per host

`blockvolume` takes an exclusive lock on `/run/sw-block/locks/<volume id>.lock`
before it opens the volume's store and holds it until it exits. A second
`blockvolume` for the same volume on the same host is refused at start, whatever
its `--durable-root`. The kernel releases the lock when the process exits, also
on a crash or a kill; there is nothing to clean up. Setup and limits are in
[One live process per volume per host](releases/one-process-per-volume.md).

The lock covers one host. Two hosts are kept apart by blockmaster's assignment
and the lease, not by this lock.

An existing local root attaches only if its durable position reaches the
`Position` of HEAD. A root that is behind (a copy taken before a later cut)
is refused, never serves, and its process exits 78 (no automatic restart) with
`reason=superseded cure="this directory is not the volume's current copy
(...); it may hold acknowledged writes the published image lacks: do not
delete it; with its process stopped, move it aside under a new name, report
it, and start again on a fresh root"`. A power loss does not cause this: a cut makes its position durable
locally before it publishes it.

Before you move a local root aside, make sure its process is gone:

```bash
systemctl status sw-blockvolume        # inactive (dead)
sw-block ops volume-unheld --path /var/lib/sw-block-volume/volumes/v1.bin
```

`volume-unheld` exits 0 (`unheld: ...`) only when no process on this host holds
the file; exit 1 is `held: a live process on this host holds ...`. It proves
nothing about another host.

### Do not

These are rules for the operator. The product does not detect every breach.

- **One local root per volume per host.** A second `blockvolume` for the volume on the
  same host is refused by the lock; do not work around it (another lock directory, a
  container that does not share the host's `/run/sw-block/locks`).
- **Never restore a local root from a copy** (a file copy, a disk snapshot, a backup).
  A copy older than the last cut is refused. A copy taken after the last cut is NOT
  detected: it attaches and loses the writes acknowledged after the copy was taken. To go
  back, start from the remote image with a fresh root.
- **After a forced move, stop and disable the old host's unit.** Until you do, a
  start of it is refused by blockmaster: it logs `exiting status=78 reason=moved`,
  exits 78 and cannot serve. The shipped unit does not restart a process that exits
  78, so it stays failed; disable it so that a reboot does not start it again.
  This refusal can happen before any assignment is delivered to the old host;
  its `reason=moved` exit is the evidence that the start was refused.
- **Before moving a volume back to a host that held it earlier, move that host's old
  root aside** (after the check above). The old root is stale; the new holder must start
  on a fresh one.
- **Never revoke before the seal is confirmed** (see the hand-over steps): a revoke
  without an ACK cannot be undone on one node.
- **Never restore blockmaster's directory from an older copy** (its `--authority-store`
  and `--lifecycle-store`). They decide who may write each volume. An older copy can hand
  out epochs that were already used; do not do it. A lost store needs a recovery
  procedure, not a restore.
- **Run exactly one blockmaster per cluster.** It alone issues each volume's epochs and
  leases; there is no second or standby blockmaster in this release.
- **A deleted volume's name cannot be created again.** Its record stays, deleted, and a
  create under that name is refused. To start over, create the new volume under another
  name. (A snapshot name is different: once its delete has finished, the name can be
  taken again.)

## Which procedures run end to end

Each procedure below runs as written on this page, with the real binaries, two
`blockvolume` processes with distinct server ids (`s1`, `s2`) on one host, one
`blockmaster` and SeaweedFS (tests in `cmd/blockvolume`, build tags
`subprocess chunkstore_integration`).

| Procedure | Test | Result |
|---|---|---|
| Planned hand-over to another host | `TestProcedurePlannedHandoffToAnotherHost` | runs |
| Planned return to the same host | `TestStandalonePlannedHandoffToTheSameHost` | runs |
| Clean move refused without the ACK | `TestStandaloneCleanMoveWithoutTheACKIsRefused` | runs |
| Same host: restart inside the lease | `TestProcedureSameHostRestartInsideTheLease` | runs |
| After a crash: return after a lapsed lease (started 65 s after the stop) | `TestProcedureReturnAfterALapsedLease` | runs |
| Revoke without the ACK, then forced move to another node | `TestProcedureRevokeWithoutACKThenForcedMove` | runs |
| Forced move, then the old host returns | `TestProcedureForcedMoveWithTheOldHostReturning` | runs: the returning old host does not take the new host's assignment, does not report ready and does not listen for I/O; it logs `exiting status=78 reason=moved` and exits 78, on its old local root and on a fresh one; the new host keeps serving |
| Same host: restart after a crash inside the lease | `TestProcedureSameHostCrashRestartInsideTheLease` | runs |
| After a crash: started 40 s after the stop, the barrier passes inside the start wait | `TestProcedureStartInsideTheBarrierWaitIsReGranted` | runs: does not serve while renewals are refused, serves once re-granted |
| Delete a volume: seal, revoke, ACK, wait for the lease horizon, remove restored-volume dependents, volume-delete | `TestProcedureDeleteAVolume` | the ACK alone does not bypass the lease horizon; a snapshot with a restored-volume dependent refuses deletion without changing HEAD or the pool; after deleting the dependent, ordinary snapshots are deleted with the volume; a rerun with the same request id completes again |
| Delete a sealed volume after its holder was stopped by a signal | `TestProcedureDeleteAfterASignalStop` | holder stays down; first delete refuses the live lease with `live until <T>`, then the same request completes at or after T without an ACK; a repeated delete completes and a late start cannot serve |
| After a crash: the process is killed while the guest writes, restart inside the lease | `TestProcedureCrashWithIOInFlight` | runs: every write acknowledged by a flush reads back |
| The holder cannot reach blockmaster, then a forced move | `TestProcedureMasterUnreachableFencesBeforeForcedMove` | runs: the forced move is refused while the holder is alive and admitted only after it exited 75 (`reason=lease_expired`) |
| Hand-over between two machines | a release-candidate run, not a repository test ([workspace measurements](workspace-measurements.md)) | run once on two lab machines; the repository tests use one machine's loopback |

## Planned hand-over

Nothing the volume acknowledged is lost. The target is another registered
host, or the same host (next section).

Which steps run end to end is listed in [Which procedures run end to end](#which-procedures-run-end-to-end).

**1. Read the holder.**

```bash
sw-block ops workspace show --master MASTER --volume v1
```

Copy `replica:` (`R`) and `epoch:` (`E`). `lease state:` must be `granted`.

**2. Stop the writer.** Stop the guest or unmount the file system, so that no
I/O is in flight. Leave `blockvolume` running: the seal runs inside it.

Before detach, save the current HEAD:

```bash
sw-block ops chunk show --master MASTER --volume v1 --chunk-filer FILER --chunk-path CHUNK_PATH
```

Record `head.Holder`, `head.Epoch` and the nonempty `head.ClaimID` (`C`).
The HEAD must be live (`head.State` is `""`) and name the holder and epoch
read in step 1. If it does not, stop and inspect the changed assignment.
Keep this output with the detach's CLI output; it identifies the original
claim if the detach's outcome later becomes unknown.

**3. Seal (plain detach)**, while the lease is granted:

```bash
sw-block ops chunk detach --plain --volume v1 --status-addr STATUS --timeout 120s
```

Exit 0: stdout is JSON with `volumeID`, `cutLSN`, `headGen`, `headEpoch` and
`lastWrittenLSN`; stderr has `sealed HEAD generation: G`. Copy `G`. From now on
the volume refuses I/O on this host. Do not go on after any other answer (see
the table below). After a confirmed successful seal, repeating the command
answers from the sealed HEAD. For a malformed seal result, the CLI may say
`retry the same plain detach to settle it`: this is allowed to complete the
intended final detach only if the operator has stopped and keeps the guest
writer stopped and authority is unchanged. It does not establish what the
first attempt did; inspect `ops chunk show` for the resulting seal. See
[Recover an unknown plain detach](#recover-an-unknown-plain-detach) for the
preconditions and the separate read-only investigation of the first outcome.

To check: `sw-block ops chunk show --master MASTER --volume v1 --chunk-filer FILER --chunk-path CHUNK_PATH` shows
`head.State` `detached`, `head.Holder` `s1/R`, `head.Epoch` E, a nonempty
`head.ClaimID` equal to C, `head.Gen` G and a non-null `head.Current`. Its `head.Position`
is the sealed position L; the HEAD itself is the stop proof, with no `detachedBy`.

**4. Revoke**, giving the generation you copied:

```bash
sw-block ops workspace revoke --master MASTER --volume v1 --replica R --epoch E --sealed-gen G
```

Exit 0: `revocation requested: volume v1 holder R@E expiry_ns ...` and
`operator-stated sealed HEAD generation: G (not verified); ...`. The CLI does
not check `G`; blockmaster checks it at the move.

**Do not stop `blockvolume` yourself now.** It sees the revocation at its next
renewal, drains, reads the sealed HEAD, sends the ACK and exits with status 0
(so `Restart=on-failure` does not start it again). A signal skips the ACK. It
must ACK before its lease ends (30 seconds).

**5. Wait for the ACK.** Repeat `ops workspace show` until it prints:

```text
recorded ACK: R@E HEAD generation G
```

The revoke reply alone is not the ACK.

**6. Move (clean):**

```bash
sw-block ops workspace move --clean --master MASTER --volume v1 --replica R --epoch E \
  --target-host S2 --target-data DATA2 --target-ctrl CTRL2 --request-id move-v1-1
```

`S2` is a `server_id` under `nodes` in the cluster spec; `DATA2` and `CTRL2`
are addresses on that node's host (any free port). Exit 0:

```text
clean move issued: volume v1 request move-v1-1: R@E -> R@E2 on S2 (sealed HEAD gen G, remote LSN L)
next: start volume v1 on S2 (this command moved authority only)
```

If the outcome is unknown (exit 3), run the same command again with the **same**
`--request-id`; never a new one. Rerunning a move that was already issued is safe:
it prints the issued move again.

**7. Start the new holder within 30 seconds.** The move starts the new epoch's
30-second lease. On `S2`, start `blockvolume` with `--server-id S2`, the same
`--volume-id` and `--replica-id`, `--data-addr DATA2 --ctrl-addr CTRL2`, the
same chunk flags and geometry, and no local copy of `v1` (a host whose old copy
predates another host's HEAD refuses it, see the table). If you start it
later, its first renewal waits until 65 seconds after the move: start it after
that, as in [after a crash](#after-a-crash).

**8. Verify.** The new holder logs `blockvolume: volume v1 adopted as
PRIMARY at R@E2`. Its completed claim is observable in HEAD. `ops workspace show`
prints `holder: R@E2` and a line
`move: request=move-v1-1 kind=clean issued=true ...`. `ops chunk show` shows
`head.State` `""` (live), `head.Epoch` E2, `head.Holder` `S2/R`, a nonempty
`head.ClaimID`, `head.Gen` above the sealed generation G, a non-null `head.Current`
and `head.Position` L. Reconnect the guest to the new host.

## Same host

**Restart without a hand-over.** `systemctl restart sw-blockvolume` keeps the
holder and epoch. If the new process renews within the 30-second lease, it
serves again at once from its local WAL: nothing acknowledged is lost. If not,
see [after a crash](#after-a-crash).

**Planned return to the same host** (for example: stop tonight, start
tomorrow). Do steps 1 to 5 above. The volume then stays sealed and no process
needs to run; the seal and ACK stay valid while HEAD is unchanged. To start
again, do step 6 with your own host as target (`--target-host s1` and the
volume's usual `--target-data`/`--target-ctrl`), then step 7 with the unchanged
`blockvolume` settings and local root. The new process starts at epoch E2,
claims the sealed HEAD and serves its sealed image. Starting `blockvolume`
without the move does not serve: a sealed HEAD stays sealed for its own epoch.

## After a crash

At startup, `--recover-timeout` (default `30s`) is an inactivity window shared
by local recovery and attachment, not a total startup deadline. Newly completed
WAL records and chunk-map entries advance its progress frontier, and so does
each synced 1 MiB slice of a WAL fence or a new store's prezero. Repeating the
same preparation during a retry does not renew it. The window pauses while the
recovered volume waits for master authority (`AwaitingAuthority` and
`AuthorityGap` in the durable status): the master bounds that wait. A full window without new
work reports `recovery_stalled` in status and heartbeats and keeps I/O refused;
it never grants a lease or moves a single-copy volume. Recovery corruption and
I/O failures still report their typed errors immediately. After a physical
restart, recovery reads authoritative local disk again.

**The holder comes back within the lease.** A restarted process (the example
unit restarts a crashed one after `RestartSec=5s`) renews at once and serves
from its local WAL.

**The lease lapsed, and the holder is still the recorded holder.** A holder whose
lease lapses fences itself, drains and exits with status 75, logging
`workspace lease: fenced volume=v1 replica=r1 epoch=E: lease expired at ...` and
`blockvolume: exiting status=75 reason=lease_expired`. The example unit starts it
again (`Restart=on-failure`, `RestartSec=5s`); so does any supervisor that restarts on
a non-zero status. You do not need to time the restart.

blockmaster grants the lease again only after a barrier: the stored lease horizon
(up to 45 s after the last renewal) and the last grant, each plus
`--workspace-max-clock-skew` (default `20s`). With the defaults that is at most
**65 seconds after the process stopped**; if blockmaster restarted meanwhile, also at
least 50 seconds (30 s plus the skew) after that restart, whichever is later. That
barrier applies to a lease that expired against blockmaster's stored horizon (this
case) and to a forced move to another holder. A holder whose own grant ran out while
the stored horizon is still ahead, and a live holder renewing at the same epoch, are
granted at once, also right after a blockmaster restart. A holder keeps serving
through a blockmaster outage only while its own validity lasts: at most 20 seconds
with the defaults (TTL 30 s minus half the clock-skew bound). It renews once a third
of its remaining validity has passed, so it usually has 13 to 20 seconds left when
blockmaster stops, less if a renewal was in flight and never answered. If blockmaster
is down longer, holders stop I/O and exit with status 75; after about 20 s all of them
have. Their unit restarts them. A restarted holder whose renewal reaches blockmaster
within 30 s (the lease TTL) of blockmaster's restart is granted again at once on the
same holder; on a cluster still at format level 0, only while the stored horizon is
also still ahead. Otherwise it waits for the barrier above. The guest sees an I/O
pause from the moment its holder stops I/O until the restarted holder serves again;
its initiator must keep retrying for that long (for NVMe/TCP, `ctrl_loss_tmo`). The
barrier's refusal says when: `workspace lease: renewal failed after ...: workspace
forced move
lease expiry plus clock-skew margin has not elapsed (re-grant refused until <time>, in
<duration>)`. The process sleeps until just after that time (then polls every 200 ms
for 5 s), does not serve meanwhile, and `/status` shows `MasterWait` with reason
`barrier` and that time. After the grant it reclaims HEAD and serves its local WAL:
nothing acknowledged is lost.

**A start waits for its lease.** While blockmaster gives no reply, or refuses the
node's credentials or identity, the wait has no bound: the process serves nothing, holds no lease,
and logs `blockvolume: waiting for the master: <reason> since <time> (no bound)` when
the reason changes and every 10 minutes (`/status` shows the same as `MasterWait`).
The wait ends 30 seconds after the first answer received once the local store is
open and recovered, or 30 seconds after the master's barrier time when that is later
(fixed, no flag): a slow open does not use up the wait, and a start before the
barrier waits through it and serves once re-granted
(`TestProcedureStartInsideTheBarrierWaitIsReGranted`). Only when blockmaster keeps
answering without a grant for 30 seconds past its barrier does the process log
`durable: chunk authority wait for volume=v1 ended after ...: assignment unavailable,
not serving (...)` and exit with `blockvolume: exiting status=75
reason=assignment_timeout`; the unit starts it again. A master outage therefore costs
at most one restart (the holder's lease fence), not the unit's start limit (10 starts
in 10 minutes). A master that answers and drops in turn postpones the 30 seconds for
as long as it flaps.

No re-grant happens after a revoke, a recorded ACK or a move of the volume.

**The holder never comes back: forced move.** The new holder starts from the
last HEAD. **Writes acknowledged after that HEAD's cut are lost.** The target
must be another registered node; the same host is refused.

```bash
sw-block ops workspace force-move --master MASTER --volume v1 \
  --target-host S2 --target-data DATA2 --target-ctrl CTRL2 \
  --request-id force-v1-1 --confirm-forced v1@E --dry-run
```

`--dry-run` writes nothing; it shows whether the move is admitted and, if not,
`admissible at <time>, master clock`. Exit 0 means the check ran, admitted
or not; read `admitted` from `--json` before moving. The same barrier as above
applies; there is no bypass. Add `--json` to either the dry-run or real command for one JSON
answer: `admitted` (boolean), `until` (UTC RFC3339Nano barrier time when known
and not admitted, otherwise `""`), `code` (gRPC refusal code name such as
`FailedPrecondition`, or `""` on success), and `move_id` once a matching issued
move is known. An issued answer also carries `new_epoch`, `new_host` and
`new_replica` from that same validated grant, plus `kept_gen`, `kept_lsn` and
`lost_range: {proven, after_lsn, until}`: writes through `after_lsn` are kept;
acknowledged writes after it and before `until` (master clock) may be lost.
A preview never supplies a move id and remains advisory.
An older server without the preview code field yields `code: "Unknown"` on
refusal; unrecognized output is unknown, never evidence of admission.
An unknown real outcome has `admitted: false` and no move id: rerun the same
request id. A move with an unproven lost-range readout still reports its known
issued move id and `admitted: true`, with `code: "DataLoss"` and exit 4. Its kept HEAD fields remain available,
but `lost_range` is `{proven: false}` with no guessed loss bounds.
The successful dry-run output keeps exit 0
when it answers `admitted: false`. Failure exit changes are listed in [v1.1.2 corrections](releases/v1.1.2.md).
Run the command again without `--dry-run`. It prints the lost
range, for example `volume v1 restored to the last published image at <time>
(gen N, LSN L): writes with LSN <= L are preserved; writes acknowledged by r1@E
after that and before <time>, master clock, may be lost; ...`, and `next: start
volume v1 on S2`. Read it later with `sw-block ops workspace lost-range
--master MASTER --volume v1`. Then do step 7 on `S2`. Exit codes: 0 done; 1 ordinary definite refusal or caller cancellation/deadline before send; 2 local usage/confirmation or server argument refusal; 3 unknown (rerun with the same `--request-id`); 4 unproven lost-range readout; 5 authentication rejection; 75 proven unsent remote failure; 78 local credential/configuration failure.

The product does not power off an old holder that is still alive: it stops
serving when its lease ends. Make sure it stays down.

## Delete a volume

For a running holder, seal, revoke and wait for its ACK as in the planned
hand-over. Deletion also waits until the lease horizon (expiry plus clock skew)
has passed, about 60 seconds with default flags. An ACK alone does not bypass
that wait. A sealed holder already stopped by a signal follows the recovery
path below: it stays down and needs no ACK after its lease horizon. A snapshot
with restore dependents blocks deletion; ordinary snapshots are deleted with
the volume.

**1. Stop the writer and seal** (hand-over steps 2 and 3):

```bash
sw-block ops chunk detach --plain --volume v1 --status-addr STATUS --timeout 120s
```

It answers `{"volumeID":"v1","cutLSN":...,"headGen":G,"headEpoch":E,...}` and prints
`sealed HEAD generation: G`.

**2. Revoke and wait for the ACK** (hand-over steps 4 and 5). Do not stop
`blockvolume` yourself: it sends the ACK and exits with status 0 on its own.

```bash
sw-block ops workspace revoke --master MASTER --volume v1 --replica R --epoch E --sealed-gen G
sw-block ops workspace show   --master MASTER --volume v1
```

`show` must print `lease state: revoking` and `recorded ACK: R@E HEAD generation G`.

**3. Check snapshots and remove their restore dependents.** Delete each restored
volume that depends on a snapshot before deleting its source. Ordinary snapshots
can remain: they are deleted with the volume. To list snapshots or optionally
remove an ordinary snapshot:

```bash
sw-block ops chunk snapshots       --master MASTER --volume v1 --chunk-filer FILER
sw-block ops chunk snapshot-delete --master MASTER --volume v1 --chunk-filer FILER --name s1
```

For a v1.1 HEAD, the name-only `snapshot-delete` command and holder API refuse
with `snapshot_delete_requires_operation` (non-retryable). They cannot distinguish
a retry of a lost delete reply from deleting a same-name replacement. A v1.1
delete requires its own retained operation and captured snapshot identity:

```bash
sw-block ops chunk snapshot-delete --master MASTER --volume v1 --chunk-filer FILER --name s1 --request-id delete-s1-1
```

Keep the printed request ID and repeat it after an interrupted or lost answer.
The original delete outcome is replayed even if the name has been recreated;
the replacement is not removed. `--no-wait` persists admission only; a later CLI
invocation with the same ID and without `--no-wait` executes or resumes it.
The CLI is the offline executor: no daemon continues a no-wait delete. Success
means the logical unlink and durable reclamation intent committed; physical
reclamation continues independently. A legacy snapshot must first be stamped by
the first v1.1 HEAD write by a v1.1 holder (a cut or snapshot commit stamps
every legacy entry in that write); `snapshot_generation_unavailable` is retryable and does not delete.
The name-only example above applies to legacy v1.0 HEADs.

`snapshots` answers a JSON array with one entry per published snapshot, in name
order: `[{"name":"s1","root":"<64 hex>"}]`. An entry also lists
`"dependents":["v2-<id8>"]` while restore targets depend on that snapshot. An
entry has no state or cut position: a listed snapshot is published. An operation-based
delete returns `{"volume_id":"<full layout id>","name":"s1","gen":G}`, where G identifies
the admitted snapshot incarnation. A legacy name-only delete
answers `{"volume":"v1-<id8>","name":"s1","state":"absent"}`. Here `v1-<id8>` is
the volume's store directory: its name and the first 8 hex digits of its layout id.
A delete is one conditional update of HEAD. If another change of HEAD (the
holder's cleaning, which runs after a delete, or a snapshot) lands between its
read and its write, it exits 1 with `"code":"conflict"` and `"retryable":true`
and changes nothing: run it again.

**4. Delete the volume:**

```bash
sw-block ops chunk volume-delete --volume v1 --chunk-filer FILER --master MASTER --request-id del-v1
```

On completion it answers `{"volume":"v1-<id8>","state":"deleted"}`, where
`<id8>` is the first eight hex digits of the volume's layout id. `volume` in
this result is the store directory; subsequent commands still use the public
name `--volume v1`.
On a completed retry, an optional `already_deleted_roots` array names roots
already removed by the earlier completion; `state` remains `deleted`. A missing
root of a volume not already deleted is still an error.
A delete of a large volume may take several minutes or invocations. `--timeout` (default
120 seconds) bounds one sweep and the no-progress window, rather than the
whole growing delete. Confirmed object removals extend that window. Progress
on stderr reports `deleted N of M objects` for this invocation; stdout remains
one JSON answer. A filer timeout or unavailable error is retried while progress
continues. If the no-progress window expires, the answer has `code: remote_unavailable`,
`retryable: true` (exit 75), and the progress, blocked object and cause. Already-absent
objects count as done. Permanent refusals retain their existing codes.
Keep the `--request-id` and use the same one if you have to run the command again.
Afterwards `sw-block ops chunk show --master MASTER --volume v1 --chunk-filer FILER --chunk-path CHUNK_PATH` shows
`head.State` `deleted`. The HEAD view has no `chunkCount` field; use the
volume's object listing or verification report to check its remaining objects.

**If you sealed and then stopped `blockvolume` with a signal, keep it stopped**
and disable its unit so it cannot restart. Run step 4 without restarting,
revoking or waiting for an ACK. A Reserve refusal exits 1 with non-retryable
`code: not_admitted`, `stop the volume first` and `live until <T>`; nothing is
persisted or deleted. Because this recovery has already stopped the holder,
keep it stopped and wait until T. Two lease refusals exit 75 instead, with retryable
`not_admitted` and the same-ID horizon advice: a Reserve after a clean stop that
blockmaster saw, and the final barrier after the reservation is committed.
Retry with the **same request id** at or after T until it completes, within the
original horizon plus a bounded margin. Do not issue a start or move during the
wait: a new lease starts a new wait. A restarted sealed holder is replay-only,
cannot ACK, and its renewals push the horizon out. This recovery is exercised by
`TestProcedureDeleteAfterASignalStop`, including repeated deletion and the fence
against a late start.

**A volume that never served** has no holder to seal or ACK: its blockvolume
was stopped at its first lease grant, or a clean move went to a host that
never started. Run step 4 without steps 1-3. While the lease that start was
granted could still be live, step 4 is refused with `workspace delete: live
until <time>: ... lease expiry plus clock-skew margin has not elapsed`, and
nothing is deleted. Nobody renews that lease, so run the same command (the same
`--request-id`) after `<time>`, about 60 seconds later with default flags;
it then completes. In this release the delete waits for that time
(`TestNeverStartedLineIsDeletableWithoutARevoke`).

## Snapshot names and retries

For v1.1, create and delete use separate operation IDs. An operation is
idempotent for the volume's most recent 4096 snapshot operations; a stalled
operation is kept until it settles. Repeating a retained create answers its
original outcome even after deletion. A delete targets the exact snapshot
incarnation captured at admission and never changes the create's outcome.
When only pending or stalled operations fill the index, a new admission refuses
retryably rather than retiring one. Keep the printed ID; observation or retry
must not generate a new one.

The following name-reservation rules describe legacy v1.0 HEADs:

A snapshot request first takes its name, then publishes the snapshot. Three rules
follow from that order:

- **A name taken by an unfinished request is not listed, but it is held.**
  `sw-block ops chunk snapshots` shows only published snapshots. If a snapshot request
  was interrupted after it took its name (the process crashed, or the caller gave up),
  the name does not appear in the list, yet another request for that name is refused
  with `snapshot_exists`. Free it with
  `sw-block ops chunk snapshot-delete --master MASTER --volume v1 --chunk-filer FILER --name NAME`,
  or finish it by repeating the request with the same `--request-id`.
- **After `outcome_unknown`, repeat the request with the same `--request-id` within
  5 minutes.** Later, the unfinished attempt may have been swept, and the request is
  then refused with `this request's attempt was aborted; delete the name to reuse
  it`: delete the name and take the snapshot again.
- **A `--request-id` protects against a duplicate only while its snapshot name
  exists.** After `snapshot-delete`, repeating the same request takes a new snapshot.
- **A repeated request never reports success for a snapshot that is being deleted.**
  If the snapshot of a `--request-id` is being deleted when the request is repeated, the
  answer is `snapshot_deleting ... is being deleted; wait for the delete to finish, then
  reuse the name`, not the earlier success.

## NVMe transient retry delay

Linux hosts that enable Advanced Command Retry Enable (ACRE) receive a one-second
retry delay on retryable Namespace Not Ready completions. The target advertises
CRDT1=100 ms and CRDT2=1 s, and selects CRD=2 for all retryable SC 0x82 responses.
The default Linux budget remains five retries; this is bounded backoff, not an
unlimited wait. A host that does not negotiate ACRE keeps its existing behavior.
A Busy condition that persists beyond the host's retry budget can still become
an I/O error and needs diagnosis; readiness observation does not reserve future
admission. Permanent and lineage errors are not converted to retryable errors.

## Recover an unknown plain detach

Keep the guest or writer stopped and leave the original holder running so it
can settle its outstanding HEAD write. Do not revoke, move or restart the
holder during this recovery.

To complete the intended final detach after a malformed seal result, the
operator may repeat the same plain detach only while keeping the guest writer
stopped throughout and authority unchanged. Before repeating, require the
same holder and epoch with a granted lease (step 1) and the same HEAD claim
`C` recorded before the first attempt (step 2). `plain_detach_busy` is not
proof that the writer is stopped; the operator must stop it independently.
If the volume already sealed, the repeat publishes nothing and answers that
sealed HEAD from a fresh read; otherwise it can complete the intended seal.
An ended detach does not hold up the repeat. While the holder still settles
the first attempt, the repeat may answer `outcome_unknown` too; keep the
writer stopped, recheck the preconditions and repeat again. `cut_busy` with
reason `detach_in_progress` means that a detach is running now and names its
`cutID`: wait for that one. One exception: the holder keeps the answers of at
most 64 ended detaches of the volume, each for its own `--timeout` plus 5 s;
with 64 kept, a new detach is refused with reason `handles_full` until the
oldest has aged out. Check the resulting seal with
`ops chunk show` before proceeding to revoke.

The repeat completes the intended operation but does not establish what the
first attempt did. To investigate that original outcome, use the read-only
checks below. To prove the first outcome from HEAD, observe it before any
repeat; a HEAD read after repeating proves only the resulting final seal.
A new detach answer is not evidence of the earlier attempt.

If the CLI printed a cut id, query that original handle promptly using the
[read-only status query](releases/v1.1.1.md#known-issue-plain-detach-can-abort-during-a-periodic-checkpoint).
HTTP 200 with version 1, the same `cutID` and a valid detach result means the
detach completed: verify the detached HEAD against the original holder,
epoch and claim `C` saved in step 2, record its generation and position as in
step 3, and then continue the hand-over. HTTP 202 with version 1, the same
`cutID` and `code: "in_progress"` means it is still running: keep guest I/O
stopped and query that handle again later, without another detach POST.
A fast abort may print no id; the CLI has no supported way to look up that
expired or unidentified handle. In that case, or if the query fails, preserve
the CLI output and the original holder's logs for this attempt and use these
read-only checks:

- Run `sw-block ops chunk show --master MASTER --volume v1 --chunk-filer FILER --chunk-path CHUNK_PATH`.
  A detached HEAD matching the holder, epoch and claim `C` saved in step 2
  proves the first attempt sealed only if observed before any repeat. A matching
  HEAD observed after a repeat proves the intended final seal, not which attempt
  produced it. Record its generation and position as in step 3 before continuing
  to revoke.
- To confirm an abort, find the original holder's log for this volume and
  attempt: `durable: detach of volume=v1 aborted, nothing published; serving resumed:`.
  The provider writes this only after its settlement proved non-publication
  and it resumed serving. Correlate it with the command's time and the same
  holder process; an old line or a live HEAD alone is not confirmation. Check
  `ops workspace show` still names that holder and epoch.

After either a status-confirmed or log-confirmed abort, a new detach is
possible at once. Immediately before it, repeat
steps 1 and 2: require `lease state:` `granted` for that same holder and epoch
and save its current HEAD claim. Matching holder/epoch with an expired lease
is not enough; do not detach while the lease is expired or the assignment
has changed. A `cut_busy` answer still means wait, not confirmation.

If you need to establish the first outcome and neither a matching detached
HEAD observed before any repeat, a valid `detach_aborted` status on the original
handle, nor an abort log unambiguously correlated with the original attempt
is available, keep guest I/O stopped and
preserve the diagnostics for operator investigation; this is separate from
the conditional intended-final-detach repeat above.
If the original claim was not recorded before this attempt, a current HEAD
alone cannot establish that it matches the original claim; do not substitute
a claim read after the unknown answer.
Do not infer the outcome from elapsed time, handle expiry, a live HEAD, or a
new detach's answer. The holder retries unresolved settlement while it remains
running; restore filer connectivity if its logs say it is waiting for the filer.

## Symptoms

| You see | It means | Do |
|---|---|---|
| `sw-block ops chunk detach: plain_detach_busy: durable: plain detach requires idle frontend I/O` | I/O was in flight; nothing changed | Stop the writer, retry step 3 |
| detach answers `detach_aborted` | Nothing was published; the volume serves here again | Repeat steps 1 and 2, then step 3; no wait is needed. `cut_busy` (`detach_in_progress`) means that another detach is running now |
| detach answers `outcome_unknown` | The CLI has not established the original outcome; I/O may still be stopped | Keep the writer stopped and follow [Recover an unknown plain detach](#recover-an-unknown-plain-detach); do not retry step 3 as an outcome query |
| volume-delete Reserve: `not_admitted` (non-retryable, exit 1): `stop the volume first: ... deletion refused before persistence: ... live until <time>: ...` | A live-holder reservation was refused; nothing was persisted. Waiting alone cannot stop a serving holder renewing its horizon. | "Delete a volume", stop procedure first. If the holder is already stopped, keep it stopped and resume the same request after the printed horizon. |
| volume-delete: `not_admitted` (retryable, exit 75), `retry the same --request-id after <time>` | Nothing serves the volume: blockmaster saw the holder stop cleanly (nothing is reserved yet), or the reservation is committed and blocks new grants. Waiting out the remaining lease is sufficient. | Keep the holder stopped and repeat the same request ID after the printed horizon. |
| volume-delete: `remote_unavailable` (retryable, exit 75) | blockmaster or the filer was not reached, or no object was removed for `--timeout`; the message then says how many are deleted. | Restore the connection, then repeat the same request ID. |
| volume-delete: `snapshot_has_dependents: ... layout: a snapshot has dependents: snapshot "s1" has 1` | A restored volume still depends on that snapshot (ordinary snapshots never refuse a delete: they are deleted with the volume). The delete had already reserved the volume: it does not serve again (`ops workspace show` answers `workspace: volume is being deleted`, exit 1), and nothing was deleted yet (`TestOpsChunkVolumeDeleteRefusedByDependentsLeavesTheVolumeReserved`) | Delete the restored volume, or release its dependence, then run the same volume-delete again with the same `--request-id` ("Delete a volume", step 3) |
| snapshot: `snapshot_exists ... this request's attempt was aborted; delete the name to reuse it` | An earlier attempt of this request did not finish and was swept | `snapshot-delete` the name, then take the snapshot again |
| snapshot: `snapshot_deleting ... is being deleted; wait for the delete to finish, then reuse the name` | The request was repeated while its snapshot is being deleted | Wait for the delete to finish; take the snapshot again if it is still wanted |
| restore: `target_exists: create volume: <new> already exists as a volume (for example a cluster-spec entry with size_bytes, ...)` | The cluster spec lists the target with `size_bytes`, which created it as an ordinary empty volume; nothing was restored | Restore into a new name, listed in the cluster spec without `size_bytes` (restart blockmaster). The empty volume stays; delete it if it is not wanted |
| restore: `not_admitted: ... volume "<new>" is not in the static topology and the lifecycle product loop is off; start blockmaster with --lifecycle-product-loop-interval ...` | The target is not in the cluster spec, so the master has no placement for it; nothing was created | Add the target to the cluster spec with `id`, `replication_factor` and `placements` only (no `size_bytes`), restart blockmaster, then run the same restore again. The flag the message names turns on the lifecycle product loop; a standalone cluster uses the cluster spec instead |
| revoke: `workspace revoke: no matching lease` | `--replica`/`--epoch` are not the current holder | Read them again with `show` |
| move: `workspace clean move needs detached HEAD and matching revocation ACK` | No ACK yet, or its generation differs from HEAD | Wait for the ACK line (step 5); compare `G` with `ops chunk show` |
| move: `move target node "S2" is not registered` | `S2` is not under `nodes` | Add it to the cluster spec, restart blockmaster |
| move: `move target endpoints ... are not registered (...)` | The addresses are not on the node's host | Use addresses on that host |
| A forced move names the volume's own host | blockmaster has no same-host refusal: the move is checked like any forced move (barrier, registered endpoints) | To bring the volume back on the same host, follow "Same host" instead |
| old holder logs `blockvolume: workspace lease closeout: workspace lease expired before clean ACK` | Revoked, but no ACK | Only a forced move to another node remains (HEAD is sealed: if step 3 succeeded, nothing is lost) |
| renewal fails with `workspace lease: revocation or move pending` | The volume was revoked or moved | The process cannot serve again; continue the hand-over |
| renewal fails with `workspace lease: stale authority` | A move gave the volume a newer epoch | This process is the old holder: stop it, do not restart it |
| renewal fails with `... clock-skew margin has not elapsed (re-grant refused until <time>, ...)` | Waiting for the re-grant barrier | Wait: the process sleeps until that time (at most 65 s after the stop, with defaults) |
| `blockvolume: waiting for the master: unreachable since <time> (no bound)` | blockmaster gives no reply; the process waits without exiting | Bring blockmaster back; the process continues by itself |
| `blockvolume: waiting for the master: credentials since <time> (no bound)` | blockmaster refuses this node's credentials; the process waits without exiting | Fix the node's certificate or role; the next call passes without a restart |
| `blockvolume: waiting for the master: identity refused: unregistered` (or `wrong_host`) `since <time> (no bound)` | blockmaster does not know this `--server-id`, or the node calls from another host than its registered one; the process waits, never serves | Fix the cluster spec (the node's id and the address it connects from) or the unit's `--server-id`; the next call passes without a restart |
| `durable: chunk authority wait for volume=v1 ended after ...: assignment unavailable, not serving` | blockmaster answered for 30 s (past its barrier) and granted no lease; the process then exits 75 (`reason=assignment_timeout`) | Nothing under the example unit: it is started again. A unit for a volume this host no longer serves stops at its start limit: disable it |
| `blockvolume: exiting status=78 reason=moved` | blockmaster refused the lease: the volume moved to another host at a newer epoch. Not restarted | The volume serves elsewhere. If it is later moved back to this host, start the unit again (`systemctl start`); otherwise disable it |
| `blockvolume: exiting status=78 reason=deleted` | blockmaster refused the lease: the volume's delete is committed. Not restarted | Disable the unit and remove its settings |
| `blockvolume: exiting status=79 reason=revoked` | The volume was moved or revoked and this holder's revocation ACK is recorded. Not restarted | Inspect `sw-block ops workspace show --master MASTER --volume V`, complete the intended move and leave the old unit stopped; start it again only after an operator places the volume there with a fresh grant |
| `durable: chunk layer for volume=v1: durable: layout Start: layout: local root is from an earlier claim (layout: not the holder at HEAD's epoch): ... (final refusal)`, then `blockvolume: exiting status=78 reason=superseded cure="this directory is not the volume's current copy (...); it may hold acknowledged writes the published image lacks: do not delete it; with its process stopped, move it aside under a new name, report it, and start again on a fresh root"` | This host's local root is not the volume's current copy: it is behind HEAD's position, or HEAD names another claim (a move away and back, a forced move, a filer rollback). Not restarted | When the process is gone (see the rule above), move `<durable-root>/v1.bin` and the files `v1.bin.chunk*` beside it aside under a new name and report it. Then start the unit again. If the lease the start receives is at a newer epoch than HEAD's (after a move or a forced move), it claims and starts fresh from HEAD. If HEAD still names this holder at its own epoch, the fresh root exits 78 `reason=missing_local_root` (next row). Its forced move is then the only way to serve again, and it records everything after HEAD's position as lost. Run it only after the moved-aside copy is reported and judged not to hold acknowledged writes the published image lacks; until then keep the volume stopped and keep the copy. |
| `blockvolume: exiting status=78 reason=missing_local_root cure="check for a wrong or unmounted data directory; if the local data is gone, a forced move (also to the same host) records the lost range and restarts from the published image"` | HEAD names this holder at its own epoch, but its local root is empty: the data directory is wrong or not mounted, or its data is gone. Not restarted | Check the mount and the `--durable-root` directory first, then start the unit again. Only if the data is gone, run the forced move (also to the same host): it records the lost range and restarts from the published image. Do not run it while a root moved aside under the previous row may hold acknowledged writes the published image lacks. |
| `force-move: ... admissible at <time>, master clock` | The barrier has not passed | Wait until that time, rerun the same command |

## What this release does not do

- No command creates a volume record or registers a node: both come from
  `--cluster-spec` at blockmaster start.
- A `--topology`-only setup cannot move a workspace volume at all.
- With one node in the cluster spec, a revoke that is not followed by an ACK
  cannot be undone: the volume needs a forced move to a second node.
- A stop, a revocation or a lease expiry publishes nothing: only a cut, a
  snapshot or a seal does. A forced move loses what was acknowledged after the
  last cut; cut more often (`--chunk-capture-interval`) to bound it.
- No guest freeze: snapshots and seals are crash-consistent only.
- No automatic start of the new holder, and no reconnect of the guest.
- Never run SeaweedFS `volume.fsck` with its delete flags on a cluster holding
  walstore-chunk volumes: see
  [SeaweedFS maintenance commands that destroy chunk volumes](standalone-deployment.md#seaweedfs-maintenance-commands-that-destroy-chunk-volumes).

### Snapshot chunk-count reporting

Snapshot creation and listing answers omit `chunkCount`: it was never populated
and reported a misleading zero even after data was written. A snapshot root names
segments without a cached chunk count; an exact count would require reading all
of those segments. These responses do not perform that extra manifest scan.
Older retained operation results may still replay their original `chunkCount: 0`;
that value is unknown, not an empty snapshot. `verify` reports chunk references
across all distinct roots named by HEAD (the current image and snapshots),
counting a shared reference again in each distinct root, rather than a single
snapshot count or a count of unique physical objects.
