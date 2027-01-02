# Kubernetes block volumes: design

This document describes the Kubernetes block line: block volumes for app pods through a PVC and the CSI driver, with optional synchronous RF=2 or RF=3 replication. It covers how the code works, the invariants, where each is enforced, the tests, and what is not done yet.

**Status: alpha.** Supported lab clusters only, not production. What is available, gated, source-gated or planned, and which images go with which path, is maintained in [Kubernetes status](../kubernetes-status.md); this document does not repeat that table.

The three design documents:

| Document | Covers |
|---|---|
| [Core design](block-design.md) | The shared core: frontends and the Backend contract, walstore, the removed experimental engines, durability and `Sync`, authority and epochs, the replication engine, recovery; verification, lessons and known issues across the codebase |
| [Agent workspace design](agent-workspace-design.md) | Agent workspace disks (checkpointed mode): one local replica per workspace, cuts to SeaweedFS, snapshots, forks, GC, host moves |
| Kubernetes block design (this document) | The product view of Kubernetes volumes: CSI, Helm and the operator controllers, replication and failover, multipath, promotion, readiness, the operation layer |

The replication engine itself (shipping by LSN, barriers, durability modes, replica fencing, catch-up and rebuild decisions) is a core component and is described in [core §1.6](block-design.md#16-replication-and-failover). Conventions are those of the core document: code references name a file and a function; test references name the test function and its file. The state machines and invariants of this document are also in the shared ledger, [Invariants and state machines](invariants.md).

## Contents

- [1. Topology](#1-topology)
- [2. CSI driver lifecycle](#2-csi-driver-lifecycle)
- [3. Helm chart and operator controllers](#3-helm-chart-and-operator-controllers)
- [4. Replication and failover](#4-replication-and-failover)
- [5. iSCSI ALUA, multipath and NVMe/TCP ANA](#5-iscsi-alua-multipath-and-nvmetcp-ana)
- [6. Authority promotion](#6-authority-promotion)
- [7. Readiness](#7-readiness)
- [8. Operation layer](#8-operation-layer)
- [9. Alpha scope and what is not supported](#9-alpha-scope-and-what-is-not-supported)
- [10. Invariants and tests](#10-invariants-and-tests)
- [11. Review directions](#11-review-directions)
- [12. Known gaps](#12-known-gaps)

---

## 1. Topology

```mermaid
flowchart TB
  subgraph API["Kubernetes API"]
    PVC["PVC + StorageClass"]
    CRD["SwBlock* custom resources"]
  end
  subgraph CTRL["CSI controller Deployment"]
    CC["csi-provisioner, csi-attacher, blockcsi controller"]
  end
  OPS["operator controllers: sw-block ops (opt-in)"]
  BM["blockmaster, 1 replica: authority, launcher, evidence"]
  subgraph VOL["blockvolume Deployments, one per replica, applied by the launcher"]
    P["r1: primary"]
    R2["r2: replica"]
    R3["r3: replica"]
    P -->|"ship by LSN, barrier"| R2
    P -->|"ship by LSN, barrier"| R3
  end
  subgraph NODE["app node: CSI node DaemonSet"]
    CN["kubelet, blockcsi node"] --> INI["iscsiadm + dm-multipath, or nvme connect"]
  end
  PVC --> CC
  CC -->|"gRPC: LifecycleService, EvidenceService"| BM
  CC -->|"create SwBlockVolume"| CRD
  OPS -->|"gRPC: ClusterEvidenceService"| BM
  OPS -->|"status, Events, finalizer"| CRD
  BM -->|"apply Deployments, stream AssignmentFact"| VOL
  VOL -->|"gRPC: ReportHeartbeat"| BM
  CN -->|"gRPC: EvidenceService, current target"| BM
  INI -->|"iSCSI or NVMe/TCP: active path"| P
  INI -.->|"standby path, multipath opt-in"| R2
```

| Component | What it is | Code |
|---|---|---|
| blockmaster | one Deployment (`replicas: 1`, host network). The only component that mints epochs; it records volume intent, places replicas, publishes assignments, collects heartbeats and serves evidence. All its gRPC services share one listener (Helm port 9333). | `cmd/blockmaster`; `core/host/master/host.go`; services in `core/rpc/proto/control.proto` |
| blockvolume | one Deployment per volume replica, created by blockmaster's launcher, pinned to a node by `kubernetes.io/hostname`. Not a chart workload. | `core/launcher/k8s_renderer.go` `RenderBlockVolumeDeployments`; `k8s_reconciler.go` `ReconcileBlockVolumeDeployments` |
| CSI controller | Deployment: `blockcsi` with csi-provisioner and csi-attacher | `cmd/blockcsi/main.go` `run`; `core/csi/controller.go` |
| CSI node | privileged DaemonSet with node-driver-registrar; loads `iscsi_tcp`, `nvme_tcp`, `dm_multipath`, `scsi_dh_alua` | `core/csi/node.go` |
| Custom resources | group `block.seaweedfs.com`, version `v1alpha1`: `SwBlockCluster`, `SwBlockVolume`, `SwBlockReplicaEligibility`, `SwBlockReplicaRebuild`, `SwBlockReplicaFailback`, `SwBlockFrontendPublication` | `charts/seaweed-block` |
| Operator controllers | opt-in Deployments running `sw-block ops <name>` (§3) | `cmd/sw-block/main.go`; `core/ops` |

Wire protocols: blockvolume heartbeats are unary `ObservationService.ReportHeartbeat` calls; assignments arrive on the server stream `AssignmentService.SubscribeAssignments` as `AssignmentFact` (volume, replica, epoch, endpoint version, data and control addresses, peers). Primary to replica traffic is the replication protocol of `core/transport/protocol.go`. Node initiators reach blockvolume over iSCSI (Helm base port 3260) or NVMe/TCP (base port 4420). Every gRPC client dials with insecure credentials (§12).

## 2. CSI driver lifecycle

Driver `block.csi.seaweedfs.com`. Identity advertises `CONTROLLER_SERVICE` only (`core/csi/identity.go`). With `--master`, `blockcsi` builds three blockmaster clients: `ControlLifecycleProvisioner` (`LifecycleService`), `ControlStatusLookup` (`EvidenceService`) and `ControlEventReporter` (`ObservationService`) (`core/csi/master_backend.go`).

```mermaid
sequenceDiagram
  autonumber
  participant K as kubelet / CSI sidecars
  participant C as blockcsi controller
  participant N as blockcsi node
  participant M as blockmaster
  participant V as blockvolume (primary)
  K->>C: CreateVolume (StorageClass parameters)
  C->>M: LifecycleService.CreateVolume (desired intent only)
  C->>C: optional: create or patch the SwBlockVolume object
  M->>V: launcher applies Deployments, assignment at epoch 1
  K->>C: ControllerPublishVolume
  C->>M: EvidenceService.QueryVolumeStatus
  M-->>C: current target: iSCSI portals and IQN, or NVMe addresses and NQN
  C->>M: LifecycleService.AttachVolume (this node has the volume)
  K->>N: NodeStageVolume (publish context)
  N->>M: refresh the target before trusting the context
  N->>V: iSCSI login on every portal, or nvme connect per address
  N->>N: format if needed, mount, write .transport .volume .target
  K->>N: NodePublishVolume (bind mount into the pod)
```

- **CreateVolume** (`ControllerServer.CreateVolume`): needs a name and a capacity; accepts the Mount access type with `SINGLE_NODE_WRITER` only. StorageClass parameters: `replicationFactor` (default 1), `sw-block.seaweedfs.com/protocol` (`iscsi` by default, or `nvme`; also accepted as `protocol` or `frontendProtocol`, and conflicting values are refused), `sw-block.seaweedfs.com/nvme-transport` (with nvme only, default `tcp`), `sw-block.seaweedfs.com/mkfs-options` (goes to the node in the volume context, for the `mkfs` of a new volume), and `stage2_multipath`. blockmaster records desired intent only; it does not mint an assignment or epoch on this call. The CR is created through `InClusterSwBlockVolumeRegistrar.EnsureVolumeObject`, with a merge-patch on conflict.
- **DeleteVolume** calls `LifecycleService.DeleteVolume`.
- **ControllerPublishVolume** looks up the current target (`LookupPublishTarget`) and returns a publish context with `protocol`, `iscsiAddr(s)`, `iqn`, `nvmeAddr(s)`, `nqn`, `nvmeTransport`, `stage2_multipath` (`backend.go` `publishContext`). With multipath on, it waits up to 90 s for at least two paths. No target is `NotFound`; no frontend fact is `FailedPrecondition`. Last, it records the node in blockmaster (`LifecycleService.AttachVolume`, `core/host/master/node_attachment.go`): while another node has the volume, that is `FailedPrecondition`. If Kubernetes has no VolumeAttachment of the volume for another node (somebody removed it with its finalizer, or a driver of before these records ended it), nothing would ever detach that node, so the driver takes the record back and records the new node (`OtherAttachment`, `kubernetes_metadata.go`; outside a cluster, or when the API server does not answer, the refusal stays). A volume asked for with an access mode for several nodes (a static PV) is not recorded.
- **ControllerUnpublishVolume** takes the volume from the node (`LifecycleService.DetachVolume`). For a node that does not have it, it changes nothing and succeeds, so a late or repeated call never takes the volume from the next node. It fails while blockmaster is down, and Kubernetes calls again. A volume without a record (attached before blockmaster kept them) stays without one until the next publish.
- **NodeStageVolume** (`NodeServer.NodeStageVolume`): `refreshPublishContext` asks blockmaster for the current target first, so a re-stage after failover finds the new primary. iSCSI (`stageISCSI`): discovery, optional CHAP from the node-stage secret, login on every portal, with multipath the dm device by IQN (`linux_util.go` `GetMultipathDeviceByIQN`), then `FormatAndMount`: a device without a filesystem gets one (ext4 by default) with the StorageClass's mkfs options, but only when its first 2 KiB read as zeros, otherwise the stage fails; for a claim that asks for xfs, an XFS that an `mkfs.xfs` did not finish is made again, when its superblock is marked in progress and has the right checksum (so not with `-m crc=0`); the mount gets the claim's mount options. NVMe (`stageNVMe`): `nvme connect` per address with the node's own host identity (`nodeNVMeHostIdentity`), wait up to 60 s, mount; NVMe uses kernel native multipath, no dm layer. After a successful stage the node reports `csi_reattach_observed` (`reportCSIReattachObserved`).
- **NodeUnstageVolume** unmounts, then logs out or disconnects; after a plugin restart it uses the files written into the staging directory.
- **NodePublishVolume** bind-mounts the staged path.
- **NodeGetVolumeStats** answers with the bytes and inodes `statfs` reports of a published path; kubelet exports them as `kubelet_volume_stats_*`. Capabilities: `STAGE_UNSTAGE_VOLUME` and `GET_VOLUME_STATS`; `NodeGetInfo` reports topology key `topology.block.csi.seaweedfs.com/node` and 256 volumes per node.

**Idempotency.** A repeated create with the same spec is a no-op; a different size, RF, protocol or transport is a conflict (`lifecycle.FileStore.CreateVolume`, `ErrVolumeConflict`). Stage onto a mounted path succeeds only for the same volume identity (`validateMountedStagingVolume`); a logged-in session with no staged identity fails closed; a failed mount or device lookup rolls back the login or connect; unstage with nothing mounted still succeeds.

## 3. Helm chart and operator controllers

The chart is `charts/seaweed-block`. It deploys blockmaster (with `--launcher-kubernetes-apply`), the CSI controller and node, the `CSIDriver` (`attachRequired: true`), the CRDs, RBAC, a StorageClass (default name `sw-block-dynamic`, `allowVolumeExpansion: false`), and the operator controllers below. `sw-block ops generate-helm-values` writes a values file for a cluster.

Key values: `blockNodes[]`; `ports.iscsiBase`, `ports.nvmeBase`, `ports.statusBase`; `network.externalISCSI` (requires `chap.enabled`), `network.externalNVMe`; `tls.masterSecret`, `tls.roleSecret`, `tls.clientSecret`, `tls.nodeSecretPrefix` (blockmaster runs with mutual TLS; `network.externalStatus` is refused); `stage2Multipath.enabled` (false); `restartPersistence.mode` (ephemeral by default) and `blockmaster.stateHostPath`; `replication.expectedSlotsPerVolume`, `replication.ackProfile`, `compat.launcherReplicationAckFlag` (false); `blockmaster.launcherStatus`.

**Operator controllers.** Each is a Deployment running `sw-block ops <name>`; every one is off by default (`create: false`), and the executors also default to dry run.

| Controller | Reconciler | Writes |
|---|---|---|
| operator-status | `OperatorStatusReconciler` | `SwBlockCluster` and `SwBlockVolume` status and Events, from blockmaster `ClusterEvidenceService`. Read, status and events RBAC only. |
| lifecycle-owner | `LifecycleOwnerReconciler` | the protection finalizer on `SwBlockVolume` (§8), boxed in by a ValidatingAdmissionPolicy |
| authority-executor | `AuthorityExecutorReconciler` | eligibility and rebuild status; mutation classes `ack_eligibility` and `rebuild_traffic` |
| rebuild, failback and frontend-publication target owners | (one per kind) | create their own CR kind |
| failback-executor | `FailbackExecutorReconciler` | calls `FailbackService.ExecuteFailback` (gRPC or HTTP) |
| frontend-publication-executor | (executor) | posts to blockmaster `/runtime/frontend-publication`, which checks the authority line and reports the result; it does not change a frontend |

## 4. Replication and failover

**Replication factor.** Per volume, from the StorageClass `replicationFactor` (default 1), passed to `LifecycleService.CreateVolume`. On the failover path one RF applies to the whole cluster: blockmaster `--expected-slots-per-volume` (default 3; Helm sets it from `replication.expectedSlotsPerVolume`, falling back to RF), and `core/authority/topology.go` `validateVolumeTopology` rejects a whole observation snapshot if any volume has a different slot count or two slots share a replica or server id (the anti-affinity rule).

**Durability mode.** Cluster-wide, not per StorageClass. `blockvolume --replication-ack best-effort|sync-quorum|sync-all` selects `replication.DurabilityBestEffort`, `DurabilitySyncQuorum` (a majority, the primary counts) or `DurabilitySyncAll` (`cmd/blockvolume/main.go` `parseReplicationAckProfile`; semantics in [core §1.6](block-design.md#16-replication-and-failover)). The launcher renders it from blockmaster `--launcher-replication-ack`, which the chart passes from `replication.ackProfile` only when `compat.launcherReplicationAckFlag: true`; without that flag it refuses to render any other profile than best-effort. A default install runs best-effort.

**Detection.**
- blockvolume heartbeats every 2 s (`--heartbeat-interval`; `core/host/volume/host.go` `buildReport`). Each slot carries reachable, `ready_for_primary`, eligible, withdrawn, incarnation, `unhealthy_reason` and its frontends. A connection to blockmaster that goes silent is given up about 5 s after the heartbeat that is not acknowledged and made again (`core/rpc/link/link.go` `MasterReconnect`), so a volume reports again seconds after the network is back.
- blockmaster expires an observation after `--freshness-window` (30 s). A primary that is not heard for that long is lost (`core/host/master/primary_loss.go`; time in which blockmaster was paused, or heard no server at all, does not count). The fencing round replaces it when enough other replicas are ready, but never on a `best_effort` volume; one that reports again before that stays the primary.
- The volume reports `recovery_stalled` after `--recover-timeout` (30 s) without completed recovery work and `wal_corrupt`, `io_error` or `role_admission_failed` at once (`core/host/volume/recovery_watchdog.go`; [core §1.7](block-design.md#17-recovery-and-typed-fail-closed-reasons)).
- A restarted primary keeps its authority for one boot-grace period per incarnation (and one more from the end of its volume's creation, if it does not report ready yet), but not after 3 restarts in 10 minutes or an explicit unhealthy report (`core/authority/primary_boot_grace.go`; `topology.go` `PrimaryBootFlapRestarts`, `PrimaryBootFlapWindow`). The promotion gate continues it at the next epoch, on its own answer: a power loss may have taken entries from its log that a replica still holds, and in the same epoch the new process would give their LSNs to other writes (`core/host/master/product_loop.go` `continueRestarted`).

**Who decides.** blockmaster's product loop (`core/host/master/product_loop.go` `RunLifecycleProductTick`) builds a snapshot and submits it to the topology controller.
- RF=2: `TopologyController.decideVolume` (`core/authority/controller.go`) keeps an acceptable primary; otherwise, unless boot grace holds, `chooseFailoverCandidate` picks a ready, eligible, reachable replica and asks for `IntentReassign`.
- RF=3: in addition, `applyPromotionEvidenceGate` probes `/status` and `/status/durable` on every replica (`core/host/master/promotion_probe.go`) and picks a ready candidate with the highest durable LSN, ties broken by the lowest replica id (§6). The probe needs the status endpoints rendered (`--launcher-status`, Helm `blockmaster.launcherStatus`); without it RF=3 promotion is blocked with `no_promotion_ready_candidate`.
- The volumes are decided in turn. One that still waits for an answer after 20 ms lets the next one start (`decideEach`), so a lost server costs a tick the 2 s wait of one volume, not of each volume that has a replica there. A tick longer than the freshness window would read as blockmaster's own pause, and no loss would be recorded.
- A replica that was just made the primary reads not ready until its line has reached it and it has asked its peers. Both paths keep it for one boot-grace period from the publication of the line, unless it reports a fault (`takingOver`).

**Epoch and delivery.** `Publisher.applyWithWorkspaceMove` (`core/authority/authority.go`) mints the per-volume maximum epoch plus one for a reassignment, persists it (`AuthorityStore.Put` writes before the in-memory change), then pushes a new `AssignmentFact` to subscribers. The new primary fences its own listener and persists its epoch floor before it serves; replicas raise their floor, so frames from the old primary are refused (`fenceSelfWithPeers`, `ReplicaListener.FenceAsPrimary`, `raiseFloor`; [core §1.6](block-design.md#16-replication-and-failover)).

```mermaid
sequenceDiagram
  autonumber
  participant P1 as blockvolume r1 (primary, epoch N)
  participant M as blockmaster
  participant R2 as blockvolume r2
  participant R3 as blockvolume r3
  participant H as node initiator (multipath)
  P1--xM: heartbeats stop, or report unhealthy_reason
  Note over M: no report for the freshness window: the primary is lost, until it reports again
  M->>R2: probe /status and /status/durable (RF=3 gate)
  M->>R3: probe /status and /status/durable
  M->>R2: fencing round at N+1: fence, answer (last data epoch, durable LSN)
  M->>R3: fencing round at N+1: fence, answer (last data epoch, durable LSN)
  M->>M: pick from the fenced answers the best (last data epoch, durable LSN)
  M->>M: Publisher mints epoch N+1 and persists it
  M->>R2: AssignmentFact: primary at epoch N+1, peers, master's ack profile
  R2->>R2: own --replication-ack is the fact's profile? else not Healthy, status names both
  R2->>R2: fence own listener, persist epoch floor
  R2->>R2: append the epoch-start entry (LBA 0 as an entry of N+1#59; none on a store with no entry)#59; no Sync acknowledged until it is on K replicas
  R2->>R2: open frontend
  M->>R3: AssignmentFact: replica at epoch N+1
  R3->>R3: raise epoch floor to N+1
  opt old primary still running
    P1->>R3: ship frame at epoch N
    R3-->>P1: refused: below the floor
  end
  H->>R2: path state query: ALUA Active/Optimized or ANA Optimized
  H->>R2: I/O moves to the new active path
```

**Returned replica.** When an old primary sees a fact that names another primary, it re-admits itself as a supporting replica if it is listed in the peers, with its frontend gated; otherwise it closes ingress (`core/host/volume/subscribe.go` `decodeSelfPeerAssignment`; `fenceSelfWithPeers`). Moving the primary back (failback) and rebuilding a returned replica are explicit, opt-in operator paths:
- **Failback:** a `SwBlockReplicaFailback` CR → `FailbackExecutorReconciler` → `FailbackService.ExecuteFailback` → `core/authority/failback_runtime.go` `FailbackAuthorityRuntime.ExecuteFailback`, which checks the expected current replica and epoch, then reassigns through the publisher. blockmaster serves it only with `--failback-runtime-rpc`.
- **Rebuild:** a `SwBlockReplicaRebuild` CR → `AuthorityExecutorReconciler` → `POST /runtime/rebuild` on the primary's status server (`core/host/volume/status_server.go` `handleRuntimeRebuild`) → a dual-lane rebuild ([core §1.6](block-design.md#16-replication-and-failover)) → eligibility after the rebuild is caught up. The blockvolume flag `--runtime-rebuild-endpoint` is not rendered by the launcher or the chart.

## 5. iSCSI ALUA, multipath and NVMe/TCP ANA

The frontends only report path state; they never decide it. The state is a projection of the volume's local view of its assignment (`volume.AdapterProjectionView`).

| Local view | iSCSI ALUA (`cmd/blockvolume/iscsi_alua_provider.go`) | NVMe ANA (`cmd/blockvolume/nvme_ana_provider.go`) | Data commands |
|---|---|---|---|
| frontend healthy (serving primary) | Active/Optimized | Optimized | served |
| engine recovering | Transitioning | Change | rejected |
| engine healthy or idle, frontend not primary | Standby | Non-optimized | rejected |
| engine degraded | Unavailable | Inaccessible | rejected |
| no view, or volume or replica mismatch | Unavailable | Inaccessible | rejected |

- **iSCSI** (`core/frontend/iscsi/alua.go`, `scsi.go`): with a provider, standard INQUIRY advertises implicit ALUA (TPGS = 01b); VPD page 0x83 adds target-port-group and relative-port designators; REPORT TARGET PORT GROUPS returns one descriptor. Every path shows the same device identifier (hashed from IQN and volume), and each replica has its own target port group. On a non-active path, READ, WRITE and SYNCHRONIZE CACHE return NOT READY with ASCQ 0x0B, target port in standby (`aluaDataReject`). A login has its last answer once the volume is open (`Session.openBackendForNormalSession`); a volume that does not open within 5 s ends the connection without it. Active/Non-optimized is never reported, and explicit ALUA (SET TARGET PORT GROUPS) is not implemented.
- **NVMe/TCP** (`core/frontend/nvme/ana.go`, `admin_log.go` `handleANALogPage`, `admin_features.go` `watchANAChangeNotice`): the ANA log page 0x0c, one ANA group, and an asynchronous event when the state changes (the change count follows epoch and endpoint version). A path that is not Optimized rejects data commands with a path-related status (`io.go` `metadataOnlyReject`).
- **Sessions without data:** a host can still connect to a replica that is not the primary, for the metadata of that path (`cmd/blockvolume/iscsi_probe_provider.go`). It can while the newest line that the master gave this process names another primary (`Host.AnotherIsPrimary`). A primary that has restarted is idle too, until the master assigns it again, but it ends the connection: its host keeps its commands and connects again, where a rejected command would be an I/O error of the mounted filesystem.
- **Node multipath:** opt-in with `stage2Multipath.enabled` (`blockcsi --stage2-multipath`). The controller then groups the frontends of all replicas by IQN into one multi-path publish context (`ControlStatusLookup`, `WithMultipathPublishTargets`), and `stageISCSI` logs into every portal and mounts the dm-multipath device. The chart does not ship a `multipath.conf`; the node's multipath configuration is the operator's.

## 6. Authority promotion

The volume computes whether it may become primary; blockmaster decides; only the publisher mints the epoch.

**Promotion-ready fact** (`core/engine/promotion_ready.go` `BuildPromotionReadyFact`), reported in heartbeats as `ready_for_primary`. The first failing check wins:

| Order | Reason | Condition |
|---|---|---|
| 1 | `not_member` | the replica is not a member of the current assignment |
| 2 | `not_reachable` | the reachability probe has not succeeded |
| 3 | `not_caught_up` | the recovery decision is not "none" (catch-up or rebuild pending) |
| 4 | `fence_pending` | its fence has not completed at the current epoch |
| 5 | `post_close_durable_ack_needed` | a recovered replica has not delivered its post-rebuild durable acknowledgement |
| 6 | `promotion_ready` | all checks pass |

**RF=3 gate** (`core/host/master/promotion_probe.go`, `promotionAllowedReplicas`, `chooseAllowedPromotionTarget`): no promotion when the probe failed or is not installed, or the ack profile is unknown; a candidate is skipped when it is not `replica_ready` with a known frontier, or its durable LSN is below the required frontier. The decision is recorded as an ops event (`candidate_covers_required_frontier`, `candidate_frontier_behind`, `no_promotion_ready_candidate`). The required frontier per volume (`RequiredLSNByVolume`) is not set by `cmd/blockmaster` today, so the frontier is unknown and coverage is proven from the survivors instead: with `sync_quorum` or `sync_all`, the ready candidate with the highest durable LSN is promoted only when at least P-K+1 of the P peers are probed ready (known durable LSN) and have a fresh heartbeat, where K is the number of peer acks a write needs (`waitForSyncAcks`: P for `sync_all`, (P+1)/2 for `sync_quorum`). Any P-K+1 peers include one that holds every acknowledged write that their sampled frontiers represent. The probes of one tick are snapshots, not a fence: a primary that is still running can acknowledge after a sample was taken (for example, r3 reports 70 in a held probe response, the old primary then acknowledges 71, and r2 at 70 is still selected). That is the missing primary lease below (§12, #195). For RF=3 that is both peers under `sync_quorum` and one under `sync_all`; with fewer, nothing is promoted. An unknown frontier is never read as zero. The automatic path never fails over a `best_effort` volume (a write may be on the primary alone; the volume shows `best_effort_no_automatic_failover`), and it holds a volume, showing `ack_profile_mismatch`, when any answer of the plain or the fencing round states no ack profile or another than blockmaster's. Every assignment names blockmaster's profile, and a primary of a replicated line in another profile does not serve, so a lost primary that cannot answer acknowledged under the master's profile.

**A current primary that does not answer is unknown, not failed.** When its status cannot be read while its heartbeats arrive and it is acceptable (its slot is ready, eligible and not withdrawn; its server is reachable, eligible and not below the cluster's format level), blockmaster does not reassign on either path, however ready the survivors: the primary may still be serving. Two things move the line automatically, and the fencing round decides on both: a primary that answers not ready, or is not acceptable, once its boot grace is over, and a primary that is lost (see Detection). Otherwise, as when a round cannot decide, failover is a manual admin action in this release; a `best_effort` volume is refused there too and waits for its primary. The admin's failover of an unreachable primary (no fresh, reachable heartbeat) is decided on the fencing round, at any replica count: every other replica is fenced at N+1, the target must hold the highest fenced end and be ready, and the line carries basis Fenced; a round that publishes nothing leaves the fence pending, and the line's own primary is continued at N+1 when it answers ready again. The round stops the old primary's writes, not its reads: confirm the old node is off or cut from its clients first.

**What blocks a promotion:** any engine reason above; a current primary whose status cannot be read while its heartbeats arrive and it is acceptable; `unhealthy_reason` set or withdrawn; an unreachable or ineligible server; boot grace still holding; a current primary that blockmaster has not heard since it started or resumed, until the freshness window is over; a current primary whose probe is ready; a snapshot rejected for slot count; slots that changed while the probe ran.

```mermaid
stateDiagram-v2
  [*] --> Serving: assignment at epoch N
  Serving --> Suspect: heartbeat expired or unhealthy_reason
  Suspect --> Serving: boot grace holds, current primary probes ready, or no report of it yet since blockmaster started or resumed (inside the window)
  Suspect --> Blocked: no promotion-ready candidate
  Blocked --> Suspect: next product tick
  Suspect --> Reassigned: candidate chosen, IntentReassign
  Suspect --> Reassigned: admin failover of an unreachable primary, fencing round allows the target (basis Fenced)
  Suspect --> Serving: fencing round refused or unpublished, own primary answers ready (heal at N+1)
  Serving --> Serving: the primary's process restarted and nothing replaces it (continued at N+1)
  Reassigned --> Serving: publisher persists epoch N+1, new primary fences and serves
```

(The states in this diagram are descriptive names for the decision in `RunLifecycleProductTick` and `decideVolume`; they are not code types.)

## 7. Readiness

**blockvolume process readiness.** At start, blockvolume blocks local readiness ("awaiting durable recovery") and opens and recovers its store (`cmd/blockvolume/durable_startup.go` `openAndRecoverDurable`). Three outcomes: ready (the block clears), faulted (the process stays up and reports a typed reason: `wal_corrupt`, `io_error`, or `recovery_stalled` from the watchdog) or fatal (the process exits). While blocked, `applyFact` admits nothing, primary or supporting, and stores the assignment to replay once readiness clears. The status server (`core/host/volume/status_server.go`) exposes `/status`, `/status/peers`, `/status/durable`, `/status/nvme`, `/status/frontend-capabilities`; its projection carries `Healthy`, `FrontendPrimaryReady`, `AuthorityRole` (primary, superseded, unknown), `ReplicationRole` (none, recovering, not_ready, replica_ready, unknown), `UnhealthyReason` and catch-up lag.

**Managed volume readiness** (`core/ops/managed_volume_model.go` `classifyManagedVolume`): one status per volume (invalid, unsafe, blocked, recovering, recovered, degraded, ready, unknown) over sub-states for Kubernetes, authority, CSI, host path, recovery and workload. Known blockers win before staleness, and stale evidence is never ready:

```mermaid
flowchart TD
  A["evidence for one volume"] --> B{"multiple primaries observed?"}
  B -->|yes| INV["invalid"]
  B -->|no| C{"known blocker?"}
  C -->|yes| BLK["unsafe or blocked"]
  C -->|no| D{"evidence stale or status unreachable?"}
  D -->|yes| UNK["unknown (Ready=Unknown)"]
  D -->|no| E{"recovered transparently or by reattach?"}
  E -->|yes| REC["recovered"]
  E -->|no| F{"primary available?"}
  F -->|no| BLK2["blocked"]
  F -->|yes| G{"first volume verified?"}
  G -->|yes| RDY["ready"]
  G -->|no| RCV["recovering or unknown"]
```

Known blockers, in priority order: a returned replica serving its frontend (unsafe), a publish target on loopback across nodes, a CSI image pull failure, a WAL integrity fault, an NVMe or multipath identity problem, a blocked CSI node, a failed writer mount, a host path not multipathed after failover, an unbound PVC.

Conditions (`Ready`, `Blocked`, `Recovered`, `Invalid`, `Recovering`, evidence stale) are written to the CR status by operator-status (`managedVolumeConditionsForProjection`).

## 8. Operation layer

The operation layer is read-only except for one mutation: the finalizer `block.seaweedfs.com/swblockvolume-protection` on `SwBlockVolume` (`core/ops/delete_safety_contract.go`).

- **Decision:** `EvaluateSwBlockVolumeDeleteSafety` returns not requested; requested with unknown safety (cleanup evidence missing or stale); blocked (residue left); or releasable, which allows the finalizer release. Evidence older than 15 minutes is stale (`MaxEvidenceAge`).
- **Flow:** operator-status writes `status.deleteSafety`; `LifecycleOwnerReconciler.Reconcile` adds the finalizer, and releases it only when the release is allowed (`PatchSwBlockVolumeFinalizers`); otherwise it holds and emits a Warning Event.
- **Idempotency:** reconciliation is level-based (it re-reads every pass and skips objects that already carry the finalizer); there is no operation journal. Dry run is the default.
- **Admission:** a ValidatingAdmissionPolicy (fail closed) lets the lifecycle-owner service account change nothing on a `SwBlockVolume` except adding or removing its own finalizer.
- **Action vocabulary** (`managed_volume_model.go`, evaluated by `managed_volume_action_evaluator.go` `EvaluateManagedVolumeAction`): `observe.*`, `safe_k8s.*`, and `authority.*` actions (request promotion, reintegrate, rebuild or fail back a returned replica), in read-only, dry-run or scripted mode; unknown, disabled or under-specified actions fail closed. The executors added later (§3) are off by default and guard their CRs with the expected current replica and epoch.

## 9. Alpha scope and what is not supported

Status per feature is in [Kubernetes status](../kubernetes-status.md) and [what you should not expect yet](../kubernetes-status.md#what-you-should-not-expect-yet). Confirmed in the code at this revision:

- **Not implemented:** snapshots, clones and restore (`VolumeContentSource` is not read), expansion (no `EXPAND_VOLUME`; the StorageClass sets `allowVolumeExpansion: false`), `ListVolumes`, `GetCapacity`. They fall through to the CSI "unimplemented" stubs.
- **Access modes:** `ReadWriteOnce` only (`SINGLE_NODE_WRITER`); RWX and ROX are refused.
- **Raw block volumes** are refused: create and stage answer InvalidArgument before anything is provisioned or attached.
- **No topology-aware provisioning**, one RF per cluster on the failover path, and a single blockmaster (no master high availability).
- **Security:** the chart's clients that call blockmaster (the CSI controller and node plugin, the status operator, the failback executor and the volume hosts) use mutual TLS, using client certificates mapped to roles; volume hosts have one certificate per host, not per volume. The chart runs blockmaster on the pod network only with mutual TLS. On the data path, iSCSI can use CHAP (off by default); NVMe/TCP has no authentication. Neither is encrypted.

## 10. Invariants and tests

| Invariant | Enforced in | Test |
|---|---|---|
| Only the publisher mints epochs; a reassignment is the per-volume maximum plus one | `core/authority/authority.go` `Publisher.applyWithWorkspaceMove` | `TestG8_0_Publisher_ReassignAdvancesPerVolumeEpochAcrossReplicaSlots` (`core/authority/g8_0_authority_failover_test.go`); `TestG9F2_AssignmentRequestShapeHasNoEpochOrEndpointVersion` (`core/host/master/authority_request_bridge_test.go`) |
| CSI never constructs authority facts; create records intent only | import boundary; `ControlLifecycleProvisioner` | `TestG15a_CSI_DoesNotImportAuthorityOrConstructAssignmentFacts` (`core/csi/boundary_guard_test.go`); `TestG15c_ControllerCreateVolume_RecordsDesiredIntentOnly` (`core/csi/controller_test.go`) |
| An epoch is persisted before it is published | `AuthorityStore.Put` | `TestDurableAuthority_PutFailureRollsBackInMemoryState` (`core/authority/authority_restart_test.go`) |
| Failover only to a ready, eligible, reachable candidate; no candidate mints nothing | `candidateAcceptable`, `chooseFailoverCandidate` | `TestG8_0_TopologyController_FailoverRequiresReadyEligibleReachableCandidate` (`core/authority/g8_0_authority_failover_test.go`) |
| RF=3 promotes only with a fresh probe, to a candidate covering the frontier | `applyPromotionEvidenceGate` | `TestMountedFailover_ProductLoopRF3PromotesCandidateCoveringSyncAckProbe`, `TestMountedFailover_ProductLoopRF3BlocksFailoverWithoutFreshPromotionProbe` (`core/host/master/product_loop_test.go`) |
| A superseded replica never feeds the adapter and reports not ready | `applyFact` | `TestHost_ApplyFact_Supersede_NeverCallsAdapterOrReplication` (`core/host/volume/apply_fact_test.go`); `TestHost_BuildReport_SupersededReplicaNotReadyForPrimary` (`core/host/volume/frontend_targets_test.go`) |
| A new primary fences its listener before it serves; replicas refuse frames below their floor | `ReplicaListener.FenceAsPrimary`; `raiseFloor` | `TestG2_PromotedHostRefusesShipFromDeposedPrimary` (`core/host/volume/g2_self_fence_test.go`); `TestG1_RestartedReplicaRefusesShipBelowItsAcknowledgedEpoch` (`core/transport/g1_durable_floor_test.go`) |
| A replaced primary takes no LSN of the new one: its store numbers no entry before its listener takes the new primary's | `FenceLocalWrites`; `applyFact` | `TestAWriteInFlightAtADemotionTakesNoLSNOfTheNextPrimary` (`core/host/volume/demotion_write_test.go`) |
| A killed primary's acknowledged write is readable from the new primary | failover path end to end | `TestG8B_L2PrimaryKill_ReassignsAuthorityToReplica`, `TestG8B_L2PrimaryKill_NewPrimaryReadsAcknowledgedISCSIWrite` (`cmd/blockvolume/g8_l2_failover_test.go`) |
| Path state only reports; a mismatch fails closed; a non-active path never completes data I/O | ALUA and ANA providers; `aluaDataReject`; `metadataOnlyReject` | `TestP6ALUA_NonActiveStatesRejectDataPath` (`core/frontend/iscsi/p6_alua_test.go`); `TestProjectionALUAProvider_FailsClosedOnIdentityMismatch` (`cmd/blockvolume/iscsi_alua_provider_test.go`); `TestP4NVMe_StandbyProbePathRejectsDataCommands` (`core/frontend/nvme/p4_probe_backend_test.go`) |
| A re-stage after failover uses the fresh target, not the stale context | `refreshPublishContext` | `TestG15e_CSIReattachUsesFreshPublishTargetAfterUnstage`, `TestNodeStage_UsesPortalSpecificISCSISessionAfterFailover` (`core/csi/node_test.go`) |
| Stale evidence is never ready; dual primaries are invalid | `classifyManagedVolume` | `TestManagedVolumeProjection_InvalidDualPrimaryBeatsReady` (`core/ops/managed_volume_model_test.go`); `TestManagedVolumeProjection_EvidenceStaleIsNotReady` (`core/ops/managed_volume_conditions_test.go`) |
| The lifecycle owner touches only its finalizer, and releases it only when allowed | reconciler; admission policy | `TestLifecycleOwnerReconcilerReleasesOnlyProtectionFinalizerWhenAllowed` (`core/ops/lifecycle_owner_controller_test.go`); the admission policy is covered by TestOps scenarios only |

**Test methods.** Unit and component tests per package; binary tests with real `blockvolume` and `blockmaster` (`cmd/blockvolume`); manifest tests that render the chart's templates and check RBAC and packaging (`core/ops/kubernetes_crd_manifests_test.go`, `cmd/blockcsi/g15d_manifest_test.go`); and scenario runs in supported lab clusters, whose intent lives in `testops/` and whose results are in the [release notes](../releases/README.md). Mounted failover, multipath and restart persistence are lab-gated, not CI.

## 11. Review directions

- Nothing outside the publisher may construct an epoch or an assignment; CSI and the operator controllers only record intent or read evidence.
- A new path-state or readiness source must fail closed on an identity mismatch and on stale evidence.
- Any new data command on a frontend must pass the same path-state gate.
- An opt-in executor must check the expected current replica and epoch, and must stay off by default.
- A chart change that affects durability or promotion must say which flags reach blockvolume and blockmaster.

## 12. Known gaps

These are found by reading the code at this revision; most are tracked for fixes. Gaps that apply to the whole codebase are in the [core known issues](block-design.md#24-known-issues-and-work-in-progress).

- **No primary lease on the Kubernetes path.** A primary cut off from blockmaster keeps admitting I/O under its last assignment until it observes a newer one. The replicas' epoch floors refuse its shipped frames, which fails its `Sync` under `sync_quorum` or `sync_all`; under best-effort, the chart default, its local `fsync` still acknowledges. Its frontend also keeps reporting Active/Optimized, so a node that still reaches it may keep using that path. The workspace lease (`--workspace-lease`) requires `walstore-chunk` and is not rendered for Kubernetes volumes. It also bounds the RF=3 survivor rule (§6): that rule covers only the acknowledgements represented by the frontiers sampled in one tick, so an acknowledgement the old primary gives after the sample (for example, 71 after a held r3=70 response, with r2=70 selected) is not covered. Tracked in #195.
- **The RF=3 required frontier is not wired.** `RequiredLSNByVolume` is never set by `cmd/blockmaster`, and the master has no source for it: heartbeats carry no LSN and the master stores no acknowledged LSN. Promotion therefore relies on the survivor rule in §6 (all peers seen under `sync_quorum`), so an RF=3 `sync_quorum` volume with one peer down and its primary lost is not promoted automatically. A real acknowledged-frontier source remains a gap (#192).
- **Returned-replica rebuild is not deployable through Helm.** The executor exists, but `--runtime-rebuild-endpoint` is not rendered.
- **CSI publish is not fenced per node.** `ControlStatusLookup` ignores the node id.
- **The CSI node uses the controller's service account**, with write access to PVs, PVCs and `SwBlockVolume` objects.
- **A create conflict surfaces as `Internal`.** blockmaster returns gRPC `AlreadyExists`, which `ControllerServer.CreateVolume` does not map to its conflict error.
- **Nothing in Go code deletes the `SwBlockVolume` CR**; the gate scripts do.
- **No encryption on the data path**, and no authentication beyond optional iSCSI CHAP; the chart's blockmaster clients use mutual TLS (see §9).
- **Single blockmaster.** Volumes cannot fail over while it is down.
