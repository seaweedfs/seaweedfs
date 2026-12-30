# Capabilities by release

What each release line supports, and under which conditions. The release notes ([v1.1](v1.1.md),
[v1.0.0](v1.0.0.md), [index](README.md)) hold the details and the run evidence; the Kubernetes rows follow
[Kubernetes status](../kubernetes-status.md), which has the full table.

| Area | v1.0.x | v1.1.x |
|---|---|---|
| Agent workspace disks (`walstore-chunk`), single replica | Supported; new volumes up to 256 GiB; [known limits](v1.0.0.md#known-limits) | Supported; new volumes up to 1 TiB, above 256 GiB at format level 1 (new clusters start at it; upgraded clusters run `sw-block cluster finalize-format`), and not until every host runs v1.1 ([v1.1 notes](v1.1.md)); [known limitations](../operations-manual.md#12-known-limitations) |
| Replicated volumes (`replication_factor` above 1) | Preview ([replicated volumes preview](replicated-volumes-preview.md)) | Preview ([fixed time bounds kept in v1.1](v1.1.md#fixed-time-bounds-kept-in-v11)) |
| Kubernetes: Helm install, PVC provisioning, writer/reader check, read-only report and dashboard, CRD status and Events, support-bundle replay | Available (alpha) | Available (alpha); v1.1.0's generated blockvolume pod cannot start, so use the first v1.1.x release with the fix ([release images](../kubernetes-status.md#release-images)) |
| Kubernetes: RF=3 multi-volume, CSI reattach recovery, restart persistence with hostPath | Gated (supported lab) | Gated (supported lab); hostPath restart persistence becomes the chart default in [v1.1.1](v1.1.1.md) |
| Kubernetes: `SwBlockVolume` finalizer lifecycle owner, returned-replica ACK eligibility executor | Beta candidate | Beta candidate |
| Kubernetes: returned-replica failback runtime, WAL multi-block record opt-in | Source-gated | Source-gated |
| Kubernetes: Stage 2 iSCSI ALUA/dm-multipath mounted failover, NVMe/TCP CSI multipath, mounted NVMe reconnect, for replicated volumes | Gated (supported lab); unsafe for unplanned failover, see [known issue 7](replicated-volumes-preview.md) | Withdrawn in v1.1.4: refused for `replicationFactor` above 1, because an unplanned failover may lose completed unflushed writes silently; planned mounted moves return in v1.2 |
| Kubernetes: backup, snapshot and restore; returned-replica rebuild traffic | Planned | Planned |

Not claimed in any release: production readiness, SLOs, or a published performance, RTO or RPO claim; see
[what you should not expect yet](../kubernetes-status.md#what-you-should-not-expect-yet) for Kubernetes.

v1.2.x and v1.3.x have no column here. The rows above describe volumes started with a `blockmaster`.

Block 1.2 is not validated with volumes, records or stores created by a 1.1.x release and promises no upgrade path
from 1.1.x. Keep such volumes and their store on 1.1.x binaries; do not point 1.2 binaries at a 1.1.x store. If a
volume's record has the wrong format or lacks the creation details required for a named volume, starting that volume
by name fails with exit 78 (`named_open_refused`). The record stays unchanged and no volume data is created.

Volumes without a name start only with the `blockmaster`; a fresh attempt after a failed checkpoint can upload
everything again, for them too. What 1.2 supports,
named volumes on NVMe/TCP, and what you accept with it, are in the
[README](../../README.md#status) and in the [v1.2.0 notes](v1.2.0.md); what 1.3 adds is in the [v1.3.0 notes](v1.3.0.md). The Kubernetes and CSI path was not tested on
1.2: Kubernetes users stay on the v1.1 line (v1.1.4 today). The replicated preview was not validated on 1.2. Four of
its tests fail on 1.2's code, three of failover and one of a quorum write with a replica down, and the cause is not
known. Do not create volumes with a replication factor above 1 with 1.2 binaries. The replicated preview stays a
preview on the v1.1 line.
