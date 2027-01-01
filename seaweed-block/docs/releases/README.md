# Seaweed Block Release Notes

Seaweed Block release notes use narrow product claims. Each alpha version names
what a user or reviewer can actually run, what QA evidence backs it, and what
is still outside the supported boundary.

What each release line supports, in one table: [Capabilities by release](capabilities.md).

- [v1.3.3](v1.3.3.md) (repair: over iSCSI an old write no longer replaces a newer one after a lost connection)
- [v1.3.2](v1.3.2.md) (repairs: with another kubelet directory a pod writes to its volume again, and four more)
- [v1.3.1](v1.3.1.md) (repairs for v1.3.0 on Kubernetes)
- [v1.3.0](v1.3.0.md) (the first version of the 1.3 line; the upgrade is one way, and from v1.2.2 only)
- [v1.2.2](v1.2.2.md) (a checkpoint no longer misses a write)
- [v1.2.1](v1.2.1.md) (repairs for v1.2.0)
- [v1.2.0](v1.2.0.md) (the first version of the 1.2 line)
- [v1.1.4](v1.1.4.md) (released 2026-12-16)
- [v1.1.3](v1.1.3.md) (released 2026-12-13)
- [v1.1.2](v1.1.2.md) (released 2026-12-07)
- [v1.1.1](v1.1.1.md) (released 2026-12-04)
- [v1.1](v1.1.md) (v1.1.0 released 2026-12-03)
- [v1.0.1](v1.0.1.md)
- [v1.0.0](v1.0.0.md)
- [Cleaning changes in v1.0.1](cleaning-convergence.md)
- [Diagnostic log format](log-format.md)
- [Typed refusal codes of the chunk CLI](cli-refusal-codes.md)
- [Holder identity and pre-release upgrades](holder-identity.md)
- [One live process per volume per host](one-process-per-volume.md)
- [Local disk headroom at volume create](local-disk-headroom.md)
- [Volume backup and restore (v1.0.1)](volume-backup-restore.md)
- [Replicated volumes in v1.x: a preview](replicated-volumes-preview.md)
- [v0.1 Alpha — Kubernetes Block Foundation](v0.1-alpha.md)
- [v0.2 Alpha — Day-1 Activation And First Volume](v0.2-alpha.md)
- [v0.3 Alpha — Helm Install And Observable First Volume](v0.3-alpha.md)
- [v0.3.1 Alpha — Helm Lifecycle Hardening](v0.3.1-alpha.md)
- [v0.3.2 Alpha — Multi-Volume HA Independence](v0.3.2-alpha.md)
- [v0.3.3 Alpha — Productized Operations And Read-Only Operator Foundation](v0.3.3-alpha.md)
- [v0.3.4 Alpha — Status Surface Hardening And Strict New-User Path](v0.3.4-alpha.md)
- [v0.3.5 Alpha — Failure-Path Evidence And Cleanup Hardening](v0.3.5-alpha.md)
- [v0.3.6 Alpha — Test Realism And Dirty-Failure Hardening](v0.3.6-alpha.md)
- [v0.4 Beta — Kubernetes-Native Read-Only Operator Foundation](v0.4-beta-candidate.md)
- [v0.5 Beta Candidate — Bounded SwBlockVolume Lifecycle Owner](v0.5-beta-candidate.md)
- [v0.6 Beta Candidate — Returned-Replica ACK Eligibility Executor](v0.6-beta-candidate.md)
- [NVMe/TCP Supported-Lab Claim](nvme-tcp-supported-lab.md)
- [NVMe/RDMA Capability Boundary](nvme-rdma-capability-boundary.md)
- [WAL Multi-Block Record Opt-In Boundary](wal-multiblock-opt-in.md)

Agent workspace disks (`walstore-chunk`, single replica) are supported from
v1.0.0 ([capabilities by release](capabilities.md)). Their measurements are in
[workspace measurements](../workspace-measurements.md) and their design in the
[agent workspace design](../design/agent-workspace-design.md).

## Version Boundary

- `v0.1-alpha` is the engineering alpha foundation: CSI/PVC plumbing,
  product-owned blockvolume lifecycle, inventory, recovery gates, iSCSI
  ALUA/dm-multipath proof, node-loss recovery, and read-only control-plane
  evidence.
- `v0.2-alpha` is the first user-facing activation loop: one documented
  Kubernetes path from install to first PVC, writer/reader verification, local
  status report, and cleanup.
- `v0.3-alpha` is the Helm-first alpha loop: generated chart values, Helm
  install, first PVC, writer/reader verification, local read-only
  report/dashboard, and cleanup verification.
- `v0.3.1-alpha` hardens the Helm alpha loop with chart hygiene, a narrow
  upgrade/rollback smoke, three-PVC Day-1 smoke, and cold support-bundle
  replay.
- `v0.3.2-alpha` adds scenario-gated RF=3 multi-volume HA independence:
  three PVC-backed volumes, per-volume CSI reattach recovery, mounted
  transparent failover, interleaved failover isolation, and cleanup hardening.
- `v0.3.3-alpha` is the Phase 28 packaging target for productized
  operations: stable ManagedVolume vocabulary, CRD/Condition/Event contract,
  read-only operator snapshot, report/dashboard alignment, and close-gate QA.
  D12 close passed on 2026-05-24; immutable GHCR image pins are recorded in
  the v0.3.3 release note.
- `v0.3.4-alpha` hardens the status surface and release walkthrough:
  happy/blocked/restart/multi-volume/stale-evidence surfaces agree, support
  bundle replay prefers the freshest evidence, and the documented cleanup path
  scrubs iSCSI node DB residue.
- `v0.3.5-alpha` hardens failure-path evidence and cleanup confidence:
  blocked CSI image-pull evidence, status endpoint unreachable replay, corrupt
  evidence replay, support-bundle/failure-snapshot diagnostics, and cleanup
  residue gates all follow the negative-first rule.
- `v0.3.6-alpha` hardens test realism and dirty-failure behavior:
  live status endpoint unreachable, restart convergence, and real V3 SmartWAL
  corruption gates prove no false `Ready=True` is projected from weak or dirty
  evidence.
- `v0.4-beta` adds a Kubernetes-native read-only status foundation and
  actionability layer: `SwBlockCluster` and `SwBlockVolume` CRDs, status-only
  reconciliation, Conditions, Events, node readiness, support evidence refs,
  cleanup/delete-safety visibility, install drift visibility, safe next-step
  hints, cross-surface agreement, CRD/RBAC conformance gates, and read-only RBAC
  proof. It is not a mutating operator lifecycle.
- `v0.5-beta-candidate` adds the first bounded mutating lifecycle-owner:
  CSI-created `SwBlockVolume` identity CRs, a Seaweed Block protection
  finalizer, admission-confined finalizer add/release, evidence-driven
  delete-safety hold/release, multi-volume isolation, and zero-residue close
  gates. It does not execute cleanup or own PVC/PV/workload deletion.
- `v0.6-beta-candidate` adds the first bounded returned-replica authority
  executor write: after live terminal evidence proves the returned replica is
  fenced, the current primary is unchanged, and the durable frontier is
  covered, the executor records ACK eligibility on
  `SwBlockReplicaEligibility.status`. It does not publish a frontend, execute
  rebuild/catch-up traffic, or perform failback.

v0.3 introduces Helm as the preferred Kubernetes alpha install path; the script
path remains available for development and fallback validation. v0.4 is the
read-only/status-first operator surface. v0.5 beta candidate adds only a bounded
`SwBlockVolume` protection-finalizer lifecycle, not broad operator automation.
v0.6 beta candidate adds only a bounded ACK eligibility executor target, not
returned-replica rebuild/failback execution. The NVMe/TCP supported-lab path is
documented separately because it is source-gated until matching
`seaweed-block` and `seaweed-block-csi` images pass a pinned-image release
smoke; it now includes source-gated multipath/reconnect correctness and durable
backend write-batching evidence, but still no RoCE/NVMe-RDMA or performance
SLO claim.
The WAL multi-block record opt-in is documented separately because it is a
backend/WAL-format optimization boundary, not a RoCE, NVMe/RDMA, or performance
claim. It remains default-off and source-gated; a future published-image smoke
is still required before any public release-image claim.

