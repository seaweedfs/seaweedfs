# Seaweed Block User Capabilities (Kubernetes)

**Use this when:** you operate the Kubernetes alpha and need to know what it
does today, which read-only operations commands exist, and what its status
vocabulary means.

This page covers Kubernetes block volumes. Agent workspace disks (chunk
snapshots, restores and host moves, in checkpointed mode) are described in the
[README](v1.1/README.md#checkpointed-mode) and the
[standalone deployment](standalone-deployment.md) guide. Feature status is in
[Kubernetes status](kubernetes-status.md); the exact release evidence is in
[`releases/README.md`](releases/README.md).

## Primary User Loop

The supported alpha loop is:

```text
Helm install
-> create a Kubernetes PVC
-> mount the PVC in a writer pod
-> verify the same data from a replacement reader pod
-> inspect status/report/dashboard/support evidence
-> uninstall and verify zero residue
```

The quickstart command path is in
[`quickstart-kubernetes.md`](quickstart-kubernetes.md).

## Core Capabilities

### Day-1 Helm Install And First PVC

Users can generate Helm values from the current Kubernetes cluster, install the
Seaweed Block alpha stack, create the first PVC, run a writer pod, run a
replacement reader pod, and verify persisted data.

Expected summary fields:

```text
first_volume_status=ok
writer_verified=true
reader_verified=true
inventory_status=ok
status_report=status/report/index.html
cleanup_status=ok
```

### Standard Kubernetes PVC Workflow

The normal volume creation path is Kubernetes PVC creation:

```text
kubectl apply -f pvc.yaml
-> CSI dynamic provisioning
-> iSCSI target
-> app pod mounts the PVC through persistentVolumeClaim
```

The file system is ext4 unless the StorageClass names another. The options of
`mountOptions` go to the mount; those of `sw-block.seaweedfs.com/mkfs-options`,
split at spaces, go to the `mkfs` that runs once, on a new volume. For XFS:

```yaml
parameters:
  csi.storage.k8s.io/fstype: xfs
  # only when a node's kernel is older than 5.10
  sw-block.seaweedfs.com/mkfs-options: "-m bigtime=0,inobtcount=0"
mountOptions: [noatime]
```

- A parameter that the CSI plugin does not know is refused, and the claim stays
  Pending with an event that names it. Earlier versions drop it without a word:
  `replicationfactor: "3"` gives a volume with one replica there.
- An XFS volume needs 300 MiB or more.
- The `mkfs.xfs` of the CSI image turns on two features that a kernel older than
  5.10 does not mount. A volume keeps the features it was made with, so leave
  them out if any node that can run the pod has such a kernel. A kernel older
  than 4.9 also needs `reflink=0` in the same list.
- Leave out `-f` as well. Without it `mkfs.xfs` refuses a disk that already holds
  a file system. The plugin adds it by itself in one case: the `mkfs.xfs` of the
  volume was cut off before its end, so no node has ever mounted it.
- Up to v1.2.2 the CSI plugin dropped `mountOptions` without a word. A
  PersistentVolume keeps the options its StorageClass had when it was made. They
  take effect at the first attach after the upgrade, and an option that the file
  system does not know fails that attach.

### Multi-Volume Lab Path

The gated lab path validates three RF=3 PVC-backed volumes at the same time:

- three PVCs bind and mount,
- each volume has its own primary and publish target,
- ManagedVolume reports each volume independently,
- cross-volume authority mixups are rejected by the gate.

This is a lab-gated capability, not a broad scale claim.

### NVMe/TCP Supported-Lab Path

The source-gated NVMe/TCP path now has Kubernetes CSI evidence for:

- protocol selection through generated Helm values;
- one PVC with multiple NVMe frontend paths for one NQN/NSID;
- multiple PVCs with distinct NVMe identities and no cross-volume mixup;
- lifecycle soak with repeated stage/unstage and zero NVMe residue;
- status surfaces that expose protocol, NQN, namespace ID, address, and path
  count;
- one observed path loss projected as
  `blocked/nvme_multipath_path_missing`, never false `Ready=True`;
- an already-mounted pod that keeps the same pod UID and writes/reads after one
  observed path is removed;
- restoration of the removed path, with the same mounted pod writing/reading
  again and status converging back to `Ready=True/first_volume_verified`;
- two mounted RF=2 PVCs staying isolated when one volume loses and restores a
  path;
- bounded path churn across two mounted RF=2 PVCs: three alternating
  loss/restore cycles preserve pod identity, write/read I/O, reason-code
  isolation, publish-target isolation, two-path restoration, and cleanup
  hygiene.

This is a supported-lab NVMe/TCP claim only. It is not a RoCE/NVMe-RDMA claim,
not a performance/SLO claim, and not a broad distro/kernel compatibility
matrix. Public image claims still require matching `seaweed-block` and
`seaweed-block-csi` images to pass the NVMe release smoke.

### Recovery And Failover Gates

The current alpha has gated recovery evidence for:

- CSI reattach recovery: primary blockvolume stops, authority promotes a
  surviving replica, a replacement workload pod reads the same PVC data.
- Mounted transparent failover on the proven Stage-2 path: the same mounted
  writer pod continues through iSCSI ALUA/dm-multipath when the primary path
  fails.
- Interleaved multi-volume failover: two volumes fail over independently while
  an untouched third volume remains stable.

The broad claim remains narrow: these are supported lab gates, not production
HA or broad RTO/SLO commitments.

### Returned-Replica ACK Eligibility Executor

The returned-replica path now has a beta-candidate executor gate for one narrow
authority fact:

```text
SwBlockReplicaEligibility.status.ackEligible=true
```

This gate runs only after live evidence shows:

- the old primary returned as a non-primary replica,
- the old primary remains frontend-fenced,
- the current primary remains unchanged,
- the returned replica covers the required durable frontier,
- the target identity matches exactly one volume/replica.

The executor writes the narrow `SwBlockReplicaEligibility.status` target. It
does not rewrite broad `SwBlockVolume.status`, publish a frontend, start
rebuild/catch-up traffic, change primary authority, or perform failback.

### Restart Persistence

With the hostPath-backed alpha persistence path, QA gates verify:

- data written before restart remains readable after k3s/product restart,
- a promoted RF=3 primary does not roll back to an old primary after restart,
- epoch and publish target do not regress,
- multiple volumes remain distinct after restart.

## Read-Only Operations

Port-forward blockmaster when reading live state.
`kube-system` is the namespace of the stack; put yours there if it is another.
`29333` is any free port of this machine, and the commands below use it.

On the node where blockmaster runs you need no port-forward: blockmaster listens
at `127.0.0.1:9333` there. This shows the running blockmaster and its node:

```bash
kubectl -n kube-system get pods -l app=sw-blockmaster -o wide
```

If that is this machine, skip the next command and use port 9333 in place of
29333, with the same TLS arguments. Else:

```bash
kubectl -n kube-system port-forward --address 127.0.0.1 deploy/sw-blockmaster 29333:9333
```

| Command | Use |
|---|---|
| `sw-block ops cluster --master-api 127.0.0.1:29333 -o json` | Cluster snapshot. |
| `sw-block ops volumes --master-api 127.0.0.1:29333` | Volume list. |
| `sw-block ops status --volume <id> --master <addr> --status-addr <addr> --out <dir>` | Focused live status bundle. |
| `sw-block ops describe volume <id> --namespace default --master 127.0.0.1:29333` | Volume detail. |
| `sw-block ops timeline volume --from-bundle <dir> <id> -o jsonl` | Volume event timeline from a bundle. |
| `sw-block ops explain volume --from-bundle <dir> <id>` | Human-readable explanation and reason code. |
| `sw-block ops report --master-api 127.0.0.1:29333 --out <dir>` | Static HTML/JSON/text report. |
| `sw-block ops dashboard --master-api 127.0.0.1:29333 --listen 127.0.0.1:9334` | Local read-only dashboard. |
| `sw-block ops inventory --namespace default --master 127.0.0.1:29333 --out <dir>` | Replica-level support inventory. |

Report output includes:

```text
index.html
summary.txt
cluster-evidence.json
timeline.jsonl
operator-snapshot.json
```

`operator-snapshot.json` is a read-only status projection. By itself it is not
a controller and it does not permit mutations.

## Kubernetes-Native Status And Events

The optional operator-status path can publish the same read-only model into
Kubernetes:

- `SwBlockCluster.status`
- `SwBlockVolume.status`
- Kubernetes Conditions
- Kubernetes Events

The controller is status/events-only. Its ServiceAccount is constrained to CRD
read, CRD `/status` write, and Event create. It does not patch CRD spec, create
PVCs, mutate workloads, own finalizers, run cleanup, or execute upgrades.

Current status surfaces include:

- volume readiness and stable reason codes,
- node readiness and node blockers,
- support evidence references,
- cleanup-required and delete-safety visibility,
- safe read-only/dry-run/scripted next-step hints,
- install drift for current versus desired chart/app/image identity.

Install drift is visibility only. It can report `ok`, `mismatch`, or `unknown`;
it does not run Helm, kubectl, upgrade, or rollback commands.

## Support Bundle Replay

Support artifacts can be collected and replayed offline:

```bash
bash scripts/collect-helm-support-bundle.sh "$PWD"
sw-block ops report --from-bundle <bundle-or-artifact-dir> --out /tmp/sw-block-report
sw-block ops explain volume <volume-id> --from-bundle <bundle-or-artifact-dir>
sw-block ops dashboard --from-bundle <bundle-or-artifact-dir> --listen 127.0.0.1:9334
```

This is intended to avoid SSH log spelunking. A cold reviewer should be able to
understand cluster state, volume state, conditions, reason codes, and suggested
read-only/dry-run actions from the bundle.

## Status Vocabulary

The current status model is negative-first:

- `Ready=True reason=first_volume_verified` means current evidence supports a
  ready claim.
- `Blocked=True reason=csi_node_image_pull_failed` and similar reason codes
  identify known blockers.
- `EvidenceStale=True` or `Ready=Unknown` means evidence is stale, missing, or
  still reconverging; the product should not claim ready.
- `CleanupRequired=True` means residue evidence exists; the operator suggests
  scripted verification but does not clean automatically.
- `install_drift_mismatch` means current install identity differs from desired
  evidence; the operator reports the mismatch but does not execute upgrade or
  rollback.
- `ack_eligibility_recorded` on `SwBlockReplicaEligibility.status` means the
  authority executor recorded the ACK eligibility result after terminal
  returned-replica evidence. It is not a rebuild or failback completion signal.
- Cluster counters include `ready_volume_count`, `blocked_volume_count`, and
  `stale_volume_count`.

## Cleanup

The cleanup commands and the expected clean output are in the
[quickstart](quickstart-kubernetes.md#cleanup). `scripts/verify-helm-cleanup.sh`
checks:

- Helm and Kubernetes resources,
- iSCSI sessions,
- iSCSI node DB records,
- dm-multipath maps,
- `dmsetup` devices,
- product processes,
- hostPath residue.

## Recommended Learning Path

1. Run the quickstart: install, first PVC, writer/reader, cleanup.
2. Open the local read-only dashboard.
3. Create multiple PVCs and inspect `ManagedVolume` entries.
4. Collect a support bundle and replay it offline.
5. Run restart or failover gates in a lab/TestOps environment if you are
   evaluating recovery behavior.
6. Intentionally break a non-production lab path, such as a bad CSI image tag,
   and verify the status surface reports `Blocked` instead of false `Ready`.

## Explicit Non-Claims

The full list is in
[what you should not expect yet](kubernetes-status.md#what-you-should-not-expect-yet).
In addition:

- The current bounded mutations are limited to lifecycle-owner finalizer
  ownership and authority-executor ACK eligibility target status. There is no
  promote, repair, rebuild, failback, delete, backup, restore, or cleanup
  mutation through UI/API/operator.
- No NVMe ANA parity for the transparent failover path.
- No performance, RTO, RPO, or SLO claim.
