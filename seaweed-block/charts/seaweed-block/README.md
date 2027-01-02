# Seaweed Block Helm Chart

This chart installs the Seaweed Block alpha Kubernetes CSI stack:

- `sw-blockmaster`
- CSI controller
- CSI node DaemonSet
- optional `StorageClass`
- optional CHAP secret for cross-node iSCSI

The chart is read/write only through Kubernetes PVCs. It does not add a
mutating dashboard, operator reconciliation, backup/restore, or upgrade safety.

## Quick Install

Use generated values for the supported alpha install path: run
`sw-block ops generate-helm-values` from the same release tag as the chart and
the images, as in
[the Kubernetes quick start](../../docs/quickstart-kubernetes.md#step-1--generate-helm-values).
Without `--image` and `--csi-image` the chart starts the images of its own release.
It reads the live Kubernetes nodes and writes the node names/IPs that the
launcher uses for placement. On a single-node lab it keeps loopback/local-consumer
mode; on a multi-node lab it switches to non-loopback iSCSI with CHAP. For the
experimental NVMe/TCP path, pass `--protocol nvme` to that command, without
iSCSI CHAP: on several nodes it publishes non-loopback NVMe/TCP; on a single
node it stays on loopback (`127.0.0.1`), unless the transport is RDMA.

Do not use `scripts/generate-helm-values-day1.sh` for a multi-node install: it
always writes iSCSI and, on several nodes, `network.externalStatus: true`, which
this chart refuses.

blockmaster runs with mutual TLS, so create its Secrets before installing, in
the namespace you install into (`tls.*` values name them; the helper issues
development certificates, one node certificate per server id). The server ids
are the rendered ones: each `blockNodes[]` entry's `serverID`, or its `name`
when no `serverID` is set.

Set `TAG` to the release you checked out (the chart and the images must be the
same release), for example `TAG=v1.2.1`:

```bash
sw-block ops generate-helm-values --out values.day1.yaml \
  --image ghcr.io/seaweedfs/seaweed-block:$TAG \
  --csi-image ghcr.io/seaweedfs/seaweed-block-csi:$TAG

bash scripts/k8s-alpha-certs.sh kube-system ~/.sw-block-alpha-tls <server id>...

helm install sw-block charts/seaweed-block \
  --namespace kube-system \
  -f values.day1.yaml
```

The raw chart defaults are not an install: a plain
`helm install sw-block charts/seaweed-block` is refused at render, because the
default `blockmaster.stateHostPath` needs `blockmaster.nodeSelector`
`kubernetes.io/hostname`. Even with that set, it runs no preflight and does
not discover the live Kubernetes node set.

A complete three-node example is in
[`examples/values-3node.yaml`](examples/values-3node.yaml): image tags, network
and compat settings, CHAP, the StorageClass replication factor, and three
`blockNodes` (`node-a`, `node-b`, `node-c`, with RFC 5737 documentation
addresses). Copy it and replace the node names and addresses with your own,
the image tags (`sha-<commit>`) with the release's, and the CHAP secret with a
real one. blockmaster keeps its stores on one node's host path, so also pin it
to that node; the chart refuses to render without it:

```yaml
blockmaster:
  nodeSelector:
    kubernetes.io/hostname: node-a   # the node label of the node that keeps blockmaster's stores
```

That directory has the record of every volume. A blockmaster that starts on an
empty one, for example on another node, knows none of them. It leaves their
replicas running and logs `has replicas in Kubernetes and no record here` once
for each volume. Until it runs on its own directory again, no host can attach
those volumes, they have no failover, and no replica of a new volume starts.
Never start it on an older copy of the directory
([why](../../docs/volume-lifecycle.md#do-not)). It ends no replica then, but it
can hand out epochs that were already used.

Blockmaster ends a replica only after it has deleted that volume itself, since it
started. Any other Deployment that is not planned stays, is named in the log once,
and until it is gone no replica of any volume starts. What to do about it:

- Blockmaster runs on a wrong, empty or older directory: start it on the
  directory that has the volumes.
- The volume was deleted, but just before blockmaster stopped, or while it had no
  record of it, or the volume was from before there was a `--layout-id`: delete
  the Deployment.
- The volume has a record, but not this replica, for example after it was moved:
  look first where it runs now. Delete the Deployment only if it is not the one in
  use.

It looks only at the namespace of the release (`--launcher-namespace`). To
change it, stop blockmaster, move or delete the old Deployments, and start it with
the new one: a new volume can get their ports.

Install into the namespace that holds the TLS Secrets:

```bash
helm install sw-block charts/seaweed-block --namespace kube-system -f my-values.yaml
```

`blockNodes[*].kubernetesNode` must match a real Kubernetes node name. The
`internalIP` is the management/control-plane address. `frontendIP` is optional;
when set, blockvolume `data_addr` and NVMe/TCP or iSCSI publish targets use
that address while `ctrl_addr` remains on `internalIP`. Use
`frontendNetworkClass: 100gbe_tcp` for a TCP frontend on the lab 100GbE data
network.

`totalBytes` is the size of the node's storage pool, 1 GiB by default. A volume
larger than that gets no replica on the node: its PVC is Bound and its pod does
not start. `freeBytes` is `totalBytes` when you do not set it; if your values
have both, raise both. `freeBytes: 0` keeps new volumes off the node. The chart does not compare either with the node's disk,
and volumes do not use them up.

The source-gated NVMe/RDMA path is explicit and remains off by default:

```yaml
storageClass:
  protocol: nvme
  nvmeTransport: rdma
network:
  externalNVMe: true
blockNodes:
  - name: node-b
    kubernetesNode: node-b
    internalIP: 192.0.2.12
    frontendIP: 198.51.100.12
    frontendNetworkClass: 100gbe_roce
```

RDMA requires a non-loopback RoCE frontend address and host `nvme-rdma`,
`nvmet-rdma`, NBD, configfs, and RDMA-device prerequisites. Load the modules on
the host: `modprobe nvmet-rdma` and `modprobe nbd max_part=0 nbds_max=16`. The
volume uses modules that are loaded, and tries to load one only if it is not.
This supported-lab
path does not claim RDMA multipath, failover, performance improvement, or an
SLO.

`network.rejectLoopbackPublishTargets` has the CSI plugins refuse a loopback
address as a publish target. `compat.launcherRejectLoopbackFlag` has no effect:
blockmaster has no such flag.

Some blockmaster launcher flags are gated by `compat.*` settings because older
published alpha images do not accept every v0.3 flag. Keep
`compat.launcherDurableImplFlag` and `compat.launcherReplicationAckFlag` false
unless the selected image is known to support the corresponding flag. The
default durable implementation is still `walstore` because that is the
blockmaster binary default when the `--launcher-durable-impl` flag is omitted.

For source-gated NVMe/TCP write-path experiments, `nvme.maxH2CDataLength` can
be set explicitly. The chart default is `32768`; `65536` has a supported-lab
gate as an opt-in candidate. This is not a default change, NVMe/RDMA/RoCE
claim, or performance SLO.

For source-gated WAL write-path experiments, multi-block WAL records can be
enabled explicitly:

```yaml
blockmaster:
  durableWALMultiBlockRecords: true
```

This is a lab-only optimization boundary backed by Phase 151/152/155 gates. It
is not a release-image claim until a matching-image smoke runs the explicit
opt-in recovery/status path. The default remains `false`. Do not set
`durableWALRecoveryTestDisableFlusher` outside recovery-test gates; that flag is
scaffolding used to force WAL replay evidence and is not a production tuning
knob.

## RF=3 Sync-Quorum Profile

For the gated RF=3 recovery shape, add these values to a complete values file,
such as the generated host-path one, which pins blockmaster to a node; on their
own they do not render. `replication.ackProfile` reaches the
volumes only when `compat.launcherReplicationAckFlag` is true: without it the
chart omits `--launcher-replication-ack` and blockmaster starts every holder
`best-effort`, so the chart refuses to render any other `ackProfile` without it.
Set the gate only with an image of the same release as the chart. `sw-block ops
generate-helm-values --ack-profile sync-quorum` sets it.

Choose the profile at the install. blockmaster leaves a holder Deployment that
exists as it is, so the volumes of a release keep the profile they were created
with, and a primary does not serve a replicated volume when blockmaster's
profile is another one. An upgrade of a release that named `sync-quorum` without
the gate is refused, because its volumes run `best-effort`: set `ackProfile:
best-effort` there, and leave the gate off.

Replace the CHAP secret placeholder with a real secret.

```yaml
storageClass:
  replicationFactor: 3
replication:
  ackProfile: sync-quorum
  expectedSlotsPerVolume: 3
compat:
  launcherReplicationAckFlag: true
network:
  externalISCSI: true
  externalNVMe: false
  externalStatus: false
  rejectLoopbackPublishTargets: true
chap:
  enabled: true
  username: swblock
  secret: replace-with-a-real-secret
```

Before using it, check that `helm template` renders
`--launcher-replication-ack=sync-quorum` in the blockmaster container's
arguments, and after install that the generated blockvolume Deployments run
with `--replication-ack=sync-quorum`.

## Hosts That Attach Volumes Themselves

A hypervisor that logs in to a volume over iSCSI needs an address that stays the
same when the volume gets another primary. `blockmaster.iscsiPortalPort: 3259`
opens [one for every volume](../../docs/operator-guide.md#iscsi-portal) on
blockmaster's node. It requires `network.externalISCSI`.

## Stage 2 Multipath Baseline

Stage 2 iSCSI ALUA/dm-multipath requires host prerequisites and is intentionally
opt-in. It is for single-replica volumes only: Stage 2 mounted failover is
withdrawn for replicated volumes in v1.1.4, and the chart refuses
`stage2Multipath.enabled` (and `csiNode.nvmeReconnect.enabled`) with
`storageClass.replicationFactor` above 1, so it cannot be combined with the
RF=3 profile above:

```yaml
stage2Multipath:
  enabled: true
```

This only enables chart wiring. The host still needs iSCSI, multipath, and ALUA
support configured.

## Optional Failback Runtime Wiring

Returned-replica failback execution is disabled by default. The chart only
renders the blockmaster failback RPC and executor runtime flags when all
execution switches are explicit:

```yaml
blockmaster:
  failbackRuntimeRPC: true

failbackExecutor:
  create: true
  dryRun: false
  execution:
    enabled: true
    policy: true
    failbackRuntimeGrpcAddr: blockmaster.kube-system.svc:9333
```

The chart rejects unsafe combinations such as execution with `dryRun: true`,
missing execution policy, or both HTTP and gRPC runtime addresses. This wiring
does not enable automatic failback by default.

## Where Volume Data Lives

When `blockmaster.stateHostPath` is set, as it is by default, each generated
blockvolume keeps its WAL and local data in a directory on its node:

- `restartPersistence.stateHostPath`, if it is specified.
- Otherwise, if the last component of the `blockmaster.stateHostPath` path is
  `master`, the `volumes` directory beside it. With the default values this is
  `/var/lib/sw-block/k8s/volumes`.
- Otherwise `blockmaster.stateHostPath` itself, shared with blockmaster, on
  existing installs. A new install with that combination is refused.

The install notes print the directory in use. Which disk it is on is the
operator's choice: the chart does not check it. With the default values it is
the node's root disk unless another filesystem is mounted there.

Put this directory on low-latency local storage (NVMe or equivalent) on every
node that holds volumes: guest flush latency depends on its sync latency when
writes need syncing. Mount that storage before the directory is first used,
never over existing blockmaster or volume data: the mount hides what is
already there. See
[where to put the durable root](../../docs/standalone-deployment.md#durable-root-storage).

When `blockmaster.stateHostPath` is empty, the state is ephemeral:
`restartPersistence.stateHostPath` is not used, and each generated holder Pod
stores its local state in an `emptyDir`, not in a node directory that you can
mount. That state is discarded when the Pod is removed from its node or
replaced. It survives a container restart within the same Pod.
Blockmaster's records go with its Pod in the same way, and when they are gone
blockmaster starts no replica while those of the old volumes are there: delete
their Deployments (label `app=sw-blockvolume`). Do the same after a switch from
ephemeral state to a state path.

## Current Boundary

- Use immutable image tags such as `sha-<commit>` for QA and release checks.
- Without a tag in the values, the chart starts the images of its own release
  (`v` and the `appVersion` in `Chart.yaml`), and so do values that
  `generate-helm-values` writes without `--image` and `--csi-image`. A chart
  from the source tree between releases names an image that does not exist:
  set `image.tag` and `csiImage.tag` to a published one whose `sw-block` has
  `prepare-dir`. With an older image blockmaster and
  the volumes do not start.
- `:alpha` is a tag of the v1.1 line. Do not use it with this chart. An upgrade
  with `--reuse-values` keeps a tag that the old release had: set it anew.
- A volume's Deployment keeps the image it was made with. An upgrade of the
  chart does not change it.
- Before blockmaster or a volume starts, its pod's first container
  (`sw-block prepare-dir`) makes the directory on the node and gives it to
  65532:65532. While that runs, nobody else may move, replace, remove or mount
  anything at the state path, above it or on the way to the directory. What
  lies above the state path is yours and trusted: a link there is followed, a
  link at the state path or on the way from it to the directory is refused. The
  command does not look at or change what lies in the directory. Files of another owner there (a volume that
  ran over NVMe/RDMA runs as root; so does a copy made by hand) end the start
  with their path. Then stop the volume, check that nothing is mounted below its
  directory and that no file in it has a second name elsewhere, and give the
  files to 65532:65532.
- Dynamic node discovery/onboarding is not yet handled by this chart. For now,
  first check, on blockmaster's node, that the directory of
  `blockmaster.stateHostPath` is there and holds the state of this blockmaster;
  its disk may not be mounted, or the node may have been replaced. Then update
  `blockNodes` and run `helm upgrade`, with `blockmaster.stateHostPath` and
  `blockmaster.nodeSelector` as they are now. blockmaster reads `blockNodes` only at its
  start, and an upgrade that changes nothing else does not start it again; one
  with another image or other settings of blockmaster does. If the upgrade did
  not start it again, do that yourself:
  `kubectl -n <namespace> rollout restart deployment/sw-blockmaster`. With
  `blockmaster.stateHostPath: ""` a restart loses the volumes. A node that you
  take out of the list stays known to blockmaster: its volumes stay, and new ones
  can still go to it.
- Operator-managed node discovery, repair, and upgrade flows are future work.
