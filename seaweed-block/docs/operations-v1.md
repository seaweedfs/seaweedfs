# Seaweed Block V1 Alpha Operations Manual

This manual is the operator-facing path for the current light-use alpha. It is
not a production HA guide. It gives one supported path first:

```text
single-node Kubernetes -> iSCSI -> walstore -> ReadWriteOnce PVC
```

Use this when you want to install the alpha stack, create a first PVC, inspect
the backing `blockvolume`, delete it, and collect useful evidence if something
fails.

## Scope And Non-Claims

Claimed in this manual:

- one single-node Kubernetes alpha cluster,
- same-node RF=1 attach on a multi-node-capable alpha cluster when the app pod
  and generated `blockvolume` are pinned to the same selected node,
- one or more RF=1 PVCs on the supported alpha path,
- product-owned reconciliation of generated `blockvolume` Deployments,
- durable restart of a generated RF=1 `blockvolume` when an explicit
  launcher hostPath is configured,
- read-only cluster inventory with per-replica support bundles,
- RF=2 `best-effort` controlled recovery as a development/TestOps demo profile,
- RF=3 `sync-quorum` mounted recovery through CSI/pod recreate as the Stage 1
  beta recovery target,
- gated RF=3 `sync-quorum` Kubernetes node-loss recovery through CSI/pod
  recreate when the Node-Loss Survival gate artifacts are present,
- scoped cleanup checks for the demo PVC and generated workload.

Not claimed:

- transparent production HA without pod recreate,
- transparent node-loss, physical-host loss, or host-disk failure,
- remote-node attach to a loopback-published `blockvolume`,
- automatic multi-node scheduling, rescheduling, or rebalancing,
- RF=2 quorum HA after primary failure,
- transparent in-place mounted I/O continuation,
- upgrade or broad uninstall safety,
- repair, rebuild, promote, backup, or restore commands,
- performance SLOs,
- UI or operator-grade reconciliation.

## 1. Preflight

Run preflight before install. It separates environment failures from storage
failures.

```bash
export KUBECONFIG="${KUBECONFIG:-/etc/rancher/k3s/k3s.yaml}"
bash scripts/preflight-k8s-alpha.sh --local-k3s
```

Expected shape:

```text
[preflight] checked name=kubectl status=PASS ...
[preflight] checked name=iscsiadm status=PASS ...
[preflight] unchecked name=ghcr_pull reason="local-k3s path selected"
[preflight] summary status=PASS checked=... failed=0 unchecked=... mode=local-k3s
```

If the summary is not `status=PASS`, stop and fix the environment first.

## 2. Build Or Select Images

Default local k3s path:

```bash
SW_BLOCK_IMPORT_K3S=1 \
SW_BLOCK_ARTIFACT_DIR=/tmp/sw-block-alpha-build \
  bash scripts/build-alpha-images.sh "$PWD"
```

Check the image provenance:

```bash
cat /tmp/sw-block-alpha-build/alpha-images.env
```

If you use a registry instead, set `SW_BLOCK_IMAGE` and
`SW_BLOCK_CSI_IMAGE`, push both images, then use the same install and demo
commands below.

## 3. Install The Alpha Stack

```bash
bash scripts/install-k8s-alpha.sh "$PWD"
```

Expected final line:

```text
[alpha-install] PASS: seaweed-block alpha stack installed
```

Verify component readiness:

```bash
kubectl -n kube-system get deploy sw-blockmaster -o jsonpath='{.status.readyReplicas}/{.status.replicas}{"\n"}'
kubectl -n kube-system get deploy sw-block-csi-controller -o jsonpath='{.status.readyReplicas}/{.status.replicas}{"\n"}'
kubectl -n kube-system rollout status ds/sw-block-csi-node
kubectl get sc sw-block-dynamic -o jsonpath='{.provisioner}{"\n"}'
```

Expected output:

```text
1/1
1/1
daemon set "sw-block-csi-node" successfully rolled out
block.csi.seaweedfs.com
```

### CSI Node Records

The CSI node plugin keeps one record per staged volume in its state directory on the host (`--state-dir`, chart
value `csiNode.stateDir`, default `/var/lib/sw-block-csi`, mode 0700; its parent directory must exist). The parent and every
directory above it, including any a symlink in the path resolves to, must be writable only by root. It must be a
`hostPath`, never an `emptyDir`, on a host filesystem that survives a reboot. An existing state directory must be a
directory owned by the plugin's user and not writable by others, and its `staged` directory mode 0700; otherwise the
plugin refuses to use it.
If the plugin cannot open the directory, it logs `node state directory: ...` at start and every stage, publish and
unstage on that node fails. The plugin checks the directory only at start: repair it, then restart the node plugin
pod on that node (`kubectl -n kube-system delete pod <sw-block-csi-node pod on the node>`) before retrying.

A record that cannot be read fails the operations that read it with `volume <id>: the node's record of it cannot be
used (<file>: <cause>); nothing was changed`, and every new stage on that node fails with `node record <file> (volume
"<id>") cannot be used: <cause>` until it is cleared. `<file>` is `<state-dir>/staged/<name>.json`, where `<name>` is the
volume id in unpadded URL-safe base64 (`printf %s '<id>' | basenc --base64url -w 0 | tr -d =`: `-w 0` keeps a long id on one line). To clear it on that node, as
root:

1. Stop the workloads using volume `<id>` on the node.
2. Find the volume's device. iSCSI: while `iscsiadm -m session` lists `<IQN>`, `readlink -f
   /dev/disk/by-path/*<IQN>-lun-*` (for example `/dev/sdc`). NVMe, with native NVMe multipath on or off, in bash:

   ```bash
   for b in /sys/block/nvme*; do
     [[ ${b##*/} =~ ^nvme[0-9]+n[0-9]+$ ]] || continue   # a namespace, not a hidden path device (nvme0c0n1)
     read -r n < "$b/device/subsysnqn" || { echo "STOP: the subsystem of ${b##*/} cannot be read"; continue; }
     [ "$n" != '<NQN>' ] || echo "/dev/${b##*/}"
   done
   ```

   It prints the volume's namespace (for example `/dev/nvme1n1`). If it prints `STOP`, the list may be incomplete: go
   no further, because step 4 disconnects every device of the NQN. If a session or controller exists but no device is
   found, or more than one is, stop.
   With host multipath (iSCSI, `stage2Multipath`) the volume has several sessions and the staging mount is on the
   device-mapper map: `ls /sys/block/<sdX>/holders/` for each of its disks names the map (for example `dm-0`); run
   step 3 on `/dev/<dm-N>` as well as on each disk.
3. `findmnt -S <device>` lists the staging mount and every bind mount of the device; unmount each listed target
   (`umount <target>`) and run it again: it must print nothing. The mount paths do not contain the volume id, so a
   name search is no proof.
4. Disconnect its target: `nvme disconnect -n <NQN>` or `iscsiadm -m node -T <IQN> --logout`.
5. Remove `<file>`, the record named in the error. kubelet then stages the volume again when a workload needs it.

### One Node at a Time

An iSCSI volume that blockmaster creates for a PVC takes the logins of one node at a time (`--iscsi-one-host`). A node
that Kubernetes has lost can still reach the storage network, and its pod goes on writing. If Kubernetes then gives the
volume to another node, that one is refused: its pod waits in `ContainerCreating`, and blockvolume logs
`"<initiator name>" is refused: "<initiator name>" has the volume`. It gets in once the sessions of the first node have
ended and the volume has finished their last command. A volume that cannot finish a write, because it lacks replicas,
therefore keeps the next node out too.

To let it in:

1. While the first node runs, unmount the volume there and run `iscsiadm -m node -T <IQN> --logout`, or switch the node
   off.
2. A node that lost its power or its network does not close its connection. blockvolume keeps the session until TCP
   gives the connection up, and refuses the next node until then. How long that can take is under "One host at a
   time over NVMe/TCP" in the [operations manual](operations-manual.md).
3. If that is too long, make sure first that the node is off: a node that still runs can log in again. Then delete the
   pod of the blockvolume that logs the refusal. Its sessions end with the process, and the next login gets in. The
   volume does no I/O until a primary serves again.

- Nodes are told apart by `/etc/iscsi/initiatorname.iscsi`. Nodes with the same name count as one.
- A volume that was created without a PVC takes every host. It can be the disk of a virtual machine, which two hosts
  have while it is migrated live.
- A node that was only cut off gets in again when no other node is logged in.
- A volume that exists keeps the arguments that its Deployments were created with. To turn it on there, check
  first that their `blockvolume` image is of this version or a later one: an older one does not know the flag and exits.
  Then scale the workload down and add `--iscsi-one-host` to the arguments of each of its `sw-blockvolume-<volume>-<replica>`
  Deployments. A provisioner without `--extra-create-metadata=true` does not say which PVC a volume is for (the chart
  sets it). Add the flag to a Deployment of such a volume again whenever the Deployment was created again.

### Same-Node Placement Control

The alpha iSCSI frontend is loopback by default:

```text
--iscsi-listen=127.0.0.1:<port>
```

That means the app pod must run on the same Kubernetes node as the generated
`blockvolume`. The scripts enforce this on the demo path by rendering writer
and reader pods with a `nodeSelector` matching the selected alpha node.

Default node selection uses the first Kubernetes node. To choose the node
explicitly:

```bash
export SW_BLOCK_ALPHA_NODE_NAME=m02
bash scripts/install-k8s-alpha.sh "$PWD"
```

**Before either demo or the restart wrapper**, use an isolated, disposable
cluster with no Seaweed Block holders other than the ones the demo creates. On
its normal completion path the demo deletes every generated holder Deployment in
`kube-system` by the label `app=sw-blockvolume`, not only the demo PVC's, so on a
cluster with other Seaweed Block volumes it removes their holders too.

For the demo, the app node defaults to the same value:

```bash
export SW_BLOCK_ALPHA_NODE_NAME=m02
export SW_BLOCK_DEMO_APP_NODE_NAME=m02
bash scripts/run-alpha-app-demo.sh "$PWD"
```

Keep `SW_BLOCK_DEMO_PIN_APP_NODE=1` for the supported happy path. Setting it to
`0`, or setting `SW_BLOCK_DEMO_APP_NODE_NAME` to a different node while the
frontend is loopback, is a negative-fixture path and should produce an
`unsupported_cross_node_loopback_attach` bundle instead of a timeout.

## 4. Create A First PVC And Prove I/O

The fastest full check is the demo script:

```bash
bash scripts/run-alpha-app-demo.sh "$PWD"
```

Expected PASS marker in `run.log` (the run logs an `artifacts=` line after it,
so it is not the last line):

```text
[app-demo] PASS: app pod wrote data, replacement app pod read it back through the same PVC, cleanup complete
```

The important boundaries are:

```bash
ARTIFACT_DIR="$(ls -td /tmp/sw-block-app-demo-* | head -1)"
grep 'PASS:' "$ARTIFACT_DIR/run.log"
grep '/data/demo.bin: OK' "$ARTIFACT_DIR/writer.log"
grep '/data/demo.bin: OK' "$ARTIFACT_DIR/reader.log"
grep -- '--volume-id=' "$ARTIFACT_DIR/generated-blockvolume.yaml"
cat "$ARTIFACT_DIR/apply-generated-blockvolume.log"
grep 'app_node=' "$ARTIFACT_DIR/run.log"
grep 'nodeSelector:' "$ARTIFACT_DIR/demo-app.rendered.yaml"
grep 'nodeSelector:' "$ARTIFACT_DIR/demo-app-reader.rendered.yaml"
```

`apply-generated-blockvolume.log` should say the product-owned lifecycle path
is active. The demo keeps the old manual apply fallback behind
`SW_BLOCK_DEMO_MANUAL_APPLY_BLOCKVOLUMES=1`, but that is not the normal user
path.

## 5. Prove Durable Blockvolume Restart

Use this path when you want to prove the generated `blockvolume` can restart
and the same PVC can still read the bytes written before the restart. This is
the first durable alpha path. It is still single-node and RF=1.

Use a run-scoped host path unless you intentionally want to retain data after
the demo:

```bash
RUN_ID="$(date -u +%Y%m%dT%H%M%SZ)"
export SW_BLOCK_LAUNCHER_STATE_HOSTPATH="/var/lib/sw-block/testops-${RUN_ID}-restart"
bash scripts/run-k8s-blockvolume-restart.sh "$PWD"
```

Expected PASS marker in `run.log` (the run logs an `artifacts=` line after it,
so it is not the last line):

```text
[app-demo] PASS: app pod wrote data, replacement app pod read it back through the same PVC, cleanup complete
```

The restart wrapper enables the same product-owned lifecycle path as the normal
demo, but it also:

- injects the launcher state hostPath into the generated `blockvolume`
  workload,
- restarts the generated `blockvolume` Deployment after the writer pod exits,
- waits for durable status to become ready after the restart,
- starts a replacement reader pod on the same PVC and verifies the checksum.

Check the concrete restart evidence:

```bash
ARTIFACT_DIR="$(ls -td /tmp/sw-block-app-demo-* | head -1)"

grep 'restart_blockvolume_before_reader=1' "$ARTIFACT_DIR/run.log"
grep 'hostPath:' "$ARTIFACT_DIR/generated-blockvolume.yaml"
grep 'type: DirectoryOrCreate' "$ARTIFACT_DIR/generated-blockvolume.yaml"
grep -- '--durable-root=/var/lib/sw-block/' "$ARTIFACT_DIR/generated-blockvolume.yaml"
grep '/data/demo.bin: OK' "$ARTIFACT_DIR/reader.log"
grep '"Latched"[[:space:]]*:[[:space:]]*true' "$ARTIFACT_DIR/status-durable-after-blockvolume-restart.json"
grep '"Operational"[[:space:]]*:[[:space:]]*true' "$ARTIFACT_DIR/status-durable-after-blockvolume-restart.json"
```

Useful restart artifacts:

- `blockvolume-pod-ids.before-restart.tsv`
- `blockvolume-pod-ids.after-restart.tsv`
- `restart-blockvolume.log`
- `restart-blockvolume-status.log`
- `status-durable-after-blockvolume-restart.json`
- `blockvolume-generated.after-restart.log`
- `lifecycle-volumes.after-blockvolume-restart.json`

The wrapper already captured inventory before its cleanup (when inventory
collection is on): inspect that capture in `$ARTIFACT_DIR` first. For a later
support bundle, run inventory while the cluster is still reachable, into a
separate output directory.

blockmaster requires a client certificate, and a port-forward does not supply
one. In the terminal that runs `sw-block ops`, set the TLS variables to the
`operator-status` certificate the installer issued, in `$SW_BLOCK_TLS_DIR` when
it was set, otherwise `${XDG_STATE_HOME:-$HOME/.local/state}/sw-block-alpha-tls`
(do not copy the key into a report or artifact directory). Set `ARTIFACT_DIR` in that terminal
too. First port-forward:

```bash
kubectl -n kube-system port-forward svc/blockmaster 9333:9333
```

In another terminal:

```bash
ARTIFACT_DIR="$(ls -td /tmp/sw-block-app-demo-* | head -1)"   # the run's artifact directory
TLS_DIR="${SW_BLOCK_TLS_DIR:-${XDG_STATE_HOME:-$HOME/.local/state}/sw-block-alpha-tls}"
export SW_BLOCK_TLS_CERT="$TLS_DIR/operator-status.crt"
export SW_BLOCK_TLS_KEY="$TLS_DIR/operator-status.key"
export SW_BLOCK_TLS_CA="$TLS_DIR/ca.crt"
sw-block ops inventory \
  --namespace default \
  --master 127.0.0.1:9333 \
  --out "$ARTIFACT_DIR/ops-inventory-later"

cat "$ARTIFACT_DIR/ops-inventory-later/volume-inventory-summary.txt"
```

If inventory records a `support_bundle=volumes/<volume>/<replica>` path, inspect
the nested durable status summary:

```bash
cat "$ARTIFACT_DIR/ops-inventory-later/volumes/<volume>/<replica>/volume-status-summary.txt"
```

Cleanup semantics:

- Run-scoped paths under `/var/lib/sw-block/testops-*` are treated as test-owned.
  The restart wrapper's cleanup only attempts to remove them (a failure is
  logged in `cleanup.log`, not reported): check on the node that the path is
  gone.
- A stable host path such as `/var/lib/sw-block/sw-block-alpha-restart` is
  treated as user-owned retained data. Remove it only when you intentionally
  want a clean lab, on the node that holds it, and only after
  `kubectl -n kube-system get deploy,pods -l app=sw-blockvolume` succeeds and
  lists no holder Deployment or Pod that uses it. Check the path itself before
  removing it; never remove a shared parent such as `/var/lib/sw-block`.

Do not point `SW_BLOCK_LAUNCHER_STATE_HOSTPATH` at a shared or production data
directory in this alpha path. This is a restart durability proof, not upgrade,
node-loss, backup, or restore safety.

## 6. Inspect Cluster Inventory

blockmaster requires a client certificate, and a port-forward does not supply
one. In the terminal that runs `sw-block ops`, set the TLS variables to the
`operator-status` certificate the installer issued, in `$SW_BLOCK_TLS_DIR` when
it was set, otherwise `${XDG_STATE_HOME:-$HOME/.local/state}/sw-block-alpha-tls`
(do not copy the key into a report or artifact directory).

Port-forward blockmaster:

```bash
kubectl -n kube-system port-forward svc/blockmaster 9333:9333
```

In another terminal, set the TLS variables, then run inventory:

```bash
TLS_DIR="${SW_BLOCK_TLS_DIR:-${XDG_STATE_HOME:-$HOME/.local/state}/sw-block-alpha-tls}"
export SW_BLOCK_TLS_CERT="$TLS_DIR/operator-status.crt"
export SW_BLOCK_TLS_KEY="$TLS_DIR/operator-status.key"
export SW_BLOCK_TLS_CA="$TLS_DIR/ca.crt"
sw-block ops inventory \
  --namespace default \
  --master 127.0.0.1:9333 \
  --out /tmp/sw-block-inventory
```

Read the summary:

```bash
cat /tmp/sw-block-inventory/volume-inventory-summary.txt
```

Healthy one-volume shape (see the namespace note below):

```text
inventory_status: ok
volumes: total=1 ok=1 unhealthy=0 invalid=0
volume: id=pvc-... namespace=default pvc=sw-block-demo-pvc pv=pvc-... rf=1 desired=1 observed=1 primary=r1 status=ok protocols=iscsi replicas=1
replica: volume=pvc-... replica=r1 ... observed=true status=ok lifecycle_owner=pvc-owner-ref owner_ref=PersistentVolumeClaim/default/sw-block-demo-pvc ... support_bundle=volumes/pvc-.../r1
issues: none
```

The inventory looks for generated holder Deployments in its `--namespace` and
in the holder namespace, `--holder-namespace`. The default is the nonblank value
of `SW_BLOCK_HELM_NAMESPACE` after trimming whitespace, or `kube-system` if
unset or blank; the demo's holders are in `kube-system`. The inventory needs
permission to list Deployments in both.

v1.1.4 and earlier look only in `--namespace` and do not have that flag. When
the holders run in a different namespace, as with the `--namespace default`
shown here, they list a serving volume with `generated_deployment_missing` and
`observed_replicas=0`, and without a per-replica support bundle. With those
versions, use `sw-block ops cluster` (below) for the control plane's view of the
replicas.

The per-replica status bundle is under:

```text
/tmp/sw-block-inventory/volumes/<volume_id>/<replica_id>/
```

Attach the entire inventory directory to issues. It contains:

- `volume-inventory.json`,
- `volume-inventory-summary.txt`,
- `ops-inventory-bundle.json`,
- nested `sw-block ops status` artifacts when status endpoints are reachable.

### AI-Readable Control-Plane Status

The read-only inventory bundle above remains the safest support artifact for
replica-level details. The newer control-plane observation path adds a
product-owned cluster snapshot and timeline that a user, support engineer,
dashboard, CI job, or AI assistant can read without reconstructing events from
TestOps logs.

Port-forward the running `blockmaster` Deployment (with the TLS variables of
section 6 set in the shell that runs `sw-block ops`):

```bash
kubectl -n kube-system port-forward deploy/sw-blockmaster 9333:9333
```

Then export the master-owned cluster evidence:

```bash
sw-block ops cluster --master-api 127.0.0.1:9333 -o json \
  > /tmp/sw-block-cluster-evidence.json
```

The JSON contains:

- `nodes`: Kubernetes nodes and product server identities known to
  `blockmaster`,
- `volumes`: PVC/volume/replica placement, primary, publish target, epoch, and
  endpoint version,
- `events`: product-owned timeline events with stable reason codes,
  master-minted `event_id`, and `event_time`.

For support, attach `/tmp/sw-block-cluster-evidence.json` together with the
inventory directory. The cluster evidence answers what the control plane
believes happened; the inventory bundle answers what Kubernetes and each
replica reported at collection time.

User-facing commands follow this shape:

```bash
sw-block ops cluster
sw-block ops cluster --master-api 127.0.0.1:9333 -o json
sw-block ops volumes
sw-block ops describe volume <volume-id>
sw-block ops timeline volume <volume-id>
sw-block ops timeline volume <volume-id> -o jsonl
sw-block ops explain volume <volume-id>
sw-block ops report --master-api 127.0.0.1:9333 --out /tmp/sw-block-report
sw-block ops report --from-bundle <bundle-dir> --out /tmp/sw-block-report
sw-block ops inventory --namespace default --master 127.0.0.1:9333 --out /tmp/sw-block-inventory
```

`sw-block ops cluster --master-api` reads the product-owned master API.
`sw-block ops inventory` and bundle-backed `describe`/`timeline`/`explain`
commands remain useful when diagnosing from saved artifacts.
`sw-block ops report` writes a local read-only status page plus JSON/JSONL
artifacts from the same observation core; it is a dashboard-shaped artifact, not
a mutating admin UI.

The long-term design is one shared observation core with three consumers:

- `sw-block ops ...` text for users, support, QA, and AI,
- `sw-block ops ... -o json|jsonl` for automation and support bundles,
- master read-only API for a future dashboard.

The dashboard view should answer five questions without requiring internal
knowledge:

- Which PVC and volume are affected?
- Which replica is primary, and on which Kubernetes node?
- Is the volume `ok`, `degraded`, `recovering`, or `blocked`?
- If recovery happened, which frontend did CSI attach to before and after?
- What is the next operator action?

Example healthy shape:

```text
volume pvc-... status=ok rf=3 ack=sync-quorum
pvc default/mysql-data
primary r1 on node-a frontend=192.168.1.181:3260
replicas desired=3 observed=3
r1 node-a primary ready durable_lsn=44
r2 node-b replica_ready candidate_ready=true durable_lsn=44
r3 node-c replica_ready candidate_ready=true durable_lsn=44
next action: none
```

Example recovering shape:

```text
volume pvc-... status=recovering reason=primary_node_lost
old primary r1 on m01 unavailable
promoted primary r2 on m02 epoch=2 endpoint_version=1
CSI target changed 192.168.1.181:3260 -> 192.168.1.184:3260
reattach method: pod_recreate
next action: wait for app pod readiness, then collect support bundle if stuck
```

Example blocked shape:

```text
volume pvc-... status=blocked reason=no_promotion_ready_candidate
r2 candidate_ready=false reason=durable_frontier_missing
r3 candidate_ready=false reason=candidate_frontier_behind
next action: collect support bundle; do not force promote without support review
```

Example attach/install blocked shape:

```text
volume pvc-... status=blocked reason=csi_node_image_pull_failed
node m02 missing image sw-block-csi:local
pod kube-system/sw-block-csi-node-... waiting=ImagePullBackOff
impact: PVC attach cannot proceed on workloads scheduled to m02
next action: import the image to m02 or use a registry reachable by all nodes
```

The first dashboard and AI assistant path must stay read-only. It should not
expose promote, repair, rebuild, backup, restore, or cleanup buttons until
those actions have separate strict gates.

Support bundles for attach/install failures should include Kubernetes runtime
evidence in addition to Seaweed Block inventory: `kubectl get pods -A -o wide`,
recent namespace events, `kubectl describe pod` for `sw-blockmaster`,
`sw-block-csi-*`, generated `sw-blockvolume` pods, CSI logs, blockmaster logs,
and per-node product image presence.

## 7. Delete And Verify Scoped Cleanup

For the demo resources:

```bash
kubectl -n default delete pod sw-block-demo-reader sw-block-demo-writer --ignore-not-found=true
kubectl -n default delete pvc sw-block-demo-pvc --ignore-not-found=true
```

Verify the PVC and generated workload are gone:

```bash
kubectl -n default get pvc sw-block-demo-pvc
kubectl -n kube-system get deploy -l app=sw-blockvolume
sudo iscsiadm -m session
```

Expected output:

```text
Error from server (NotFound): persistentvolumeclaims "sw-block-demo-pvc" not found
No resources found in kube-system namespace.
iscsiadm: No active sessions.
```

In this release a volume whose holder served it is not removed by the PVC delete. blockmaster refuses
the delete while the holder has not released the volume (a Kubernetes holder has no lease to release),
and the CSI delete answers `delete pending: blockmaster keeps the volume (the volume's holder has not released
it; ...): <blockmaster's reason>` (FailedPrecondition; `kubectl describe pv` shows it). The PV stays.
Where the volume's data is decides how long it stays:

- With the default restart persistence (`hostpath`, from v1.1.1), it is a directory
  `<replica>/<volume>-<id>/` under the holder's host path, on the holder's node, and stays there.
  `restartPersistence.stateHostPath` is empty by default and the launcher derives the path, so read the
  host path and node from the generated holder Deployment instead of assuming one:
  `kubectl -n kube-system get deploy <holder> -o jsonpath='{.spec.template.spec.volumes[*].hostPath.path} {.spec.template.spec.nodeSelector}'`.
- With the opt-in `ephemeral` restart persistence (`blockmaster.stateHostPath: ""`), the generated pod's state
  directory is an emptyDir: the data lives only as long as that pod. A container restart in the same pod keeps
  it; removing or replacing the pod (deleting the generated Deployment, a node drain, a reschedule) loses it.

Before any manual cleanup of a node's data, check that the holder Deployment and its Pods are gone:
`kubectl -n kube-system get deploy,pods -l app=sw-blockvolume` must succeed and list none of them.
`helm uninstall` returning is not that check.

Removing such a volume comes with v1.2.

Run inventory again. Empty cluster is a valid result, unless a volume's delete is still pending (above): then
its PV and data remain, whatever the inventory lists:

```text
inventory_status: ok
volumes: total=0 ok=0 unhealthy=0 invalid=0
issues: none
```

Do not use broad cleanup such as `kubectl delete deploy -A -l
app=sw-blockvolume` in a shared cluster (the demo's own cleanup is that broad
within `kube-system`; see the isolated-cluster requirement in section 3). Product-owned cleanup and PVC
owner-reference cleanup should only affect matching Seaweed Block workloads.

## 8. Failure Collection

If the PVC or generated `blockvolume` exists, collect inventory first, with
blockmaster port-forwarded and the TLS variables of section 6 set:

```bash
sw-block ops inventory \
  --namespace default \
  --master 127.0.0.1:9333 \
  --out "$ARTIFACT_DIR/ops-inventory"
```

If inventory shows a `support_bundle=volumes/<volume>/<replica>` path, inspect
that nested bundle:

```bash
cat "$ARTIFACT_DIR/ops-inventory/volumes/<volume>/<replica>/volume-status-summary.txt"
```

Common issue classes:

```text
generated_deployment_missing
observed_replicas=0 desired_replicas=2
replica_slot_missing=unknown
orphan-blockvolume-deploy=<deployment>
pv_claim_mismatch=<pv>
holder-claim-unresolved=<deployment>
blockvolume-process-without-placement=<server>
status_endpoint_unavailable
status_endpoint_unreachable=<addr>
unsupported_cross_node_loopback_attach
ops_status=unhealthy reason=authority_not_assigned ...
```

`pv_claim_mismatch` is on a PVC whose `spec.volumeName` names a PV with
another claim, for example the claim of an earlier PVC with the same name.
`holder-claim-unresolved` is on that volume's holder. A holder in the holder
namespace whose PV claims and annotation all name other namespaces is not
listed here; run the inventory of that other namespace to see it. For either
issue, establish which claim owns the volume before taking action. Neither issue
establishes that a holder can be removed.

### Mounted Recovery ACK Profiles

Stage 1 mounted recovery has two validated ACK profiles. Keep them separate
when reporting results or setting user expectations.

| Profile | Claim label | Validated meaning |
| --- | --- | --- |
| RF=2 `best-effort` | `controlled-best-effort-demo` | Development/TestOps recovery demonstration. It proves the mounted app path, scoped primary stop, master promotion, CSI/pod recreate, and reader checksum for the gated bytes. It is not a quorum durability claim. |
| RF=3 `sync-quorum` | `beta-recovery` | Stage 1 durable mounted recovery target. It proves candidate promotion only after the sync ACK frontier is covered, single-primary authority publication, CSI/pod recreate re-stage to the promoted frontend, and post-failure reader checksum. |

Stage 1 recovery still uses CSI/node reattach through pod recreate. It does not
claim transparent in-place I/O continuation. Transparent host-path switching
for replicated volumes is withdrawn in v1.1.4 (see below).

Reserved Stage 2 claim profile:

| Profile | Claim label | Validation status |
| --- | --- | --- |
| RF=3 `sync-quorum` + iSCSI ALUA | `stage2-iscsi-alua-multipath` | Withdrawn in v1.1.4 (see below). Was reserved for the dm-multipath path where the mounted workload stays in place and recovery is proven through ALUA path-state evidence plus a post-failure data check. It is not valid with `best-effort`; the close gate must prove it before it becomes an external recovery claim. |

#### Stage 2 iSCSI ALUA / dm-multipath Mounted Failover (withdrawn in v1.1.4)

**Withdrawn for replicated volumes in v1.1.4.** After an unplanned failover, a guest that continues on the promoted
replica can silently lose writes it saw complete after its last flush: under `best_effort` always, under the sync
modes a small in-flight window. Do not rely on mounted failover for unplanned loss: stop the workload and let the
filesystem recover. The CSI driver refuses `--stage2-multipath` and skips `--nvme-reconnect-owner` for volumes whose
`replicationFactor` is not 1; the chart refuses `stage2Multipath.enabled` and `csiNode.nvmeReconnect.enabled` with
`storageClass.replicationFactor` above 1; `sw-block ops generate-helm-values` refuses `--stage2-multipath` with
`--replication-factor` above 1. Do not build host multipath across a volume's replica targets by hand either: every
replica presents the same device identity, so the host joins them as one disk. A host-built NVMe/RDMA session that
stays connected reopens the promoted replica's backend within about 5 s and continues without an error to the guest;
disconnect it after an unplanned failover. The CSI driver never logs out or disconnects a replicated volume's
sessions or paths when it stages one, also not after a failed stage. A fresh stage reuses one to exactly the
published address and fails with `FailedPrecondition` beside any other until you stop what uses it and disconnect it
(`nvme disconnect -n <NQN>` or `iscsiadm -m node -T <IQN> --logout`); kubelet then retries the stage. A stage retry
on a volume that is already mounted checks the target it was staged with, not the new published address: with one
live path to the old replica it succeeds, so it does not tell you the volume moved. A volume whose
context has no `replicationFactor` (created before the CSI driver wrote that key) is treated as replicated and refused
multipath. Planned mounted moves for replicated volumes return in v1.2. The rest of
this section describes the withdrawn lab contract.

Stage 2 is the transparent mounted-host-path recovery line. It is different
from Stage 1: the workload pod is not recreated, CSI does not re-stage the
volume, and the Linux host must keep one dm-multipath device online while ALUA
path state moves from the failed primary path to the promoted path.

The validated Stage 2 contract is:

```text
protocol=iscsi
host_multipath=dm-multipath
ack_profile=sync-quorum
claim_profile=stage2-iscsi-alua-multipath
replication=RF3
recovery=mounted workload verifies data without pod recreate
```

Host prerequisites for this path:

```text
iscsiadm present
multipath present
sg_rtpg or equivalent RTPG reader present
sg_inq present
kernel modules: iscsi_tcp, dm_multipath, scsi_dh_alua
udev device state available under /run/udev
```

The support bundle must show:

```text
pod_recreate_used=false
transparent_failover_claimed=true
before_primary_replica=<rN>
promoted_replica=<rM>
post_failure_primary_count=1
old_primary_stale_io_success_count=0
data_check_after_failover=mounted_workload_checksum_passed
bounded_waits=pass
```

Host-path evidence must include one shared iSCSI IQN with multiple portals, one
dm-multipath device with multiple paths, and RTPG/ALUA state showing the
primary path changed after promotion. A recovery that only succeeds after pod
recreate belongs to Stage 1 and must not be reported as Stage 2.

Stage 2 still does not claim node loss, NVMe ANA Kubernetes recovery, Windows
MPIO, broad distro compatibility, performance/RTO SLOs, or automatic
repair/rebuild/failback.

#### Stage 3 Node-Loss Survival Gate

Stage 3 is the Kubernetes node-loss recovery line. It is different from Stage
2: the first node-loss close uses CSI/pod recreate reattach, not transparent
mounted I/O continuation. The storage control plane must promote a surviving
RF=3 `sync-quorum` replica, and the replacement pod must attach to the promoted
non-loopback frontend on a surviving Kubernetes node.

The active gate contract is:

```text
protocol=iscsi
replication=RF3
ack_profile=sync-quorum
frontends=non-loopback
topology=3 Kubernetes nodes; physical-host/fault-domain sharing disclosed
failure=controlled primary Kubernetes node loss or equivalent node isolation
recovery=CSI/pod recreate reattach to surviving promoted frontend
transparent_failover_claimed=false
node_loss_recovery_claimed=true
```

The current lab validation is TCP/iSCSI over the LAN (`192.168.1.x`). It does
not use the RoCE/RDMA fabric (`10.0.0.x`), and it does not support NVMe/RDMA or
performance claims.

The support bundle must show:

```text
node-loss-recovery-summary.txt
replicas_on_distinct_nodes=true
frontends_non_loopback=true
before_primary_replica=<rN>
before_primary_node=<node-a>
failed_replica=<same rN>
failed_node=<same node-a>
promoted_replica=<rM>
promoted_replica_node=<node-b>
post_failure_primary_count=1
before_publish_target_frontend=<node-a-ip:port>
after_publish_target_frontend=<node-b-ip:port>
pod_recreate_used=true
transparent_failover_claimed=false
node_loss_recovery_claimed=true
data_check_after_node_loss=reader_checksum_passed
old_primary_stale_io_success_count=0
bounded_waits=pass
physical_host_loss_claimed=false
```

This gate does not claim transparent node-loss, NVMe ANA node-loss, arbitrary
network partition tolerance, rebuild/failback, RTO/SLO, or production HA
outside the tested topology. If three Kubernetes nodes share fewer physical
machines, the report must keep `physical_host_loss_claimed=false`; that is a
Kubernetes-node-loss proof, not a full physical-host-loss proof.

#### RF=2 Mounted Failover Status

RF=2 Kubernetes lifecycle has three validated alpha boundaries:

1. On the default single-logical-server alpha topology, an RF=2 PVC is refused
   safely. The PVC may bind, but the product must not launch a partial
   one-replica `blockvolume` and call it healthy.
2. On the development/TestOps two-logical-server alpha topology, the mounted
   app path can write and read through an RF=2 PVC while inventory sees two
   generated replicas. Controlled primary failure is still a safe-refusal path
   when the peer replica is not promotion-ready.
3. On the same development/TestOps topology with `ack_profile=best-effort` and
   `claim_profile=controlled-best-effort-demo`, controlled primary failure can
   promote a ready peer and recover through CSI/pod recreate with a reader
   checksum. This is a demo profile only; it must not be described as quorum
   HA.

The safe-refusal behavior remains valid when the peer is not promotion-ready:

```text
writer writes and verifies data
before-failure inventory identifies primary=r1
r2 is visible but not promotion-ready
r1 blockvolume is stopped in a scoped way
product emits failover_status: refused
data_check_after_failover=not_claimed
reason=candidate_not_ready_for_primary
```

The product must not start a replacement reader and claim checksum recovery
unless a separate gate proves a ready candidate, authority movement, and
reattach/readback.

Default single-logical-server refusal shape:

The supported operator check is inventory:

```text
inventory_status: unhealthy
volume: ... rf=2 desired=2 observed=0 ...
issues:
- volume ... generated_deployment_missing
- volume ... observed_replicas=0 desired_replicas=2
- volume ... replica_slot_missing=unknown
```

That means the product preserved the requested RF=2 intent and refused to create
an unsafe partial failover topology. It is not a recovery success; it is an
honest safe-refusal state.

For development and TestOps only, the alpha installer can opt into two logical
Seaweed Block server identities on the same Kubernetes node:

```bash
SW_BLOCK_ALPHA_LOGICAL_SERVERS=2 \
SW_BLOCK_ALPHA_EXPECTED_SLOTS_PER_VOLUME=2 \
  bash scripts/install-k8s-alpha.sh "$PWD"
```

This is a placement/failover-lab shape, not a node-failure HA shape. The
generated `blockvolume` pods are scheduled to the same Kubernetes node, while
their `server_id`s, data/control ports, frontend ports, and status ports remain
distinct. It is useful for proving replica placement and process-level failover
mechanics before broad multi-node scheduling exists.

In that two-logical-server shape, the currently validated RF=2 primary-failure
safe-refusal evidence is:

```text
failover_status: refused
ack_profile: best-effort
failure_class=primary-blockvolume-controlled-stop
before_primary_replica=r1
failed_replica=r1
candidate_ready=false
candidate_evidence=replica: ... replica=r2 ... replication=not_ready ...
data_check_after_failover=not_claimed
reason=candidate_not_ready_for_primary
target_ready_replicas=0
after_issue_evidence=- volume ... replica_degraded=...
```

Read this as: the writer path worked before the failure; the primary stop was
scoped and observable; the peer was not ready to become primary; recovery was
not claimed.

The RF=2 controlled recovery demo shape, when the peer is promotion-ready, is:

```text
ack_profile: best-effort
claim_profile=controlled-best-effort-demo
failover_status: promotion_pending -> promoted
data_check_after_failover: pending_reader -> reader_checksum_passed
reader_verified: true
```

Read this as: the exact gated demo bytes were recovered after promotion and
pod recreate. Do not read it as a sync-quorum or sync-all durability guarantee.

#### RF=3 Sync-Quorum Mounted Recovery Status

RF=3 `sync-quorum` is the Stage 1 beta-facing durable recovery profile. The
validated path is:

```text
writer writes and verifies data
inventory identifies primary=r1 and promotion-ready candidate=r2
candidate frontier covers the required sync ACK frontier
r1 blockvolume is stopped in a scoped way
master publishes r2 as the only primary
CSI/node re-stages the recreated pod to r2's frontend
reader verifies /data/demo.bin after failure
```

The expected recovery marker is:

```text
ack_profile: sync-quorum
claim_profile=beta-recovery
failover_status: promotion_pending -> promoted
before_primary_replica=r1
failed_replica=r1
promoted_replica=r2
frontier_covered=true
post_failure_primary_count=1
data_check_after_failover: pending_reader -> reader_checksum_passed
reader_verified=true
```

This is a Stage 1 Kubernetes mounted recovery claim, not a transparent
multipath claim. The reader succeeds after pod recreate / CSI re-stage, not by
continuing in-place I/O through the original mounted path.

If no volume identity was reached, record that explicitly:

```text
ops-status-unavailable: no volume id/status address reached
```

Then attach the install/demo artifact directory anyway. The failure is then in
install, PVC binding, or blockvolume generation rather than replica status.

### Replacing A Replica

In v1.1.4, a replica whose missed writes are still in the primary's log can be
caught up, when the gap is detected and the catch-up is not interrupted (a
catch-up cut short can leave the replica not ready, a
[v1.1.4 known issue](releases/v1.1.4.md#known-issue-a-replica-whose-catch-up-was-cut-short-can-stay-not-ready-replicated-volumes-preview)). Past that it needs a rebuild, and the default recovery mode refuses
rebuilds: the replica stays degraded (`RebuildRefused: "legacy_rebuild_refused"`
in the primary's `/status/peers`). Replace a replica only with the workload
stopped and `--recovery-mode dual-lane` on the primary and its replicas, by the
[replacement procedure](releases/v1.1.4.md#known-issue-replacing-a-replica-replicated-volumes-preview),
including its single-block trigger. A dual-lane rebuild connects to each
replica's data port + 1, so the primary must reach that port as well as the
data port. A replica whose data differs from the
primary's is not recovered in this release: keep its data directory and report
it.

Through v1.1.3, a replica removed and added back with its older data directory
reported `unhealthy_reason=rebuild_retained_base` and was recovered by wiping
its data directory and adding it back. That is not a procedure for v1.1.4.

## 9. Retry After Interruption

If a run is interrupted, use the alpha uninstall before retrying:

```bash
bash scripts/uninstall-k8s-alpha.sh "$PWD"
```

Then verify the retry boundary:

```bash
kubectl -n default get pvc sw-block-demo-pvc
kubectl -n kube-system get deploy -l app=sw-blockvolume
sudo iscsiadm -m session
```

Expected:

```text
Error from server (NotFound): persistentvolumeclaims "sw-block-demo-pvc" not found
No resources found in kube-system namespace.
iscsiadm: No active sessions.
```

Then rerun:

```bash
bash scripts/run-alpha-app-demo.sh "$PWD"
```

## 10. Full Alpha Uninstall

```bash
bash scripts/uninstall-k8s-alpha.sh "$PWD"
```

This removes the alpha stack and the demo PVC-scoped generated workload. It
does not claim broad uninstall safety and it does not automatically erase all
persistent state under `/var/lib/sw-block/`.

If you need a clean lab, inspect retained state first and remove it only when
you know no other run owns it:

```bash
sudo find /var/lib/sw-block -maxdepth 3 -type f -o -type d
```

## 11. What To Report

For a useful issue report, include:

- the command that failed,
- `/tmp/sw-block-alpha-build/alpha-images.env`,
- the latest `/tmp/sw-block-app-demo-*` directory,
- `/tmp/sw-block-inventory` if inventory was collected,
- `status-durable-after-blockvolume-restart.json` when using the durable
  restart path,
- whether `sudo iscsiadm -m session` shows any active Seaweed Block session,
- any explicit `ops-status-unavailable` marker.
