# SeaweedFS kernel VFS on Kubernetes

A kernel filesystem can't run "inside" a container — the module loads into the
**host** kernel and the mount lives in the **host** mount namespace. So the
SeaweedFS VFS is deployed as a **privileged node DaemonSet** (as a CSI
node plugin): on each node it loads `seaweedvfs.ko`, runs the `sw-kd`
daemon, and mounts the filesystem under a **Bidirectional-propagation** hostPath
that propagates back to the host and into app pods. **Skeleton** — review the
security posture and wire image build/push before production.

## How it fits together

```
 node:
   seaweedvfs.ko (host kernel)  <— DaemonSet modprobe's it
        │ /dev/seaweedvfs
   sw-kd daemon (in the DaemonSet pod) ── gRPC ──> SeaweedFS filer
        │ mount -t seaweedvfs none /var/lib/seaweedfs-vfs/mnt   (Bidirectional)
        ▼
   host:/var/lib/seaweedfs-vfs/mnt   ── HostToContainer ──>  app pods (/data)
```

## Files

- `Dockerfile` — node-agent image: `sw-kd` + module/mount tooling + `entrypoint.sh`.
- `entrypoint.sh` — load module → start daemon → mount; keeps the mount across pod
  restarts (the new daemon takes it over), tears down only if `UNMOUNT_ON_EXIT=1`.
- `daemonset.yaml` — Namespace + ConfigMap (set `FILER`) + the DaemonSet.
- `example-app.yaml` — a pod consuming the mount via `HostToContainer`.

## Prerequisite: the module on each node

The DaemonSet loads the module from the host's `/lib/modules`, so **each node
must have `seaweedvfs.ko` available** — install `seaweedfs-vfs-dkms` (or a
precompiled `seaweedfs-vfs-kmod-<kver>`) on the node image. Alternatively, for a
pinned-kernel cluster, bake a matching `.ko` into this image (`COPY seaweedvfs.ko
/opt/seaweedvfs/` — see the Dockerfile) and the entrypoint will `insmod` it.

## Deploy

```bash
docker build -f seaweed-vfs/packaging/k8s/Dockerfile -t <registry>/seaweedfs-vfs:0.1.2 .   # context = the repository
docker push <registry>/seaweedfs-vfs:0.1.2

# edit daemonset.yaml: set the image and FILER
kubectl apply -f seaweed-vfs/packaging/k8s/daemonset.yaml
kubectl apply -f seaweed-vfs/packaging/k8s/example-app.yaml
kubectl exec seaweed-consumer -- ls -la /data
```

## Notes & caveats

- **Privileged is required.** Kubernetes only allows `mountPropagation:
  Bidirectional` (how the mount reaches the host) in **privileged** containers —
  dropping it fails pod admission. It also needs `CAP_SYS_MODULE` (modprobe) and
  host `/dev` + `/lib/modules`.
- **Bidirectional propagation** must be enabled in the kubelet (it is by default).
  App pods use `HostToContainer` on the same host path.
- **Mount survives pod restarts** by design: the old daemon saves unsynced writes
  before it stops, and the new one takes the mount over. File operations in
  between fail with `ENOTCONN`. The save has `terminationGracePeriodSeconds` (300)
  to finish, and what is left then is lost: raise it if a node can hold more
  unsynced data than it uploads in that time. Full teardown leaves the mount;
  set `UNMOUNT_ON_EXIT=1` (env) to unmount on stop.
- **TLS and JWT**: for a cluster with a `security.toml`, mount the file and the
  certificates it names into the pod, the file at `/etc/seaweedfs/security.toml`.
- **Ordering**: app pods should wait for the mount (the example uses an
  initContainer) since the node agent may mount slightly after node boot.
- **Not a CSI driver.** This exposes one shared node mount via hostPath. Dynamic
  per-PVC provisioning would need a thin CSI driver on top — a natural follow-up.
