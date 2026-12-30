#!/bin/sh
# Entrypoint for the SeaweedFS kernel-VFS node DaemonSet.
#
# A kernel filesystem can't live "inside" a container — the module loads into the
# host kernel and the mount lives in the host mount namespace. So this runs
# privileged and uses a Bidirectional-propagation hostPath: it loads the module,
# starts the sw-kd daemon, and mounts seaweedvfs under MNT, which then propagates
# back to the host (and into app pods that hostPath-mount the same path with
# HostToContainer propagation).
#
# Env:
#   FILER             filer gRPC address host:port  (required)
#   MNT               mount path (under the Bidirectional volume)
#                     default /var/lib/seaweedfs-vfs/mnt
#   UNMOUNT_ON_EXIT   1 to umount on shutdown; default keep mounted so a daemon
#                     restart is transparent (the kernel reconnects the new daemon)
#   SWKD_ARGS         extra sw-kd flags (e.g. --io-uring)
set -eu

die() { echo "entrypoint: $*" >&2; exit 1; }
: "${FILER:?set FILER=host:18888}"
MNT="${MNT:-/var/lib/seaweedfs-vfs/mnt}"

# 1. Load the module. Prefer the host's module (hostPath /lib/modules); fall back
#    to a .ko baked into the image at /opt/seaweedvfs (pinned-kernel clusters).
if ! modprobe seaweedvfs 2>/dev/null; then
  if [ -f /opt/seaweedvfs/seaweedvfs.ko ]; then
    insmod /opt/seaweedvfs/seaweedvfs.ko || true
  fi
fi
i=0
while [ ! -e /dev/seaweedvfs ] && [ "$i" -lt 50 ]; do i=$((i + 1)); sleep 0.1; done
[ -e /dev/seaweedvfs ] || {
  echo "ERROR: seaweedvfs module not loaded on node (kernel $(uname -r))." >&2
  echo "       Install the seaweedfs-vfs-dkms / seaweedfs-vfs-kmod-<kver> package" >&2
  echo "       on the node, or bake a matching .ko into this image." >&2
  exit 1
}

# 2. Start the daemon and wait for it to attach to the device.
# shellcheck disable=SC2086
sw-kd --filer "$FILER" ${SWKD_ARGS:-} &
SWKD=$!
i=0
while ! fuser /dev/seaweedvfs >/dev/null 2>&1 && [ "$i" -lt 100 ]; do
  kill -0 "$SWKD" 2>/dev/null || die "sw-kd exited before attaching to the device"
  i=$((i + 1)); sleep 0.1
done

# 3. Mount (Bidirectional propagation carries it to the host + app pods). Check
#    /proc/mounts, not `mountpoint` — the latter stat()s the FS and would hang if
#    a previous mount was left without a daemon serving it.
mkdir -p "$MNT"
if grep -q " $MNT " /proc/mounts; then
  echo "already mounted at $MNT — reattached daemon (transparent restart)"
else
  mount -t seaweedvfs none "$MNT"
  echo "mounted SeaweedFS at $MNT (filer $FILER)"
fi

# 4. Shutdown: stop the daemon; keep the mount unless asked to tear it down, so a
#    pod restart doesn't disrupt consumers.
term() {
  if [ "${UNMOUNT_ON_EXIT:-0}" = 1 ]; then
    echo "unmounting $MNT"
    umount "$MNT" 2>/dev/null || umount -l "$MNT" 2>/dev/null || true
  fi
  # It saves unsynced writes before it exits.
  kill "$SWKD" 2>/dev/null || true
  wait "$SWKD" || true
  exit 0
}
trap term TERM INT

# 5. Supervise the daemon; if it dies unexpectedly, exit so k8s restarts the pod.
#    Handle wait's status explicitly — under `set -e` a bare `wait` would abort
#    before logging.
if ! wait "$SWKD"; then
  echo "sw-kd exited with error" >&2
fi
echo "sw-kd exited — restarting pod" >&2
exit 1
