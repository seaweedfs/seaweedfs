#!/usr/bin/env bash
#
# NFS-export integration test for the seaweedvfs *kernel module*. It stands up a
# self-contained cluster, mounts seaweedvfs, re-exports that mount over knfsd,
# loopback-mounts it as an NFS client, and then exercises the export:
#
#   1. weed mini (master+volume+filer).
#   2. modprobe/insmod seaweedvfs + run sw-kd, then `mount -t seaweedvfs`.
#   3. Run posix_itest.sh on it, then exportfs the mount (fsid=0 => the NFSv4 export root).
#   4. mount -t nfs 127.0.0.1:/  (loopback NFSv4 client).
#   5. Run the POSIX smoke suite (posix_itest.sh) *through* the NFS mount — every
#      op now flows knfsd -> seaweedvfs, exercising encode_fh / fh_to_dentry.
#   6. A focused file-handle check: drop the server's dentry/inode cache and
#      re-read a file through NFS, forcing fh_to_dentry to re-walk the path.
#
# Why this is the NFS "use case": a knfsd export is the strongest test of the
# export_operations, because every NFS request the client makes arrives at the
# server as a *file handle* that fh_to_dentry must turn back into a dentry — for
# a path-addressed fs with no inode->path map, that is the whole ballgame.
#
# Prerequisites (a kernel-test box, run as root / via sudo): weed in $PATH, a
# built sw-kd (or cargo to build it), kernel headers to build seaweedvfs.ko if it
# is not already installed, and an NFS server (nfs-kernel-server / nfs-utils:
# exportfs, rpc.nfsd, mount.nfs). If the NFS server cannot be brought up the test
# SKIPs (exit 0) rather than failing, so it is a no-op on boxes without NFS.
#
# Usage:
#   sudo tests/nfs_export.sh
#   sudo NFS_VERS=4.1 tests/nfs_export.sh    # pin the NFS protocol version
set -uo pipefail
PATH="$PATH:/usr/sbin:/sbin"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VFS_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

WEED_BIN="${WEED_BIN:-weed}"
SW_KD_BIN="${SW_KD_BIN:-${VFS_ROOT}/target/release/sw-kd}"
KO="${KO:-${VFS_ROOT}/kernel/seaweedvfs.ko}"
NFS_VERS="${NFS_VERS:-4.2}"

WORK_DIR="${WORK_DIR:-$(mktemp -d /tmp/sw-vfs-nfs.XXXXXX)}"
MOUNT_DIR="${MOUNT_DIR:-${WORK_DIR}/swfs}"   # the seaweedvfs (server) mount
NFS_DIR="${NFS_DIR:-${WORK_DIR}/nfs}"        # the loopback NFS client mount
DATA_DIR="${DATA_DIR:-${WORK_DIR}/data}"
LOG_DIR="${LOG_DIR:-${WORK_DIR}/logs}"
FILER_PORT="${FILER_PORT:-28890}"
FILER_GRPC_PORT="$((FILER_PORT + 10000))"
FILER_GRPC="127.0.0.1:${FILER_GRPC_PORT}"

if [[ ${EUID:-$(id -u)} -ne 0 ]]; then
  echo "nfs_export: must run as root (knfsd setup needs it); re-run with sudo" >&2
  exit 2
fi

skip() { echo "SKIP: nfs_export ($1)"; exit 0; }

# A real failure must not leave the box wedged, so cleanup tears everything down
# in reverse order and is resilient to half-built state.
mini_pid=""; swkd_pid=""
mounted_nfs=0; exported=0; mounted_swfs=0; loaded_ko=0
cleanup() {
  set +e
  [[ "${mounted_nfs}" == 1 ]] && umount "${NFS_DIR}" 2>/dev/null || umount -f "${NFS_DIR}" 2>/dev/null
  # Unexport AND flush (-f): knfsd's export cache pins dentries on the exported
  # mount past exportfs -u, which would make the umount below go lazy and leave
  # the module refcounted (rmmod fails silently). The flush drops those refs.
  if [[ "${exported}" == 1 ]]; then
    exportfs -u "127.0.0.1:${MOUNT_DIR}" 2>/dev/null
    exportfs -f 2>/dev/null
  fi
  # Unmount while the daemon is still alive so in-flight ops complete cleanly.
  # nfsd releases its v4 state / export-cache pins asynchronously after the
  # client unmount + flush above, so retry the plain umount for a few seconds
  # before falling back to -l (a lazy detach leaves the module refcounted).
  if [[ "${mounted_swfs}" == 1 ]]; then
    for _ in 1 2 3 4 5 6 7 8; do
      umount "${MOUNT_DIR}" 2>/dev/null && break
      sleep 1
    done
    mountpoint -q "${MOUNT_DIR}" 2>/dev/null && umount -l "${MOUNT_DIR}" 2>/dev/null
  fi
  [[ -n "${swkd_pid}" ]] && { kill -TERM "${swkd_pid}" 2>/dev/null; wait "${swkd_pid}" 2>/dev/null; }
  # The daemon's device release (and any lazy-detached mount) can land a beat
  # later; retry so the box is left with the module actually unloaded.
  if [[ "${loaded_ko}" == 1 ]]; then
    for _ in 1 2 3 4 5; do
      rmmod seaweedvfs 2>/dev/null && break
      sleep 1
    done
  fi
  [[ -n "${mini_pid}" ]] && { kill -TERM "${mini_pid}" 2>/dev/null; wait "${mini_pid}" 2>/dev/null; }
  [[ -n "${WORK_DIR:-}" && "${WORK_DIR}" != "/" ]] && rm -rf "${WORK_DIR}"
}
trap cleanup EXIT INT TERM

mkdir -p "${MOUNT_DIR}" "${NFS_DIR}" "${DATA_DIR}" "${LOG_DIR}"

command -v "${WEED_BIN}" >/dev/null 2>&1 || skip "weed not in PATH"
command -v exportfs >/dev/null 2>&1 || skip "exportfs not installed (no nfs-kernel-server)"
command -v mount.nfs >/dev/null 2>&1 || command -v mount.nfs4 >/dev/null 2>&1 \
  || skip "mount.nfs not installed (no nfs client)"

# ---- 1. kernel module ------------------------------------------------------
# A previous run can leave the module loaded at refcount 0 (nfsd's filecache
# drops its last pin on its own gc schedule, past cleanup's retry window).
# Replace an unused leftover so this run always tests the freshly built .ko.
grep -qw seaweedvfs /proc/filesystems 2>/dev/null && rmmod seaweedvfs 2>/dev/null
if ! grep -qw seaweedvfs /proc/filesystems 2>/dev/null; then
  # Always (re)build the tree's .ko — this is a regression test of THIS
  # checkout's source, and an existing seaweedvfs.ko may be output from an
  # older revision (make is incremental: unchanged sources are a no-op). An
  # installed (dkms/kmod-package) module is only a loud last resort.
  echo "==> Building seaweedvfs.ko"
  make -C "${VFS_ROOT}/kernel" >"${LOG_DIR}/kbuild.log" 2>&1 \
    || { echo "kernel module build failed (see below)"; tail -n 40 "${LOG_DIR}/kbuild.log";
         # A leftover .ko from an older revision must not be insmod'ed silently.
         rm -f "${KO}"; }
  if [[ -f "${KO}" ]] && insmod "${KO}" 2>/dev/null; then
    :
  elif modprobe seaweedvfs 2>/dev/null; then
    echo "WARNING: testing the INSTALLED seaweedvfs module (tree build unavailable)"
  else
    echo "no seaweedvfs module available (build failed and modprobe found none)"
    exit 1
  fi
  loaded_ko=1
fi
[[ -c /dev/seaweedvfs ]] || skip "/dev/seaweedvfs missing after load (udev?)"

# ---- 2. sw-kd daemon -------------------------------------------------------
if [[ ! -x "${SW_KD_BIN}" ]]; then
  command -v cargo >/dev/null 2>&1 || skip "sw-kd not built and cargo unavailable"
  echo "==> Building sw-kd"
  (cd "${VFS_ROOT}" && cargo build --release -p sw-kd) || exit 1
fi

echo "==> Starting weed mini (filer grpc ${FILER_GRPC_PORT})"
"${WEED_BIN}" mini -dir="${DATA_DIR}" -ip=127.0.0.1 -filer.port="${FILER_PORT}" \
  -s3=false -webdav=false -admin.ui=false >"${LOG_DIR}/mini.log" 2>&1 &
mini_pid=$!
for _ in $(seq 1 120); do
  # ss, not bash's /dev/tcp: Debian/Ubuntu builds disable net redirections.
  ss -tln 2>/dev/null | grep -q ":${FILER_GRPC_PORT} " && break
  kill -0 "${mini_pid}" 2>/dev/null || { echo "weed mini exited early"; tail -n 80 "${LOG_DIR}/mini.log"; exit 1; }
  sleep 0.5
done

echo "==> Starting sw-kd (filer ${FILER_GRPC})"
RUST_LOG="${SWKD_LOG:-warn}" "${SW_KD_BIN}" --filer "${FILER_GRPC}" \
  >"${LOG_DIR}/swkd.log" 2>&1 &
swkd_pid=$!
# The kernel mount needs a daemon attached to the device first (see mount.seaweedvfs).
for _ in $(seq 1 100); do
  fuser /dev/seaweedvfs >/dev/null 2>&1 && break
  kill -0 "${swkd_pid}" 2>/dev/null || { echo "sw-kd exited early"; tail -n 80 "${LOG_DIR}/swkd.log"; exit 1; }
  sleep 0.1
done

echo "==> Mounting seaweedvfs at ${MOUNT_DIR}"
# -i: do the raw mount syscall, bypassing /sbin/mount.seaweedvfs (we already
# started the daemon by hand and don't want it driving systemd).
mount -i -t seaweedvfs none "${MOUNT_DIR}" || { echo "mount -t seaweedvfs failed"; exit 1; }
mounted_swfs=1
ls "${MOUNT_DIR}" >/dev/null || { echo "seaweedvfs mount unusable"; exit 1; }

echo "==> Running posix_itest.sh on the kernel mount"
if ! bash "${SCRIPT_DIR}/posix_itest.sh" "${MOUNT_DIR}"; then
  echo "FAIL: posix_itest on the kernel mount reported failures"
  exit 1
fi

echo "==> O_SYNC writes are saved before the file is closed"
if ! python3 - "${MOUNT_DIR}/synced" "http://127.0.0.1:${FILER_PORT}/synced" <<'PY'
import os, sys, urllib.request
fd = os.open(sys.argv[1], os.O_WRONLY | os.O_CREAT | os.O_SYNC)
os.write(fd, b"synced")
got = urllib.request.urlopen(sys.argv[2]).read()
sys.exit(0 if got == b"synced" else f"the filer has {got}")
PY
then
  echo "FAIL: an O_SYNC write was not saved"
  exit 1
fi

echo "==> An append goes after what another client appended"
if ! python3 - "${MOUNT_DIR}" "http://127.0.0.1:${FILER_PORT}" <<'PY'
import os, sys, time, urllib.request
mnt, filer = sys.argv[1:]
def put(name, data):
    urllib.request.urlopen(urllib.request.Request(f"{filer}/{name}", data, method="PUT")).read()
def cat(name):
    with open(f"{mnt}/{name}", "rb") as f:
        return f.read()
with open(f"{mnt}/marker", "wb") as f:
    f.write(b"old")
assert cat("marker") == b"old"
fd = os.open(f"{mnt}/log", os.O_WRONLY | os.O_CREAT | os.O_APPEND)
os.write(fd, b"one")
os.fsync(fd)
put("log?op=append", b"two")
# The mount hears of changes in their order. Asking for the size of the log
# would refresh it.
put("marker", b"new")
while cat("marker") != b"new":
    time.sleep(0.1)
os.write(fd, b"three")
os.close(fd)
got = cat("log")
sys.exit(0 if got == b"onetwothree" else f"the log has {got}")
PY
then
  echo "FAIL: an append went over that of another client"
  exit 1
fi

# ---- 3. NFS server + export ------------------------------------------------
modprobe nfsd 2>/dev/null || true
mountpoint -q /proc/fs/nfsd 2>/dev/null || mount -t nfsd nfsd /proc/fs/nfsd 2>/dev/null || true
# Bring nfsd up: prefer the distro service, else start threads directly.
if command -v systemctl >/dev/null 2>&1 && systemctl start nfs-server 2>/dev/null; then
  :
elif command -v rpc.nfsd >/dev/null 2>&1; then
  rpc.nfsd 8 2>/dev/null || true
  command -v rpc.mountd >/dev/null 2>&1 && { pgrep -x rpc.mountd >/dev/null 2>&1 || rpc.mountd 2>/dev/null || true; }
fi
# Confirm nfsd is actually listening before we depend on it.
grep -q . /proc/fs/nfsd/versions 2>/dev/null || skip "nfsd not available on this host"

# fsid=0 makes the seaweedvfs mount the NFSv4 export root; no_root_squash so the
# test (root) keeps its identity; insecure allows loopback's high source ports.
EXPORT_OPTS="rw,fsid=0,no_subtree_check,no_root_squash,insecure,sync"
echo "==> Exporting ${MOUNT_DIR} (${EXPORT_OPTS})"
exportfs -o "${EXPORT_OPTS}" "127.0.0.1:${MOUNT_DIR}" \
  || skip "exportfs refused the mount (kernel lacks export support?)"
exported=1

# ---- 4. loopback NFS client mount ------------------------------------------
echo "==> NFS-mounting 127.0.0.1:/ at ${NFS_DIR} (vers=${NFS_VERS})"
# soft+short timeo so a server-side hang fails the test instead of blocking.
# actimeo=1: the client's attribute cache (acdirmin defaults to 30s for
# directories) would otherwise satisfy stat() from cache far longer than the
# handle-staleness retry loops below, hiding server-side re-resolution.
if ! mount -t nfs -o "vers=${NFS_VERS},proto=tcp,soft,timeo=50,retrans=2,actimeo=1" \
     "127.0.0.1:/" "${NFS_DIR}" 2>"${LOG_DIR}/nfsmount.log"; then
  echo "nfs mount failed:"; cat "${LOG_DIR}/nfsmount.log"
  skip "could not establish a loopback NFS mount"
fi
mounted_nfs=1
mountpoint -q "${NFS_DIR}" || { echo "NFS mount did not come up"; exit 1; }

rc=0

# ---- 5. POSIX suite through NFS --------------------------------------------
echo "==> Running posix_itest.sh through the NFS mount"
if ! bash "${SCRIPT_DIR}/posix_itest.sh" "${NFS_DIR}"; then
  echo "FAIL: posix_itest over NFS reported failures"
  rc=1
fi

# ---- 6. file-handle round-trip across a server cache drop ------------------
# Write via NFS, drop the *server's* dentry/inode cache, then re-read via NFS.
# The re-read arrives as a bare file handle, so the server must reconstruct the
# dentry purely from the encoded path (encode_fh -> fh_to_dentry path walk).
echo "==> Checking NFS file-handle stability across a server cache drop"
hf="${NFS_DIR}/handle_probe.$$"
echo "seaweed-nfs-handle" > "${hf}" 2>/dev/null
if [[ -w /proc/sys/vm/drop_caches ]]; then
  sync
  echo 3 > /proc/sys/vm/drop_caches 2>/dev/null || true
fi
if [[ "$(cat "${hf}" 2>/dev/null)" == "seaweed-nfs-handle" ]]; then
  echo "PASS: file handle re-resolved after cache drop"
else
  echo "FAIL: file unreadable via NFS after server cache drop (fh_to_dentry)"
  rc=1
fi
# A subdir + readdir round-trip exercises a multi-component handle path.
sub="${NFS_DIR}/hdir.$$"
if mkdir "${sub}" 2>/dev/null && : > "${sub}/leaf" 2>/dev/null \
   && [[ "$(ls "${sub}")" == "leaf" ]]; then
  echo "PASS: nested dir handle + readdir over NFS"
else
  echo "FAIL: nested dir/readdir over NFS"
  rc=1
fi
rm -rf "${hf}" "${sub}" 2>/dev/null

# Drop the server's dentry/inode caches so the NEXT use of an NFS handle must
# go through fh_to_dentry from scratch (walk the encoded path -> miss ->
# SWVFS_OP_RESOLVE upcall into the daemon's forwarding index).
drop_server_caches() {
  sync
  [[ -w /proc/sys/vm/drop_caches ]] && echo 3 > /proc/sys/vm/drop_caches 2>/dev/null || true
}

# Read from an open fd, retrying while the daemon's subscription follower
# catches up with the rename (the index write is asynchronous to the mv). A
# failed read consumes no bytes, so retrying the same fd is safe.
read_fd_retry() { # <fd> -> stdout: content
  local fd="$1" data="" i
  for i in $(seq 1 15); do
    drop_server_caches
    if data="$(cat <&"${fd}" 2>/dev/null)" && [[ -n "${data}" ]]; then
      printf '%s' "${data}"
      return 0
    fi
    sleep 1
  done
  return 1
}

# ---- 7. handle survives a FILE rename (fwd record) --------------------------
# Hold the file open via NFS, rename it on the seaweedvfs (server) mount, drop
# caches, then read through the still-open descriptor: the NFS client reuses
# the file HANDLE, whose encoded path is now stale — resolution must come from
# the daemon's fwd[inode] record (docs/nfs-stale-inode.md).
echo "==> Checking handle survives a file rename"
rf="rename_probe.$$"
echo "rename-me" > "${NFS_DIR}/${rf}"
exec 7<"${NFS_DIR}/${rf}"
mv "${MOUNT_DIR}/${rf}" "${MOUNT_DIR}/renamed_${rf}"
if [[ "$(read_fd_retry 7)" == "rename-me" ]]; then
  echo "PASS: open handle survived a file rename"
else
  echo "FAIL: handle went stale across a file rename (fwd index)"
  rc=1
fi
exec 7<&-
rm -f "${MOUNT_DIR}/renamed_${rf}" 2>/dev/null

# ---- 8. handle survives a DIRECTORY rename (redir record) -------------------
# Same trick one level down: the moved component is an ancestor directory, so
# resolution must expand the daemon's redir[old-prefix] record.
echo "==> Checking handle survives an ancestor-directory rename"
rd="rdir.$$"
mkdir "${NFS_DIR}/${rd}"
echo "deep" > "${NFS_DIR}/${rd}/leaf"
exec 8<"${NFS_DIR}/${rd}/leaf"
mv "${MOUNT_DIR}/${rd}" "${MOUNT_DIR}/moved_${rd}"
if [[ "$(read_fd_retry 8)" == "deep" ]]; then
  echo "PASS: open handle survived a directory rename"
else
  echo "FAIL: handle went stale across a directory rename (redir index)"
  rc=1
fi
exec 8<&-
rm -rf "${MOUNT_DIR}/moved_${rd}" 2>/dev/null

# ---- 9. directory handle: generation survives rename, rejects recreate ------
# A directory handle carries a 32-bit generation (the filer's stored inode,
# preserved across renames, fresh on recreate). Hold a dir open via NFS:
# after a server-side RENAME the handle must still resolve (redirect + same
# generation); after a server-side RECREATE at the original name it must go
# stale rather than silently serve the impostor directory.
echo "==> Checking directory handle generation"
gd="gendir.$$"
mkdir "${NFS_DIR}/${gd}"
if exec 6< "${NFS_DIR}/${gd}" 2>/dev/null; then
  stat_fd6() { stat -L /proc/self/fd/6 >/dev/null 2>&1; }
  # Rename server-side: the held handle must keep resolving (retry while the
  # NFS client's attribute cache expires and re-resolution kicks in).
  mv "${MOUNT_DIR}/${gd}" "${MOUNT_DIR}/moved_${gd}"
  ok=""
  for _ in $(seq 1 15); do
    drop_server_caches
    stat_fd6 && { ok=1; break; }
    sleep 1
  done
  if [[ -n "${ok}" ]]; then
    echo "PASS: dir handle survived a rename (generation matched)"
  else
    echo "FAIL: dir handle went stale across a rename (generation)"
    rc=1
  fi
  # Recreate at the ORIGINAL name: the old handle (renamed dir) still works,
  # but a handle for a DELETED+recreated dir must go stale. Re-open the moved
  # dir, then replace it server-side.
  exec 6<&-
  exec 6< "${NFS_DIR}/moved_${gd}"
  rm -rf "${MOUNT_DIR}/moved_${gd}"
  mkdir "${MOUNT_DIR}/moved_${gd}"
  stale=""
  for _ in $(seq 1 15); do
    drop_server_caches
    stat_fd6 || { stale=1; break; }
    sleep 1
  done
  if [[ -n "${stale}" ]]; then
    echo "PASS: dir handle went stale after recreate (generation mismatch)"
  else
    echo "FAIL: recreated directory silently satisfied a stale dir handle"
    rc=1
  fi
  exec 6<&-
else
  echo "SKIP: shell cannot hold a directory open"
fi
rm -rf "${MOUNT_DIR}/moved_${gd}" 2>/dev/null

# ---- 9a. a directory keeps its inode number through a rename ----------------
# An NFS client takes a handle whose inode number changed for a stale one, so a
# directory in use there has to show the same number under its new name. Renamed
# through the filer, as by another client, with nothing left in the caches.
echo "==> Checking directory inode numbers across a rename"
id="inodir.$$"
mkdir -p "${NFS_DIR}/${id}/sub"
echo "inside" > "${NFS_DIR}/${id}/sub/leaf"
number="$(stat -c %i "${NFS_DIR}/${id}/sub")"
if (
  cd "${NFS_DIR}/${id}/sub" || exit 1
  curl -sf -X POST "http://127.0.0.1:${FILER_PORT}/moved_${id}?mv.from=/${id}" >/dev/null || exit 1
  for _ in $(seq 1 15); do
    drop_server_caches
    [[ "$(cat leaf 2>/dev/null)" == "inside" && "$(stat -c %i .)" == "${number}" ]] && exit 0
    sleep 1
  done
  exit 1
) && [[ "$(stat -c %i "${MOUNT_DIR}/moved_${id}/sub")" == "${number}" ]]; then
  echo "PASS: a directory in use kept its inode number through a rename"
else
  echo "FAIL: directory inode number or handle lost across a rename"
  rc=1
fi
# What another client creates in the moved directory shows up in it.
curl -sf -X POST -F "file=@${LOG_DIR}/mini.log;filename=new" "http://127.0.0.1:${FILER_PORT}/moved_${id}/sub/" >/dev/null
seen=""
for _ in $(seq 1 10); do
  [[ -e "${MOUNT_DIR}/moved_${id}/sub/new" ]] && { seen=1; break; }
  sleep 0.5
done
if [[ -n "${seen}" ]]; then
  echo "PASS: a remote create in a moved directory is seen"
else
  echo "FAIL: a remote create in a moved directory is not seen"
  rc=1
fi
rm -rf "${MOUNT_DIR}/moved_${id}" 2>/dev/null

# ---- 9b. setxattr on a directory (generation-checked identity) --------------
# SETXATTR carries the target's identity so a stale handle can't xattr a
# recreated object; for a directory that identity is its generation (flagged
# by the EXPECT_DIR valid bit, since req.mode holds the xattr flags). A live
# directory whose generation matches must round-trip, not spuriously ESTALE.
# Run on the seaweedvfs mount directly (this knfsd/NFSv4 setup doesn't forward
# user xattrs — see the file-xattr SKIP in posix_itest), so the setxattr
# actually reaches the module's xattr_set -> daemon generation check.
if command -v setfattr >/dev/null 2>&1 && command -v getfattr >/dev/null 2>&1; then
  echo "==> Checking directory setxattr (generation identity)"
  xd="xattrdir.$$"
  mkdir "${MOUNT_DIR}/${xd}"
  if err=$(setfattr -n user.tag -v dir "${MOUNT_DIR}/${xd}" 2>&1); then
    val=$(getfattr -n user.tag --only-values "${MOUNT_DIR}/${xd}" 2>/dev/null)
    if [[ "${val}" == "dir" ]]; then
      echo "PASS: directory setxattr round-tripped (generation matched)"
    else
      echo "FAIL: directory xattr value (${val})"; rc=1
    fi
  else
    case "${err}" in
      *"Operation not supported"*) echo "SKIP: directory xattr ($err)" ;;
      *) echo "FAIL: directory setxattr rejected a live dir ($err)"; rc=1 ;;
    esac
  fi
  rm -rf "${MOUNT_DIR}/${xd}" 2>/dev/null
fi

# ---- 10. handle survives unlinking its own hard link (live-link list) -------
# Open one link of a hard-linked pair via NFS, then unlink THAT link on the
# server mount (the NFS client never sees the unlink, so no silly-rename). The
# handle's encoded path is gone for good; the fwd record's live-link list must
# repoint resolution to the surviving link (it used to go
# ESTALE even though the inode was alive).
echo "==> Checking handle survives unlinking its own hard link"
hl="hlrepoint.$$"
echo "linked" > "${NFS_DIR}/${hl}_orig"
ln "${MOUNT_DIR}/${hl}_orig" "${MOUNT_DIR}/${hl}_second"
exec 9<"${NFS_DIR}/${hl}_second"
rm "${MOUNT_DIR}/${hl}_second"
if [[ "$(read_fd_retry 9)" == "linked" ]]; then
  echo "PASS: open handle repointed to the surviving hard link"
else
  echo "FAIL: handle went stale after its link was unlinked (live-link list)"
  rc=1
fi
exec 9<&-
rm -f "${MOUNT_DIR}/${hl}_orig" 2>/dev/null

echo "----------------------------------------"
[[ "${rc}" -eq 0 ]] && echo "nfs_export: OK" || echo "nfs_export: FAILURES"
exit "${rc}"
