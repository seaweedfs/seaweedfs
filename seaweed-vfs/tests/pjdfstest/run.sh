#!/usr/bin/env bash
#
# Run the pjdfstest POSIX compliance suite against a seaweed-vfs (`sw-fuse`)
# mount, as test/pjdfstest/run.sh does for the Go `weed mount`. The SeaweedFS cluster is identical
# (`weed mini`); only the mount client differs.
#
# Steps:
#   1. Start a self-contained "weed mini" server (master+volume+filer).
#   2. Mount the filesystem with `sw-fuse`.
#   3. Build pjdfstest from upstream and run it under prove(1), skipping the
#      tests listed in known_failures.txt (features sw-fuse does not implement
#      yet).
#
# Requirements: weed in $PATH, a built sw-fuse (or cargo to build it),
# fusermount3, prove, autoconf, make, gcc, sudo. user_allow_other must be set
# in /etc/fuse.conf so the sudo'd setuid/setgid sub-tests can reach the mount.
#
# Usage:
#   tests/pjdfstest/run.sh                      # full suite minus known failures
#   PJDFSTEST_TESTS=tests/rename ./run.sh       # one group
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VFS_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

WEED_BIN="${WEED_BIN:-weed}"
SW_FUSE_BIN="${SW_FUSE_BIN:-${VFS_ROOT}/target/release/sw-fuse}"
WORK_DIR="${WORK_DIR:-$(mktemp -d /tmp/sw-vfs-pjdfstest.XXXXXX)}"
MOUNT_DIR="${MOUNT_DIR:-${WORK_DIR}/mnt}"
DATA_DIR="${DATA_DIR:-${WORK_DIR}/data}"
LOG_DIR="${LOG_DIR:-${WORK_DIR}/logs}"
FILER_PORT="${FILER_PORT:-28888}"            # filer HTTP; gRPC is +10000
FILER_GRPC_PORT="$((FILER_PORT + 10000))"
FILER_GRPC="127.0.0.1:${FILER_GRPC_PORT}"

PJDFSTEST_REPO="${PJDFSTEST_REPO:-https://github.com/sanwan/pjdfstest.git}"
PJDFSTEST_REF="${PJDFSTEST_REF:-d25636a227606f8960e5179741d8f4ad7030ef41}"
PJDFSTEST_TESTS="${PJDFSTEST_TESTS:-tests/}"

mini_pid=""
mount_pid=""
CI_LOG_DIR="/tmp/sw-vfs-pjdfstest-logs"

cleanup() {
  set +e
  # Unmount before killing the daemon so it shuts down cleanly (killing first
  # leaves a "Transport endpoint is not connected" stale mount); -l as a fallback
  # so a busy/dead mount can't hang cleanup.
  if mountpoint -q "${MOUNT_DIR}" 2>/dev/null; then
    fusermount3 -u "${MOUNT_DIR}" 2>/dev/null || sudo umount -l "${MOUNT_DIR}" 2>/dev/null
  fi
  # Wait for the processes to exit so their files in WORK_DIR are closed.
  [[ -n "${mount_pid}" ]] && { kill -TERM "${mount_pid}" 2>/dev/null; wait "${mount_pid}" 2>/dev/null; }
  [[ -n "${mini_pid}" ]] && { kill -TERM "${mini_pid}" 2>/dev/null; wait "${mini_pid}" 2>/dev/null; }
  mkdir -p "${CI_LOG_DIR}"
  cp "${LOG_DIR}"/*.log "${CI_LOG_DIR}/" 2>/dev/null
  # Reclaim the scratch dir (defensively guarded against empty/root).
  [[ -n "${WORK_DIR:-}" && "${WORK_DIR}" != "/" ]] && rm -rf "${WORK_DIR}"
}
trap cleanup EXIT INT TERM

mkdir -p "${MOUNT_DIR}" "${DATA_DIR}" "${LOG_DIR}"

if [[ ! -x "${SW_FUSE_BIN}" ]]; then
  echo "==> Building sw-fuse"
  (cd "${VFS_ROOT}" && cargo build --release -p sw-fuse)
fi

echo "==> Starting weed mini (filer http ${FILER_PORT}, grpc ${FILER_GRPC_PORT})"
"${WEED_BIN}" mini -dir="${DATA_DIR}" -ip=127.0.0.1 -filer.port="${FILER_PORT}" \
  -s3=false -webdav=false -admin.ui=false >"${LOG_DIR}/mini.log" 2>&1 &
mini_pid=$!

for _ in $(seq 1 120); do
  (echo > "/dev/tcp/127.0.0.1/${FILER_GRPC_PORT}") 2>/dev/null && break
  kill -0 "${mini_pid}" 2>/dev/null || { echo "weed mini exited early"; tail -n 80 "${LOG_DIR}/mini.log"; exit 1; }
  sleep 0.5
done

echo "==> Mounting sw-fuse at ${MOUNT_DIR} (filer ${FILER_GRPC})"
# --allow-other lets the sudo'd sub-tests reach the mount.
sudo RUST_LOG=warn "${SW_FUSE_BIN}" \
  "${MOUNT_DIR}" --filer "${FILER_GRPC}" --allow-other >"${LOG_DIR}/mount.log" 2>&1 &
mount_pid=$!

for _ in $(seq 1 120); do
  mountpoint -q "${MOUNT_DIR}" && break
  # Not kill -0: sudo briefly runs with a root real uid while starting, so
  # signalling it fails with EPERM even though it is alive.
  ps -p "${mount_pid}" >/dev/null || { echo "sw-fuse exited early"; tail -n 80 "${LOG_DIR}/mount.log"; exit 1; }
  sleep 0.5
done
mountpoint -q "${MOUNT_DIR}" || { echo "mount did not come up"; tail -n 80 "${LOG_DIR}/mount.log"; exit 1; }

echo "==> Cloning and building pjdfstest"
PJDFSTEST_DIR="${WORK_DIR}/pjdfstest"
git clone "${PJDFSTEST_REPO}" "${PJDFSTEST_DIR}"
git -C "${PJDFSTEST_DIR}" fetch --depth 1 origin "${PJDFSTEST_REF}"
git -C "${PJDFSTEST_DIR}" checkout --detach FETCH_HEAD
( cd "${PJDFSTEST_DIR}" && autoreconf -ifs && ./configure && make pjdfstest )

TEST_ROOT="${MOUNT_DIR}/pjdfstest-root"
sudo mkdir -p "${TEST_ROOT}"
# Dereference symlinks (-L): the autotools tree has some, and sw-fuse does not
# implement the symlink op yet, so they cannot be recreated on the mount.
sudo cp -rL "${PJDFSTEST_DIR}/." "${TEST_ROOT}/"
cd "${TEST_ROOT}"

KNOWN_FAILURES="${SCRIPT_DIR}/known_failures.txt"
if [[ -f "${KNOWN_FAILURES}" && "${PJDFSTEST_TESTS}" == "tests/" ]]; then
  declare -A skip=() # =() so an empty known-failures file isn't "unbound" under set -u
  while IFS= read -r t; do skip["$t"]=1; done < <(grep -vE '^\s*(#|$)' "${KNOWN_FAILURES}")
  mapfile -d '' -t all_tests < <(find tests/ -name '*.t' -print0 | sort -z)
  run_tests=()
  for t in "${all_tests[@]}"; do
    [[ -n "${skip[$t]:-}" ]] || run_tests+=("$t")
  done
  echo "==> Running pjdfstest (${#run_tests[@]} tests, ${#skip[@]} skipped)"
  sudo prove -rf "${run_tests[@]}"
else
  echo "==> Running pjdfstest (${PJDFSTEST_TESTS})"
  sudo prove -rf "${PJDFSTEST_TESTS}"
fi
