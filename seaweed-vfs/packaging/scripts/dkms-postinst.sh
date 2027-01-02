#!/bin/sh
# Build + install the seaweedvfs module via DKMS for every installed kernel that
# has headers. DKMS itself does that later for each kernel that is added.
# The deb runs this as postinst. The rpm runs it as %posttrans: its %post comes
# before the scripts of the package that is replaced, which remove the module.
set -e
NAME=seaweedfs-vfs
# Derive the version from the source tree this package just installed, so it
# always matches the /usr/src/seaweedfs-vfs-<version> directory the nfpm spec
# shipped — no hardcoded version here to drift from the package version.
CONF=$(ls /usr/src/seaweedfs-vfs-*/dkms.conf 2>/dev/null | sort -V | tail -n1)
VERSION=$(basename "${CONF%/dkms.conf}" | sed 's/^seaweedfs-vfs-//')
[ -n "$VERSION" ] || { echo "seaweedfs-vfs: cannot determine module version under /usr/src" >&2; exit 1; }

dkms add -m "$NAME" -v "$VERSION" 2>/dev/null || true

# Only the running kernel decides if the package installs.
RUNNING=$(uname -r)
rc=0
dkms install -m "$NAME" -v "$VERSION" -k "$RUNNING" --force || rc=$?
for dir in /lib/modules/*/; do
  kv=$(basename "$dir")
  [ "$kv" != "$RUNNING" ] && [ -d "$dir/build/include" ] || continue
  dkms install -m "$NAME" -v "$VERSION" -k "$kv" --force \
    || echo "seaweedfs-vfs: no module for kernel $kv, the build failed" >&2
done
exit "$rc"
