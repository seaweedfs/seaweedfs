#!/bin/sh
# %post of the rpm. On an upgrade, take the replaced version out of DKMS while its
# source is still there: DKMS cannot remove a version without it. %posttrans
# (dkms-postinst.sh) then builds the new one.
[ "${1:-1}" -gt 1 ] || exit 0
for conf in /usr/src/seaweedfs-vfs-*/dkms.conf; do
  VERSION=$(basename "${conf%/dkms.conf}" | sed 's/^seaweedfs-vfs-//')
  dkms remove -m seaweedfs-vfs -v "$VERSION" --all 2>/dev/null || true
done
