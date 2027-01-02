#!/bin/sh
# Remove the seaweedvfs module from DKMS on package removal. Derive the version
# from the installed source, as dkms-postinst.sh does: rpms up to 0.2.13 leave an
# empty source directory behind.
set -e
# An rpm upgrade runs this after the new source is there: dkms-rpm-post.sh did it.
[ "${1:-}" != 1 ] || exit 0
CONF=$(ls /usr/src/seaweedfs-vfs-*/dkms.conf 2>/dev/null | sort -V | tail -n1)
[ -n "$CONF" ] || exit 0
VERSION=$(basename "${CONF%/dkms.conf}" | sed 's/^seaweedfs-vfs-//')
dkms remove -m seaweedfs-vfs -v "$VERSION" --all 2>/dev/null || true
