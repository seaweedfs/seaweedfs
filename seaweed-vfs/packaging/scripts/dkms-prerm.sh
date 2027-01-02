#!/bin/sh
# Remove the seaweedvfs module from DKMS on package removal. Derive the version
# from the installed source dir so there is no hardcoded version to drift.
set -e
# An rpm upgrade runs this after the new source is there: dkms-rpm-post.sh did it.
[ "${1:-}" != 1 ] || exit 0
SRC=$(ls -d /usr/src/seaweedfs-vfs-*/ 2>/dev/null | sort -V | tail -n1)
[ -n "$SRC" ] || exit 0
VERSION=$(basename "${SRC%/}" | sed 's/^seaweedfs-vfs-//')
dkms remove -m seaweedfs-vfs -v "$VERSION" --all 2>/dev/null || true
