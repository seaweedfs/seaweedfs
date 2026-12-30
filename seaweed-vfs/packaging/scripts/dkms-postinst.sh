#!/bin/sh
# Build + install the seaweedvfs module via DKMS against the running kernel.
# Runs on install of the seaweedfs-vfs-dkms package (and DKMS auto-rebuilds on
# later kernel upgrades).
set -e
NAME=seaweedfs-vfs
# Derive the version from the source tree this package just installed, so it
# always matches the /usr/src/seaweedfs-vfs-<version> directory the nfpm spec
# shipped — no hardcoded version here to drift from the package version.
SRC=$(ls -d /usr/src/seaweedfs-vfs-*/ 2>/dev/null | sort -V | tail -n1)
VERSION=$(basename "${SRC%/}" 2>/dev/null | sed 's/^seaweedfs-vfs-//')
[ -n "$VERSION" ] || { echo "seaweedfs-vfs: cannot determine module version under /usr/src" >&2; exit 1; }

dkms add -m "$NAME" -v "$VERSION" 2>/dev/null || true
dkms build -m "$NAME" -v "$VERSION"
dkms install -m "$NAME" -v "$VERSION" --force
