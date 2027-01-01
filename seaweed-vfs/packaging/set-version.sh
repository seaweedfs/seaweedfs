#!/usr/bin/env bash
# Write a version into every file that has to carry the same one:
#   packaging/set-version.sh 0.2.13
set -euo pipefail
V="${1:-}"
[[ "$V" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo "usage: $0 X.Y.Z" >&2; exit 2; }
cd "$(dirname "${BASH_SOURCE[0]}")/.."
sed -i "s/SEAWEEDVFS_VERSION \"[0-9.]*\"/SEAWEEDVFS_VERSION \"$V\"/" kernel/seaweedvfs.c
sed -i "s/^PACKAGE_VERSION=\"[0-9.]*\"/PACKAGE_VERSION=\"$V\"/" kernel/dkms.conf
sed -i "s/^version: \"[0-9.]*\"/version: \"$V\"/" \
  packaging/nfpm/seaweedfs-vfs.yaml packaging/nfpm/seaweedfs-vfs-dkms.yaml
sed -i "s#/usr/src/seaweedfs-vfs-[0-9.]*/#/usr/src/seaweedfs-vfs-$V/#" packaging/nfpm/seaweedfs-vfs-dkms.yaml
grep -q "^version: \"$V\"" packaging/nfpm/seaweedfs-vfs.yaml || { echo "seaweedfs-vfs.yaml has no version $V" >&2; exit 1; }
bash tests/check_pkg_versions.sh
