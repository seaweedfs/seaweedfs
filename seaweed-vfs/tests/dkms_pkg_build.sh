#!/usr/bin/env bash
# Build the *packaged* DKMS module source against a target kernel — exactly what
# an admin's box does after `apt/dnf install seaweedfs-vfs-dkms`: the package
# drops the source in /usr/src/seaweedfs-vfs-<V>/ and DKMS runs `make` against
# the running kernel's headers.
#
# This reproduces the reported regression (the shipped 0.1.2 DKMS source failed
# to compile on a 7.0 kernel after a VFS API change) by building the same source,
# from the same package layout, against whatever KDIR you point it at — so CI can
# exercise it on kernels NEWER than the deploy kernel and catch the break before
# release. It tests the packaged artifact, not just the in-tree `make` (catching
# packaging/layout bugs too, e.g. a missing compat-probes/ in the spec).
#
# Usage:
#   dkms_pkg_build.sh <pkg.deb|pkg.rpm> [KDIR]
# KDIR defaults to the running kernel's build tree. Exits non-zero if the
# packaged source fails to compile.
set -euo pipefail

PKG="${1:?usage: dkms_pkg_build.sh <pkg.deb|pkg.rpm> [KDIR]}"
KDIR="${2:-/lib/modules/$(uname -r)/build}"
[ -f "$PKG" ] || { echo "package not found: $PKG" >&2; exit 2; }
[ -d "$KDIR" ] || { echo "kernel build dir not found: $KDIR" >&2; exit 2; }

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

case "$PKG" in
  *.deb)
    command -v dpkg-deb >/dev/null 2>&1 || { echo "dpkg-deb not available" >&2; exit 2; }
    dpkg-deb -x "$PKG" "$work" ;;
  *.rpm)
    command -v rpm2cpio >/dev/null 2>&1 && command -v cpio >/dev/null 2>&1 \
      || { echo "rpm2cpio/cpio not available" >&2; exit 2; }
    ( cd "$work" && rpm2cpio "$PKG" | cpio -idm --quiet ) ;;
  *) echo "unknown package type (want .deb or .rpm): $PKG" >&2; exit 2 ;;
esac

# The package installs exactly one /usr/src/seaweedfs-vfs-<V> tree.
src=$(find "$work/usr/src" -maxdepth 1 -type d -name 'seaweedfs-vfs-*' 2>/dev/null | sort -V | tail -1)
[ -n "$src" ] || { echo "no /usr/src/seaweedfs-vfs-* directory in $PKG" >&2; exit 1; }

kver=$(cat "$KDIR/include/config/kernel.release" 2>/dev/null || echo "$KDIR")
echo "==> Building packaged source $(basename "$src") against kernel $kver"
# Mirror dkms/admin behaviour: out-of-tree make against the target headers. The
# Makefile runs the compat-probes first, so a missing probe or shim surfaces here.
make -C "$src" KDIR="$KDIR"
test -f "$src/seaweedvfs.ko" || { echo "build reported success but seaweedvfs.ko is missing" >&2; exit 1; }
echo "OK: packaged DKMS source compiles on $kver"
