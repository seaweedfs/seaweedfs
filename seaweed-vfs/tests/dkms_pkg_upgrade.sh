#!/usr/bin/env bash
# Install, upgrade and remove the seaweedfs-vfs-dkms package with three kernels:
# the running one, another, and one whose build fails. Changes the system: run it
# as root in a container that has dkms and the headers of one kernel.
#
# Usage:
#   dkms_pkg_upgrade.sh <pkg.deb|pkg.rpm> <KDIR>
set -euo pipefail

PKG="${1:?usage: dkms_pkg_upgrade.sh <pkg.deb|pkg.rpm> <KDIR>}"
KDIR="${2:?usage: dkms_pkg_upgrade.sh <pkg.deb|pkg.rpm> <KDIR>}"
running=$(cat "$KDIR/include/config/kernel.release")
other="1.0.1-$running"
broken="1.0.2-$running"

mkdir -p "/lib/modules/$running" "/lib/modules/$other" "/lib/modules/$broken/build/include"
ln -sfn "$KDIR" "/lib/modules/$running/build"
ln -sfn "$KDIR" "/lib/modules/$other/build"

# A container reports the kernel of its host. rpm scripts have a fixed PATH.
uname=$(command -v uname)
mv "$uname" "$uname.real"
printf '#!/bin/sh\n[ "$*" = -r ] && { echo "%s"; exit; }\nexec "%s" "$@"\n' "$running" "$uname.real" > "$uname"
chmod +x "$uname"

case "$PKG" in
  *.deb) install() { dpkg -i "$PKG"; }; remove() { dpkg -r seaweedfs-vfs-dkms; } ;;
  *.rpm) install() { rpm -U --force --nodeps "$PKG"; }; remove() { rpm -e seaweedfs-vfs-dkms; } ;;
  *) echo "unknown package type (want .deb or .rpm): $PKG" >&2; exit 2 ;;
esac

check() {   # check <when> <kernel>...
  local when=$1 got want
  shift
  got=$(find /lib/modules/ -name 'seaweedvfs.ko*' | cut -d/ -f4 | grep -F -- "$running" | sort || true)
  want=$(printf '%s\n' "$@" | sort)
  [ "$got" = "$want" ] || { echo "FAIL: after $when the module is there for: ${got:-none}" >&2; dkms status >&2; exit 1; }
  echo "ok: after $when"
}

install; check "the install" "$running" "$other"
install; check "an upgrade" "$running" "$other"
remove;  check "the removal" ""
