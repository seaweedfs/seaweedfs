#!/usr/bin/env bash
# Upgrade the seaweedfs-vfs-dkms package from an older one, install it again and
# remove it, with three kernels: the running one, another, and one whose build
# fails. The scripts of the older package run too, so take a released one.
# Changes the system: run it as root in a container that has dkms and the headers
# of one kernel.
#
# Usage:
#   dkms_pkg_upgrade.sh <old.deb|old.rpm> <new.deb|new.rpm> <KDIR>
set -euo pipefail

[ $# = 3 ] || { echo "usage: dkms_pkg_upgrade.sh <old.deb|old.rpm> <new.deb|new.rpm> <KDIR>" >&2; exit 2; }
OLD=$1 PKG=$2 KDIR=$3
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
  *.deb) install() { dpkg -i "$1"; }; remove() { dpkg -r seaweedfs-vfs-dkms; } ;;
  *.rpm) install() { rpm -U --force --nodeps "$1"; }; remove() { rpm -e seaweedfs-vfs-dkms; } ;;
  *) echo "unknown package type (want .deb or .rpm): $PKG" >&2; exit 2 ;;
esac

check() {   # check <when> <kernel>...
  local when=$1 got want version
  shift
  got=$(find /lib/modules/ -name 'seaweedvfs.ko*' | cut -d/ -f4 | grep -F -- "$running" | sort || true)
  want=$(printf '%s\n' "$@" | sort)
  [ "$got" = "$want" ] || { echo "FAIL: after $when the module is there for: ${got:-none}" >&2; dkms status >&2; exit 1; }
  # DKMS has the version of the installed source and no other.
  version=$(ls /usr/src/seaweedfs-vfs-*/dkms.conf 2>/dev/null | cut -d/ -f4 | sed 's/^seaweedfs-vfs-//' || true)
  got=$(dkms status -m seaweedfs-vfs | grep -vF -- "${version:-none}" || true)
  [ -z "$got" ] || { echo "FAIL: after $when DKMS has more than ${version:-none}: $got" >&2; exit 1; }
  echo "ok: after $when"
}

# It may be too old to compile for this kernel; its scripts are what counts.
install "$OLD" || echo "the old package did not build"
install "$PKG"; check "the upgrade" "$running" "$other"
# The scripts must not take an empty directory for the newest version.
mkdir /usr/src/seaweedfs-vfs-100.0.0
install "$PKG"; check "a second install" "$running" "$other"
src=$(dirname /usr/src/seaweedfs-vfs-*/dkms.conf)
remove;         check "the removal" ""
[ ! -e "$src" ] || { echo "FAIL: after the removal there is still $src" >&2; exit 1; }
