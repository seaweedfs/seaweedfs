#!/usr/bin/env bash
# SeaweedFS kernel VFS — one-shot installer. Run as root:
#
#   curl -fsSL https://raw.githubusercontent.com/seaweedfs/seaweedfs/master/seaweed-vfs/packaging/install.sh | sudo bash
#   # or, to mount a filer at /mnt/seaweed right after install (MNT overrides the path):
#   curl -fsSL https://raw.githubusercontent.com/seaweedfs/seaweedfs/master/seaweed-vfs/packaging/install.sh | sudo FILER=<filer-host>:18888 bash
#
# It installs prerequisites, fetches the two packages (the module + the daemon)
# from the releases of seaweedfs/seaweedfs, and DKMS builds the module for THIS
# kernel. Override: SEAWEEDFS_VFS_RELEASE (a version such as 0.2.13; default: the
# newest), SEAWEEDFS_VFS_BASE_URL, SEAWEEDFS_VFS_KMOD=1 (use a precompiled module
# instead of DKMS — no toolchain).
#
# The filers must run 4.60 or later: the daemon refuses older ones.
#
# Re-running over an existing install upgrades it in place automatically, and
# reloads only what changed:
#   * only the daemon changed  -> restart the daemon under the live mounts; the
#     module completes in-flight requests with -ENOTCONN and the daemon
#     transparently re-attaches (no unmount, just a brief I/O pause).
#   * the kernel module changed -> full reload (unmount, rmmod, modprobe,
#     remount) because a loaded module can't be swapped with users on it.
# Force the choice with SEAWEEDFS_VFS_UPGRADE=1 (always upgrade) or =0 (treat as
# a fresh install).
set -euo pipefail

RELEASE="${SEAWEEDFS_VFS_RELEASE:-}"
FILER="${FILER:-}"
UPGRADE_REQ="${SEAWEEDFS_VFS_UPGRADE:-auto}"

die() { echo "install.sh: error: $*" >&2; exit 1; }
[ "$(id -u)" = 0 ] || die "run as root (sudo)"
command -v curl >/dev/null || die "curl is required"

API="https://api.github.com/repos/seaweedfs/seaweedfs"

# The version in the package names of a release, or nothing if it has no packages.
package_version() {
  curl -fsSL "${API}/releases/tags/$1" 2>/dev/null \
    | grep -o '"seaweedfs-vfs-dkms_[0-9][0-9.]*_all\.deb"' \
    | grep -o '[0-9][0-9.]*[0-9]' | head -1 || true
}

# Without a release named, take the newest seaweed-vfs/v* tag whose packages are
# there: those of the last one may still be building.
VERSION=""
if [ -n "$RELEASE" ]; then
  RELEASE="seaweed-vfs/v${RELEASE#seaweed-vfs/v}"
  VERSION=$(package_version "$RELEASE")
  [ -n "$VERSION" ] || die "no packages in release ${RELEASE} of seaweedfs/seaweedfs"
else
  TAGS=$(curl -fsSL "${API}/git/matching-refs/tags/seaweed-vfs/v") \
    || die "could not query GitHub (network / rate limit?)"
  for RELEASE in $(printf '%s\n' "$TAGS" | grep -o 'refs/tags/seaweed-vfs/v[0-9][0-9.]*"' \
      | sed 's#refs/tags/##; s/"$//' | sort -Vr | head -3); do
    VERSION=$(package_version "$RELEASE")
    [ -z "$VERSION" ] || break
  done
  [ -n "$VERSION" ] || die "no seaweed-vfs release found in seaweedfs/seaweedfs"
  echo ">> latest release: ${RELEASE}"
fi
BASE_URL="${SEAWEEDFS_VFS_BASE_URL:-https://github.com/seaweedfs/seaweedfs/releases/download/${RELEASE}}"

# nfpm stamps RPMs with a release number (its default is "1"), so the assets are
# e.g. seaweedfs-vfs-0.1.2-1.x86_64.rpm; DEBs carry no release. Bump this if the
# nfpm specs ever set a non-default RPM release (override: SEAWEEDFS_VFS_RPM_REL).
RPM_REL="${SEAWEEDFS_VFS_RPM_REL:-1}"

case "$(uname -m)" in
  x86_64|amd64) DEB_ARCH=amd64; RPM_ARCH=x86_64 ;;
  aarch64|arm64) DEB_ARCH=arm64; RPM_ARCH=aarch64 ;;
  *) die "unsupported architecture: $(uname -m)" ;;
esac
KVER="$(uname -r)"

if   command -v apt-get >/dev/null; then PM=apt
elif command -v dnf     >/dev/null; then PM=dnf
elif command -v yum     >/dev/null; then PM=yum
elif command -v zypper  >/dev/null; then PM=zypper
else die "no supported package manager (apt/dnf/yum/zypper)"; fi

fetch() { curl -fsSL "$1" -o "$2" || die "download failed: $1"; }
tmp="$(mktemp -d)"; trap 'rm -rf "$tmp"' EXIT

# --- upgrade detection + state snapshot ---
# Decide upgrade mode (auto-detect an existing install unless forced) and record
# what we might have to restore. We install the new packages FIRST — that only
# stages the new .ko on disk and replaces the daemon binary, leaving the running
# module and mounts untouched — then compare the module's srcversion to decide
# whether a disruptive module reload is actually needed.
have_install() {
  [ -e /sys/module/seaweedvfs ] && return 0
  awk '$3=="seaweedvfs"{f=1} END{exit !f}' /proc/self/mounts 2>/dev/null && return 0
  [ -d /run/systemd/system ] \
    && systemctl list-units --all --no-legend 'seaweed-vfs*' 2>/dev/null | grep -q . \
    && return 0
  return 1
}
case "$UPGRADE_REQ" in
  1|yes|true)  UPGRADE=1 ;;
  0|no|false)  UPGRADE= ;;
  *)           if have_install; then UPGRADE=1; else UPGRADE=; fi ;;
esac

# srcversion of the currently loaded module (empty if not loaded) — compared to
# the freshly installed .ko after the package swap.
OLD_SRCVERSION=""
[ -r /sys/module/seaweedvfs/srcversion ] && OLD_SRCVERSION=$(cat /sys/module/seaweedvfs/srcversion)

# Snapshot live mounts (source|mountpoint|options) + running daemon units, for
# whichever restore path we take. Keep both orderings up front so we never need
# the non-POSIX `tac`: deepest-first to unmount, shallowest-first to remount.
RESUME_MOUNTS=$(awk '$3=="seaweedvfs"{print length($2)"\t"$1"|"$2"|"$4}' \
  /proc/self/mounts 2>/dev/null | sort -rn | cut -f2)
RESUME_MOUNTS_SHALLOW=$(awk '$3=="seaweedvfs"{print length($2)"\t"$1"|"$2"|"$4}' \
  /proc/self/mounts 2>/dev/null | sort -n | cut -f2)
RESUME_UNITS=""
if [ -d /run/systemd/system ]; then
  # || true: systemctl exits non-zero if it can't reach systemd (e.g. inside a
  # container, or a fresh install with SEAWEEDFS_VFS_UPGRADE=0); under
  # set -euo pipefail that would otherwise abort the whole installer here.
  RESUME_UNITS=$(systemctl list-units --no-legend --state=running \
    'seaweed-vfs*' 2>/dev/null | awk '{print $1}') || true
fi

[ -n "$UPGRADE" ] && echo ">> existing install detected — upgrading in place"

# The daemon refuses a filer older than 4.60, which would end a mount that works
# now. Ask each filer in use for its version over HTTP, whose port is 10000 below
# the gRPC port. One that does not answer there is not checked.
for f in $( { printf '%s\n' "$FILER"; printf '%s\n' "$RESUME_MOUNTS" | cut -d'|' -f1; } \
    | tr ',' '\n' | grep -E '^.+:[0-9]+$' | sort -u); do
  port=$(( ${f##*:} - 10000 ))
  [ "$port" -gt 0 ] || continue
  v=$(curl -sI -m 5 "http://${f%:*}:${port}/" 2>/dev/null | tr -d '\r' \
    | sed -n 's/^[Ss]erver: SeaweedFS.* \([0-9][0-9]*\.[0-9][0-9]*\).*$/\1/p' | head -1) || true
  if [ -n "$v" ] && [ "$(printf '%s\n4.60\n' "$v" | sort -V | head -1)" != 4.60 ]; then
    die "filer ${f} runs ${v}, and this release needs 4.60 or later. Upgrade the filers first. Nothing was changed."
  fi
done

# Module source: DKMS (rebuilds per kernel; needs a toolchain) by default, or a
# precompiled .ko for THIS exact kernel when SEAWEEDFS_VFS_KMOD=1 (fleets /
# hardened hosts — no compiler or headers needed, but a package must exist for
# this kernel).
KMOD="${SEAWEEDFS_VFS_KMOD:-}"
if [ -n "$KMOD" ]; then
  echo ">> installing precompiled module for kernel ${KVER} (no toolchain)"
else
  echo ">> installing DKMS prerequisites (toolchain + kernel headers for ${KVER})"
fi
echo ">> packages from ${BASE_URL}"

case "$PM" in
  apt)
    apt-get update -qq || echo ">> warning: apt-get update failed, continuing..."
    if [ -n "$KMOD" ]; then
      apt-get install -y psmisc
      fetch "${BASE_URL}/seaweedfs-vfs-kmod-${KVER}_${VERSION}_${DEB_ARCH}.deb" "$tmp/mod.deb"
    else
      apt-get install -y dkms make gcc psmisc "linux-headers-${KVER}" \
        || apt-get install -y dkms make gcc psmisc linux-headers-generic \
        || die "could not install kernel headers for ${KVER}"
      fetch "${BASE_URL}/seaweedfs-vfs-dkms_${VERSION}_all.deb" "$tmp/mod.deb"
    fi
    fetch "${BASE_URL}/seaweedfs-vfs_${VERSION}_${DEB_ARCH}.deb" "$tmp/daemon.deb"
    apt-get install -y "$tmp/mod.deb" "$tmp/daemon.deb"
    ;;
  dnf|yum)
    if [ -n "$KMOD" ]; then
      $PM install -y psmisc
      fetch "${BASE_URL}/seaweedfs-vfs-kmod-${KVER}-${VERSION}-${RPM_REL}.${RPM_ARCH}.rpm" "$tmp/mod.rpm"
    else
      $PM install -y dkms make gcc psmisc "kernel-devel-${KVER}" \
        || $PM install -y dkms make gcc psmisc kernel-devel \
        || die "could not install kernel-devel for ${KVER}"
      fetch "${BASE_URL}/seaweedfs-vfs-dkms-${VERSION}-${RPM_REL}.noarch.rpm" "$tmp/mod.rpm"
    fi
    fetch "${BASE_URL}/seaweedfs-vfs-${VERSION}-${RPM_REL}.${RPM_ARCH}.rpm" "$tmp/daemon.rpm"
    $PM install -y "$tmp/mod.rpm" "$tmp/daemon.rpm"
    ;;
  zypper)
    if [ -n "$KMOD" ]; then
      zypper --non-interactive install psmisc
      fetch "${BASE_URL}/seaweedfs-vfs-kmod-${KVER}-${VERSION}-${RPM_REL}.${RPM_ARCH}.rpm" "$tmp/mod.rpm"
    else
      zypper --non-interactive install dkms make gcc psmisc kernel-default-devel \
        || die "could not install kernel-default-devel"
      fetch "${BASE_URL}/seaweedfs-vfs-dkms-${VERSION}-${RPM_REL}.noarch.rpm" "$tmp/mod.rpm"
    fi
    fetch "${BASE_URL}/seaweedfs-vfs-${VERSION}-${RPM_REL}.${RPM_ARCH}.rpm" "$tmp/daemon.rpm"
    zypper --non-interactive install --allow-unsigned-rpm "$tmp/mod.rpm" "$tmp/daemon.rpm"
    ;;
esac

modinfo seaweedvfs >/dev/null 2>&1 || die "module not available — $(
  [ -n "$KMOD" ] && echo "no precompiled package for kernel ${KVER}?" \
                 || echo "check 'dkms status' and that headers for ${KVER} are present")"
echo ">> seaweedvfs module v$(modinfo -F version seaweedvfs 2>/dev/null) ready for ${KVER}"

if [ -n "$UPGRADE" ]; then
  NEW_SRCVERSION=$(modinfo -F srcversion seaweedvfs 2>/dev/null || true)
  if [ -n "$OLD_SRCVERSION" ] && [ "$OLD_SRCVERSION" = "$NEW_SRCVERSION" ]; then
    # --- module unchanged: restart the daemon only, mounts stay up ---
    echo ">> kernel module unchanged (srcversion ${NEW_SRCVERSION}) — restarting daemon only"
    if [ -n "$RESUME_UNITS" ]; then
      for u in $RESUME_UNITS; do
        echo "   systemctl restart $u"
        systemctl restart "$u" || echo ">> warning: could not restart $u"
      done
      echo ">> upgrade complete: daemon v${VERSION} active, mounts preserved"
    elif [ -n "$RESUME_MOUNTS" ]; then
      # Active mounts but no systemd unit: an unmanaged sw-kd is still serving
      # them from the OLD binary, and we don't know how it was launched so we
      # can't restart it. The new binary is staged but NOT live — don't claim
      # success. (A full reload would be no better: it can't start the daemon
      # either, and would leave the remount with nothing serving it.)
      die "active seaweedvfs mounts are served by an unmanaged sw-kd daemon; the new v${VERSION} binary is installed but the running daemon is unchanged. Restart your daemon by hand (or unmount and re-run) to finish the upgrade."
    else
      echo ">> new daemon binary v${VERSION} installed; no running daemon to restart"
    fi
  else
    # --- module changed: full reload (needs zero users on the module) ---
    echo ">> kernel module changed — full reload (brief unmount)"
    while IFS='|' read -r _src mp _opts; do
      [ -n "$mp" ] || continue
      echo "   umount $mp"
      umount "$mp" || umount -l "$mp" || die "could not unmount $mp (open files?)"
    done <<< "$RESUME_MOUNTS"
    for u in $RESUME_UNITS; do
      echo "   systemctl stop $u"
      systemctl stop "$u" || true
    done
    pkill -x sw-kd 2>/dev/null || true          # any daemon not under systemd
    if grep -q '^seaweedvfs\b' /proc/modules 2>/dev/null; then
      echo "   rmmod seaweedvfs"
      rmmod seaweedvfs || die "rmmod failed — module still busy"
    fi
    modprobe seaweedvfs || die "modprobe seaweedvfs failed after upgrade"
    for u in $RESUME_UNITS; do
      echo "   systemctl start $u"
      systemctl start "$u" || echo ">> warning: could not start $u"
    done
    # Shallowest mountpoint first (parents before nested children).
    while IFS='|' read -r src mp opts; do
      [ -n "$mp" ] || continue
      echo "   mount $mp"
      mount "$mp" 2>/dev/null \
        || mount -t seaweedvfs -o "$opts" "$src" "$mp" \
        || echo ">> warning: could not remount $mp — remount it by hand"
    done <<< "$RESUME_MOUNTS_SHALLOW"
    echo ">> upgrade complete: v${VERSION} active on ${KVER}"
  fi
elif [ -n "$FILER" ]; then
  # Mount-first: naming the filer at mount starts the per-filer
  # seaweed-vfs@<filer> daemon on demand — no global default config, no standalone
  # daemon. (For a boot-time daemon with no mount, see the operations guide.)
  MNT="${MNT:-/mnt/seaweed}"
  echo ">> mounting filer ${FILER} at ${MNT}"
  mkdir -p "$MNT"
  if mount -t seaweedvfs "$FILER" "$MNT"; then
    echo ">> mounted ${FILER} at ${MNT}"
    echo ">> persist across reboots by adding to /etc/fstab:"
    echo "     ${FILER} ${MNT} seaweedvfs _netdev 0 0"
  else
    echo ">> warning: could not mount (is the filer reachable? is systemd available?)"
    echo "     retry with:  mount -t seaweedvfs ${FILER} ${MNT}"
  fi
else
  echo ">> next: mount your filer — this starts the daemon on demand:"
  echo "     mkdir -p /mnt/seaweed && mount -t seaweedvfs HOST:18888 /mnt/seaweed"
  echo "   or persist it in /etc/fstab:"
  echo "     HOST:18888 /mnt/seaweed seaweedvfs _netdev 0 0"
fi

if command -v mokutil >/dev/null 2>&1 && mokutil --sb-state 2>/dev/null | grep -qi enabled; then
  echo ">> NOTE: Secure Boot is ON — the module must be signed and its key enrolled"
  echo "   (DKMS signs with a local MOK key; mokutil --import <key>; reboot) to load."
fi
echo ">> done."
