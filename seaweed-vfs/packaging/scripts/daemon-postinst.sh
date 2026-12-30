#!/bin/sh
# Post-install for the seaweedfs-vfs (daemon) package.
set -e
systemctl daemon-reload 2>/dev/null || true

# Home for optional per-filer tuning (<filer>.conf) and the standalone config.
# No default-filer config is seeded — the filer is named at mount time.
mkdir -p /etc/seaweedfs-vfs

cat <<'MSG'
seaweedfs-vfs installed. The filer is selected at mount time — nothing to
configure first:

  mkdir -p /mnt/seaweed
  mount -t seaweedvfs HOST:18888 /mnt/seaweed       # starts seaweed-vfs@HOST:18888

  # or persistently, in /etc/fstab:
  HOST:18888 /mnt/seaweed seaweedvfs _netdev 0 0

Optional per-filer tuning (--io-uring, --distributed-locks) goes in
/etc/seaweedfs-vfs/<filer>.conf — see /usr/share/seaweedfs-vfs/config.example.

If Secure Boot is enabled, enroll the DKMS signing key (mokutil) so the module
can load.
MSG
