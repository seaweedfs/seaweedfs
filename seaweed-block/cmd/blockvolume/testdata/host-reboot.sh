#!/bin/bash
# The host of TestBlock13HostReboot: the store, the data disk's mount and
# `sw-block host` are units that start at the boot. For a disposable machine:
#   host-reboot.sh before DISK OTHER THIRD   makes a file system on each and the units;
#   DISK has 8 GiB or more: its twenty volumes are taken by their sizes
#   (reboot; the mount of the disk comes 60 s late that time)
#   host-reboot.sh after
#   host-reboot.sh guard         the guards' place under the same program; the
#   next boot does not make it; and the taking of OTHER, whose sync fails
#   (reboot)
#   host-reboot.sh without
#   host-reboot.sh save          a saved volume, stopped with its note; the next boot makes
#   the guards' place again
#   (reboot)
#   host-reboot.sh saved
# The program's unit and the tmpfiles entry are the shipped ones.
# Needs: SWBLOCK_TEST_BINS, CHUNKSTORE_WEED, HOST_REBOOT_TEST (the compiled test
# program), HOST_REBOOT_DIR (on a disk that outlives the reboot).
set -eu
: "${SWBLOCK_TEST_BINS:?}" "${CHUNKSTORE_WEED:?}" "${HOST_REBOOT_TEST:?}" "${HOST_REBOOT_DIR:?}"
[ "$(id -u)" = 0 ] || { echo "needs root" >&2; exit 2; }
systemd-detect-virt -q --vm || { echo "REFUSED: not a virtual machine" >&2; exit 2; }
export SWBLOCK_HOST_REBOOT_DIR=$HOST_REBOOT_DIR SWBLOCK_HOST_REBOOT_FILER=127.0.0.1:18889
run() { "$HOST_REBOOT_TEST" -test.v -test.count=1 -test.timeout 20m -test.run "^TestBlock13HostReboot_$1\$"; }
case ${1:-} in
before)
  disk=${2:?the disk}; other=${3:?the other disk}; third=${4:?the third disk}; mkdir -p "$HOST_REBOOT_DIR/weed" /srv/swb-disk /srv/swb-other /srv/swb-third /etc/sw-block
  [ ! -e /etc/sw-block/host.json ] || { echo "REFUSED: /etc/sw-block/host.json is there" >&2; exit 2; }
  mkfs.xfs -q "$disk"; mkfs.xfs -q "$other"; mkfs.xfs -q "$third" # refuses a disk that has a file system
  shipped=$(cd "$(dirname "$0")/../../../deploy/systemd" && pwd)
  sed 's/0700 sw-block sw-block/0700 daemon daemon/' "$shipped/sw-block.tmpfiles.conf" > /etc/tmpfiles.d/sw-block.conf
  systemd-tmpfiles --create sw-block.conf
  printf '{"format":1,"server":"reboot","user":"daemon","blockvolume":"%s","chunk_filer":"%s","chunk_path":"/reboot","listen":"127.0.0.1","ports":[21000,21199],"reserve_bytes":0}\n' \
    "$SWBLOCK_TEST_BINS/blockvolume" "$SWBLOCK_HOST_REBOOT_FILER" > /etc/sw-block/host.json
  unit() { printf '%s\n' "$2" > "/etc/systemd/system/$1"; }
  unit t-weed.service "[Service]
ExecStart=$CHUNKSTORE_WEED server -ip=127.0.0.1 -dir=$HOST_REBOOT_DIR/weed -master.port=19333 -volume.port=18080 -volume.max=64 -master.volumeSizeLimitMB=256 -filer -filer.port=18888 -filer.port.grpc=18889
[Install]
WantedBy=multi-user.target"
  unit t-late.service "[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/bin/sh -c 'if [ -e $HOST_REBOOT_DIR/late ]; then rm $HOST_REBOOT_DIR/late; sleep 60; fi'"
  # The line of the manual for a disk that a service prepares at the boot.
  echo "$disk /srv/swb-disk xfs nofail,x-systemd.requires=t-late.service 0 0" >> /etc/fstab
  echo "$other /srv/swb-other xfs nofail 0 0" >> /etc/fstab
  echo "$third /srv/swb-third xfs nofail 0 0" >> /etc/fstab
  install -m 0755 "$SWBLOCK_TEST_BINS/sw-block" /usr/local/bin/sw-block
  install -m 0644 "$shipped/sw-block-host.service" /etc/systemd/system/sw-block-host.service
  # The store is on this machine, so the volumes end before it at the shutdown.
  mkdir -p /etc/systemd/system/sw-block-vol-.service.d
  unit sw-block-vol-.service.d/store.conf "[Unit]
After=t-weed.service"
  systemctl daemon-reload
  systemctl start 'srv-swb\x2ddisk.mount' 'srv-swb\x2dother.mount' 'srv-swb\x2dthird.mount'
  systemctl enable -q --now t-weed.service sw-block-host.service
  for _ in $(seq 60); do "$SWBLOCK_TEST_BINS/sw-block" ops chunk named-list --chunk-filer "$SWBLOCK_HOST_REBOOT_FILER" --chunk-path /reboot > /dev/null 2>&1 && break; sleep 1; done
  printf 'fs.configure -locationPrefix=/reboot -fsync=true -apply\nexit\n' | "$CHUNKSTORE_WEED" shell -master=127.0.0.1:19333 -filer=127.0.0.1:18888.18889
  run Before
  systemctl show -p After 'sw-block-vol-*' | grep -q t-weed.service || { echo "the volumes are not ordered after the store" >&2; exit 1; }
  : > "$HOST_REBOOT_DIR/late"; sync ;;
after) run After ;;
guard)
  run Guard; run Unsafe
  cp /etc/tmpfiles.d/sw-block.conf "$HOST_REBOOT_DIR/sw-block.conf"
  sed -i '/^d .*guard/d' /etc/tmpfiles.d/sw-block.conf; sync ;;
without) run Without; run UnsafeAfter ;;
save)
  cp "$HOST_REBOOT_DIR/sw-block.conf" /etc/tmpfiles.d/sw-block.conf
  run SaveBefore; sync ;;
saved) run SaveAfter ;;
*) echo "usage: host-reboot.sh before DISK OTHER THIRD | after | guard | without | save | saved" >&2; exit 2 ;;
esac
