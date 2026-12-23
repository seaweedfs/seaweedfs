#!/bin/sh
# Stage 0 guest init: mount the kernel file systems and a tmpfs, then a shell on the serial console.
# The host driver sends commands and waits for markers the commands print.
mount -t proc proc /proc 2>/dev/null; mount -t sysfs sys /sys 2>/dev/null; mount -t devtmpfs dev /dev 2>/dev/null
mount -t tmpfs tmpfs /run; mkdir -p /run/d
stty -echo 2>/dev/null
echo "S0 READY $(cat /proc/uptime)"
exec /bin/sh
