#!/bin/sh
# Refresh module dependency data so modprobe finds the precompiled seaweedvfs.ko.
# Run depmod for each kernel under /lib/modules that this (or another) kmod
# package installed our module into.
set -e
for ko in /lib/modules/*/extra/seaweedvfs.ko; do
  [ -e "$ko" ] || continue
  kv=${ko#/lib/modules/}
  kv=${kv%/extra/seaweedvfs.ko}
  depmod -a "$kv" 2>/dev/null || true
done
