#!/bin/sh
# Pre-remove for the seaweedfs-vfs (daemon) package: stop daemons + units.
set -e
systemctl stop 'seaweed-vfs@*.service' 2>/dev/null || true
systemctl stop seaweed-vfs.service 2>/dev/null || true
