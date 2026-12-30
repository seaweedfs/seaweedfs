#!/usr/bin/env bash
# Assert every place the seaweedvfs package version is written agrees.
#
# The DKMS build an admin's box runs is keyed on the /usr/src/seaweedfs-vfs-<V>
# directory baked into the nfpm spec and the -v passed by the install scriptlets;
# if those drift from dkms.conf / SEAWEEDVFS_VERSION, `dkms add` mismatches and
# install/upgrade breaks — and a stale source tree can ship. This guards that
# class (it would have flagged the 0.5.0-dir vs 0.1.2-package split). No deps
# beyond coreutils, portable to bash 3.2; run from anywhere. Exits non-zero and
# prints the drift.
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"   # seaweed-vfs/
NFPM="$ROOT/packaging/nfpm/seaweedfs-vfs-dkms.yaml"
fail=0

# The module source string is the canonical version (it ends up in `modinfo`).
ref=$(sed -n 's/.*SEAWEEDVFS_VERSION "\([^"]*\)".*/\1/p' "$ROOT/kernel/seaweedvfs.c" | head -1)
[ -n "$ref" ] || { echo "FAIL: could not read SEAWEEDVFS_VERSION from kernel/seaweedvfs.c"; exit 1; }
echo "reference (kernel/seaweedvfs.c SEAWEEDVFS_VERSION): $ref"

check() {   # check <label> <value>
	if [ -z "$2" ]; then echo "FAIL: $1 -> (empty / unparsed)"; fail=1
	elif [ "$2" != "$ref" ]; then echo "FAIL: $1 -> $2 (expected $ref)"; fail=1
	else echo "ok:   $1 -> $2"; fi
}

check "dkms.conf:PACKAGE_VERSION" \
	"$(sed -n 's/^PACKAGE_VERSION="\([^"]*\)".*/\1/p' "$ROOT/kernel/dkms.conf" | head -1)"
check "nfpm-dkms:version" \
	"$(sed -n 's/^version:[[:space:]]*"\([^"]*\)".*/\1/p' "$NFPM" | head -1)"
# The dkms install scriptlets carry no literal version — they derive it at
# runtime from the /usr/src/seaweedfs-vfs-<version> dir the package installs — so
# there is nothing to check there.

# Every /usr/src/seaweedfs-vfs-<V> dst dir in the nfpm spec must use the ref and
# agree with each other.
srcdirs=$(grep -o '/usr/src/seaweedfs-vfs-[0-9][0-9A-Za-z.+~-]*' "$NFPM" | sed 's#.*/seaweedfs-vfs-##' | sort -u)
ndirs=$(printf '%s\n' "$srcdirs" | grep -c .)
if [ "$ndirs" != "1" ]; then
	echo "FAIL: nfpm dkms spec has $ndirs distinct /usr/src dir versions: $(echo $srcdirs)"; fail=1
else
	check "nfpm-dkms:/usr/src dir" "$srcdirs"
fi

if [ "$fail" -ne 0 ]; then
	echo "----------------------------------------"
	echo "version drift detected — set all of the above to the same value ($ref)"
	exit 1
fi
echo "all package version references agree ($ref)"
