#!/usr/bin/env bash
# usage: changed-go-blobs.sh <merge-base> <head> <out>
#
# CI runs the script of this name in .github/block/scripts of the repository
# root. This one calls it, so that a local check reads the same paths.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
exec bash "$here/../../../.github/block/scripts/changed-go-blobs.sh" "$@"
