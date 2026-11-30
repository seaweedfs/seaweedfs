#!/usr/bin/env bash
# The lab-only build tag swblock_lab_bigvol lifts the 256 GiB create cap and
# the local headroom refusal for scale rehearsals. No image or release build
# may carry it: refuse the tag anywhere under deploy/ (the image Dockerfiles)
# and in every workflow but test.yml, whose lab job only tests it.
# Usage: lab-tag-check.sh [REPO_ROOT]   Exit 0: clean. Exit 1: a hit (printed).
set -euo pipefail
root=${1:-.}
tag=swblock_lab_bigvol
hits=$(grep -rln -- "$tag" "$root/deploy" "$root/.github/workflows" 2>/dev/null | grep -v -- '/\.github/workflows/test\.yml$' || true)
if [ -n "$hits" ]; then
  echo "lab-tag: $tag must not be in an image or release build:"
  echo "$hits"
  exit 1
fi
echo "lab-tag: clean"
