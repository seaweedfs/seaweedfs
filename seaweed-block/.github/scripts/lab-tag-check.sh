#!/usr/bin/env bash
# The lab-only build tag swblock_lab_bigvol lifts the 256 GiB create cap and
# the local headroom refusal for scale rehearsals. It must never reach an
# image or a release build. Two checks, both failing closed:
#  1. Allowlist: only the files below may name the tag (git grep over the
#     tracked tree; a scan that cannot run is a failure, never "clean").
#  2. Wiring: every image Dockerfile under deploy/ that runs go build also runs
#     scripts/refuse-lab-binary.sh after its last go build, and the publish
#     workflow builds images only from such Dockerfiles, with no go build of
#     its own.
# Usage: lab-tag-check.sh [REPO_ROOT]   Exit 0: clean. Exit 1: a finding or an
# unreadable input (printed).
set -euo pipefail
root=${1:-.}
tag=swblock_lab_bigvol
allowed='.github/scripts/lab-tag-check-test.sh
.github/scripts/lab-tag-check.sh
.github/workflows/test.yml
core/frontend/durable/headroom.go
core/frontend/durable/headroom_lab_test.go
core/geometry/volume_size.go
core/geometry/volume_size_lab.go
core/geometry/volume_size_lab_test.go
core/geometry/volume_size_release.go
core/geometry/volume_size_release_test.go
docs/design/invariants.md
internal/buildinfo/buildinfo.go
scripts/refuse-lab-binary.sh'
fail() { echo "lab-tag: $*"; exit 1; }
[ -d "$root" ] || fail "no repository at $root"
set +e
hits=$(git -C "$root" grep -l -- "$tag")
rc=$?
set -e
case $rc in
  0) ;;
  1) hits="" ;;
  *) fail "git grep failed (rc=$rc): the scan did not run" ;;
esac
bad=""
while IFS= read -r f; do
  [ -n "$f" ] || continue
  printf '%s\n' "$allowed" | grep -qxF -- "$f" || bad="$bad $f"
done <<< "$hits"
[ -z "$bad" ] || fail "$tag named outside the allowlist:$bad"

dockerfiles=$(cd "$root" && find deploy -type f -name 'Dockerfile*' | sort) || fail "cannot list deploy/"
[ -n "$dockerfiles" ] || fail "no image Dockerfile under deploy/"
for d in $dockerfiles; do
  [ -r "$root/$d" ] || fail "cannot read $d"
  last=$(grep -n 'go build' "$root/$d" | tail -1 | cut -d: -f1 || true)
  [ -n "$last" ] || continue
  refuse=$(grep -n 'refuse-lab-binary.sh' "$root/$d" | tail -1 | cut -d: -f1 || true)
  [ -n "$refuse" ] && [ "$refuse" -gt "$last" ] || fail "$d builds a binary without refusing a lab build after it (scripts/refuse-lab-binary.sh)"
done
pub="$root/.github/workflows/publish-alpha-images.yml"
[ -r "$pub" ] || fail "cannot read the publish workflow"
! grep -q 'go build' "$pub" || fail "the publish workflow runs its own go build"
files=$(grep -E '^[[:space:]]*file:' "$pub" | sed -E 's/^[[:space:]]*file:[[:space:]]*//') || fail "the publish workflow names no Dockerfile"
for f in $files; do
  printf '%s\n' "$dockerfiles" | grep -qxF -- "$f" || fail "the publish workflow builds from $f, not an image Dockerfile under deploy/"
  grep -q 'refuse-lab-binary.sh' "$root/$f" || fail "the publish workflow builds from $f, which does not refuse a lab build"
done
echo "lab-tag: clean"
