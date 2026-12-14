#!/usr/bin/env bash
# The lab-only build tags must never reach an image or a release build:
# swblock_lab_bigvol lifts the 256 GiB create cap and the local headroom
# refusal for scale rehearsals; swblock_v11_format turns on the draft v1.1
# store format. Two checks, both failing closed:
#  1. Allowlist: only the files below may name either tag (git grep over the
#     tracked tree; a scan that cannot run is a failure, never "clean").
#  2. Wiring: every image Dockerfile under deploy/ that runs go build also runs
#     scripts/refuse-lab-binary.sh after its last go build, and the publish
#     workflow builds images only from such Dockerfiles, with no go build of
#     its own.
# Usage: lab-tag-check.sh [REPO_ROOT]   Exit 0: clean. Exit 1: a finding or an
# unreadable input (printed).
set -euo pipefail
root=${1:-.}
tags='swblock_lab_bigvol swblock_v11_format'
allowed='.github/scripts/lab-tag-check-test.sh
.github/scripts/lab-tag-check.sh
.github/workflows/test.yml
core/host/volume/status_heap_lab.go
core/host/volume/status_heap_lab_test.go
core/host/volume/status_heap_release.go
core/host/volume/status_heap_release_test.go
core/storage/chunk_v11_format_draft.go
core/storage/chunk_v11_format_release.go
core/storage/chunk_v11_format_tag_test.go
core/frontend/durable/headroom.go
core/frontend/durable/headroom_lab_test.go
core/geometry/volume_size.go
core/geometry/volume_size_lab.go
core/geometry/volume_size_lab_test.go
core/geometry/volume_size_release.go
core/geometry/volume_size_release_test.go
docs/design/invariants.md
docs/lab-heap-profiles.md
internal/buildinfo/buildinfo.go
internal/buildinfo/v11_format_draft.go
internal/buildinfo/v11_format_release.go
scripts/refuse-lab-binary.sh'
fail() { echo "lab-tag: $*" >&2; exit 1; }
[ -d "$root" ] || fail "no repository at $root"
for tag in $tags; do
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
done

# read FILE: its whole content, once; a read that fails is a failure, never
# "no match".
read_file() { local c; c=$(cat -- "$root/$1") || fail "cannot read $1"; printf '%s\n' "$c"; }
dockerfiles=$(cd "$root" && find deploy \( -type f -o -type l \) -name 'Dockerfile*' | sort) || fail "cannot list deploy/"
[ -n "$dockerfiles" ] || fail "no image Dockerfile under deploy/"
for d in $dockerfiles; do
  body=$(read_file "$d") || exit 1
  # The binaries it builds (go build ... -o /out/NAME), and the line of its
  # last build. A recipe that builds nothing needs no refusal.
  built=$(printf '%s\n' "$body" | grep -oE 'go build[^&\]*-o /out/[A-Za-z0-9_.-]+' | grep -oE '/out/[A-Za-z0-9_.-]+$' | sort -u) || true
  [ -n "$built" ] || continue
  last=$(printf '%s\n' "$body" | grep -nE 'go build' | tail -1 | cut -d: -f1)
  # The refusal must be an executed RUN line (not a comment) after the last
  # build, naming every binary the recipe builds.
  refuse=$(printf '%s\n' "$body" | grep -nE '^RUN bash scripts/refuse-lab-binary\.sh( |$)' | tail -1) || fail "$d builds ${built//$'\n'/ } without a RUN of scripts/refuse-lab-binary.sh"
  at=${refuse%%:*}
  [ "$at" -gt "$last" ] || fail "$d runs the refusal before its last build"
  for b in $built; do
    case " ${refuse#*:} " in *" $b "*) ;; *) fail "$d does not refuse $b, which it builds" ;; esac
  done
done
pub=.github/workflows/publish-alpha-images.yml
pubbody=$(read_file "$pub") || exit 1
case "$pubbody" in *"go build"*) fail "the publish workflow runs its own go build" ;; esac
files=$(printf '%s\n' "$pubbody" | grep -E '^[[:space:]]*file:' | sed -E 's/^[[:space:]]*file:[[:space:]]*//') || fail "the publish workflow names no Dockerfile"
for f in $files; do
  printf '%s\n' "$dockerfiles" | grep -qxF -- "$f" || fail "the publish workflow builds from $f, not an image Dockerfile under deploy/"
  fbody=$(read_file "$f") || exit 1
  printf '%s\n' "$fbody" | grep -qE '^RUN bash scripts/refuse-lab-binary\.sh ' || fail "the publish workflow builds from $f, which does not run the refusal"
done
echo "lab-tag: clean"
