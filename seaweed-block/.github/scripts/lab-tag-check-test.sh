#!/usr/bin/env bash
# Controls for lab-tag-check.sh and scripts/refuse-lab-binary.sh. Each case
# builds a small git repository with one contamination and expects a refusal;
# the clean repository passes. The refusal script is driven with stand-in
# binaries. Exit 0 when every control holds.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
check="$here/lab-tag-check.sh"
refuse="$here/../../scripts/refuse-lab-binary.sh"
t=$(mktemp -d); trap 'rm -rf -- "${t:?}"' EXIT
tag=swblock_lab_bigvol
n=0
gadd() { git -C "$r" -c core.autocrlf=false -c core.safecrlf=false add -A; }
repo() { # a clean repository in $t/r<n>
  n=$((n+1)); r="$t/r$n"
  mkdir -p "$r/deploy/k8s" "$r/.github/workflows" "$r/core/geometry" "$r/core/x"
  printf 'RUN go build -o /out/b ./cmd/b\nRUN bash scripts/refuse-lab-binary.sh /out/b\n' > "$r/deploy/k8s/Dockerfile.b"
  printf 'steps:\n  - with:\n      file: deploy/k8s/Dockerfile.b\n' > "$r/.github/workflows/publish-alpha-images.yml"
  printf '//go:build %s\npackage geometry\n' "$tag" > "$r/core/geometry/volume_size_lab.go"
  printf 'package x\n' > "$r/core/x/x.go"
  git -C "$r" init -q && gadd
}
expect() { # expect pass|fail name
  local want=$1 name=$2 rc=0
  bash "$check" "$r" >/dev/null 2>&1 || rc=$?
  if [ "$want" = pass ] && [ $rc -ne 0 ]; then echo "FAIL: $name: refused"; exit 1; fi
  if [ "$want" = fail ] && [ $rc -eq 0 ]; then echo "FAIL: $name: passed"; exit 1; fi
}
repo; expect pass "clean repository"
repo; printf '// %s\npackage x\n' "$tag" > "$r/core/x/x.go"; gadd; expect fail "the tag outside the allowlist"
repo; printf 'RUN go build -tags %s -o /out/b ./cmd/b\nRUN bash scripts/refuse-lab-binary.sh /out/b\n' "$tag" > "$r/deploy/k8s/Dockerfile.b"; gadd; expect fail "the tag in a Dockerfile"
repo; printf 'RUN go build -o /out/b ./cmd/b\n' > "$r/deploy/k8s/Dockerfile.b"; gadd; expect fail "a Dockerfile without the refusal"
repo; printf 'RUN bash scripts/refuse-lab-binary.sh /out/b\nRUN go build -o /out/b ./cmd/b\n' > "$r/deploy/k8s/Dockerfile.b"; gadd; expect fail "the refusal before the build"
repo; printf 'steps:\n  - run: go build ./...\n  - with:\n      file: deploy/k8s/Dockerfile.b\n' > "$r/.github/workflows/publish-alpha-images.yml"; gadd; expect fail "a go build in the publish workflow"
repo; printf 'RUN go build -o /out/b ./cmd/b\n' > "$r/Dockerfile.root"; printf 'steps:\n  - with:\n      file: Dockerfile.root\n' > "$r/.github/workflows/publish-alpha-images.yml"; gadd; expect fail "publishing from a Dockerfile outside deploy/"
repo; rm -f "$r/.github/workflows/publish-alpha-images.yml"; gadd; expect fail "no readable publish workflow"
r="$t/missing"; expect fail "a missing repository"
r="$t/notgit"; mkdir -p "$r"; expect fail "a directory the scan cannot read as a repository"

b="$t/bin"; mkdir -p "$b"
printf '#!/bin/sh\necho "b revision=1 modified=false"\n' > "$b/release"
printf '#!/bin/sh\necho "b revision=1 modified=false LAB BUILD(%s)"\n' "$tag" > "$b/lab"
printf '#!/bin/sh\nexit 3\n' > "$b/broken"
printf '#!/bin/sh\nexit 0\n' > "$b/silent"
chmod +x "$b"/*
bash "$refuse" "$b/release" >/dev/null || { echo "FAIL: refuse-lab-binary refused a release binary"; exit 1; }
for x in lab broken silent; do
  if bash "$refuse" "$b/release" "$b/$x" >/dev/null 2>&1; then echo "FAIL: refuse-lab-binary passed a $x binary"; exit 1; fi
done
if bash "$refuse" >/dev/null 2>&1; then echo "FAIL: refuse-lab-binary passed with no binary"; exit 1; fi
echo "lab-tag-check controls: OK ($n repositories, 4 binaries)"
