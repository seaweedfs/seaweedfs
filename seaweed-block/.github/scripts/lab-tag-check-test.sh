#!/usr/bin/env bash
# Controls for lab-tag-check.sh and scripts/refuse-lab-binary.sh. Each case
# builds a small git repository from the real image recipes and publish
# workflow with one contamination, and expects a refusal; the unchanged copy
# passes. The refusal script is driven with stand-in binaries. Exit 0 when
# every control holds.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
src=$(cd "$here/../.." && pwd)
check="$here/lab-tag-check.sh"
refuse="$src/scripts/refuse-lab-binary.sh"
t=$(mktemp -d); trap 'rm -rf -- "${t:?}"' EXIT
tag=swblock_lab_bigvol
sw=deploy/k8s/g15b/Dockerfile.sw-block
csi=deploy/k8s/g15b/Dockerfile.blockcsi
pub=.github/workflows/publish-alpha-images.yml
n=0
gadd() { git -C "$r" -c core.autocrlf=false -c core.safecrlf=false add -A; }
repo() { # the real recipes and publish workflow, plus one allowed file, in $t/r<n>
  n=$((n+1)); r="$t/r$n"
  mkdir -p "$r/deploy/k8s/g15b" "$r/.github/workflows" "$r/core/geometry" "$r/core/x"
  tr -d '\r' < "$src/$sw" > "$r/$sw"
  tr -d '\r' < "$src/$csi" > "$r/$csi"
  tr -d '\r' < "$src/$pub" > "$r/$pub"
  printf '//go:build %s\npackage geometry\n' "$tag" > "$r/core/geometry/volume_size_lab.go"
  printf 'package x\n' > "$r/core/x/x.go"
  git -C "$r" init -q && gadd
}
edit() { # edit FILE SED: change one file of the current repository
  sed -i "$2" "$r/$1" && gadd
}
expect() { # expect pass|fail name
  local want=$1 name=$2 rc=0
  bash "$check" "$r" >/dev/null 2>&1 || rc=$?
  if [ "$want" = pass ] && [ $rc -ne 0 ]; then echo "FAIL: $name: refused"; bash "$check" "$r" || true; exit 1; fi
  if [ "$want" = fail ] && [ $rc -eq 0 ]; then echo "FAIL: $name: passed"; exit 1; fi
}
repo; expect pass "the real recipes, unchanged"
repo; printf '// %s\npackage x\n' "$tag" > "$r/core/x/x.go"; gadd; expect fail "the tag outside the allowlist"
repo; printf '// swblock_v11_format
package x
' > "$r/core/x/x.go"; gadd; expect fail "the format tag outside the allowlist"
repo; edit "$sw" "s#go build -o /out/blockvolume#go build -tags swblock_v11_format -o /out/blockvolume#"; expect fail "the format tag in a real recipe's build"
repo; edit "$sw" "s#go build -o /out/blockvolume#go build -tags $tag -o /out/blockvolume#"; expect fail "the tag in a real recipe's build"
repo; edit "$sw" '/^RUN bash scripts\/refuse-lab-binary.sh/d'; expect fail "the real recipe's RUN guard deleted, its comment kept"
repo; edit "$csi" '/^RUN bash scripts\/refuse-lab-binary.sh/d'; expect fail "the CSI recipe's RUN guard deleted, its comment kept"
repo; edit "$sw" 's#^RUN bash scripts/refuse-lab-binary.sh#\# RUN bash scripts/refuse-lab-binary.sh#'; expect fail "the RUN guard commented out"
repo; edit "$sw" 's#^\(RUN bash scripts/refuse-lab-binary.sh.*\) /out/sw-block#\1#'; expect fail "a built binary left out of the refusal"
repo; edit "$sw" 's#/out/blockvolume ./cmd/blockvolume#/out/blockvolume ./cmd/blockvolume \&\& \\n    CGO_ENABLED=0 go build -o /out/extra ./cmd/extra#'; expect fail "a new binary built and not refused"
repo; guard=$(grep '^RUN bash scripts/refuse-lab-binary.sh' "$r/$sw"); edit "$sw" '/^RUN bash scripts\/refuse-lab-binary.sh/d'; sed -i "s#^RUN CGO_ENABLED=0 go build#$guard\nRUN CGO_ENABLED=0 go build#" "$r/$sw"; gadd; expect fail "the refusal before the build"
repo; printf '      - run: go build ./...\n' >> "$r/$pub"; gadd; expect fail "a go build in the publish workflow"
repo; edit "$pub" "s#file: $csi#file: Dockerfile.root#"; printf 'RUN go build -o /out/b ./cmd/b\n' > "$r/Dockerfile.root"; gadd; expect fail "publishing from a Dockerfile outside deploy/"
repo; rm -f "$r/$pub"; gadd; expect fail "no readable publish workflow"
repo; ln -s missing-target "$r/deploy/k8s/g15b/Dockerfile.dangling" 2>/dev/null || true
if [ -L "$r/deploy/k8s/g15b/Dockerfile.dangling" ]; then gadd; expect fail "an image Dockerfile that cannot be read"; else echo "note: no symlinks here; the unreadable-recipe control runs on Linux"; fi
r="$t/missing"; expect fail "a missing repository"
r="$t/notgit"; mkdir -p "$r"; expect fail "a directory the scan cannot read as a repository"

b="$t/bin"; mkdir -p "$b"
printf '#!/bin/sh\necho "b revision=1 modified=false"\n' > "$b/release"
printf '#!/bin/sh\necho "b revision=1 modified=false LAB BUILD(%s)"\n' "$tag" > "$b/lab"
printf '#!/bin/sh
echo "b revision=1 modified=false LAB BUILD(swblock_v11_format)"
' > "$b/draft"
printf '#!/bin/sh\nexit 3\n' > "$b/broken"
printf '#!/bin/sh\nexit 0\n' > "$b/silent"
chmod +x "$b"/*
bash "$refuse" "$b/release" >/dev/null || { echo "FAIL: refuse-lab-binary refused a release binary"; exit 1; }
for x in lab draft broken silent; do
  if bash "$refuse" "$b/release" "$b/$x" >/dev/null 2>&1; then echo "FAIL: refuse-lab-binary passed a $x binary"; exit 1; fi
done
if bash "$refuse" >/dev/null 2>&1; then echo "FAIL: refuse-lab-binary passed with no binary"; exit 1; fi
echo "lab-tag-check controls: OK ($n repositories, 5 binaries)"
