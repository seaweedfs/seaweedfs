#!/usr/bin/env bash
# Controls for lab-tag-check.sh: clean tree passes; the tag in a Dockerfile or
# in the publish workflow fails; in test.yml it passes.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
t=$(mktemp -d); trap 'rm -rf -- "${t:?}"' EXIT
mkdir -p "$t/deploy/k8s" "$t/.github/workflows"
echo 'RUN go build ./cmd/blockvolume' > "$t/deploy/k8s/Dockerfile.x"
echo 'run: go build ./...' > "$t/.github/workflows/publish.yml"
echo 'run: go test -tags swblock_lab_bigvol ./core/geometry/' > "$t/.github/workflows/test.yml"
bash "$here/lab-tag-check.sh" "$t" >/dev/null || { echo "FAIL: clean tree refused"; exit 1; }
echo 'RUN go build -tags swblock_lab_bigvol ./cmd/blockvolume' > "$t/deploy/k8s/Dockerfile.x"
if bash "$here/lab-tag-check.sh" "$t" >/dev/null; then echo "FAIL: tag in a Dockerfile passed"; exit 1; fi
echo 'RUN go build ./cmd/blockvolume' > "$t/deploy/k8s/Dockerfile.x"
echo 'run: go build -tags swblock_lab_bigvol ./...' > "$t/.github/workflows/publish.yml"
if bash "$here/lab-tag-check.sh" "$t" >/dev/null; then echo "FAIL: tag in the publish workflow passed"; exit 1; fi
echo "lab-tag-check controls: OK"
