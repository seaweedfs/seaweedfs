#!/usr/bin/env bash
# Usage (inside seaweed-block/): check-pr-base.sh BASE HEAD BODY TITLE [post-merge-review]
# Run only from a trusted base checkout; HEAD code is inspected as Git objects.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
base=${1:?BASE}; head=${2:?HEAD}; body=${3:?BODY}; title=${4:?TITLE}
review=${5:-}
[[ -z "$review" || "$review" == post-merge-review ]] || { echo "refusing: unknown review mode" >&2; exit 2; }
[ "$(git rev-parse HEAD)" = "$(git rev-parse "$base")" ] || { echo "refusing: checkout is not the trusted base" >&2; exit 2; }
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mb=$(git merge-base --all "$base" "$head")
[[ -n "$mb" && "$mb" != *$'\n'* ]] || { echo "refusing: expected one merge base" >&2; exit 2; }
bash "$here/post-merge-review-changed.sh" "$mb" "$head" >"$work/changed.bin"
bash "$here/changed-go-blobs.sh" "$mb" "$head" "$work/blobs"
bash .github/scripts/spec-trace-check.sh "$body" "$work/blobs" .github/model-code-trace.tsv <"$work/changed.bin"
bash "$here/public-text-check.sh" "$mb" "$head" "$title" "$body"
# The test wait list only shrinks: no (path, kind) total above the merge
# base's (Git objects only; skipped until the base carries the script).
if [ -f .github/scripts/test-wait-ratchet.py ]; then
  "${PYTHON:-python3}" -I .github/scripts/test-wait-ratchet.py "$mb" "$head"
fi

if [[ "$review" == post-merge-review ]]; then
  # The allow list covers module paths. Host paths require full review.
  git -C .. diff -z --name-only --no-renames "$mb" "$head" -- . ':(exclude)seaweed-block/' \
    ':(exclude).github/workflows/block-*.yml' ':(exclude).github/dockerfiles/block-*.Dockerfile' ':(exclude).github/block/**' >"$work/host.bin"
  if [[ -s "$work/host.bin" ]]; then
    while IFS= read -r -d '' path; do
      printf 'DENY host %q (outside seaweed-block)\n' "$path"
    done <"$work/host.bin"
    exit 1
  fi
  bash .github/scripts/post-merge-review-check.sh .github/post-merge-review-allow.txt <"$work/changed.bin"
fi
