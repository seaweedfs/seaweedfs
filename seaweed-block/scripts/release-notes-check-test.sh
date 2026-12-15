#!/usr/bin/env bash
# Controls for release-notes-check.sh and for the publish workflow's use of
# it. Part 1 drives the script against small notes directories, with released
# notes and with the "(unreleased)" placeholder, for a final version and for a
# release candidate. Part 2 runs
# the workflow's own tag step (cut out of block-release.yml) in a stand-in
# repository, and expects a refusal to leave no image tag behind. Exit 0 when
# every control holds. RELEASE_NOTES_CHECK names another copy of the script to
# test (used to show a control failing against an older copy).
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
check=${RELEASE_NOTES_CHECK:-$here/release-notes-check.sh}
workflow=$(cd "$here/../.." && pwd)/.github/workflows/block-release.yml
t=$(mktemp -d); trap 'rm -rf -- "${t:?}"' EXIT
n=0
notes() { # notes VERSION TEXT...: a module in $t/m<n> whose notes for VERSION hold TEXT (printf format)
  n=$((n+1)); m="$t/m$n"; mkdir -p "$m/docs/releases"
  local v=$1; shift
  # shellcheck disable=SC2059
  printf "$@" > "$m/docs/releases/$v.md"
}
expect() { # expect pass|fail NAME VERSION [TEXT]: the script's verdict on the current module; a refusal names TEXT
  local want=$1 name=$2 version=$3 text=${4:-} rc=0 out
  out=$(bash "$check" "$version" "$m" 2>&1) || rc=$?
  if [ "$want" = pass ] && [ $rc -ne 0 ]; then echo "FAIL: $name: refused: $out"; exit 1; fi
  if [ "$want" = fail ] && [ $rc -eq 0 ]; then echo "FAIL: $name: passed: $out"; exit 1; fi
  if [ "$want" = fail ] && [[ "$out" != "refusing to publish: "*"$text"* ]]; then echo "FAIL: $name: not the expected refusal: $out"; exit 1; fi
  if [ "$want" = pass ] && [ "$out" != "$m/docs/releases/${version%%-*}.md" ]; then echo "FAIL: $name: printed $out"; exit 1; fi
  echo "ok: $name"
}

# Part 1: the script.
real='# v9.9.9\n\nv9.9.9 is released (2026-01-01).\n'
notes v9.9.9 "$real"; expect pass "released notes, final version" v9.9.9
notes v9.9.9 "$real"; expect pass "released notes, release candidate" v9.9.9-rc1
notes v9.9.9 "$real"; expect fail "no notes for the version" v9.9.8
notes v9.9.9 ''; expect fail "empty notes, final version" v9.9.9
notes v9.9.9 ''; expect fail "empty notes, release candidate" v9.9.9-rc1
notes v9.9.9 '\n  \n\r\n'; expect fail "notes of blank lines only" v9.9.9
notes v9.9.9 '\xEF\xBB\xBF\n'; expect fail "notes of a byte order mark only" v9.9.9
notes v9.9.9 "$real"; expect fail "a tag that is not a version" v9.9
notes v9.9.9 "$real"; expect fail "a tag with a path in it" v9.9.9-../../x
# The placeholder a release candidate is cut with: a candidate publishes it, the final version never does.
placeholder='# v9.9.9 (unreleased)\n\nNotes follow at the release.\n'
notes v9.9.9 "$placeholder"; expect pass "placeholder notes, release candidate" v9.9.9-rc1
notes v9.9.9 "$placeholder"; expect fail "placeholder notes, final version" v9.9.9 "unreleased placeholder"
notes v9.9.9 '# v9.9.9 (Unreleased)\n'; expect fail "placeholder in another case" v9.9.9 "unreleased placeholder"
notes v9.9.9 '# v9.9.9 - UNRELEASED\n'; expect fail "placeholder without brackets" v9.9.9 "unreleased placeholder"
notes v9.9.9 '\n\n# v9.9.9 (unreleased)\n'; expect fail "placeholder after blank lines" v9.9.9 "unreleased placeholder"
notes v9.9.9 '\xEF\xBB\xBF# v9.9.9 (unreleased)\r\n'; expect fail "placeholder behind a byte order mark, CRLF" v9.9.9 "unreleased placeholder"
notes v9.9.9 '# v9.9.9\n\nChanges since v9.9.8 (unreleased work is not listed).\n'; expect pass "the word below the first line, final version" v9.9.9

# Part 2: the workflow's tag step, in a stand-in repository whose only tag is
# the one being published.
[ -f "$workflow" ] || { echo "FAIL: $workflow is missing"; exit 1; }
tr -d '\r' < "$workflow" > "$t/workflow.yml"
grep -q 'bash seaweed-block/scripts/release-notes-check.sh' "$t/workflow.yml" || { echo "FAIL: the publish workflow does not run release-notes-check.sh"; exit 1; }
checked=$(grep -n 'bash seaweed-block/scripts/release-notes-check.sh' "$t/workflow.yml" | head -n 1 | cut -d: -f1)
pushed=$(grep -n 'push: true' "$t/workflow.yml" | head -n 1 | cut -d: -f1)
[ -n "$pushed" ] && [ "$checked" -lt "$pushed" ] || { echo "FAIL: the notes check (line $checked) does not come before the first push (line ${pushed:-none})"; exit 1; }
echo "ok: the workflow checks the notes before its first push"
awk '
  $0 == "      - name: Compute image tags" { step = 1; next }
  step && /^      - name:/ { exit }
  step && run { sub(/^          /, ""); print }
  step && /^        run: \|/ { run = 1 }' "$t/workflow.yml" > "$t/step.sh"
[ -s "$t/step.sh" ] || { echo "FAIL: no 'Compute image tags' step in the publish workflow"; exit 1; }
mkdir -p "$t/tools"
printf '#!/bin/sh\necho seaweed-block/v9.9.9\n' > "$t/tools/git"; chmod +x "$t/tools/git"
step() { # step pass|fail NAME TAG TEXT...: run the tag step for TAG over notes holding TEXT
  local want=$1 name=$2 tag=$3 rc=0; shift 3
  n=$((n+1)); local r="$t/r$n"
  mkdir -p "$r/seaweed-block/scripts" "$r/seaweed-block/docs/releases"
  cp "$check" "$r/seaweed-block/scripts/release-notes-check.sh"
  # shellcheck disable=SC2059
  printf "$@" > "$r/seaweed-block/docs/releases/v9.9.9.md"
  (cd "$r" && PATH="$t/tools:$PATH" GITHUB_SHA=0123456789abcdef0123456789abcdef01234567 GITHUB_REF_NAME="seaweed-block/$tag" \
    GITHUB_OUTPUT="$r/output" BLOCK_IMAGE=example.invalid/block CSI_IMAGE=example.invalid/csi bash "$t/step.sh") > "$r/log" 2>&1 || rc=$?
  if [ "$want" = fail ]; then
    [ $rc -ne 0 ] || { echo "FAIL: $name: the step passed"; cat "$r/log"; exit 1; }
    grep -q '^refusing to publish: ' "$r/log" || { echo "FAIL: $name: no refusal line"; cat "$r/log"; exit 1; }
    if [ -e "$r/output" ] && grep -q 'tags' "$r/output"; then echo "FAIL: $name: image tags written after the refusal"; cat "$r/output"; exit 1; fi
  else
    [ $rc -eq 0 ] || { echo "FAIL: $name: the step failed"; cat "$r/log"; exit 1; }
    grep -q "^notes=.*seaweed-block/docs/releases/v9.9.9.md\$" "$r/output" || { echo "FAIL: $name: no notes output"; cat "$r/output"; exit 1; }
    grep -q "^example.invalid/block:$tag\$" "$r/output" || { echo "FAIL: $name: no image tag for $tag"; cat "$r/output"; exit 1; }
  fi
  echo "ok: workflow step: $name"
}
step pass "released notes, final version" v9.9.9 "$real"
step pass "released notes, release candidate" v9.9.9-rc1 "$real"
step fail "empty notes, final version" v9.9.9 ''
step fail "empty notes, release candidate" v9.9.9-rc1 ''
step pass "placeholder notes, release candidate" v9.9.9-rc1 "$placeholder"
step fail "placeholder notes, final version" v9.9.9 "$placeholder"
echo "release-notes-check-test: all controls hold"
