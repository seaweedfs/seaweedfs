#!/usr/bin/env bash
# Controls for release-notes-check.sh and for the publish workflow's use of
# it. Part 1 drives the script against small notes directories, with released
# notes and with the "(unreleased)" placeholder, for a final version and for a
# release candidate. Part 2 runs
# the workflow's own tag step (cut out of block-release.yml) in a stand-in
# repository, as the runner runs it, and expects a refusal to leave no image
# tag behind. Part 3 shows that part 2 can fail: it rewrites the step's call
# in each way that hides a refusal from the shell, and expects the step to
# pass then. Exit 0 when every control holds. RELEASE_NOTES_CHECK names another copy of the script to
# test (used to show a control failing against an older copy).
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
check=${RELEASE_NOTES_CHECK:-$here/release-notes-check.sh}
workflow=$(cd "$here/../../.." && pwd)/.github/workflows/block-release.yml
t=$(mktemp -d); trap 'rm -rf -- "${t:?}"' EXIT
n=0
notes() { # notes VERSION TEXT...: a module in $t/m<n> whose notes for VERSION hold TEXT (printf format)
  n=$((n+1)); m="$t/m$n"; mkdir -p "$m/docs/releases"
  local v=$1; shift
  # shellcheck disable=SC2059
  printf "$@" > "$m/docs/releases/$v.md"
}
chart() { mkdir -p "$1/charts/seaweed-block"; printf 'apiVersion: v2\nversion: 1.0.0\nappVersion: "%s"\n' "$2" > "$1/charts/seaweed-block/Chart.yaml"; }
expect() { # expect pass|fail NAME VERSION [TEXT]: the script's verdict on the current module; a refusal names TEXT
  local want=$1 name=$2 version=$3 text=${4:-} rc=0 out
  chart "$m" "${chart_version-${version#v}}"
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
# The chart names the images of its release by its appVersion, which is the whole tag, with the suffix of a candidate.
notes v9.9.9 "$real"; chart_version=9.9.8 expect fail "a chart of another version, final version" v9.9.9 "appVersion"
notes v9.9.9 "$real"; chart_version=9.9.9-rc1 expect fail "a candidate's chart, final version" v9.9.9 "appVersion"
notes v9.9.9 "$real"; chart_version=9.9.9 expect fail "the final version's chart, release candidate" v9.9.9-rc1 "appVersion"
notes v9.9.9 "$real"; chart_version=9.9.9-rc2 expect fail "another candidate's chart, release candidate" v9.9.9-rc1 "appVersion"
notes v9.9.9 "$real"; chart_version= expect fail "a chart without a version" v9.9.9 "appVersion"
# The verdict does not rest on a tool's exit status: with a grep that fails
# (exit 2, as on a bad option or a broken install) the placeholder is still refused.
mkdir -p "$t/badgrep"; printf '#!/bin/sh\nexit 2\n' > "$t/badgrep/grep"; chmod +x "$t/badgrep/grep"
notes v9.9.9 "$placeholder"; PATH="$t/badgrep:$PATH" expect fail "placeholder notes, final version, with a failing grep" v9.9.9 "unreleased placeholder"
notes v9.9.9 "$real"; PATH="$t/badgrep:$PATH" expect pass "released notes, final version, with a failing grep" v9.9.9
# The one tool the script does call fails closed: with an awk that fails, released notes are refused.
mkdir -p "$t/badawk"; printf '#!/bin/sh\nexit 2\n' > "$t/badawk/awk"; chmod +x "$t/badawk/awk"
notes v9.9.9 "$real"; PATH="$t/badawk:$PATH" expect fail "released notes, final version, with a failing awk" v9.9.9 "cannot be read"
# Long notes: reading stops at the first line of text, and nothing upstream of it may die of a closed pipe.
long() { printf "$1"; for ((i = 0; i < 16500; i++)); do echo "An ordinary line of the notes, number $i."; done; }
notes v9.9.9 ''; long "$real" > "$m/docs/releases/v9.9.9.md"; expect pass "released notes of 16,500 lines, final version" v9.9.9
notes v9.9.9 ''; long "$placeholder" > "$m/docs/releases/v9.9.9.md"; expect fail "placeholder notes of 16,500 lines, final version" v9.9.9 "unreleased placeholder"
notes v9.9.9 ''; long "$placeholder" > "$m/docs/releases/v9.9.9.md"; expect pass "placeholder notes of 16,500 lines, release candidate" v9.9.9-rc1

# Part 2: the workflow's tag step, in a stand-in repository whose only tag is
# the one being published.
[ -f "$workflow" ] || { echo "FAIL: $workflow is missing"; exit 1; }
tr -d '\r' < "$workflow" > "$t/workflow.yml"
# The call is a plain assignment: under "set -e" its status is the script's.
# "export x=$(...)", "readonly", "local", a "|| true" and a substitution
# inside another command's words all hide that status (part 3).
call='notes="$(bash seaweed-block/.github/scripts/release-notes-check.sh "${version}")"'
awk '
  $0 == "      - name: Compute image tags" { step = 1; next }
  step && /^      - name:/ { exit }
  step && !run { print > head }
  step && run { sub(/^          /, ""); print }
  step && /^        run: \|/ { run = 1 }' head="$t/step.head" "$t/workflow.yml" > "$t/step.sh"
[ -s "$t/step.sh" ] || { echo "FAIL: no 'Compute image tags' step in the publish workflow"; exit 1; }
grep -qx '        shell: bash' "$t/step.head" || { echo "FAIL: the tag step does not name bash as its shell (the runner adds pipefail only then)"; exit 1; }
[ "$(head -n 1 "$t/step.sh")" = 'set -euo pipefail' ] || { echo "FAIL: the tag step does not begin with set -euo pipefail"; exit 1; }
[ "$(grep -c 'release-notes-check.sh' "$t/step.sh")" = 1 ] && grep -qxF "$call" "$t/step.sh" || { echo "FAIL: the tag step's call is not exactly: $call"; grep -n 'release-notes-check.sh' "$t/step.sh" || true; exit 1; }
echo "ok: the tag step calls the script in a plain assignment under set -euo pipefail"
checked=$(grep -n -m 1 'bash seaweed-block/.github/scripts/release-notes-check.sh' "$t/workflow.yml" | cut -d: -f1)
pushed=$(grep -n -m 1 'push: true' "$t/workflow.yml" | cut -d: -f1)
[ -n "$pushed" ] && [ "$checked" -lt "$pushed" ] || { echo "FAIL: the notes check (line $checked) does not come before the first push (line ${pushed:-none})"; exit 1; }
echo "ok: the workflow checks the notes before its first push"
mkdir -p "$t/tools"
printf '#!/bin/sh\necho seaweed-block/v9.9.9\n' > "$t/tools/git"; chmod +x "$t/tools/git"
run_step() { # run_step FILE TAG TEXT...: run a tag step for TAG over notes holding TEXT, as the runner does; sets r and rc
  local file=$1 tag=$2; shift 2
  n=$((n+1)); r="$t/r$n"; rc=0
  mkdir -p "$r/seaweed-block/.github/scripts" "$r/seaweed-block/docs/releases"
  cp "$check" "$r/seaweed-block/.github/scripts/release-notes-check.sh"
  # shellcheck disable=SC2059
  printf "$@" > "$r/seaweed-block/docs/releases/v9.9.9.md"
  chart "$r/seaweed-block" "${tag#v}"
  (cd "$r" && PATH="$t/tools:$PATH" GITHUB_SHA=0123456789abcdef0123456789abcdef01234567 GITHUB_REF_NAME="seaweed-block/$tag" \
    GITHUB_OUTPUT="$r/output" BLOCK_IMAGE=example.invalid/block CSI_IMAGE=example.invalid/csi \
    bash --noprofile --norc ${shell_flags--eo pipefail} "$file") > "$r/log" 2>&1 || rc=$?
}
published() { [ -e "$r/output" ] && grep -q 'tags' "$r/output"; }
step() { # step pass|fail NAME TAG TEXT...
  local want=$1 name=$2 tag=$3; shift 3
  run_step "$t/step.sh" "$tag" "$@"
  if [ "$want" = fail ]; then
    [ $rc -ne 0 ] || { echo "FAIL: $name: the step passed"; cat "$r/log"; exit 1; }
    grep -q '^refusing to publish: ' "$r/log" || { echo "FAIL: $name: no refusal line"; cat "$r/log"; exit 1; }
    if published; then echo "FAIL: $name: image tags written after the refusal"; cat "$r/output"; exit 1; fi
  else
    [ $rc -eq 0 ] || { echo "FAIL: $name: the step failed"; cat "$r/log"; exit 1; }
    grep -qxF "notes=$r/seaweed-block/docs/releases/v9.9.9.md" "$r/output" || { echo "FAIL: $name: the notes output is not the checked file"; cat "$r/output"; exit 1; }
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

# Which tag moves :alpha: the same step, over a list of tags. :alpha stays on
# the v1.1 line, so only a final v1.1.N that is the highest of that line
# moves it, whatever stands above it on another line.
alpha() { # alpha yes|no NAME TAG TAGS...: publish TAG in a repository whose tags are TAGS
  local want=$1 name=$2 tag=$3 line; shift 3
  n=$((n+1)); r="$t/r$n"; rc=0
  mkdir -p "$r/seaweed-block/.github/scripts" "$r/seaweed-block/docs/releases" "$r/tools"
  cp "$check" "$r/seaweed-block/.github/scripts/release-notes-check.sh"
  printf '%s\n' "$real" > "$r/seaweed-block/docs/releases/${tag%%-*}.md"
  chart "$r/seaweed-block" "${tag#v}"
  { echo '#!/bin/sh'; for line in "$@"; do echo "echo seaweed-block/$line"; done; } > "$r/tools/git"; chmod +x "$r/tools/git"
  (cd "$r" && PATH="$r/tools:$PATH" GITHUB_SHA=0123456789abcdef0123456789abcdef01234567 GITHUB_REF_NAME="seaweed-block/$tag" \
    GITHUB_OUTPUT="$r/output" BLOCK_IMAGE=example.invalid/block CSI_IMAGE=example.invalid/csi \
    bash --noprofile --norc -eo pipefail "$t/step.sh") > "$r/log" 2>&1 || rc=$?
  [ $rc -eq 0 ] || { echo "FAIL: :alpha, $name: the step failed"; cat "$r/log"; exit 1; }
  grep -q "^example.invalid/block:$tag\$" "$r/output" || { echo "FAIL: :alpha, $name: no image tag for $tag"; cat "$r/output"; exit 1; }
  local moved=no
  if grep -qx 'example.invalid/block:alpha' "$r/output" && grep -qx 'example.invalid/csi:alpha' "$r/output"; then moved=yes
  elif grep -q ':alpha$' "$r/output"; then echo "FAIL: :alpha, $name: one image moves and the other does not"; cat "$r/output"; exit 1; fi
  [ "$moved" = "$want" ] || { echo "FAIL: :alpha, $name: moved=$moved, want $want"; cat "$r/output"; exit 1; }
  echo "ok: :alpha moves=$moved: $name"
}
alpha no  "v1.2.0, the highest tag of all" v1.2.0 v1.1.3 v1.1.4 v1.2.0-rc.1 v1.2.0
alpha yes "v1.1.5, the highest of the v1.1 line, under a v1.2.0" v1.1.5 v1.1.4 v1.1.5-rc.1 v1.1.5 v1.2.0
alpha yes "v1.1.5, the highest of the v1.1 line, no other line yet" v1.1.5 v1.1.4 v1.1.5-rc.1 v1.1.5
alpha no  "v1.1.3, below the highest of its line" v1.1.3 v1.1.3 v1.1.4
alpha no  "a candidate of the v1.1 line" v1.1.5-rc.1 v1.1.4 v1.1.5-rc.1
alpha no  "a candidate of v1.2.0" v1.2.0-rc.1 v1.1.4 v1.2.0-rc.1

# Part 3: the step control above has teeth. Each rewrite of the call hides the
# script's refusal from the shell; the step then passes over placeholder notes
# and writes image tags, which is what "step fail" refuses. ("local" outside a
# function is an error by itself, so its mutant is a function.)
sub='$(bash seaweed-block/.github/scripts/release-notes-check.sh "${version}")'
written='echo "notes=${notes}" >> "$GITHUB_OUTPUT"'
mutant() { # mutant hides|stops NAME LINE [drop]: the step with its call replaced by LINE (drop: without its next line)
  local want=$1 name=$2
  OLD="$call" NEW="$3" awk -v drop="${4:-}" '
    $0 == ENVIRON["OLD"] { print ENVIRON["NEW"]; found = 1; if (drop) skip = 1; next }
    skip { skip = 0; next }
    { print }
    END { exit !found }' "$t/step.sh" > "$t/mutant.sh" || { echo "FAIL: mutant $name: the call was not found"; exit 1; }
  run_step "$t/mutant.sh" v9.9.9 "$placeholder"
  if [ "$want" = hides ] && { [ $rc -ne 0 ] || ! published; }; then echo "FAIL: mutant $name: the refusal was not hidden (exit $rc)"; cat "$r/log"; exit 1; fi
  if [ "$want" = stops ] && { [ $rc -eq 0 ] || published; }; then echo "FAIL: mutant $name: the refusal was hidden"; cat "$r/output"; exit 1; fi
  if [ "$want" = hides ]; then echo "ok: mutant: $name: hides the refusal"; else echo "ok: mutant: $name: the refusal still stops the step"; fi
}
mutant hides "export" "export notes=\"$sub\""
mutant hides "readonly" "readonly notes=\"$sub\""
mutant hides "declare" "declare notes=\"$sub\""
mutant hides "local, in a function that writes the output" "f() { local notes=\"$sub\"; $written; }; f" drop
mutant hides "the call followed by || true" "notes=\"$sub\" || true"
mutant hides "the substitution inside another command" "echo \"notes=$sub\" >> \"\$GITHUB_OUTPUT\"" drop
# A pipeline inside the substitution is stopped by pipefail, and only by it.
piped="notes=\"\$(bash seaweed-block/.github/scripts/release-notes-check.sh \"\${version}\" | tail -n 1)\""
mutant stops "a pipeline inside the substitution, under pipefail" "$piped"
sed -i '1s/^set -euo pipefail$/set -eu/' "$t/step.sh"
shell_flags=-e mutant hides "the same pipeline, with pipefail taken from the step and from the shell" "$piped"
echo "release-notes-check-test: all controls hold"
