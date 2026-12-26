#!/usr/bin/env bash
# Usage: spec-trace-check.sh BODY_FILE [BLOBS] [MODEL_MAP] < changes
#
# Checks the spec trace in a PR description. changes are NUL-separated
# STATUS, PATH pairs (post-merge-review-changed.sh).
#
# - Feature:, Machine/INV:, Model: and Red-first: each start a line (after
#   optional indentation, a list marker or bold) and carry a value that is not
#   a template placeholder; "NONE:" needs a reason of at least 10 characters.
# - Machine/INV: starts with exactly one PR kind: "IMPL <machine>.<transition>",
#   "FIX <INV-ID>", "CHANGE <machine>", or one of the kinds a PR that changes
#   no behaviour may use, each checked against what it changes:
#   DOCS (docs outside docs/spec/, tests, and non-test Go whose tokens are
#   unchanged: BLOBS holds old/<path> and new/<path> for each changed non-test
#   Go file, compared by sametokens.go), TEST (only tests, testdata, test
#   helpers and runner scenarios, testops/scenarios/*.yaml), CI (only
#   .github/). NONE is not a kind. Known limit: a docs file that is
#   go:embed-ed into a binary changes behaviour under DOCS (none today).
# - Simplest: (20+ characters) is present when the PR adds, modifies or
#   deletes non-test Go under core/ or cmd/.
# - Whatever the kind: no changed Go file in BLOBS outside the test helpers
#   (*/testutil/ and internal/weedtest/) and *_test.go imports a test helper
#   (helperimports.go), so a helper's change under TEST or DOCS cannot reach
#   the product.
#
# Prints every problem and exits 1 if there is one; exits 0 if none, 2 on a
# usage error or a malformed change list.
set -euo pipefail

body_file=${1:?usage: spec-trace-check.sh BODY_FILE [BLOBS] < changes}
blobs=${2-}
model_map=${3-}
here=$(cd "$(dirname "$0")" && pwd)
[[ -f $body_file ]] || { echo "spec-trace: body file $body_file missing" >&2; exit 2; }
body=$(tr -d '\r' <"$body_file")

# value KEY: the text after KEY on the first line that starts with KEY,
# trimmed. A key inside another word ("Not-Feature:") does not count.
value() {
	local line
	line=$(printf '%s\n' "$body" | grep -m1 -E "^[[:space:]]*([-*][[:space:]]+)?(\*\*)?$1" || true)
	[[ -n $line ]] || return 0
	line=${line#*"$1"}
	line=${line#\*\*}
	line=${line#"${line%%[![:space:]]*}"}
	printf '%s' "${line%"${line##*[![:space:]]}"}"
}

bad=0
problem() { echo "spec-trace: $1"; bad=1; }

# Each trace line is declared once: a second Machine/INV line could carry a
# second kind past the check.
for key in Feature: Machine/INV: Model: Red-first: Simplest:; do
	n=$(printf '%s\n' "$body" | grep -cE "^[[:space:]]*([-*][[:space:]]+)?(\*\*)?$key" || true)
	((n <= 1)) || problem "$key is declared $n times; declare it once"
done

for key in Feature: Machine/INV: Model: Red-first:; do
	v=$(value "$key")
	if [[ -z $v ]]; then
		problem "missing or empty $key"
	elif [[ $v == '<'* ]]; then
		problem "$key still holds the template placeholder"
	elif [[ $v == NONE:* ]]; then
		r=${v#NONE:}
		r=${r#"${r%%[![:space:]]*}"}
		((${#r} >= 10)) || problem "$key NONE needs a reason of at least 10 characters"
	fi
done

# One kind token, ending at the line end, a space, a comma or a slash.
end='($|[[:space:],/])'
kind_re="^(IMPL [A-Za-z0-9_]+[.][A-Za-z0-9_>.-]+|FIX INV-[A-Z0-9]+(-[A-Z0-9]+)*|CHANGE [A-Za-z0-9_]+|DOCS|TEST|CI)$end"
kind=""
mi=$(value Machine/INV:)
if [[ -n $mi && $mi != '<'* ]]; then
	if [[ ! $mi =~ $kind_re ]]; then
		problem "Machine/INV: must start with IMPL <machine>.<transition>, FIX <INV-ID>, CHANGE <machine>, DOCS, TEST or CI"
	else
		token=${BASH_REMATCH[1]}
		if [[ ${mi#"${BASH_REMATCH[0]}"} =~ (^|[^A-Za-z0-9_])(IMPL|FIX|CHANGE|DOCS|TEST|CI)([^A-Za-z0-9_]|$) ]]; then
			problem "Machine/INV: names more than one kind; a PR is exactly one kind"
		else
			kind=${token%% *}
		fi
	fi
fi

is_helper() { [[ $1 == */testutil/* || $1 == internal/weedtest/* ]]; }
# A runner scenario under testops/scenarios/ is a test definition.
is_test() { is_helper "$1" || [[ $1 == *_test.go || $1 == testdata/* || $1 == */testdata/* || $1 == testops/scenarios/*.yaml ]]; }
# docs/spec holds the models: changing one is not a docs change.
is_doc() { [[ $1 != docs/spec/* ]] && [[ $1 == *.md || $1 == docs/* ]]; }
core=0
paths=()
while IFS= read -r -d '' status; do
	[[ $status == [ADMT] ]] || { echo "spec-trace: malformed change list: status ${status@Q}" >&2; exit 2; }
	IFS= read -r -d '' path || { echo "spec-trace: malformed change list: status $status without a path" >&2; exit 2; }
	[[ -n $path ]] || { echo "spec-trace: malformed change list: empty path" >&2; exit 2; }
	[[ $path != seaweed-block/* ]] || { echo "spec-trace: $path is not relative to the module: make the change list inside seaweed-block/" >&2; exit 2; }
	paths+=("$path")
	if [[ $path == core/*.go || $path == cmd/*.go ]] && [[ $path != *_test.go ]]; then
		core=1
	fi
done
# A record cut off before its NUL is malformed, not skipped.
[[ -z ${status-} ]] || { echo "spec-trace: malformed change list: unterminated record" >&2; exit 2; }
if [[ -n $model_map ]]; then
	model_status=0
	{ if ((${#paths[@]})); then printf '%s\0' "${paths[@]}"; fi; } |
		"${PYTHON:-python3}" -B "$here/model-trace-check.py" "$model_map" "$(value Model:)" || model_status=$?
	case $model_status in
	0) ;;
	1) bad=1 ;;
	*) exit "$model_status" ;;
	esac
fi
# Built here, not run with "go run": that would take the .go arguments as
# more source files of the program.
bin=$(mktemp -d)
trap 'rm -rf "$bin"' EXIT
if [[ -n $blobs && -d $blobs/new ]]; then
	if ! go build -o "$bin/helperimports" "$here/helperimports.go" || ! importers=$("$bin/helperimports" "$blobs/new"); then
		echo "spec-trace: the changed Go files were not checked for imports of test helpers" >&2
		exit 2
	fi
	while IFS= read -r p; do
		[[ -z $p ]] || is_helper "$p" || problem "$p imports a test helper: only tests and test helpers may"
	done <<<"$importers"
fi
if ((core)); then
	s=$(value Simplest:)
	if ((${#s} < 20)) || [[ $s == '<'* ]]; then
		problem "Simplest: (20+ characters) is required when non-test Go under core/ or cmd/ changes"
	fi
fi

case $kind in
CI)
	for p in ${paths[@]+"${paths[@]}"}; do
		[[ $p == .github/* ]] || problem "kind CI: $p is outside .github/ (scripts/ holds shipped install and deploy scripts)"
	done
	;;
TEST)
	for p in ${paths[@]+"${paths[@]}"}; do
		is_test "$p" || problem "kind TEST: $p is not a test, testdata or test helper"
	done
	;;
DOCS)
	gofiles=()
	for p in ${paths[@]+"${paths[@]}"}; do
		if is_doc "$p" || is_test "$p"; then continue; fi
		if [[ $p == *.go ]]; then gofiles+=("$p"); continue; fi
		problem "kind DOCS: $p is neither docs, a test, nor Go"
	done
	if ((${#gofiles[@]})); then
		if [[ -z $blobs || ! -d $blobs ]]; then
			problem "kind DOCS: non-test Go changed but no old/new blobs were given to compare"
		else
			if ! go build -o "$bin/sametokens" "$here/sametokens.go"; then
				echo "spec-trace: could not build sametokens.go; the DOCS check did not run" >&2
				exit 2
			fi
			for p in "${gofiles[@]}"; do
				if [[ ! -e $blobs/old/$p && ! -e $blobs/new/$p ]]; then
					problem "kind DOCS: $p has no old or new blob, so it was not compared"
					continue
				fi
				rc=0
				"$bin/sametokens" "$blobs/old/$p" "$blobs/new/$p" >/dev/null || rc=$?
				case $rc in
				0) ;;
				1) problem "kind DOCS: $p changes more than comments (its Go tokens differ)" ;;
				*)
					echo "spec-trace: sametokens failed on $p (exit $rc); the DOCS check did not run" >&2
					exit 2
					;;
				esac
			done
		fi
	fi
	;;
esac

exit $bad
