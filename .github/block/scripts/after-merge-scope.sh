#!/usr/bin/env bash
# after-merge-scope.sh process|v3 BASE HEAD (or: process|v3 --stdin, with a
# NUL-separated list of files from the root of the repository): decides whether an ordinary pull
# request runs the long tests that otherwise run only after the merge:
#   process  the names marked "after-merge" in process-level-tests.txt
#   v3       the format v3 tagged tests
# It prints "run N FIRST" when one of the N changed files (FIRST is one) may
# touch their code, or "skip N", and exits 0. Any error exits nonzero, and the
# caller then runs the tests: an error never selects skip.
#
# The lists name what may SKIP. A folder that is not named runs the tests, so a
# new folder is safe without a change here. For v3 no package that is linked into
# its tests may skip (after-merge-scope-test.sh asks go list). The process-level
# tests start whole programs, so their list is by what the tests are about: the
# other process-level tests run on every pull request with the same programs.
# The TestNeverStarted tests guard the
# right to delete the files of a volume: do not add core/authority, core/host,
# core/lifecycle or core/storage to the process list.
set -euo pipefail
[ "$#" -eq 3 ] || [ "${2:-}" = --stdin ] || { echo "usage: after-merge-scope.sh process|v3 BASE HEAD" >&2; exit 2; }
case $1 in process | v3) ;; *) echo "after-merge-scope: unknown set $1" >&2; exit 2 ;; esac
may_skip() { # SET FILE, from the root of the repository
	case $2 in
	.github/*block* | seaweed-block/.github/*) return 1 ;;
	seaweed-block/*) ;;
	*) return 0 ;; # not part of the block module
	esac
	local f=${2#seaweed-block/}
	case $f in
	docs/* | examples/* | charts/* | deploy/* | testops/* | scripts/*) return 0 ;;
	AGENTS.md | LICENSE | README.md | mkdocs.yml | .gitattributes | .gitignore) return 0 ;;
	core/calibration/* | core/conformance/* | core/csi/* | core/launcher/* | core/ops/* | core/runtime/*) return 0 ;;
	core/frontend/kmod/* | core/frontend/memback/* | core/frontend/nbd/* | core/frontend/nvmerdma/* | core/frontend/testback/*) return 0 ;;
	cmd/blockcsi/* | cmd/m01verify/* | cmd/sparrow/* | cmd/sw-block/* | cmd/sw-testops/*) return 0 ;;
	esac
	if [ "$1" = process ]; then
		case $f in
		core/frontend/iscsi/* | core/frontend/nvme/* | core/frontend/ublk/* | core/iolatency/*) return 0 ;;
		core/adapter/* | core/engine/* | core/recovery/* | core/replication/* | core/transport/*) return 0 ;;
		cmd/blockvolume/*) return 1 ;;
		core/*_test.go | cmd/*_test.go | internal/*_test.go) return 0 ;;
		esac
	else
		case $f in
		core/auth/* | core/authority/* | core/host/* | core/lifecycle/* | core/schema/*) return 0 ;;
		cmd/blockmaster/* | cmd/blockvolume/*) return 0 ;;
		esac
	fi
	return 1
}
list=$(mktemp)
trap 'rm -f "$list"' EXIT
if [ "$2" = --stdin ]; then
	cat >"$list"
elif ! git -C "$(git rev-parse --show-toplevel)" diff --name-only --no-renames -z "$2" "$3" -- >"$list"; then
	echo "after-merge-scope: git diff $2 $3 failed" >&2
	exit 2
fi
n=0
hit=""
while IFS= read -r -d '' f; do
	n=$((n + 1))
	[ -n "$hit" ] || may_skip "$1" "$f" || hit=$f
done <"$list"
if [ -n "$hit" ]; then
	echo "run $n $hit"
else
	echo "skip $n"
fi
