#!/usr/bin/env bash
# Controls for after-merge-scope.sh: which changed files run the long tests.
# With the folder of the block module as an argument it also asks go list for the
# packages linked into the format v3 tests: a change of any of them must run v3.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd -P)
module=""; [ "$#" -eq 0 ] || module=$(cd "$1" && pwd -P)
d=$(mktemp -d); trap 'rm -rf "$d"' EXIT
cd "$d"; git init -q .
g() { git -c user.name=Example -c user.email=example@example.invalid -c commit.gpgsign=false "$@"; }
mkdir seaweed-block; echo a >seaweed-block/README.md; git add .; g commit -qm base; base=$(git rev-parse HEAD)
bad=0
t() { # WANT_PROCESS WANT_V3 FILE...
	local wp=$1 wv=$2 f got; shift 2
	git reset -q --hard "$base"
	for f; do mkdir -p "$(dirname "$f")"; echo x >>"$f"; done
	git add -A .; g commit -qm change
	for set in process v3; do
		want=$wp; [ $set = process ] || want=$wv
		got=$(cd seaweed-block && bash "$here/after-merge-scope.sh" $set HEAD^1 HEAD) || got=error
		[ "${got%% *}" = "$want" ] || { echo "after-merge-scope-test: $set $*: want $want, got $got"; bad=1; }
	done
}
b=seaweed-block
t skip skip $b/docs/a.md
t skip skip $b/core/csi/a.go
t skip skip weed/server/a.go
t skip skip .github/workflows/go.yml
t run run .github/workflows/block-test.yml
t run run .github/block/scripts/a.sh
t run run $b/.github/process-level-tests.txt
t run run $b/go.mod
t run run $b/core/storage/a.go
t skip run $b/core/storage/a_test.go
t run run $b/core/frontend/a.go
t skip run $b/core/recovery/a.go
t run skip $b/core/authority/a.go
t run skip $b/core/host/master/a.go
t run skip $b/core/lifecycle/a.go
t run skip $b/cmd/blockvolume/a_test.go
t run run $b/core/frontend/chunkstore/a.go
t run run $b/core/chunkkernel/a.go
t run run $b/core/storeident/a.go
t run run $b/core/hostlimit/a.go
t skip run $b/core/frontend/iscsi/a.go
t run run $b/core/rpc/link/a.go
t run run $b/core/frontend/chunkstore/layout/a.go
t skip skip $b/core/frontend/nbd/a.go
t run run $b/core/brandnew/a.go
t run run $b/brandnew/a.go
t run run $b/docs/a.md $b/core/storage/a.go
t run run "$b/core/storage/a b.go"
# A file that leaves a folder counts there too.
git reset -q --hard "$base"; mkdir -p $b/core/storage $b/docs; seq 50 >$b/core/storage/m.go; git add .; g commit -qm one
git mv $b/core/storage/m.go $b/docs/m.md; g commit -qm move
case $(bash "$here/after-merge-scope.sh" process HEAD^1 HEAD) in run*) ;; *) echo "after-merge-scope-test: a move out of core/storage was skipped"; bad=1 ;; esac
# An error is no answer.
if bash "$here/after-merge-scope.sh" process nosuchrev HEAD 2>/dev/null; then echo "after-merge-scope-test: an unknown base did not fail"; bad=1; fi
if bash "$here/after-merge-scope.sh" other HEAD^1 HEAD 2>/dev/null; then echo "after-merge-scope-test: an unknown set did not fail"; bad=1; fi
if [ -n "$module" ]; then
	mod=$(cd "$module" && go list -m)
	(cd "$module" && go list -test -deps -tags swblock_format_v3_test -f '{{if not .ForTest}}{{.ImportPath}}{{end}}' \
		./core/frontend/durable/ ./core/recovery/ ./core/replication/ ./core/transport/) | grep "^$mod/" | grep -v '\.test$' | sort -u >linked.txt
	[ "$(wc -l <linked.txt)" -ge 20 ] || { echo "after-merge-scope-test: go list names too few packages"; bad=1; }
	while read -r p; do
		case $(printf '%s\0' "$b/${p#"$mod"/}/a.go" | bash "$here/after-merge-scope.sh" v3 --stdin) in
		run*) ;; *) echo "after-merge-scope-test: $p is linked into the v3 tests and may skip them"; bad=1 ;;
		esac
	done <linked.txt
	echo "after-merge-scope-test: $(wc -l <linked.txt | tr -d ' ') linked packages checked"
fi
[ "$bad" -eq 0 ] && echo "after-merge-scope-test: ok" || exit 1
