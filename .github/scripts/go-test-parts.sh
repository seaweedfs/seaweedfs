#!/usr/bin/env bash
# Runs the Go tests of ./weed in less time than one "go test ./...".
#
# The tests of a few packages mostly wait, for a timeout or a retry, and run one
# after another. Each of these packages is compiled once, and its tests are dealt
# out to several processes that run at the same time. All other packages run with
# "go test" as usual.
#
# usage: go-test-parts.sh "mount=8 server=8" [go test flags that also suit a build]
# SHORT=1 runs the tests with -short.
set -euo pipefail

split=$1
shift
cd "$(dirname "$0")/../../weed"
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
short=()
[ -z "${SHORT:-}" ] || short=(-test.short)

dirs=() others=$(go list ./...)
for entry in $split; do
  dirs+=("./${entry%=*}")
  others=$(grep -vx "github.com/seaweedfs/seaweedfs/weed/${entry%=*}" <<< "$others")
done
mkdir "$out/bin"
go test -c -o "$out/bin/" "$@" "${dirs[@]}"

pids=() names=()
start() { # name, command...
  local name=$1
  shift
  "$@" > "$out/$name.log" 2>&1 &
  pids+=($!) names+=("$name")
}

part() { # package, binary, file with the names of its tests
  cd "$1"
  "$2" "${short[@]}" -test.timeout=20m -test.v -test.run "^($(paste -sd'|' "$3"))\$"
}

for entry in $split; do
  package=${entry%=*} parts=${entry#*=}
  binary=$out/bin/$(basename "$package").test
  (cd "$package" && "$binary" -test.list .) | grep -E '^(Test|Example|Fuzz)' > "$out/list"
  for ((i = 0; i < parts; i++)); do
    name=${package//\//-}-$((i + 1))
    awk -v n="$parts" -v i="$i" 'NR % n == i' "$out/list" > "$out/$name.tests"
    start "$name" part "$package" "$binary" "$out/$name.tests"
  done
done
# shellcheck disable=SC2086 # one argument per package
start others go test -timeout 20m "${short[@]/-test.short/-short}" "$@" $others

failed=0
for i in "${!pids[@]}"; do
  name=${names[$i]} status=0
  wait "${pids[$i]}" || status=$?
  if [ "$name" = others ]; then
    cat "$out/others.log"
  elif [ $status -eq 0 ]; then
    echo "ok    $name: $(grep -c '^=== RUN   [^/]*$' "$out/$name.log") of $(wc -l < "$out/$name.tests") tests"
  else
    echo "::group::log of $name"
    cat "$out/$name.log"
    echo "::endgroup::"
  fi
  if [ $status -ne 0 ]; then
    failed=1
    echo "FAIL  $name (exit $status)"
    grep -hE '^\s*--- FAIL|^panic:' "$out/$name.log" || true
  fi
done
exit $failed
