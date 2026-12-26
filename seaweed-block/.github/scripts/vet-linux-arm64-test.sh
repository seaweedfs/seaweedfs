#!/usr/bin/env bash
# Controls for vet-linux-arm64.sh. Each case is a one-package module of its
# own with one file; the module needs nothing but the standard library. A call
# that linux/arm64 does not have must be refused in a *_linux.go file and in a
# *_linux_test.go file, and the same file with the call arm64 does have must
# pass. Exit 0 when every control holds.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
check="$here/vet-linux-arm64.sh"
t=$(mktemp -d); trap 'rm -rf -- "${t:?}"' EXIT
n=0
fail=0
mod() { # mod FILE CALL: a module in $t/m<n> whose FILE makes CALL
  n=$((n+1)); m="$t/m$n"
  mkdir -p "$m"
  printf 'module example.test/vetarm64\n\ngo 1.21\n' > "$m/go.mod"
  printf 'package p\n' > "$m/p.go"
  printf '//go:build linux\n\npackage p\n\nimport "syscall"\n\nfunc dup(a, b int) error { return %s }\n' "$2" > "$m/$1"
}
expect() { # expect WANT NAME: run the check on the current module
  local got=pass out
  out=$(GOFLAGS=-mod=mod GOWORK=off bash "$check" "$m" 2>&1) || got=refuse
  # A refusal counts only for the missing call, not for any other failure.
  if [ "$got" = refuse ] && ! printf '%s\n' "$out" | grep -q 'undefined: syscall.Dup2'; then
    got="refuse for another reason"
  fi
  if [ "$got" = "$1" ]; then
    echo "ok: $2 ($got)"
  else
    echo "FAIL: $2: want $1, got $got"; printf '%s\n' "$out" | sed 's/^/    /'; fail=1
  fi
}
mod dup_linux.go 'syscall.Dup2(a, b)';      expect refuse "Dup2 in a _linux.go file"
mod dup_linux_test.go 'syscall.Dup2(a, b)'; expect refuse "Dup2 in a _linux_test.go file"
mod dup_linux.go 'syscall.Dup3(a, b, 0)';      expect pass "Dup3 in a _linux.go file"
mod dup_linux_test.go 'syscall.Dup3(a, b, 0)'; expect pass "Dup3 in a _linux_test.go file"
exit "$fail"
