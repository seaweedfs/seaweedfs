#!/usr/bin/env bash
# Vet every package for linux/arm64.
#
# A file named *_linux.go or *_linux_test.go is compiled for every Linux
# architecture, and the standard library does not offer the same calls on all
# of them: syscall.Dup2 exists on linux/amd64 and not on linux/arm64, which has
# only Dup3. "go vet ./..." runs for the machine's own architecture, so on an
# amd64 machine such a call passes every check and the package then does not
# build on arm64, tests included.
#
# go vet type-checks the test files as well, and cross-checking needs no arm64
# machine. Usage: vet-linux-arm64.sh [DIR] [go vet arguments...]; the default
# is "./..." in the current directory.
set -euo pipefail
dir=${1:-.}
[ $# -gt 0 ] && shift
[ $# -gt 0 ] || set -- ./...
cd "$dir"
GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go vet "$@"
echo "vet linux/arm64: ok ($*)"
