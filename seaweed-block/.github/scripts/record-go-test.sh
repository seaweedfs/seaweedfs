#!/usr/bin/env bash
# Keep timestamped Go events, while preserving the existing human output and
# nonzero pipeline status. One caller at a time appends to a job's event file.
set -euo pipefail
out=$1
shift
mkdir -p "$(dirname "$out")"
exec 3> >(tee -a "${out%.json}.stderr" >&2)
stderr_pid=$!
status=0
go test -json "$@" 2>&3 |
  tee -a "$out" |
  "${PYTHON:-python3}" -u "$(dirname "$0")/go-test-output.py" || status=$?
exec 3>&-
wait "$stderr_pid" || true
exit "$status"
