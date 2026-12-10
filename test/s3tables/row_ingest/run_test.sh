#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
exec "${PYTHON:-python3}" -m pytest -v -p no:cacheprovider row_ingest_test.py "$@"
