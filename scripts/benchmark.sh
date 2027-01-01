#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")/.."
overlay_file=$(mktemp)
trap 'rm -f "$overlay_file"' EXIT
python3 scripts/test_overlay.py "$overlay_file"
go test -overlay "$overlay_file" -run '^$' -bench 'BenchmarkCachedTicketVerification' -benchmem ./src/internal/node "$@"
