#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")/.."
if [[ ${BETTOR_TEST_RANDOMX:-} == 1 ]]; then
    libdir="${BETTOR_BIN_DIR:-$HOME/.local/bin}/../lib/bettor"
    if [[ -f "$libdir/librandomx.so" ]]; then
        export LD_LIBRARY_PATH="$libdir${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
    fi
fi
overlay_file=$(mktemp)
trap 'rm -f "$overlay_file"' EXIT
python3 scripts/test_overlay.py "$overlay_file"
go test -race -mod=mod -buildvcs=false -overlay "$overlay_file" "$@" ./...
