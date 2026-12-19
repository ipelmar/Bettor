#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")/.."
if [[ ${BETTOR_TEST_RANDOMX:-} == 1 ]]; then
    libdir="${BETTOR_BIN_DIR:-$HOME/.local/bin}/../lib/bettor"
    if [[ -f "$libdir/librandomx.so" ]]; then
        export LD_LIBRARY_PATH="$libdir${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
    fi
fi
exec go test -race -mod=mod -buildvcs=false "$@" ./src/...
