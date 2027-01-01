#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")/.."
for checkout_variable in BETTOR_TEST_RELAYTOR_DIR BETTOR_TEST_STORTOR_DIR; do
    checkout=${!checkout_variable:-}
    if [[ -n $checkout ]]; then
        if ! absolute_checkout=$(cd -- "$checkout" && pwd -P); then
            printf 'Invalid checkout in %s: %s\n' "$checkout_variable" "$checkout" >&2
            exit 1
        fi
        export "$checkout_variable=$absolute_checkout"
    fi
done
if [[ ${BETTOR_TEST_RANDOMX:-} == 1 ]]; then
    libdir="${BETTOR_BIN_DIR:-$HOME/.local/bin}/../lib/bettor"
    if [[ -f "$libdir/librandomx.so" ]]; then
        export LD_LIBRARY_PATH="$libdir${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
    fi
fi
overlay_file=$(mktemp)
trap 'rm -f "$overlay_file"' EXIT
python3 scripts/test_overlay.py "$overlay_file"
# Go's cache does not track source files in the external integration checkouts.
cache_flags=()
if [[ -n ${BETTOR_TEST_RELAYTOR_DIR:-} || -n ${BETTOR_TEST_STORTOR_DIR:-} ]]; then
    cache_flags=(-count=1)
fi
go test -race -mod=mod -buildvcs=false -overlay "$overlay_file" "${cache_flags[@]}" "$@" ./...
