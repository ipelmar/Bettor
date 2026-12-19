#!/usr/bin/env bash
set -euo pipefail
root=$(cd -- "$(dirname -- "$0")/.." && pwd)
dest=${BETTOR_BIN_DIR:-"$HOME/.local/bin"}
"$root/scripts/build.sh" "$@"
mkdir -p -- "$dest"
work=$(mktemp -d)
tmp=$(mktemp "$dest/.bettor.XXXXXXXX")
trap 'rm -rf -- "$work"; rm -f -- "$tmp"' EXIT
install -m 0755 -- "$root/bin/bettor" "$tmp"
if ! "$tmp" -check-randomx >/dev/null 2>&1; then
    echo 'Installing the RandomX mining library for Bettor...'
    for tool in git cmake c++; do
        command -v "$tool" >/dev/null || { echo "Missing build tool: $tool" >&2; exit 1; }
    done
    git clone --depth 1 --branch v1.2.1 https://github.com/tevador/RandomX.git "$work/source"
    cmake -S "$work/source" -B "$work/build" -DBUILD_SHARED_LIBS=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build "$work/build" --target randomx --parallel 2
    libdir="$dest/../lib/bettor"
    mkdir -p -- "$libdir"
    staged=$(mktemp "$libdir/.randomx.XXXXXXXX")
    trap 'rm -rf -- "$work"; rm -f -- "$tmp" "$staged"' EXIT
    install -m 0755 -- "$work/build/librandomx.so" "$staged"
    mv -fT -- "$staged" "$libdir/librandomx.so"
    "$tmp" -check-randomx
fi
mv -fT -- "$tmp" "$dest/bettor"
printf 'Installed %s/bettor\n' "$dest"
if [[ ":$PATH:" != *":$dest:"* ]]; then
    printf 'Add this line to your shell startup file and run it in this terminal:\nexport PATH=%q:"$PATH"\n' "$dest"
fi
