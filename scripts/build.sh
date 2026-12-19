#!/usr/bin/env bash
set -euo pipefail
root=$(cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"
mkdir -p bin
go build -mod=mod -buildvcs=false "$@" -o bin/bettor ./src
printf 'Built %s/bin/bettor\n' "$root"
