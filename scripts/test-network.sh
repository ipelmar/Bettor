#!/usr/bin/env bash
# Run four real Bettor processes using the configured Monero header source.
set -euo pipefail
root=$(cd -- "$(dirname -- "$0")/.." && pwd)
"$root/scripts/build.sh" "$@"
work=$(mktemp -d)
pids=()
cleanup() {
    for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
    wait || true
    rm -rf -- "$work"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
fail() {
    tail -n 12 "$work"/*.log >&2 || true
    exit 1
}
base=${BETTOR_TEST_PORT:-24100}
[[ $base =~ ^[1-9][0-9]{0,4}$ ]] && (( base <= 65530 )) || { echo 'Invalid BETTOR_TEST_PORT' >&2; exit 1; }
rpc=${BETTOR_MONEROD:-}
mkdir "$work/site"
body=$(basename "$work")
printf '%s' "$body" > "$work/site/index.html"
python3 -m http.server "$base" --bind 127.0.0.1 --directory "$work/site" >"$work/http.log" 2>&1 &
pids+=("$!")
start_node() {
    local num=$1
    shift
    "$root/bin/bettor" -data "$work/node$num" -listen "/ip4/127.0.0.1/tcp/$((base+num))" -monerod "$rpc" "$@" >"$work/node$num.log" 2>&1 &
    pids+=("$!")
}
start_node 1 -service "127.0.0.1:$base"
seed=''
for ((i=0;i<60;i++)); do
    seed=$(awk '/bootstrap address/{print $NF;exit}' "$work/node1.log")
    [[ -z $seed ]] || break
    kill -0 "${pids[1]}" 2>/dev/null || fail
    sleep 1
done
[[ -n $seed ]] || fail
start_node 2 -bootstrap "$seed"
start_node 3 -bootstrap "$seed"
proxy="127.0.0.1:$((base+5))"
start_node 4 -bootstrap "$seed" -socks "$proxy"
deadline=$((SECONDS+600))
while (( SECONDS < deadline )); do
    for pid in "${pids[@]}"; do kill -0 "$pid" 2>/dev/null || fail; done
    if reply=$(curl --silent --fail --max-time 10 --noproxy '' --socks5-hostname "$proxy" http://service.bettor/) && [[ $reply == "$body" ]]; then
        echo 'PASS: received the expected HTTP body through the four-node network.'
        exit 0
    fi
    sleep 2
done
echo 'Timed out waiting for the four-node HTTP circuit.' >&2
fail
