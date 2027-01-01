# Bettor technical guide

Bettor is an experimental Go onion-routing network with proof-of-work relay admission. A SOCKS5 CONNECT request opens a fresh circuit (three hops by default) through verified libp2p peers. Clients can reach a service exposed by an exit or use an opt-in public web exit. Bettor uses its own protocol. The separate Relaytor library uses Bettor circuits to connect contacts by ID.

## Install on Linux

From the repository, run:

```bash
./scripts/install.sh
export PATH="$HOME/.local/bin:$PATH"
bettor -help
bettor
```

The installer builds the CLI and installs it in `~/.local/bin`. Add the export line to `~/.bashrc` (or `~/.zshrc` for Zsh) once so new terminals can run `bettor` from any directory. Bettor stores its identity in `~/.local/share/bettor` (under `$XDG_DATA_HOME/bettor` if configured). If your previous identity lives in a project’s `.bettor` directory, use `bettor -interactive -data /absolute/path/to/.bettor` to keep using it. Set `BETTOR_BIN_DIR` to choose another installation directory. Re-run the installer after updating the checkout.

Building requires Go 1.25.7 or later, a C toolchain with cgo enabled, and access to the pinned Go dependencies. Bettor discovers HTTPS RPC hosts from the [Monero node directory](https://monero.fail/nodes.json). It samples up to five distinct hostnames and requires two matching 30-block windows, including their RandomX seeds. This RPC client relies on the directory and the responding nodes for its chain view. Hosts can observe the requesting IP, and different hostnames can share an operator. Set `-monerod URL` to use one explicitly trusted daemon. Run `bettor -follow-headers` to track the tip with mining and relay services off. [Monero daemon RPC](https://docs.getmonero.org/rpc-library/monerod-rpc/)

The installer checks RandomX against a known hash. If needed, it builds the pinned library using Git, CMake and a C++ compiler, then installs it in `../lib/bettor` relative to the binary directory. No shell library-path setting is required. To check an installation, run `bettor -check-randomx`. [RandomX v1.2.1](https://github.com/tevador/RandomX/tree/v1.2.1)

## Code layout

| Path | Responsibility |
| --- | --- |
| [`src/main.go`](../src/main.go) | Executable entry point used by `go run ./src` and the installer. |
| [`src/cli/`](../src/cli/) | Command flags, dashboard, line console, and attachment to the background node. |
| [`src/internal/node/`](../src/internal/node/) | Worker startup, ticket lifecycle, discovery, circuit forwarding, SOCKS, and background service controls. |
| [`src/internal/chain/`](../src/internal/chain/) and [`src/internal/randomx/`](../src/internal/randomx/) | Monero header retrieval and native proof-of-work hashing. |
| [`src/internal/directoryrecords/`](../src/internal/directoryrecords/) | Validation of expiring signed directory records; endpoint keys and session logic live in Relaytor. |
| [`src/internal/circuitapi/`](../src/internal/circuitapi/) | Versioned local circuit primitive socket used by Relaytor and other local clients. |
| [`src/internal/control/`](../src/internal/control/) | Request and reply types and a client for the local node socket. |
| [`src/internal/wire/`](../src/internal/wire/) and [`src/internal/netpolicy/`](../src/internal/netpolicy/) | Frame and cell encoding, and public IP address policy. |
| [`tests/testdata/`](../tests/testdata/) | Protocol, recovery, session, and native network tests. |
| [`scripts/`](../scripts/) | Build, install, and test entry points. |

The CLI passes a worker configuration into the node package. The dashboard communicates with a running worker through the local control socket. Tests import the internal packages and use the normal protocol handlers with simulated transports or fixtures. The tests live under `src/` so they can import `src/internal/` under Go’s internal package rule. All packages share the root Go module.

## Build and test

Run `./scripts/test.sh` for the full suite. It maps files from `tests/testdata/` into their Go packages with a temporary overlay, so `go test ./...` alone does not run those tests. The script locates the repository from its own path.

| Command | Result |
| --- | --- |
| `./scripts/build.sh` | Builds `bin/bettor` with Kademlia discovery. |
| `./scripts/test.sh` | Runs the race-enabled suite, including four in-memory hosts exchanging SOCKS traffic and rejecting an expired exit. |
| `BETTOR_TEST_RANDOMX=1 ./scripts/test.sh` | Runs the native RandomX known-answer check and a four-node simulation with Kademlia provider discovery, native ticket verification and SOCKS traffic. The simulation uses difficulty 32 and a synthetic anchor. |
| `./scripts/test-network.sh` | Builds and launches four Linux processes, mines real tickets, fetches a unique HTTP response through SOCKS and shuts down the processes. |

The live network test requires RandomX, access to a Monero RPC endpoint, Python 3, curl and free loopback TCP ports 24100–24105. Set `BETTOR_TEST_PORT` to change the base port or `BETTOR_MONEROD` to change the RPC URL. It uses temporary node identities and waits up to ten minutes for the circuit after startup.

For a build using LAN discovery and seed referrals only, pass `-tags nodht` to any script. For example, `./scripts/test.sh -tags nodht -count=3` runs the suite three times with Kademlia excluded.

## Interactive console

Launch `bettor` to open the live dashboard. Use the arrow keys to select a row and Enter to activate it, or press a shortcut directly. Mining, visibility and the proxy start off.

| Key | Action |
| --- | --- |
| `m` | Toggle mining and identity maintenance. |
| `v` | Toggle relay visibility and advertising. |
| `p` | Toggle the local SOCKS5 proxy. |
| `c` | Enter a destination such as `example.com:443`. Press Enter to check the circuit or Esc to cancel. |
| `h` | Select circuit length. Use ← or → to choose 1–8 hops for new connections, counting the exit. |
| `q` | Detach and return to your shell. Enabled services keep running. |

Run `bettor` again to reconnect to the same node. To shut it down, use `bettor -stop` (include the same `-data` if you chose a custom directory). An idle node exits when the last dashboard disconnects.

Peer counts, exit availability, mining status and connection results update in place. Set `NO_COLOR=1` for a monochrome dashboard. Piped sessions and dumb terminals use line commands.

For web traffic, enable mining and the proxy. Enable visibility to advertise and discover through Kademlia and mDNS. Remote machines need a reachable `-listen` and `-advertise` address. Pass a known Bettor node with `-bootstrap` to join across networks. Discovery produces candidates and each candidate must pass ticket verification before circuit selection. Turning off visibility stops new incoming requests and advertisements. Other peers may retain previously received addresses and outbound connections still identify the local transport peer.

Configure the application to use SOCKS5 with remote DNS, or run:

```sh
curl --noproxy '' --socks5-hostname 127.0.0.1:1080 https://example.com/
```

The application sends its destination host and TCP port in the SOCKS handshake. Only applications configured to use the proxy route through Bettor. The web exit policy permits public ports 80 and 443. A circuit needs one distinct verified neighbor per hop, including a suitable exit. With one hop the client connects directly to the exit. For headless startup, pass `-hops N`; in line mode use `h N`.

## Relaytor private contacts

[Relaytor](https://github.com/ipelmar/Relaytor) owns contact identities, encrypted invitations, end-to-end TLS, session framing, and recovery. [Routor](https://github.com/ipelmar/Routor) uses its Go API for chat. Bettor supplies onion circuits and directory operations; it does not read contact keys or terminate the contact TLS session.

Each endpoint prepares three receive circuits. The terminal relay reserves a random, one-use capability that forwards an attachment back through the prepared chain. Relaytor publishes an encrypted, signed descriptor containing that relay's ticket and capability in a temporary DHT mailbox. The other endpoint looks it up through a Bettor circuit, builds an outgoing circuit to the entry, and presents the capability. Traffic then follows the sender's outgoing circuit and the recipient's prepared receive chain. Both endpoints repeat this in the opposite direction.

All directory publication and lookup operations go through circuits. The descriptor contains a relay address, not the recipient's address. Relays still see their direct neighbors, and circuit entry/attachment relays can observe timing. Route redundancy is not a guarantee of anonymity or relay independence.

Relaytor maintains one sending path and two standby paths in each direction. It replaces failed paths by publishing fresh capabilities, authenticates each path with contact-pinned TLS 1.3, and uses acknowledgements and duplicate suppression to retain the same application byte stream. Recovery state resides in Relaytor's process. See its [detailed guide](https://github.com/ipelmar/Relaytor/blob/main/docs/README.md) for timeouts and limits.

### Local circuit API

Bettor serves API version **3** at `<node-data>/control/circuits.sock`, in an owner-only directory with socket mode `0600`. Requests are bounded newline-delimited JSON. `status` reports node readiness. `primitive` opens one of `prepare`, `attach`, `directory-get`, `directory-put`, `inbox-get`, or `inbox-put`; subsequent `data` frames carry bounded base64 byte chunks. The `connected` event means a circuit is open, **not** that the remote contact has authenticated. Relaytor performs that authentication above the primitive stream.

The API no longer serves contact-level `ring`, `invite`, `listen`, `join`, or `incoming` requests. Update Bettor and Routor together and restart the Bettor worker. The socket path is now `control/circuits.sock`; custom `-socket` arguments must use that path. Older `bettor -relaytor-*` CLI commands report the migration to Routor. Existing `relaytor.seed` files are retained; Relaytor reads them directly to preserve existing contact IDs.

Test both repositories together from this checkout:

```sh
BETTOR_TEST_RELAYTOR_DIR=../Relaytor ./scripts/test.sh -run TestRelaytorLibraryPreparedRoutesAndRecovery
```

The fixture runs real Kademlia over simulated libp2p links. The Relaytor test forces partial and complete path loss, verifies ordered binary delivery and standby replenishment, and rejects reuse of a consumed capability. Routor's CLI integration test also exercises private invites and DHT calls.

## Connection recovery

Before a SOCKS CONNECT succeeds, Bettor tries up to three circuit setups within a shared 30-second budget. It prefers a different route after a failure when enough verified peers are available. An application must reconnect if its established circuit loses a relay.

Bettor starts renewing its ticket after 15 blocks and keeps using its current valid ticket while the replacement is mined. Renewing or naturally expiring a ticket leaves established circuits open. New connections need a valid ticket. If header polling fails, Bettor uses its last accepted header window for up to 90 seconds from the first failed poll. When that window expires, or a successful poll shows the active anchor was reorganized out of the chain, Bettor suspends participation and closes its circuits. It resumes automatically after headers and a valid ticket become available.

## Four-node walkthrough

Use separate terminals with the installed CLI on PATH. Start a local HTTP service and the first relay. Each invocation of Bettor stays in the foreground.

```sh
mkdir -p /tmp/bettor-demo-site
printf 'hello through Bettor\n' > /tmp/bettor-demo-site/index.html
python3 -m http.server 8080 --bind 127.0.0.1 --directory /tmp/bettor-demo-site
```

```sh
bettor -data /tmp/bettor-a -listen /ip4/127.0.0.1/tcp/4101 -service 127.0.0.1:8080
```

Copy the first relay's logged bootstrap address into `SEED` in each of the next three terminals. Run one command per terminal.

```sh
SEED='/ip4/127.0.0.1/tcp/4101/p2p/REPLACE_WITH_FIRST_RELAY_ID'
bettor -data /tmp/bettor-b -listen /ip4/127.0.0.1/tcp/4102 -bootstrap "$SEED"
bettor -data /tmp/bettor-c -listen /ip4/127.0.0.1/tcp/4103 -bootstrap "$SEED"
bettor -data /tmp/bettor-client -listen /ip4/127.0.0.1/tcp/4104 -bootstrap "$SEED" -socks 127.0.0.1:1080
```

Once all four nodes report an epoch identity, allow a discovery cycle (normally 30 seconds), then fetch through the circuit. The special hostname selects the configured service on the selected service-capable exit.

```sh
curl --noproxy '' --socks5-hostname 127.0.0.1:1080 http://service.bettor/
```

For nodes on different machines, use reachable listening addresses or supply an explicit `-advertise` IP/TCP multiaddress. Keep each node's data directory private. To enable public web access, start at least one relay with `-exit` and use the same SOCKS command with an HTTPS destination. The exit resolves the hostname and dials a permitted numeric address on port 80 or 443. SOCKS accepts connections only on a loopback interface.

## Identity and routing rules

1. Every 15 seconds, read the latest 30 canonical mainnet headers from the synced daemon. Mine on the newest header and accept a ticket for any header in that window. At tip H, heights H−29 through H are eligible. Each anchor uses its corresponding Monero seed. Drop orphaned or expired peer tickets on refresh. Start mining a replacement while the current ticket is still valid. See [Connection recovery](#connection-recovery) for how circuit setup, outages, and ticket rollover are handled.
2. Use the shared overlay difficulty of 60,000. This targets ten minutes on average at an illustrative 100 RandomX hashes/second. Run `bettor -benchmark-mining` to measure your machine. All relays must upgrade together from the earlier Monero-relative rule. Interpret the RandomX digest as a little-endian integer and accept it through `floor((2^256 - 1) / overlay_difficulty)`, inclusive. The key is the block hash at Monero's seed height for the anchor. The mining input commits to the anchor, libp2p identity, advertised address, relay capabilities, ephemeral BLS key and nonce. These are overlay work tickets, so they cannot be submitted as Monero blocks. [Monero seed-height implementation](https://github.com/monero-project/monero/blob/master/src/crypto/rx-slow-hash.c)
3. Sign the successful work transcript with BLS12-381 and hash the compressed signature with SHA-256 to get the 256-bit routing ID. This implements the requested signature-derived identity using a unique BLS signature. The transport key separately signs the proof so third parties can verify ownership of referrals. Verify the owner signature, BLS proof, anchor, work and target before adding a new ticket. [blst](https://github.com/supranational/blst)
4. Exchange bounded FIND requests over authenticated libp2p streams. Iteratively query the known peers closest by XOR distance to the local epoch ID. Each response contains up to 50 verified neighbors. The network view depends on the bootstrap peers and their referrals.
5. Shuffle the closest 50 known peers with the operating system's cryptographic RNG. Reserve a suitable exit and select the configured number of remaining hops from distinct peers. The client extends the circuit one hop at a time with nested TLS 1.3 sessions pinned to each relay's verified transport key. The destination command travels inside the exit layer. Application data is split into padded 512-byte cells before the innermost encryption.

## Verification and privacy scope

`./scripts/test.sh` exercises four libp2p mock hosts, real BLS and TLS operations, verified discovery, SOCKS negotiation and bidirectional traffic through three relays. It also checks malformed tickets, incorrect hop keys, header selection, difficulty byte order, XOR selection and cell boundaries. The ordinary suite uses an in-memory work function. Set `BETTOR_TEST_RANDOMX=1` to run the separate native known-answer test.

Proof of work sets a cost per ticket. A single operator can still mine multiple identities and operate several hops. Transport IDs and addresses are visible across epochs. Fixed-size data cells still expose timing and volume, and the exit can read application plaintext. The prototype lacks Tor's persistent entry guards and comparable traffic-analysis defenses. Its anonymity and Sybil resistance have not been independently evaluated.

## Installation and upgrades

The installer builds and checks RandomX when needed, and installs the executable at `~/.local/bin/bettor` by default. Git, CMake, Go and a C++ toolchain must already be installed. `scripts/build.sh` only builds the executable; use `scripts/install.sh` for a usable installation.

Replacing the binary does not restart an existing background worker. After upgrading, detach the dashboard, then run:

```sh
~/.local/bin/bettor -stop
~/.local/bin/bettor -check-randomx
~/.local/bin/bettor
```

A successful RandomX check exits silently. If it succeeds but the dashboard still reports a missing library, restart the background worker using the installed binary. Zero verified peers is a separate discovery problem: configure a reachable bootstrap peer or use Routor's isolated Docker demo.

## Next reliability work

Priorities are clearer startup diagnostics for missing dependencies, headers and bootstrap peers; a documented upgrade/restart workflow that preserves configuration; and longer network tests covering relay churn, header outages and simultaneous endpoint restarts. Existing circuit setup retries and ticket-renewal tolerance do not migrate arbitrary SOCKS connections after their underlying path breaks. Relaytor provides recovery for applications using its session API.

### Local circuit capacity

Use `bettor -interactive -max-circuits 64` to give the local circuit API up to 64 simultaneous circuit streams. The default is 16 and the accepted range is 1–512. Restart an existing worker to apply the option. Bettor keeps four additional local connection slots available for requests such as status. A full circuit pool rejects new circuit requests with a retryable capacity message. The setting limits local streams and does not set a network-wide session capacity.

## Bounded concurrency and transport batching

Peer discovery queries up to three peers concurrently, deduplicating peers and limiting each discovery pass to 100 queries including seeds. Slow peers still have individual query deadlines. This changes scheduling, not identity verification or routing policy.

RandomX uses a process-wide pool of independent native VMs for concurrent hashing. VMs using the same seed share one immutable native cache. The default is two workers, with caches initialized on demand. Set `BETTOR_RANDOMX_WORKERS=1` before starting the background worker on memory-constrained machines; accepted values are 1–4. Each distinct seed retained by a VM needs roughly 256 MiB of cache memory, plus separate VM overhead for each worker. Two workers using the same seed share roughly 256 MiB of cache instead of allocating two copies. Different seeds can still require multiple caches; the last VM releasing a cache frees it. RandomX therefore still has a substantial memory requirement, even with one worker. More workers do not guarantee more throughput. Restart the background worker to change the setting.

Cell writes combine up to 32 fixed-size cells into one underlying write without waiting for more application data. The 512-byte wire format and padding remain unchanged. Short writes preserve complete-cell progress; a failure inside a cell closes the connection to prevent stream misalignment. Native race tests include concurrent hashing across multiple callers, and wire tests verify batching preserves payloads and padding.

### Admission and hashing under load

Concurrent checks of the same complete ticket and anchor share one verification. Each identity round retains at most 512 successful checks and admits at most 32 distinct checks in flight; failures are not cached. The existing peer table remains capped at 4,096 entries. Anchor height, seed and target participate in cache identity, and header refresh removes entries whose anchor metadata changed or expired. Renewal carries forward the anchor metadata needed to validate copied peers.

Native hashing schedules verification ahead of queued mining, with a mining turn after eight verification admissions when both compete. Only one mining hash runs at a time, leaving other configured workers available for verification. The configured worker count remains the memory bound. An active native hash cannot be interrupted; these limits do not promise immediate service under sustained overload.

Inbound lookup and relay streams share the existing 64-stream node limit and now have a 16-stream limit per immediate libp2p peer. Excess streams are reset immediately. Writes share two permits per immediate peer and yield their permit after each 32 KiB chunk. Waiting writes are bounded by admitted streams; a blocked peer does not hold a global write lock. These are admission and cooperative scheduling limits, not guaranteed equal bandwidth or protection against an attacker with many identities. Limits apply to immediate relay neighbors, not end-user contact IDs.

Run `./scripts/benchmark.sh -benchtime=2s -count=3` for the concurrent verification-cache microbenchmark. It excludes signature verification, native hashing and network traffic. Use `BETTOR_TEST_RANDOMX=1 BETTOR_TEST_RELAYTOR_DIR=/path/to/Relaytor ./scripts/test.sh` for native hashing and combined circuit/recovery tests.

### Shared RandomX cache validation

Native tests check that two workers retain different VMs but share one cache for the same seed. They switch each worker to another seed, verify the first switch leaves the other worker valid, and verify the final switch releases the old cache. Known-answer and concurrent-hash tests run against the native library. Cache initialization and reference updates are serialized; hashes use independent VMs without mutating the shared cache. This follows the native [RandomX cache and VM lifecycle API](https://github.com/tevador/RandomX/blob/v1.2.1/src/randomx.h).
