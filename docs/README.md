# Bettor technical guide

Bettor is an experimental Go onion-routing network with proof-of-work relay admission. A SOCKS5 CONNECT request opens a fresh circuit (three hops by default) through verified libp2p peers. Clients can reach a service exposed by an exit or use an opt-in public web exit. Bettor uses its own protocol. Relaytor lets Bettor contacts open live conversations through the overlay.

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
| [`src/internal/relaytor/`](../src/internal/relaytor/) | Contact invites, encrypted Kademlia records, and end-to-end TLS. |
| [`src/internal/chatapi/`](../src/internal/chatapi/) | Versioned local chat socket used by external clients. |
| [`src/internal/control/`](../src/internal/control/) | Request and reply types and a client for the local node socket. |
| [`src/internal/wire/`](../src/internal/wire/) and [`src/internal/netpolicy/`](../src/internal/netpolicy/) | Frame and cell encoding, and public IP address policy. |
| [`src/tests/`](../src/tests/) | Protocol, recovery, session, and native network tests. |
| [`scripts/`](../scripts/) | Build, install, and test entry points. |

The CLI passes a worker configuration into the node package. The dashboard communicates with a running worker through the local control socket. Tests import the internal packages and use the normal protocol handlers with simulated transports or fixtures. The tests live under `src/` so they can import `src/internal/` under Go’s internal package rule. All packages share the root Go module.

## Build and test

Run `go test ./...` for the standard Go checks. The scripts locate the repository from their own paths.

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

Relaytor opens one live, duplex stream between two contact identities. Use a Bettor network whose relays have Relaytor support and Kademlia enabled. Each end needs its own Bettor ticket and enough verified peers for at least two hops. Relaytor does not need a public web exit.

1. Bob runs `bettor -relaytor-id` and sends the printed ID to Alice over a trusted channel. This stable public key is stored separately from Bob's relay transport key.
2. Alice creates an invite for Bob. Share the file privately. It holds the lookup and encryption secret as well as both public contact IDs.

   ```sh
   (umask 077; bettor -relaytor-invite "$BOB_CONTACT_ID" > call.invite)
   ```

3. Alice publishes a live offer and Bob watches for it. Set `BETTOR_SEED` to a verified bootstrap address on each machine. Use the same data directory you used for your contact ID. These commands start foreground nodes, so stop any existing Bettor node using the same address and data directory before starting the call.

   ```sh
   # Alice
   bettor -bootstrap "$BETTOR_SEED" -relaytor-listen call.invite

   # Bob
   bettor -bootstrap "$BETTOR_SEED" -relaytor-join call.invite
   ```

   After both sides report that the contact is authenticated, type a line and press Enter. Use Ctrl-C to stop. The offer expires after about two minutes from publication. Create a new invite for each call.

Alice extends a circuit to a meeting relay, reserves a one-time handle, then sends a signed, encrypted offer to that relay for publishing in Kademlia. Bob sends the DHT lookup through his own circuit. Once he opens the offer, he builds a separate circuit to the meeting relay and presents the handle. The meeting relay joins the two streams. The endpoints authenticate the contact keys and negotiate TLS 1.3 inside the joined circuit. Each intermediate relay forwards traffic over its existing stream to the next hop.

DHT nodes see the terminal relay's DHT request and an opaque mailbox key for the existing invite flow. The encrypted value contains the meeting relay ticket and handle. The endpoints and their paths are absent from that record. Entry relays still see their direct clients' network addresses, the meeting relay can link the two circuits, and observers may correlate timing. The current client still obtains a Bettor ticket.

Signalator's DHT inbox adds call discovery by stable contact ID. A caller publishes a short-lived, encrypted and signed call notice to the recipient's inbox through a Relaytor circuit. The caller's identity and invite secret stay encrypted in the DHT value. The recipient polls that inbox through Relaytor circuits, then builds a separate join circuit after accepting. One inbox value is active at a time; a newer call replaces the pending notice. The recipient ID, timing, and DHT access pattern remain visible to DHT relays. Update Bettor on endpoints and DHT relay nodes so they recognize the inbox namespace.

Test Relaytor with `./scripts/test.sh -run TestRelaytor`. The suite uses real Kademlia over simulated links, verifies publication and lookup at terminal relays, checks record expiry and contact authentication, exchanges messages both ways, and rejects reuse of the meeting handle.

### Local Relaytor API

A running Bettor worker serves its versioned local stream API at `<node-data>/control/relaytor.sock`. The containing directory is owner-only and the socket uses mode `0600`. The default is `~/.local/share/bettor/control/relaytor.sock` unless you set `XDG_DATA_HOME` or `-data`. Restart older workers after updating. The local API uses the worker's existing ticket and relay discovery. It does not require SOCKS access.

[Relaytor](https://github.com/ipelmar/Relaytor) is the public Go client library for the socket. Its `Client` API creates invites, checks the encrypted inbox, starts calls, and returns a raw `net.Conn`-compatible session. [Signalator](https://github.com/ipelmar/Signalator) uses that package and does not depend on Bettor internals. Bettor currently retains the private contact key and implements encrypted DHT notices, meeting setup, and contact authentication behind the local API.

Version 2 uses newline-delimited JSON control events and bounded base64 data frames. Once Bettor sends a `connected` event, applications exchange arbitrary bytes with `data` frames. The Relaytor library hides those frames and exposes `Read`, `Write`, `Close`, and deadline methods. Bettor keeps the older version 1 line-chat protocol for compatibility.

The API accepts `incoming` for one inbox scan and `ring` to publish a notice and start an outgoing call. `incoming` returns `waiting` or an `incoming` event with the sealed invite and authenticated caller ID. Signalator polls `incoming` while its Calls screen is active.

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
