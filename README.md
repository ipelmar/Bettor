# Bettor

![Bettor project banner](docs/assets/bettor-banner.png)

[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

Bettor is an experimental Go onion-routing network inspired by Tor. It uses proof of work to raise the cost of creating relay identities, so filling the network with identities takes computing power. Applications send TCP traffic through Bettor’s local SOCKS5 proxy. The project is designed for experimentation and controlled networks.

## Features

- **Proof-of-work relay admission.** Relays mine RandomX tickets tied to recent Monero blocks. Other nodes verify a ticket before accepting the relay.
- **Peer discovery.** libp2p Kademlia and LAN discovery find candidate peers. A bootstrap address connects nodes across networks.
- **Onion circuits.** The client builds a circuit through distinct verified relays and adds a TLS layer for each hop. The dashboard lets you choose the hop count.
- **Relaytor primitives.** Prepared receive circuits, one-use capabilities, and directory operations let the separate Relaytor library build private contact sessions with standby paths and recovery.
- **SOCKS5 proxy.** Applications can connect to an internal test service or use a relay with public web exits enabled.
- **Connection recovery.** Bettor retries failed circuit setup and keeps established connections open during routine ticket renewal and brief header outages.
- **Terminal dashboard.** Toggle mining, relay visibility, and the proxy. Leave with **Q** while enabled services continue in the background.

See the [technical guide](docs/README.md) for architecture, configuration, and privacy limits, or follow the [Relaytor walkthrough](docs/README.md#relaytor-private-contacts).

## Quick install

On Linux or WSL, install Go 1.25.7 or newer, Git, CMake, and a C/C++ toolchain with cgo enabled.

```sh
git clone https://github.com/ipelmar/Bettor.git
cd Bettor
./scripts/install.sh
export PATH="$HOME/.local/bin:$PATH"
bettor
```

Press **M** to start identity mining and **P** to open the SOCKS5 proxy. For cross-network discovery, pass a known Bettor peer with `bettor -interactive -bootstrap <peer-multiaddress>`. A circuit needs a distinct verified relay for each hop and an exit that permits the destination. Run `bettor -stop` to shut down the node.

With a suitable exit available, try:

```sh
curl --noproxy '' --socks5-hostname 127.0.0.1:1080 https://example.com/
```

The installer also installs RandomX if needed. After an upgrade, run `bettor -stop` and reopen `bettor` so the background worker uses the new binary. Check the library with `~/.local/bin/bettor -check-randomx`. Building alone does not install the library.

## Developer quick start

```sh
./scripts/build.sh
./scripts/test.sh
```

The build writes `bin/bettor`. The standard test suite runs with the race detector. With RandomX installed, run `BETTOR_TEST_RANDOMX=1 ./scripts/test.sh` for native mining and a four-node network simulation. See the [build and test guide](docs/README.md#build-and-test) for live testing and the [code layout](docs/README.md#code-layout) for package boundaries.

## License

MIT. See [LICENSE](LICENSE).

For resource limits, hashing concurrency and repeatable benchmarks, see [the detailed guide](docs/README.md#bounded-concurrency-and-transport-batching).
