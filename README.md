# Bettor

![Bettor project banner](docs/assets/bettor-banner.png)

**An experimental, Sybil-resistant onion-routing network inspired by Tor.**

Bettor explores whether proof of work can make it more expensive for one operator to flood an onion-routing network with relay identities. Each relay earns a ticket by doing RandomX work tied to a recent Monero block. Bettor uses libp2p for discovery and a local SOCKS5 proxy to send TCP traffic through layered encrypted circuits.

## Quick setup

On Linux, install Go 1.25.7 or newer, Git, CMake, and a C++ compiler. From the repository, run:

```sh
./scripts/install.sh
export PATH="$HOME/.local/bin:$PATH"
bettor
```

The installer builds Bettor and its pinned RandomX library. The dashboard lets you start identity mining, enable relay visibility, and open the local SOCKS5 proxy. Press **Q** to leave the dashboard. Enabled services continue in the background. Run `bettor` again to reconnect, or `bettor -stop` to stop the node.

Mining reads Monero headers from public HTTPS RPC nodes by default. Their operators can see your IP and provide the chain data Bettor trusts. Run `bettor -follow-headers` to follow headers without mining.

## Send traffic through Bettor

Turn on mining and the SOCKS proxy in the dashboard. Configure an application to use SOCKS5 at `127.0.0.1:1080`. For example:

```sh
curl --noproxy '' --socks5-hostname 127.0.0.1:1080 https://example.com/
```

Choose the circuit length in the dashboard. A connection needs a distinct verified peer for every hop, including an exit that allows its destination.

## Project details

See [the full guide](docs/README.md) for installation options, dashboard controls, network setup, discovery and identity rules, tests, and the project's privacy limits.
