# Fonn

**The tune behind your Discord client.**

Fonn is a universal Discord client engine. It owns the gateway, REST, auth
(password, QR, captcha), state and persistence so that frontend developers can
build a client in any language without reimplementing Discord.

- **Rust**: embed `fonn` directly.
- **Everything else**: run `fonn-engine` and speak the NDJSON protocol, or use
  a language SDK.

## Quick start

```bash
cargo build -p fonn-engine -p fonn-cli

# Start the engine (Unix socket by default)
./target/debug/fonn-engine \
  --socket /tmp/fonn.sock \
  --data-dir /tmp/fonn-data

# In another shell
./target/debug/fonn --socket /tmp/fonn.sock doctor
./target/debug/fonn --socket /tmp/fonn.sock qr
./target/debug/fonn --socket /tmp/fonn.sock watch
```

`fonn qr` prints a `https://discord.com/ra/...` URL; scan it with the Discord
mobile app. For a headless engine, the session token is stored in the OS
keyring when available, with a `0600` file fallback under the data directory.

## Frontends

Three small clients show the same protocol from different languages:

```bash
# Rust (uses fonn-client directly)
cargo run -p fonn-example-rust -- /tmp/fonn.sock

# Python
python -m pip install -e bindings/python
python examples/python-minimal/main.py /tmp/fonn.sock

# C
cmake -S bindings/c -B bindings/c/build
cmake --build bindings/c/build
./bindings/c/build/fonn-c-example /tmp/fonn.sock
```

The Python and C clients are intentionally small; they are reference
implementations for frontend developers, not full-featured Discord clients.

## Protocol

The engine speaks newline-delimited JSON over a Unix socket, Windows named pipe
(planned) or loopback TCP. Every request has an `id`; every event has a `seq`.
See `docs/protocol.md`.

## Crates

| Crate | Role |
|---|---|
| `fonn-core` | shared primitives |
| `fonn-model` | normalized entities (being split out of `fonn-http`) |
| `fonn-protocol` | wire types for the engine protocol |
| `fonn-http` | Discord REST, captcha and current auth implementation |
| `fonn-auth` | public auth surface (password, captcha, QR) |
| `fonn-gateway` | gateway transport, identify, lazy guilds and events |
| `fonn-state` | gateway state and member summaries |
| `fonn-store` | SQLite cache, settings and settings-proto |
| `fonn-runtime` | sessions, auth orchestration, command surface |
| `fonn-rpc` | Discord-compatible local RPC listener for Rich Presence |
| `fonn-voice` | voice transport on songbird's driver: join/leave, mic capture and playback |
| `fonn-client` | Rust client over the protocol |
| `fonn-engine` | the bundled engine process |
| `fonn` | Rust facade |
| `fonn-cli` | the `fonn` command line tool |

## Status

Extracted from Chord. The engine currently supports auth/session, gateway
events, home/channels/messages, friends, DMs, presence, voice join/leave with
microphone capture, received-audio playback, mute/deafen, a live mic level and
hot-swappable audio devices, local Rich Presence, authorized RPC commands and
event subscriptions, and the full admin surface through the `rest.request`
escape hatch. Rust, Python and C clients are
included. Video and screen share follow in later milestones.
