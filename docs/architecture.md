# Architecture

Fonn is layered so that protocol work is isolated from presentation and from
the host OS.

- `fonn-core` — ids, errors, config, redaction.
- `fonn-model` — wire DTOs and normalized entities.
- `fonn-protocol` — `Command` / `RuntimeEvent` and the wire schema.
- `fonn-http` — REST client, headers, fingerprint, rate limits.
- `fonn-auth` — password, MFA, QR remote-auth, captcha.
- `fonn-gateway` — gateway transport, identify, heartbeat, resume, lazy guilds.
- `fonn-state` — caches, reducers and derived views.
- `fonn-store` — SQLite persistence, settings and settings-proto.
- `fonn-runtime` — sessions, command bus and event fan-out.
- `fonn-client` — Rust client over the protocol.
- `fonn-engine` — the bundled engine process.
- `fonn-cli` — the `fonn` command line tool.
