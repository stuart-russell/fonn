# Fonn

**The tune behind your Discord client.**

Fonn is a universal Discord client engine. It owns the gateway, REST, auth
(password, QR, MFA, captcha), state, voice and video, so that frontend
developers can build a client in any language without reimplementing Discord.

- Rust: embed `fonn` directly.
- Everything else: launch `fonn-engine` and use the protocol via the Python, C
  or TypeScript SDK.

See `docs/` for the architecture and protocol, and `examples/` for minimal
frontends.
