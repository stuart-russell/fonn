# Protocol

The engine protocol is newline-delimited JSON over a Unix socket, Windows named
pipe, or loopback TCP. Every request carries an `id`; every event carries a
per-session `seq`. The protocol version is negotiated in `hello`.

This document will be generated from `schema/protocol.schema.json` once the
protocol types land.
