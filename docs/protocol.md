# Fonn engine protocol

The engine speaks newline-delimited JSON over a Unix socket, a Windows named
pipe (planned) or loopback TCP. Each line is one JSON object.

## Handshake

```json
{"id":1,"method":"hello","params":{"client":"my-tui","protocol":1,"capabilities":["events"],"token":null}}
```

```json
{"id":1,"result":{"protocol":1,"server":"0.0.1","session_active":false,"capabilities":["core","events"]}}
```

If the engine was started with `--token`, the same token must be supplied in
`hello.params.token`.

## Requests

| Method | Parameters | Result |
|---|---|---|
| `ping` | — | `{"pong":true}` |
| `session.status` | — | `{"active":bool}` |
| `auth.login_password` | `username`, `password`, optional `captcha` | `SessionInfo` |
| `auth.qr.start` | — | `{session_id, qr_payload}` |
| `auth.qr.poll` | `session_id` | `"Pending"`, `{"Success":{token}}`, `"Cancelled"` or `"Expired"` |
| `auth.logout` | — | `{"ok":true}` |
| `home` | — | `{user, servers}` |
| `channels` | `guild_id` | `ChannelSummary[]` |
| `messages` | `channel_id` | `Message[]` |
| `message.send` | `channel_id`, `content` | `Message` |
| `friends` | — | `FriendSummary[]` |
| `presences` | — | `{user_id: Presence}` |
| `dm.list` | — | `DmSummary[]` |
| `dm.create` | `recipient_id` | `DmSummary` |
| `status.set` | `status` (`online`, `idle`, `dnd`, `offline`, `invisible`) | `{"ok":true}` |
| `voice.join` | `guild_id`, `channel_id` | `{"ok":true}` |
| `voice.leave` | `guild_id` | `{"ok":true}` |

`voice.join` connects the voice transport, opens the default microphone and
speaker, and starts sending/receiving audio. Audio never crosses the protocol:
frontends only issue `voice.join`/`voice.leave` and observe the voice events.
| `rest.request` | `method`, `path`, optional `body` | raw JSON result |
| `subscribe` | `topics` | `{"subscribed":true}` (events are broadcast to every connection) |

`rest.request` is the escape hatch for the admin surface (roles, bans, invites,
server settings, audit log, etc.). `path` must be a relative Discord API path
such as `/guilds/123/roles`; absolute URLs are rejected so a frontend can never
redirect the user's token to another host. Example:

```json
{"id":10,"method":"rest.request","params":{"method":"GET","path":"/guilds/123/roles"}}
```

Errors use a stable shape:

```json
{"id":2,"error":{"code":"unauthorized","message":"invalid engine token"}}
```

## Events

Events are pushed to every connected client:

```json
{"event":"message.create","seq":42,"session":"default","data":{"channel_id":"…","message":{…}}}
```

Event names: `message.create`, `message.update`, `message.delete`,
`message.delete_bulk`, `presence.init`, `presence.update`, `voice.state`,
`voice.server_update`, `voice.connected`, `voice.disconnected`, `voice.error`,
`members.ready`, `guild_folders.updated`, `servers.updated`, `notification`.

## Versioning

The protocol version is negotiated in `hello`. Additive methods/events keep the
same major version; breaking changes bump `PROTOCOL_VERSION`.
